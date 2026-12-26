# Tomato Live — System Architecture

This document describes the implemented architecture of **Tomato Live** at commit `8d9cc7f` (`main`). All diagrams, tables, constraints, Redis keys, and workflows reflect the actual source code.

## 1. System Overview

Tomato Live is a modular monolith packaged into **one Docker image** (`Dockerfile`) and run as **two separate processes** (`docker-compose.yml`):

- **`api`** (`uvicorn app.main:app --host 0.0.0.0 --port 8000`): FastAPI HTTP server, webhook verifier, AI support endpoint, and SSE tracking gateway.
- **`worker`** (`python -m app.worker_main`): Standalone async dispatch worker handling outbox publishing, offer expiry, delayed retry promotion, PostgreSQL reconciliation, and dispatch job execution.

> `RUN_EMBEDDED_WORKER` exists in `app/config.py` and `.env.example`, but `app/main.py` does **not** spawn an embedded worker. Always run `python -m app.worker_main` as its own process.

### Why PostgreSQL Is Authoritative and Redis Is Auxiliary

- **PostgreSQL 16** is the single source of truth for orders, payment status, monetary totals (`NUMERIC(10,2)`), idempotency keys, rider capacity, online/last-seen presence, dispatch offers, assignments, audit events, and delay classifications. ACID transactions, `FOR UPDATE` row locks, `CHECK` constraints, and partial unique indexes enforce every invariant under concurrency.
- **Redis 7** accelerates hot reads, queues asynchronous dispatch jobs, tracks delayed retries, and distributes ephemeral Pub/Sub wake-up hints for SSE streams. A Redis hiccup or wipe cannot corrupt committed business state or permanently lose `READY` orders.

### High-Level System Architecture

```mermaid
flowchart TB
    subgraph Clients["External Clients & Callers"]
        C["Customer / Evaluator"]
        R["Restaurant"]
        D["Rider App (5s pings)"]
        P["Payment Provider Webhook"]
        A["Admin / Ops"]
    end

    subgraph Runtime["Single Image, Two Processes"]
        API["FastAPI API & SSE Gateway\n(app.main:app)"]
        W["Async Dispatch Worker\n(app.worker_main)"]
    end

    subgraph Data["Data & Messaging"]
        PG[("PostgreSQL 16\nAuthoritative Source of Truth")]
        RD[("Redis 7\nGEO, Queue, Retry ZSET, Pub/Sub")]
    end

    LLM["Optional LLM API\n(Gemini / OpenAI via httpx)"]

    C -->|"REST + SSE (Bearer JWT)"| API
    R -->|"REST (Bearer JWT)"| API
    D -->|"POST /location, GET /offers, POST /accept"| API
    P -->|"HMAC-SHA256 raw body"| API
    A -->|"GET /api/ops/delays, admin routes"| API

    API -->|"ACID tx + row locks"| PG
    API -->|"GEOADD / Pub/Sub notify"| RD
    API -->|"Bounded HTTPS tool-calling"| LLM

    W -->|"SKIP LOCKED outbox, expire, PG-auth dispatch"| PG
    W -->|"LPUSH/BRPOP queue, ZSET retry, GEO hint"| RD
```

## 2. PostgreSQL Data Model & Relationships

Defined in `app/db/models.py` with constraint naming convention in `app/db/base.py`. Migrated by `alembic/versions/ee6f70fa93ec_initial_schema.py` (9 tables; all foreign keys use `ON DELETE RESTRICT`).

```mermaid
erDiagram
    actors ||--o| restaurants : "id (PK/FK)"
    actors ||--o| riders : "id (PK/FK)"
    actors ||--o{ orders : "customer_id"
    restaurants ||--o{ orders : "restaurant_id"
    riders ||--o{ orders : "rider_id (nullable)"
    orders ||--o{ dispatch_offers : "order_id"
    riders ||--o{ dispatch_offers : "rider_id"
    orders ||--o{ order_events : "order_id"
    actors ||--o{ order_events : "actor_id (nullable)"
    orders ||--o{ payment_events : "order_id (nullable)"
    orders ||--o{ dispatch_outbox : "order_id"
    actors ||--o{ idempotency_keys : "actor_id"
    orders ||--o{ idempotency_keys : "order_id"
```

### Critical Constraints & Indexes

- **`riders`:**
  - `ck_riders_capacity_positive`: `capacity > 0`
  - `ck_riders_active_order_count_non_negative`: `active_order_count >= 0`
  - `ck_riders_active_order_count_lte_capacity`: `active_order_count <= capacity`
  - Indexes: `ix_riders_is_online`, `ix_riders_last_seen_at`
- **`orders`:**
  - `total NUMERIC(10, 2)` (`ck_orders_total_positive`: `total > 0`)
  - `items JSONB` storing immutable snapshots with exact 2-decimal strings
  - Nullable `rider_id -> riders.id` (physically prevents assigning two riders to one order)
  - Nullable `eta_seconds` (`ck_orders_eta_seconds_non_negative`: `eta_seconds IS NULL OR eta_seconds >= 0`), `delay_reason`, `cancel_reason`
- **`dispatch_offers`:**
  - `ck_dispatch_offers_attempt_number_positive`: `attempt_number > 0`
  - Partial unique index `uq_offers_one_accepted_per_order`: `UNIQUE (order_id) WHERE status = 'ACCEPTED'`
  - Partial unique index `uq_offers_one_pending_per_order`: `UNIQUE (order_id) WHERE status = 'PENDING'`
  - Index `ix_dispatch_offers_rider_status_expires` on `(rider_id, status, expires_at)`
- **`order_events`:** Immutable audit log (`event_metadata` Python attribute mapped to DB column `"metadata"`).
- **`payment_events`:** `event_id` primary key (webhook deduplication ledger), `amount NUMERIC(10, 2)`.
- **`idempotency_keys`:** Composite primary key `(actor_id, key)` scoping deduplication per customer.
- **`dispatch_outbox`:** Partial index `ix_dispatch_outbox_unpublished_id` on `(id) WHERE published = false`.

## 3. Authentication, RBAC & Cross-Cutting Layers

- **Request ID & Logging (`app/core/logging.py`, `app/main.py`):** `RequestIDMiddleware` wraps the completed FastAPI application as an outer ASGI wrapper (outside Starlette's `ServerErrorMiddleware`), keeping `request_id` active even for unhandled `500` errors and emitting structured JSON logs with `service` (`"api"` or `"worker"`).
- **Unified Errors (`app/core/exceptions.py`, `app/core/error_handlers.py`):** Every error (`AppException`, `RequestValidationError`, Starlette `HTTPException`, unhandled `Exception`) returns `{"error": {"code", "message", "details", "request_id"}}` without leaking secrets, SQL, or stack traces.
- **JWT & Password Security (`app/core/security.py`, `app/core/dependencies.py`):**
  - Bearer tokens signed with `JWT_SECRET` / `JWT_ALGORITHM` (`HS256` default) containing `sub`, `role` (`customer`, `restaurant`, `rider`, `admin`), `iat`, and `exp`.
  - Passwords hashed with Argon2 via `pwdlib[argon2]`.
  - `get_current_user` returns `401` (`MISSING_TOKEN` / `INVALID_TOKEN`); `require_roles` returns `403` (`INSUFFICIENT_ROLE`).
  - Mutating and sensitive services also verify that the actor row exists in PostgreSQL `actors` with the matching role.
- **Session Lifecycle (`app/db/session.py`):** `get_db_session()` never auto-commits; services explicitly own `commit()` and `rollback()`. FastAPI lifespan shuts down Redis and always disposes the SQLAlchemy engine.

## 4. Order Creation & Idempotency (M1)

`POST /api/orders` (`app/modules/orders/router.py`, `service.py`, `schemas.py`):
- Parses raw request bytes with `json.loads(..., parse_float=Decimal, parse_constant=...)` so monetary values never pass through binary `float` and `NaN`/`Infinity` are rejected.
- Server computes `total` from `items` using `Decimal` (`NUMERIC(10,2)` bounds checked before `quantize()`), allows direct `total` when `items` are omitted, and enforces exact `Decimal` equality when both are supplied.
- Requires `Idempotency-Key` header (max 255 chars), scoped per authenticated customer.
- Computes canonical SHA-256 `request_hash`.
- Inserts `Order`, initial `OrderEvent("order.created")`, and `IdempotencyKey` atomically in one transaction.
- Under concurrent duplicate requests, PostgreSQL's composite primary key `pk_idempotency_keys` lets one commit win; the loser rolls back, re-reads the winning row, and returns the stored response (if hash matches) or `409 IDEMPOTENCY_KEY_CONFLICT` (if hash differs). Unrelated `IntegrityError`s are re-raised.

## 5. Payment Webhook Verification (M2)

`POST /api/payments/webhook` (`app/modules/payments/router.py`, `service.py`):
1. Reads exact raw bytes via `await request.body()`.
2. Parses `X-Signature: t=<unix>,v1=<hex>` and rejects missing/malformed values (`401`).
3. Enforces replay window `|now - t| <= webhook_tolerance_seconds` (`401 WEBHOOK_TIMESTAMP_EXPIRED`).
4. Verifies `HMAC-SHA256(PAYMENT_WEBHOOK_SECRET, f"{t}.".encode() + raw_body)` using `hmac.compare_digest()`.
5. Parses JSON with `parse_float=Decimal` and validates payload structure.
6. Transactionally inserts `event_id` into `payment_events` (PK deduplication), locks `orders` (`FOR UPDATE`), verifies exact `Decimal` equality (`amount == order.total`), and applies monotonic payment state (`PENDING -> SUCCEEDED` or `PENDING -> FAILED`; late `payment.failed` never downgrades `SUCCEEDED`, while still recording audit events).

## 6. Order State Machine & Dispatch Lifecycle (M3, M5, M6)

Transition matrix enforced in `app/modules/orders/state_machine.py` and `service.py`:

```mermaid
stateDiagram-v2
    [*] --> PLACED : Customer POST /api/orders
    PLACED --> ACCEPTED : Restaurant/Admin (payment_status == SUCCEEDED)
    PLACED --> CANCELLED : Customer/Restaurant/Admin
    ACCEPTED --> READY : Restaurant/Admin (writes dispatch_outbox row)
    ACCEPTED --> CANCELLED : Restaurant/Admin
    READY --> PICKED_UP : Assigned Rider/Admin
    READY --> CANCELLED : Restaurant/Admin (cancels pending offers, frees rider)
    PICKED_UP --> DELIVERED : Assigned Rider/Admin (frees rider, eta_seconds = 0)
    PICKED_UP --> CANCELLED : Admin only (frees rider)
    DELIVERED --> [*]
    CANCELLED --> [*]
```

- When an assigned rider transitions an order to `DELIVERED` or `CANCELLED`, `_release_rider_capacity()` locks the `riders` row (after `orders`) and fails fast (`500 RIDER_CAPACITY_INCONSISTENT`, full rollback) if the rider is missing or `active_order_count <= 0`.
- After commit, `transition_order_status()` emits a best-effort Redis Pub/Sub `"order.updated"` wake-up hint.

## 7. Rider Location & Availability (M4)

`POST /api/riders/{rider_id}/location` (`app/modules/riders/service.py`, `app/redis_client/geo.py`, `availability.py`):
- Validates coordinates strictly (rejects booleans, non-finite values, and latitudes outside Redis GEO Web Mercator bounds `[-85.05112878, 85.05112878]`).
- Locks the `riders` row (`FOR UPDATE`), snapshots prior committed fields, updates `last_lat`, `last_lng`, `last_seen_at`, `is_online = True` (never modifying `capacity` or `active_order_count`), flushes, writes to Redis (`GEOADD` + `HSET` pipeline), and commits PostgreSQL.
- On commit failure, runs an atomic Redis Lua compare-and-restore script (`restore_rider_location_if_matches`) guarded by the request's exact `expected_timestamp`, preventing an older failed rollback from overwriting a newer successful heartbeat.
- Availability (`is_rider_online`) is strictly independent of carrying capacity (`active_order_count < capacity`) and enforces the 60-second silence threshold.
- After commit, notifies all active assigned orders (`READY`, `PICKED_UP`) on their Redis tracking channels.

## 8. Transactional Outbox, Redis Queue & Dispatch Worker (M5)

```mermaid
sequenceDiagram
    autonumber
    participant Rest as Restaurant
    participant API as FastAPI API
    participant PG as PostgreSQL 16
    participant W as Dispatch Worker
    participant RD as Redis 7

    Rest->>API: POST /api/orders/{id}/status (READY)
    API->>PG: Tx: set READY + insert dispatch_outbox (published=false)
    API-->>Rest: 200 OK (no inline dispatch)
    API--)RD: Best-effort Pub/Sub order.updated (post-commit)

    W->>PG: SELECT ... FROM dispatch_outbox WHERE published=false FOR UPDATE SKIP LOCKED
    W->>RD: LPUSH tomato:dispatch:queue {"order_id": "..."}
    W->>PG: Mark published=true, published_at=now, COMMIT

    W->>PG: expire_overdue_offers (locks orders -> dispatch_offers)
    W->>RD: promote_due_retries (atomic Lua ZSET -> LIST)
    W->>PG: reconcile_ready_orders (periodic, ZADD ... NX preserves backoff)
    W->>RD: BRPOP tomato:dispatch:queue (bounded timeout)
    W->>PG: dispatch_order (locks orders -> riders -> dispatch_offers)
    W->>PG: Insert DispatchOffer (PENDING, expires_at = now + 30s)
```

### Redis Keys (`app/redis_client/geo.py`, `queue.py`, `orders/tracking.py`)

| Key | Data Structure | Usage |
|---|---|---|
| `tomato:riders:locations` | `GEO` (`ZSET`) | Rider positions in `(lng, lat)` order. No per-rider TTL on the shared key. |
| `tomato:riders:last_seen` | `HASH` | `rider_id -> unix_seconds` heartbeat map updated atomically with `GEOADD`. |
| `tomato:dispatch:queue` | `LIST` | FIFO ready queue (`LPUSH` / `BRPOP`) carrying only `{"order_id": "..."}`. |
| `tomato:dispatch:retry` | `ZSET` | Delayed retries scored by Unix due time; `ZADD ... NX` preserves backoff (`5s -> 10s -> 15s` cap); promoted atomically via Lua. |
| `tomato:orders:{order_id}:tracking` | `Pub/Sub` | Ephemeral SSE wake-up notifications (`order.updated`, `rider.location`). |

### Delivery Semantics & Failure Recovery
- **At-least-once publishing:** A crash after Redis `LPUSH` and before PostgreSQL commits `published = true` republishes the row on retry. Duplicate jobs are harmless no-ops because `dispatch_order()` locks the order row and PostgreSQL enforces `uq_offers_one_pending_per_order` and `uq_offers_one_accepted_per_order`.
- **Mid-batch Redis failure:** Rows already published in the batch are committed; the failing row and remaining rows stay unpublished for retry. Any commit failure rolls back unconditionally.
- **Queue loss recovery:** `reconcile_ready_orders()` scans PostgreSQL for unassigned `READY` orders lacking live `PENDING`/`ACCEPTED` offers and schedules retries using `ZADD ... NX` so active backoff deadlines are never flattened.
- **Graceful worker shutdown:** `app/worker_main.py` catches `SIGINT`/`SIGTERM`, finishes the current bounded poll, closes Redis, and always disposes the SQLAlchemy engine.

## 9. Dense-Cluster Rider Selection (M5)

Redis `GEOSEARCH` has no `OFFSET` parameter and cannot exhaustively paginate past dense clusters of offline/full/colocated riders. `app/modules/dispatch/service.py` solves this with a **hybrid Redis fast-path + PostgreSQL-authoritative** query:

1. Sweeps expanding radii **`3.0 -> 6.0 -> 10.0 -> 15.0 km`**.
2. **Redis fast path (`_probe_redis_fast_path`):** Queries `GEOSEARCH ... ASC COUNT 50` (with `0.5s` timeout). Validates hits against PostgreSQL and verifies coordinate agreement within `1e-4°` (~11 m, wraparound-aware). When matched, runs a narrowed PostgreSQL check (`distance <= hint_dist + 1e-9` km) to prove no closer or lower-UUID tied rider was missed.
3. **PostgreSQL authoritative fallback (`_find_nearest_eligible_in_pg`):** Runs on Redis error/timeout, coordinate disagreement, empty fast-path hit, or lock-race retry. Filters `is_online = true`, `last_seen_at >= now - threshold`, `active_order_count < capacity`, non-null coords, excluded IDs, safe bounding box (handles `±180°` antimeridian wrap, poles, and `1e-5°` padding), and clamped Haversine (`EARTH_RADIUS_KM = 6371.0088`). Ordered deterministically by `(distance_km ASC, id ASC) LIMIT 1`.
4. Locks the selected `riders` row (`FOR UPDATE`) and re-verifies eligibility and exact distance `<= radius_km`. On race loss, adds the rider to `race_excluded_ids` and retries **within the same radius**.
5. After `60s` cooldown (`DISPATCH_CYCLE_COOLDOWN_SECONDS`) with no fresh rider, permits re-offering previously tried riders (excluding any candidate that just failed lock re-verification).

> Measured on live PostgreSQL 16 with 3,551 riders (1,500 colocated ineligible + 2,000 spread ineligible + 51 eligible, 100 excluded): `0.185 ms` execution via `BitmapAnd(ix_riders_is_online, ix_riders_last_seen_at)` and `25 kB` top-N heapsort.

## 10. Atomic Offer Acceptance & Capacity Invariants (M6)

**Global lock order everywhere:** `orders` → `riders` → `dispatch_offers`.

In `accept_rider_offer()` (`app/modules/riders/service.py`):
1. Verifies role/ownership (`rider` matching `:rider_id` or `admin`), actor existence, rider existence, and unlocked `(order_id, rider_id)` ownership lookup on `dispatch_offers`.
2. Acquires locks strictly in order: `orders` → `riders` → `dispatch_offers`.
3. Checks **idempotent replay first** (`offer.status == ACCEPTED` and `order.rider_id == rider_id`): rolls back and returns `200` with `idempotent_replay: true` without incrementing `active_order_count`.
4. Checks `PENDING` status, `READY` order, `order.rider_id IS NULL`, `offer.expires_at > clock_timestamp()`, `rider.is_online`, `last_seen_at` freshness, and `active_order_count < capacity` (so `capacity = 2, active = 1` succeeds and `active = 2` fails).
5. Atomically sets `order.rider_id`, sets offer `ACCEPTED` + `responded_at`, increments `rider.active_order_count`, cancels competing `PENDING` offers (`ORDER BY id ASC FOR UPDATE`), inserts `OrderEvent("dispatch.offer_accepted")`, builds the response before `commit()`, and commits.
6. Narrowly maps `IntegrityError`:
   - `(23505, uq_offers_one_accepted_per_order)` → `409 ORDER_ALREADY_ASSIGNED`
   - `(23514, ck_riders_active_order_count_lte_capacity)` → `409 RIDER_CAPACITY_FULL`
   - All other `IntegrityError`s roll back and re-raise.
7. Publishes post-commit best-effort `"order.updated"` tracking notification (never fails committed assignment if Redis is down).

## 11. SSE Live Order Tracking Flow (M7)

Implemented in `app/modules/orders/tracking.py` (`GET /api/orders/{order_id}/track`):

```mermaid
sequenceDiagram
    autonumber
    participant Client as Authenticated Client
    participant API as FastAPI SSE Endpoint
    participant RD as Redis Pub/Sub
    participant PG as PostgreSQL 16

    Client->>API: GET /api/orders/{id}/track (Bearer JWT)
    API->>PG: Short-lived session: verify actor, order, M3 access
    API->>RD: SUBSCRIBE tomato:orders:{id}:tracking
    API->>PG: Short-lived session: build snapshot + max(order_events.id)
    API-->>Client: event: snapshot (data JSON)
    Note over API,Client: If DELIVERED or CANCELLED, close stream cleanly

    loop Until client disconnect or terminal status
        RD-->>API: Wake-up hint (order.updated / rider.location)
        API->>PG: Short-lived session: fetch authoritative snapshot
        Note over API: Suppress unchanged snapshots; ignore malformed hints
        API-->>Client: event: order.updated / rider.location / heartbeat
    end
    API->>RD: UNSUBSCRIBE + aclose() in finally
```

- Subscribes **before** fetching the initial snapshot so concurrent commits are never lost in the subscribe gap.
- Pub/Sub payloads are treated purely as wake-up hints; every business event comes from PostgreSQL.
- Short-lived sessions (`_short_lived_session()`) ensure zero database connections or row locks remain open across long-lived SSE streams.
- Recovers missed notifications via periodic PostgreSQL reconciliation (`TRACKING_RECONCILE_SECONDS`, default `5s`) and handles Redis outages with bounded exponential resubscribe backoff (`2s` → `30s` cap).
- All post-commit notification publishers catch `Exception` (re-raising `asyncio.CancelledError`), ensuring even cross-loop or Redis failures never turn committed mutations into HTTP `500`.

## 12. AI Support Architecture (M8)

Implemented in `app/modules/support/` (`POST /api/support/ask`, `GET /api/ops/delays`):

```mermaid
flowchart TD
    Req["POST /api/support/ask\n(Bearer JWT + order_id? + question)"] --> Auth["Authenticate actor & validate schema"]
    Auth --> HasID{"order_id provided?"}
    HasID -- "No" --> PromptID["Safe prompt asking for order_id\n(deterministic_fallback, no LLM call)"]
    HasID -- "Yes" --> Sel{"Provider configured?\n(Gemini / OpenAI)"}

    Sel -- "No" --> FB["Deterministic Fallback\n(executes same backend tools)"]
    Sel -- "Yes" --> Loop["LLM Tool Loop\n(max 4 rounds, 15s deadline)"]

    Loop --> ToolCheck{"Allowlisted tool &\npinned order_id?"}
    ToolCheck -- "No" --> Reject["Return safe error to model\n(no DB query executed)"]
    ToolCheck -- "Yes" --> AuthTool["Execute tool with independent\nM3 actor authorization"]
    AuthTool --> Loop

    Loop -- "Timeout / 429 / 5xx / malformed /\nungrounded / max rounds" --> FB
    Loop -- "Grounded final answer" --> Redact["Ensure base snapshot exists,\nredact secret patterns, return JSON"]
    FB --> Out["SupportAskResponse\n(grounded_facts + tools_called)"]
    Redact --> Out
```

- **Provider adapters (`providers.py`):** Isolated `GeminiSupportProvider` (`x-goog-api-key` header) and `OpenAISupportProvider` (`Authorization: Bearer`) over `httpx.AsyncClient` (`10s` timeout, max `1` retry on `429`/`5xx`/network timeout, `Retry-After` capped at `2s`). Consecutive Gemini `functionResponse` parts are merged into one `user` turn.
- **Tool semantics (`tools.py`):**
  - `get_order_snapshot`: reads authoritative order data (no customer PII).
  - `get_order_timeline`: reads chronological `order_events` and aggregate `dispatch_offers` counts.
  - `get_live_tracking`: reads authoritative M7 tracking snapshot (never invents ETA/coordinates).
  - `classify_delay_reason`: classifies delay from real DB state and **persists `orders.delay_reason`** without altering `status`, `payment_status`, or `rider_id`.
- **Authorization & anti-enumeration:** Every tool independently enforces M3 visibility rules and pins calls to `payload.order_id`. Missing and inaccessible orders produce identical non-disclosing responses (`status: null`, `grounded_facts: {"accessible": false}`).
- **Prompt-injection & secret protection:** System prompt treats user text as untrusted data and forbids claiming unperformed mutations. `redact_secrets()` masks `AIza...`, `sk-...`, `whsec_...`, JWTs, and `Bearer ...` strings before returning answers.

## 13. Design Trade-Offs & Known Limitations

- **PostgreSQL-synced heartbeats:** M4 writes rider coordinates to both PostgreSQL and Redis GEO. This enables the exact PostgreSQL dense-cluster fallback (`0.185 ms` at 3,551 riders) without extra infrastructure, at the cost of higher PostgreSQL write load at very large fleet scale (e.g., 5,000+ riders pinging every 5s). If pings are later decoupled from PostgreSQL, switch the fallback to Redis `GEOSEARCHSTORE ... STOREDIST` + `ZRANGE` (or PostGIS).
- **At-least-once outbox:** Avoids 2PC across PostgreSQL and Redis; duplicate queue deliveries are absorbed safely via row locks and partial unique indexes.
- **Header-only SSE auth:** Keeps JWTs out of URLs and access logs, but requires `fetch()` streaming instead of native browser `EventSource`.
- **Stateless AI support:** No conversation-history table exists; each call evaluates one question against live order state.
- **No load simulator / bonus features yet:** `scripts/` has only `.gitkeep`; rate limiting, 2-order route batching, and surge-aware assignment are not implemented.
- **Verification scope:** All automated tests run locally against Docker PostgreSQL 16 and Redis 7 with mocked LLM HTTP responses (`164` unit + `66` live integration tests passing at commit `8d9cc7f`). No live hosted deployment or paid LLM API call has been tested.
