# Tomato Live — Order Dispatch & Live Tracking Backend

Backend service for **Tomato Live**, a hyperlocal food-delivery order dispatch, live tracking, payment webhook, and grounded AI support backend built for the **AccioJob India AI Open — Round 2** challenge.

## Project Status

All mandatory backend milestones (**M1–M8**) are implemented and verified locally against PostgreSQL 16 and Redis 7 (commit `8d9cc7f` on `main`):

| Milestone | Scope | Status |
|---|---|---|
| **M1** | Order creation (`POST /api/orders`), exact `Decimal` / `NUMERIC(10,2)` totals, scoped `Idempotency-Key` | Complete |
| **M2** | Raw-body HMAC-SHA256 payment webhook (`POST /api/payments/webhook`), replay window, event `id` idempotency, monotonic payment state | Complete |
| **M3** | Order retrieval (`GET /api/orders/{order_id}`), state machine & cancellation (`POST /api/orders/{order_id}/status`), atomic `dispatch_outbox` insert on `READY` | Complete |
| **M4** | Rider location heartbeat (`POST /api/riders/{rider_id}/location`), Redis GEO + last-seen tracking, atomic Lua compare-and-restore guard | Complete |
| **M5** | Transactional outbox publisher (`FOR UPDATE SKIP LOCKED`), Redis dispatch queue + delayed retry ZSET, hybrid Redis fast-path + PostgreSQL-authoritative dense-cluster dispatch worker, 30s offer expiry | Complete |
| **M6** | Rider offer listing (`GET /api/riders/{rider_id}/offers`) and atomic acceptance (`POST /api/riders/{rider_id}/offers/{offer_id}/accept`) under strict `orders -> riders -> dispatch_offers` locking | Complete |
| **M7** | Authenticated SSE live order tracking (`GET /api/orders/{order_id}/track`), post-commit Redis Pub/Sub wake-up notifications, periodic PostgreSQL reconciliation, heartbeats | Complete |
| **M8** | Grounded AI support (`POST /api/support/ask`), Gemini/OpenAI adapters, authorized backend tools, deterministic fallback, admin delay overview (`GET /api/ops/delays`) | Complete |

### Not Implemented
- **No `/api/auth/login` or `/api/auth/register` endpoints** exist in this repository. Actors and JWT access tokens are created via the flag-gated `POST /api/eval/actors` endpoint when `ENABLE_EVAL_HOOKS=true`.
- **No load simulator script** exists yet (`scripts/` contains only `.gitkeep`).
- **No optional bonus features** are implemented (Redis rate limiting, two-order route batching, and surge-aware assignment are not implemented).
- **No live deployment verification** has been performed; all test counts below were run locally against Docker PostgreSQL 16 and Redis 7.

## Technology Stack

- **Runtime:** Python 3.12 (`pyproject.toml` requires `>=3.11`; `Dockerfile` uses `python:3.12-slim`)
- **API & Validation:** FastAPI, Uvicorn, Pydantic v2, `pydantic-settings`
- **Database:** PostgreSQL 16, SQLAlchemy 2.x async (`asyncpg`), Alembic
- **Cache / GEO / Queue / Pub/Sub:** Redis 7 (`redis[hiredis]`)
- **Security:** PyJWT (`HS256` default), `pwdlib[argon2]`, Python stdlib `hmac` (`compare_digest`)
- **LLM HTTP Client:** `httpx`
- **Testing & Lint:** `unittest` (`pytest` / `pytest-asyncio` also installed in dev extras), Ruff

## Repository Structure

```text
tomato-live/
├── alembic/
│   └── versions/
│       └── ee6f70fa93ec_initial_schema.py
├── alembic.ini
├── app/
│   ├── main.py                  # FastAPI app factory, lifespan cleanup, outer RequestIDMiddleware
│   ├── worker_main.py           # Standalone dispatch worker entrypoint
│   ├── config.py                # Pydantic Settings loaded from environment / .env
│   ├── core/                    # dependencies, error_handlers, exceptions, logging, security
│   ├── db/                      # base (naming convention), models (9 ORM tables), session
│   ├── redis_client/            # lazy client, GEO + Lua restore, dispatch queue + Lua promoter
│   └── modules/
│       ├── eval/                # POST /api/eval/actors (flag-gated)
│       ├── health/              # GET /health/live, GET /health/ready
│       ├── orders/              # order creation, state machine, SSE tracking & publisher
│       ├── payments/            # HMAC-signed payment webhook
│       ├── riders/              # location heartbeat, offer listing, atomic acceptance
│       ├── dispatch/            # outbox publisher, PG-authoritative dispatch service, worker
│       └── support/             # AI support endpoint, delay classifier, tools, providers, ops delays
├── scripts/                     # placeholder (.gitkeep only)
├── tests/
│   ├── unit/                    # isolated unit tests
│   └── integration/             # live PostgreSQL 16 + Redis 7 integration tests
├── Dockerfile
├── docker-compose.yml
├── pyproject.toml
└── .env.example
```

## Prerequisites

- Python 3.12 (Conda recommended on macOS to match the `python:3.12-slim` Docker image)
- Docker & Docker Compose v2
- Free ports `8000` (API), `5432` (PostgreSQL), and `6379` (Redis)

## Local Setup (Host Python + Docker Backing Services)

1. **Create environment and install dependencies:**
   ```bash
   conda create -n tomato-live python=3.12 -y
   conda activate tomato-live
   pip install -e ".[dev]"
   ```

2. **Create `.env` from the template:**
   ```bash
   cp .env.example .env
   ```

3. **Start PostgreSQL 16 and Redis 7:**
   ```bash
   docker compose up -d postgres redis
   ```

4. **Run database migrations:**
   ```bash
   alembic upgrade head
   ```

5. **Start the API server (terminal 1):**
   ```bash
   uvicorn app.main:app --host 0.0.0.0 --port 8000
   ```

6. **Start the dispatch worker (terminal 2):**
   ```bash
   python -m app.worker_main
   ```

7. **Open interactive API documentation:**
   - Swagger UI: `http://localhost:8000/docs`
   - ReDoc: `http://localhost:8000/redoc`

> **Port 5432 note:** If a local PostgreSQL service is already listening on `127.0.0.1:5432`, set `POSTGRES_PORT=5433` when starting Docker Compose and point `DATABASE_URL` / `TEST_DATABASE_URL` to port `5433` so host commands reach the Docker database instead of the local instance.

## Full Docker Compose Setup

`docker-compose.yml` builds one Docker image from `Dockerfile` and runs four services: `postgres` (PostgreSQL 16), `redis` (Redis 7 with `--appendonly yes`), `api` (`uvicorn app.main:app --host 0.0.0.0 --port 8000`), and `worker` (`python -m app.worker_main`).

```bash
# Validate Compose config
docker compose config -q

# Build and start all four services
docker compose up -d --build

# Check health and status
docker compose ps

# Stop services without deleting persistent volumes
docker compose down

# Stop services and delete persistent volumes (destructive local reset)
docker compose down -v
```

Inside Docker Compose, `api` and `worker` override `DATABASE_URL` and `REDIS_URL` to use the internal service DNS names `postgres` and `redis`.

## Environment Configuration

All variables below are verified against `.env.example` and `app/config.py`:

| Variable | `.env.example` Value | `app/config.py` Default | Notes |
|---|---|---|---|
| `APP_ENV` | `development` | `development` | `development`, `staging`, `production`, or `test`. In `production`, empty/whitespace/default `JWT_SECRET` and `PAYMENT_WEBHOOK_SECRET` are rejected at startup. |
| `LOG_LEVEL` | `INFO` | `INFO` | `DEBUG`, `INFO`, `WARNING`, `ERROR`, or `CRITICAL` (structured JSON logs). |
| `DATABASE_URL` | `postgresql+asyncpg://postgres:postgres@localhost:5432/tomato_live` | same | Async SQLAlchemy PostgreSQL DSN. |
| `REDIS_URL` | `redis://localhost:6379/0` | same | Redis connection URL. |
| `JWT_SECRET` | `replace-with-a-long-random-secret` | `dev-only-insecure-jwt-secret-change-me` | HS256 signing secret. Set a strong random secret in real deployments. |
| `JWT_ALGORITHM` | `HS256` | `HS256` | JWT signing algorithm. |
| `JWT_ACCESS_TOKEN_EXPIRE_MINUTES` | `1440` | `1440` | Access token expiry in minutes (`> 0`). |
| `PAYMENT_WEBHOOK_SECRET` | `replace-with-payment-webhook-secret` | `dev-only-insecure-webhook-secret-change-me` | HMAC-SHA256 secret used by `POST /api/payments/webhook`. Set to the secret required by the challenge brief on evaluation deployments. |
| `WEBHOOK_TOLERANCE_SECONDS` | `300` | `300` | Replay protection window (seconds, `> 0`) for webhook `t=` timestamps. |
| `ENABLE_EVAL_HOOKS` | `false` | `false` | Enables `POST /api/eval/actors` when `true`; returns `404` when `false`. |
| `DISPATCH_OFFER_TIMEOUT_SECONDS` | `30` | `30` | Dispatch offer validity window (seconds, `> 0`). |
| `RIDER_OFFLINE_THRESHOLD_SECONDS` | `60` | `60` | Rider heartbeat silence threshold (seconds, `> 0`). |
| `RUN_EMBEDDED_WORKER` | `false` | `false` | Present in config and `.env.example`, but **not used** by `app/main.py` — the API never spawns a background worker. Run `python -m app.worker_main` as a separate process. |
| `TRACKING_HEARTBEAT_SECONDS` | *(not listed)* | `15.0` | SSE `heartbeat` event interval (seconds, `> 0`). |
| `TRACKING_RECONCILE_SECONDS` | *(not listed)* | `5.0` | SSE PostgreSQL reconciliation interval (seconds, `> 0`). |
| `SUPPORT_LLM_PROVIDER` | *(empty)* | `None` | Optional override: `gemini` or `openai`. Empty strings normalize to `None`. |
| `GEMINI_API_KEY` | *(empty)* | `None` | Optional Gemini API key (`gemini-2.5-flash`). Sent via `x-goog-api-key` header. |
| `OPENAI_API_KEY` | *(empty)* | `None` | Optional OpenAI API key (`gpt-4o-mini`). Sent via `Authorization: Bearer`. |

> Do not commit `.env` or real secrets.

## Database Migrations

`alembic.ini` loads `sqlalchemy.url` dynamically from `app.config.get_settings().database_url`. The current single migration revision is `ee6f70fa93ec` (`alembic/versions/ee6f70fa93ec_initial_schema.py`).

```bash
# Apply migrations to head
alembic upgrade head

# Show current revision
alembic current

# Roll back one revision
alembic downgrade -1
```

## API Endpoint Reference

All error responses share one unified JSON envelope:

```json
{
  "error": {
    "code": "ERROR_CODE",
    "message": "Human-readable description",
    "details": null,
    "request_id": "..."
  }
}
```

Verified registered OpenAPI paths (**13 total**):

| Method | Path | Auth / Role | Purpose |
|---|---|---|---|
| `GET` | `/health/live` | Public | Lightweight process liveness probe (`{"status": "alive"}`). |
| `GET` | `/health/ready` | Public | Readiness probe checking PostgreSQL (`SELECT 1`) and Redis (`PING`); returns `200` or `503`. |
| `POST` | `/api/eval/actors` | Public (requires `ENABLE_EVAL_HOOKS=true`) | Seeds riders, restaurants, and customers; returns IDs and JWT tokens. Returns `404` when disabled. |
| `POST` | `/api/orders` | `customer` (`Idempotency-Key` header required) | Creates a `PLACED` / `PENDING` order idempotently with exact `Decimal` math (`items` and/or `total`). |
| `GET` | `/api/orders/{order_id}` | Owner `customer` / `restaurant` / assigned `rider` / `admin` | Retrieves full order details (items, locations, statuses, timestamps, ETA, delay/cancel reasons). |
| `POST` | `/api/orders/{order_id}/status` | Role-gated per edge | Enforces state machine & cancellation rules. Requires `payment_status == SUCCEEDED` for `ACCEPTED`; atomically writes `dispatch_outbox` on `READY`. |
| `GET` | `/api/orders/{order_id}/track` | Owner `customer` / `restaurant` / assigned `rider` / `admin` | SSE stream (`text/event-stream`) emitting `snapshot`, `order.updated`, `rider.location`, and `heartbeat` events. |
| `POST` | `/api/payments/webhook` | Public (HMAC-SHA256 `X-Signature`) | Verifies raw-body signature + timestamp replay window, validates exact `Decimal` amount, deduplicates by event `id`, applies monotonic payment state. |
| `POST` | `/api/riders/{rider_id}/location` | Matching `rider` / `admin` | Updates rider coordinates and `last_seen_at` in PostgreSQL and Redis GEO (with atomic Lua rollback guard) and notifies active order tracking channels. |
| `GET` | `/api/riders/{rider_id}/offers` | Matching `rider` / `admin` | Lists active, unexpired `PENDING` offers for unassigned `READY` orders (earliest-expiring first, no customer PII). |
| `POST` | `/api/riders/{rider_id}/offers/{offer_id}/accept` | Matching `rider` / `admin` | Atomically assigns the order, sets offer `ACCEPTED`, cancels competing pending offers, and increments `active_order_count` under `orders -> riders -> dispatch_offers` locking. |
| `POST` | `/api/support/ask` | Any authenticated actor | Answers order questions using allowlisted backend tools (Gemini/OpenAI or deterministic fallback) and never invents status/ETA. |
| `GET` | `/api/ops/delays` | `admin` | Returns aggregated `orders.delay_reason` counts and up to 100 recent delayed order summaries (no customer PII). |

## Evaluation Actor Creation & Authentication

No static test credentials are bundled in the repository, and no `/api/auth/login` or `/api/auth/register` routes exist. Set `ENABLE_EVAL_HOOKS=true` and call `POST /api/eval/actors` to create test actors and mint valid JWT access tokens:

```bash
curl -s -X POST http://localhost:8000/api/eval/actors \
  -H "Content-Type: application/json" \
  -d '{
    "riders": 2,
    "restaurants": 1,
    "customers": 1,
    "near": {"lat": 12.9716, "lng": 77.5946},
    "rider_capacity": 2
  }'
```

Response (`200 OK`):

```json
{
  "riders": [{"id": "<uuid>", "token": "<jwt>", "capacity": 2}],
  "restaurants": [{"id": "<uuid>", "token": "<jwt>"}],
  "customers": [{"id": "<uuid>", "token": "<jwt>"}]
}
```

Pass the returned JWT on protected routes using `Authorization: Bearer <jwt>`. Restaurants receive small deterministic coordinate offsets around `near`; riders are pre-seeded in both PostgreSQL and Redis GEO with `last_seen` initialized at creation (the 60-second silent offline threshold applies immediately from that timestamp).

## Payment Webhook Signing

`POST /api/payments/webhook` expects:

```text
X-Signature: t=<unix_seconds>,v1=<hex HMAC-SHA256(PAYMENT_WEBHOOK_SECRET, "<t>.<raw_body>")>
```

Example payload:

```json
{
  "id": "evt_001",
  "type": "payment.succeeded",
  "data": {
    "order_id": "<order-uuid>",
    "amount": "199.90"
  }
}
```

Signature verification runs against the **exact raw request bytes** before JSON parsing or database access, checks `|now - t| <= WEBHOOK_TOLERANCE_SECONDS`, and compares digests with `hmac.compare_digest()`. Supported event types are `payment.succeeded` and `payment.failed` (a late `payment.failed` never downgrades `SUCCEEDED`).

## SSE Tracking Client Authentication

`GET /api/orders/{order_id}/track` accepts JWTs exclusively via the `Authorization: Bearer <jwt>` header (no `?token=` query-string fallback, to prevent tokens leaking into URLs, browser history, or access logs).

```bash
curl -N \
  -H "Authorization: Bearer <customer-or-allowed-jwt>" \
  http://localhost:8000/api/orders/<order-uuid>/track
```

Because native browser `EventSource` cannot send custom `Authorization` headers, browser clients should consume the stream with `fetch()` + `ReadableStream`.

## AI Support Configuration & Fallback Behavior

`POST /api/support/ask` uses a provider-independent interface (`SupportLLMProvider`) with four allowlisted backend tools:

| Tool | Behavior |
|---|---|
| `get_order_snapshot` | Reads authoritative order status, payment status, timestamps, and assigned rider summary (no customer PII). |
| `get_order_timeline` | Reads chronological `order_events` and aggregate `dispatch_offers` status counts. |
| `get_live_tracking` | Reads authoritative M7 tracking snapshot (coordinates and stored `eta_seconds` only when present). |
| `classify_delay_reason` | Computes the delay classification from real DB timestamps, offer counts, and rider presence, and **persists `orders.delay_reason`**. It never modifies `status`, `payment_status`, or `rider_id`. |

Provider selection (`app/modules/support/providers.py`):
- If `SUPPORT_LLM_PROVIDER=gemini`, uses `GEMINI_API_KEY` (or falls back deterministically if unset).
- If `SUPPORT_LLM_PROVIDER=openai`, uses `OPENAI_API_KEY` (or falls back deterministically if unset).
- If `SUPPORT_LLM_PROVIDER` is unset, prefers Gemini if `GEMINI_API_KEY` is configured, else OpenAI if `OPENAI_API_KEY` is configured.
- On missing key, timeout (`10s`), rate limit (`429`), provider `5xx`, network error, malformed/ungrounded response, or exceeding `MAX_TOOL_ROUNDS = 4`, the service transparently runs a **deterministic tool-grounded fallback** (`provider_used: "deterministic_fallback"`) executing the same backend tools.

## Testing & Verification

### Commands

```bash
# Unit test suite (no external DB/Redis required)
python -m unittest discover -s tests/unit -v

# Live integration suite (requires migrated PostgreSQL 16 and Redis 7)
TEST_DATABASE_URL=postgresql+asyncpg://postgres:postgres@localhost:5432/tomato_live \
TEST_REDIS_URL=redis://localhost:6379/0 \
python -m unittest discover -s tests/integration -v

# Lint, compile, and Compose checks
ruff check app tests
python -m compileall -q app tests
docker compose config -q
```

### Verified Results (M8 Working Tree at Commit `8d9cc7f`)

- **Unit tests:** `164 passed, 0 failed, 0 errors, 0 skipped`
- **Live PostgreSQL 16 + Redis 7 integration tests:** `66 passed, 0 failed, 0 errors, 0 skipped`
- **Ruff (`ruff check app tests`):** `All checks passed!`
- **Compile (`python -m compileall -q app tests`):** passed (exit `0`)
- **Docker Compose (`docker compose config -q`):** passed (exit `0`)
- **OpenAPI route check:** `13` paths registered
- **LLM provider tests:** Gemini and OpenAI HTTP interactions were mocked in automated tests; **no live paid provider API call was executed**.
- **Harmless known warning:** PyJWT `InsecureKeyLengthWarning` in `tests/unit/test_security.py` (`test_unsupported_algorithm_rejected`, 36-byte HS512 test fixture key).
- **Deployment status:** No live hosted deployment has been tested.

## AI Usage Log

This repository was developed with AI tool assistance under human review and verification:
- **Antigravity:** Assisted directly in the workspace with repository inspection, implementation of M1–M8 modules, unit and live PostgreSQL/Redis integration tests, independent code/security audits, defect fixes, test/lint/smoke verification, and documentation drafting.
- **ChatGPT:** Assisted with architecture design discussions, milestone prompt drafting, and reviewing implementation plans and verification reports before approval and commits.

All endpoints, schemas, configuration keys, constraints, and test counts in this documentation were verified directly against repository source code and executed local checks.

## Security Notes & Production Deployment Considerations

- Set `APP_ENV=production` and provide strong, unique `JWT_SECRET` and `PAYMENT_WEBHOOK_SECRET` values (startup rejects empty or development default secrets in production).
- Keep `ENABLE_EVAL_HOOKS=false` in production; enable `true` only on dedicated evaluation deployments.
- Run both `api` and `worker` processes (remember `RUN_EMBEDDED_WORKER` is not wired into `app/main.py`).
- Terminate TLS in front of the API, disable proxy buffering on `GET /api/orders/{order_id}/track`, and keep Redis/PostgreSQL off the public internet.
- Never commit `.env`, API keys, JWTs, or database credentials.
