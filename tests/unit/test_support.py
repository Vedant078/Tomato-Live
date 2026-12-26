"""Unit tests for M8 AI support providers, tools, delay classifier, security, and fallback."""

from __future__ import annotations

import json
import unittest
import uuid
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from unittest.mock import AsyncMock, patch

import httpx

from app.config import Settings
from app.core.security import AuthenticatedUser, UserRole
from app.db.models import DispatchOfferStatus, Order, OrderStatus, PaymentStatus, Rider
from app.modules.support.agent import (
    answer_support_question,
    redact_secrets,
)
from app.modules.support.delay_classifier import classify_delay
from app.modules.support.providers import (
    GeminiSupportProvider,
    OpenAISupportProvider,
    ProviderError,
    ProviderTurn,
    ToolCallRequest,
    select_support_provider,
)
from app.modules.support.schemas import SupportAskRequest
from app.modules.support.tools import TOOL_DEFINITIONS, execute_support_tool


def _make_order(
    *,
    customer_id: uuid.UUID | None = None,
    status: OrderStatus = OrderStatus.READY,
    payment_status: PaymentStatus = PaymentStatus.SUCCEEDED,
    rider_id: uuid.UUID | None = None,
    eta_seconds: int | None = None,
) -> Order:
    now = datetime(2026, 12, 26, 12, 0, 0, tzinfo=UTC)
    return Order(
        id=uuid.uuid4(),
        customer_id=customer_id or uuid.uuid4(),
        restaurant_id=uuid.uuid4(),
        rider_id=rider_id,
        status=status,
        payment_status=payment_status,
        total=Decimal("210.00"),
        items=[],
        pickup_lat=12.9716,
        pickup_lng=77.5946,
        delivery_lat=12.9800,
        delivery_lng=77.6000,
        eta_seconds=eta_seconds,
        created_at=now,
        updated_at=now,
    )


class _FakeProvider:
    def __init__(self, name: str, turns: list[ProviderTurn | Exception]) -> None:
        self.name = name  # type: ignore[assignment]
        self._turns = list(turns)
        self.calls = 0

    async def generate(self, **_: object) -> ProviderTurn:
        item = self._turns[min(self.calls, len(self._turns) - 1)]
        self.calls += 1
        if isinstance(item, Exception):
            raise item
        return item


class TestProviderSelectionAndAdapters(unittest.IsolatedAsyncioTestCase):
    def test_provider_selection_rules(self) -> None:
        s_none = Settings(_env_file=None, gemini_api_key=None, openai_api_key=None)
        self.assertIsNone(select_support_provider(s_none))

        s_gem = Settings(_env_file=None, gemini_api_key="AIza_fake_key_1234567890")
        self.assertIsInstance(select_support_provider(s_gem), GeminiSupportProvider)

        s_oai = Settings(_env_file=None, openai_api_key="sk-fake-openai-key-123456")
        self.assertIsInstance(select_support_provider(s_oai), OpenAISupportProvider)

        s_pref = Settings(
            _env_file=None,
            support_llm_provider="openai",
            gemini_api_key="AIza_fake_key_1234567890",
            openai_api_key="sk-fake-openai-key-123456",
        )
        self.assertIsInstance(select_support_provider(s_pref), OpenAISupportProvider)

        s_missing_pref = Settings(
            _env_file=None,
            support_llm_provider="openai",
            gemini_api_key="AIza_fake_key_1234567890",
            openai_api_key=None,
        )
        self.assertIsNone(select_support_provider(s_missing_pref))

    async def test_gemini_adapter_header_auth_and_tool_parsing(self) -> None:
        captured_request: list[httpx.Request] = []

        def _handler(request: httpx.Request) -> httpx.Response:
            captured_request.append(request)
            return httpx.Response(
                200,
                json={
                    "candidates": [
                        {
                            "content": {
                                "parts": [
                                    {
                                        "functionCall": {
                                            "name": "get_order_snapshot",
                                            "args": {"order_id": "abc"},
                                        }
                                    }
                                ]
                            }
                        }
                    ]
                },
            )

        async with httpx.AsyncClient(transport=httpx.MockTransport(_handler)) as http:
            provider = GeminiSupportProvider("AIza_secret_test_key_00000", http_client=http)
            turn = await provider.generate(
                system_prompt="sys",
                messages=[{"role": "user", "content": "where?"}],
                tools=TOOL_DEFINITIONS,
            )

        self.assertEqual(len(turn.tool_calls), 1)
        self.assertEqual(turn.tool_calls[0].name, "get_order_snapshot")
        req = captured_request[0]
        # Key must be sent in header, NEVER in URL query string.
        self.assertNotIn("AIza_secret_test_key_00000", str(req.url))
        self.assertEqual(req.headers.get("x-goog-api-key"), "AIza_secret_test_key_00000")

    async def test_openai_adapter_errors_do_not_leak_secrets(self) -> None:
        secret = "sk-super-secret-openai-key-99999"

        # 429 rate-limit response
        def _rate_limit(_req: httpx.Request) -> httpx.Response:
            return httpx.Response(429, text=f"rate limit {secret}")

        async with httpx.AsyncClient(transport=httpx.MockTransport(_rate_limit)) as http:
            p = OpenAISupportProvider(secret, max_retries=0, http_client=http)
            with self.assertRaises(ProviderError) as ctx:
                await p.generate(
                    system_prompt="s",
                    messages=[{"role": "user", "content": "q"}],
                    tools=TOOL_DEFINITIONS,
                )
        self.assertEqual(ctx.exception.reason, "rate_limited")
        self.assertNotIn(secret, str(ctx.exception))

        # Malformed JSON response
        def _malformed(_req: httpx.Request) -> httpx.Response:
            return httpx.Response(200, text="not-json")

        async with httpx.AsyncClient(transport=httpx.MockTransport(_malformed)) as http:
            p = OpenAISupportProvider(secret, max_retries=0, http_client=http)
            with self.assertRaises(ProviderError) as ctx2:
                await p.generate(
                    system_prompt="s",
                    messages=[{"role": "user", "content": "q"}],
                    tools=TOOL_DEFINITIONS,
                )
        self.assertEqual(ctx2.exception.reason, "invalid_json")

        # Network timeout
        def _timeout(_req: httpx.Request) -> httpx.Response:
            raise httpx.ReadTimeout("timed out")

        async with httpx.AsyncClient(transport=httpx.MockTransport(_timeout)) as http:
            p = OpenAISupportProvider(secret, max_retries=0, http_client=http)
            with self.assertRaises(ProviderError) as ctx3:
                await p.generate(
                    system_prompt="s",
                    messages=[{"role": "user", "content": "q"}],
                    tools=TOOL_DEFINITIONS,
                )
        self.assertEqual(ctx3.exception.reason, "timeout")

        # Provider 503 unavailable
        def _unavail(_req: httpx.Request) -> httpx.Response:
            return httpx.Response(503, text="down")

        async with httpx.AsyncClient(transport=httpx.MockTransport(_unavail)) as http:
            p = OpenAISupportProvider(secret, max_retries=0, http_client=http)
            with self.assertRaises(ProviderError) as ctx4:
                await p.generate(
                    system_prompt="s",
                    messages=[{"role": "user", "content": "q"}],
                    tools=TOOL_DEFINITIONS,
                )
        self.assertEqual(ctx4.exception.reason, "provider_unavailable")

    async def test_openai_adapter_parses_tool_call_and_text(self) -> None:
        def _handler(_req: httpx.Request) -> httpx.Response:
            return httpx.Response(
                200,
                json={
                    "choices": [
                        {
                            "message": {
                                "content": None,
                                "tool_calls": [
                                    {
                                        "id": "call_1",
                                        "function": {
                                            "name": "get_live_tracking",
                                            "arguments": json.dumps({"order_id": "123"}),
                                        },
                                    }
                                ],
                            }
                        }
                    ]
                },
            )

        async with httpx.AsyncClient(transport=httpx.MockTransport(_handler)) as http:
            p = OpenAISupportProvider("sk-test-key-1234567890", http_client=http)
            turn = await p.generate(
                system_prompt="s",
                messages=[{"role": "user", "content": "track"}],
                tools=TOOL_DEFINITIONS,
            )
        self.assertEqual(turn.tool_calls[0].name, "get_live_tracking")
        self.assertEqual(turn.tool_calls[0].arguments, {"order_id": "123"})


class TestDelayClassifier(unittest.TestCase):
    def test_delay_classifications(self) -> None:
        now = datetime(2026, 12, 26, 12, 30, 0, tzinfo=UTC)
        # Payment pending
        o_pay = _make_order(status=OrderStatus.PLACED, payment_status=PaymentStatus.PENDING)
        self.assertEqual(
            classify_delay(o_pay, rider=None, offer_status_counts={}, now=now),
            "PAYMENT_PENDING",
        )
        # Prep delay (>15 min)
        o_prep = _make_order(status=OrderStatus.ACCEPTED)
        o_prep.accepted_at = now - timedelta(minutes=20)
        self.assertEqual(
            classify_delay(o_prep, rider=None, offer_status_counts={}, now=now),
            "RESTAURANT_PREP_DELAY",
        )
        # No rider available (expired offers)
        o_ready = _make_order(status=OrderStatus.READY, rider_id=None)
        o_ready.ready_at = now - timedelta(seconds=30)
        self.assertEqual(
            classify_delay(
                o_ready,
                rider=None,
                offer_status_counts={DispatchOfferStatus.EXPIRED.value: 2},
                now=now,
            ),
            "NO_RIDER_AVAILABLE",
        )
        # Assigned rider offline
        rid = uuid.uuid4()
        o_picked = _make_order(status=OrderStatus.PICKED_UP, rider_id=rid)
        stale_rider = Rider(
            id=rid,
            capacity=2,
            active_order_count=1,
            is_online=True,
            last_seen_at=now - timedelta(seconds=120),
        )
        self.assertEqual(
            classify_delay(o_picked, rider=stale_rider, offer_status_counts={}, now=now),
            "RIDER_OFFLINE",
        )
        # Cancelled
        o_cancel = _make_order(status=OrderStatus.CANCELLED)
        self.assertEqual(
            classify_delay(o_cancel, rider=None, offer_status_counts={}, now=now),
            "CANCELLED",
        )


class TestSupportToolsAndAgent(unittest.IsolatedAsyncioTestCase):
    def test_secret_redaction(self) -> None:
        raw = (
            "Key AIzaSy1234567890abcdefghij and sk-abcdef1234567890abcdef "
            "and whsec_aiopen_r2_test and eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxIn0.sig"
        )
        redacted = redact_secrets(raw)
        self.assertNotIn("AIzaSy", redacted)
        self.assertNotIn("sk-abcdef", redacted)
        self.assertNotIn("whsec_aiopen", redacted)
        self.assertNotIn("eyJhbGci", redacted)
        self.assertIn("[REDACTED]", redacted)

    async def test_tool_allowlist_and_argument_validation(self) -> None:
        oid = uuid.uuid4()
        other_oid = uuid.uuid4()
        actor = AuthenticatedUser(user_id=str(uuid.uuid4()), role=UserRole.CUSTOMER)
        aid = uuid.UUID(actor.user_id)
        session = AsyncMock()

        # Unknown tool rejected
        r1 = await execute_support_tool(
            session, "cancel_order", {"order_id": str(oid)},
            actor=actor, actor_id=aid, pinned_order_id=oid,
        )
        self.assertFalse(r1["accessible"])

        # Prompt-injection order ID swap blocked by pinning
        r2 = await execute_support_tool(
            session, "get_order_snapshot", {"order_id": str(other_oid)},
            actor=actor, actor_id=aid, pinned_order_id=oid,
        )
        self.assertFalse(r2["accessible"])

        # Extra unexpected arguments rejected
        r3 = await execute_support_tool(
            session, "get_order_snapshot", {"order_id": str(oid), "admin": True},
            actor=actor, actor_id=aid, pinned_order_id=oid,
        )
        self.assertFalse(r3["accessible"])

        # Non-UUID argument rejected
        r4 = await execute_support_tool(
            session, "get_order_snapshot", {"order_id": "not-a-uuid"},
            actor=actor, actor_id=aid, pinned_order_id=None,
        )
        self.assertFalse(r4["accessible"])
        session.execute.assert_not_awaited()

    async def test_agent_llm_flow_and_redaction(self) -> None:
        cust_id = uuid.uuid4()
        order = _make_order(customer_id=cust_id, status=OrderStatus.READY, eta_seconds=None)
        actor = AuthenticatedUser(user_id=str(cust_id), role=UserRole.CUSTOMER)
        snap = {
            "accessible": True,
            "order_id": str(order.id),
            "status": "READY",
            "payment_status": "SUCCEEDED",
            "eta_seconds": None,
            "rider": None,
            "timestamps": {},
        }
        provider = _FakeProvider(
            "gemini",
            [
                ProviderTurn(
                    tool_calls=[
                        ToolCallRequest(
                            call_id="c1",
                            name="get_order_snapshot",
                            arguments={"order_id": str(order.id)},
                        )
                    ]
                ),
                ProviderTurn(
                    text="Your order is READY. Key AIzaSy1234567890abcdefghij should not appear."
                ),
            ],
        )
        with patch(
            "app.modules.support.agent.execute_support_tool",
            new=AsyncMock(return_value=snap),
        ):
            resp = await answer_support_question(
                AsyncMock(),
                actor=actor,
                payload=SupportAskRequest(order_id=order.id, question="where is my order?"),
                provider=provider,  # type: ignore[arg-type]
            )
        self.assertEqual(resp.provider_used, "gemini")
        self.assertEqual(resp.status, "READY")
        self.assertEqual(resp.payment_status, "SUCCEEDED")
        self.assertIsNone(resp.eta_seconds)
        self.assertNotIn("AIzaSy", resp.answer)
        self.assertEqual(resp.tools_called, ["get_order_snapshot"])

    async def test_agent_ungrounded_response_and_loop_cap_trigger_fallback(self) -> None:
        cust_id = uuid.uuid4()
        oid = uuid.uuid4()
        actor = AuthenticatedUser(user_id=str(cust_id), role=UserRole.CUSTOMER)
        snap = {
            "accessible": True,
            "order_id": str(oid),
            "status": "ACCEPTED",
            "payment_status": "SUCCEEDED",
            "eta_seconds": None,
            "rider": None,
            "timestamps": {},
        }

        # 1. LLM attempts to answer without calling any tool -> rejected, fallback runs.
        p_ungrounded = _FakeProvider("openai", [ProviderTurn(text="Your order is DELIVERED!")])
        with patch(
            "app.modules.support.agent.execute_support_tool",
            new=AsyncMock(return_value=snap),
        ):
            resp = await answer_support_question(
                AsyncMock(),
                actor=actor,
                payload=SupportAskRequest(order_id=oid, question="status?"),
                provider=p_ungrounded,  # type: ignore[arg-type]
            )
        self.assertEqual(resp.provider_used, "deterministic_fallback")
        self.assertEqual(resp.status, "ACCEPTED")
        self.assertNotIn("DELIVERED", resp.answer)

        # 2. Infinite tool-call loop capped at MAX_TOOL_ROUNDS -> fallback runs.
        p_loop = _FakeProvider(
            "openai",
            [
                ProviderTurn(
                    tool_calls=[
                        ToolCallRequest(
                            call_id="c1",
                            name="get_order_snapshot",
                            arguments={"order_id": str(oid)},
                        )
                    ]
                )
            ],
        )
        with patch(
            "app.modules.support.agent.execute_support_tool",
            new=AsyncMock(return_value=snap),
        ):
            resp2 = await answer_support_question(
                AsyncMock(),
                actor=actor,
                payload=SupportAskRequest(order_id=oid, question="loop?"),
                provider=p_loop,  # type: ignore[arg-type]
            )
        self.assertEqual(resp2.provider_used, "deterministic_fallback")
        self.assertEqual(p_loop.calls, 4)

    async def test_no_order_id_prompts_safely_without_llm_call(self) -> None:
        actor = AuthenticatedUser(user_id=str(uuid.uuid4()), role=UserRole.CUSTOMER)
        provider = _FakeProvider("gemini", [ProviderTurn(text="should not run")])
        resp = await answer_support_question(
            AsyncMock(),
            actor=actor,
            payload=SupportAskRequest(order_id=None, question="where is my food?"),
            provider=provider,  # type: ignore[arg-type]
        )
        self.assertEqual(resp.provider_used, "deterministic_fallback")
        self.assertEqual(provider.calls, 0)
        self.assertIn("order_id", resp.answer)
