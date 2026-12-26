"""Provider-independent LLM adapter interface for Gemini and OpenAI (via httpx)."""

from __future__ import annotations

import asyncio
import json
import logging
from dataclasses import dataclass, field
from typing import Any, Literal, Protocol

import httpx

from app.config import Settings

logger = logging.getLogger(__name__)

ProviderName = Literal["gemini", "openai"]

DEFAULT_LLM_TIMEOUT_SECONDS = 10.0
DEFAULT_LLM_MAX_RETRIES = 1
_MAX_RETRY_AFTER_SECONDS = 2.0

_GEMINI_MODEL = "gemini-2.5-flash"
_GEMINI_ENDPOINT = (
    f"https://generativelanguage.googleapis.com/v1beta/models/{_GEMINI_MODEL}:generateContent"
)
_OPENAI_MODEL = "gpt-4o-mini"
_OPENAI_ENDPOINT = "https://api.openai.com/v1/chat/completions"


class ProviderError(Exception):
    """Safe, credential-free error raised when an LLM provider call fails."""

    def __init__(self, reason: str, *, provider: str, retryable: bool = False) -> None:
        self.reason = reason
        self.provider = provider
        self.retryable = retryable
        super().__init__(f"{provider} provider error: {reason}")


@dataclass(frozen=True, slots=True)
class ToolCallRequest:
    """Validated provider-neutral representation of a requested tool call."""

    call_id: str
    name: str
    arguments: object


@dataclass(frozen=True, slots=True)
class ProviderTurn:
    """Single provider response turn: either final text or requested tool calls."""

    text: str | None = None
    tool_calls: list[ToolCallRequest] = field(default_factory=list)


class SupportLLMProvider(Protocol):
    """Provider-independent chat/tool-calling interface."""

    name: ProviderName

    async def generate(
        self,
        *,
        system_prompt: str,
        messages: list[dict[str, Any]],
        tools: tuple[dict[str, Any], ...],
    ) -> ProviderTurn: ...


def _parse_retry_after(header_value: str | None) -> float:
    if not header_value:
        return 0.5
    try:
        parsed = float(header_value.strip())
    except ValueError:
        return 0.5
    return max(0.0, min(parsed, _MAX_RETRY_AFTER_SECONDS))


async def _post_json_with_retry(
    *,
    provider_name: str,
    url: str,
    headers: dict[str, str],
    body: dict[str, Any],
    timeout_seconds: float,
    max_retries: int,
    http_client: httpx.AsyncClient | None = None,
) -> dict[str, Any]:
    """Send one bounded JSON POST with safe retry on 429/5xx/network timeouts."""
    owns_client = http_client is None
    client = (
        http_client
        if http_client is not None
        else httpx.AsyncClient(timeout=httpx.Timeout(timeout_seconds))
    )
    try:
        last_error: ProviderError | None = None
        for attempt in range(max_retries + 1):
            try:
                response = await client.post(url, headers=headers, json=body)
            except httpx.TimeoutException:
                last_error = ProviderError("timeout", provider=provider_name, retryable=True)
            except httpx.RequestError:
                last_error = ProviderError("network_error", provider=provider_name, retryable=True)
            else:
                if response.status_code == 200:
                    try:
                        parsed = response.json()
                    except ValueError as exc:
                        raise ProviderError("invalid_json", provider=provider_name) from exc
                    if not isinstance(parsed, dict):
                        raise ProviderError("malformed_response", provider=provider_name)
                    return parsed

                if response.status_code == 429:
                    last_error = ProviderError(
                        "rate_limited", provider=provider_name, retryable=True
                    )
                    if attempt < max_retries:
                        await asyncio.sleep(_parse_retry_after(response.headers.get("Retry-After")))
                        continue
                    raise last_error
                if response.status_code >= 500:
                    last_error = ProviderError(
                        "provider_unavailable", provider=provider_name, retryable=True
                    )
                    if attempt < max_retries:
                        await asyncio.sleep(0.25)
                        continue
                    raise last_error
                raise ProviderError(
                    f"http_{response.status_code}",
                    provider=provider_name,
                    retryable=False,
                )

            if attempt < max_retries:
                await asyncio.sleep(0.25)
                continue
            assert last_error is not None
            raise last_error

        assert last_error is not None
        raise last_error
    finally:
        if owns_client:
            await client.aclose()


class GeminiSupportProvider:
    """Gemini REST API adapter using x-goog-api-key header (key never placed in URL)."""

    name: ProviderName = "gemini"

    def __init__(
        self,
        api_key: str,
        *,
        timeout_seconds: float = DEFAULT_LLM_TIMEOUT_SECONDS,
        max_retries: int = DEFAULT_LLM_MAX_RETRIES,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self._api_key = api_key
        self._timeout_seconds = timeout_seconds
        self._max_retries = max_retries
        self._http_client = http_client

    async def generate(
        self,
        *,
        system_prompt: str,
        messages: list[dict[str, Any]],
        tools: tuple[dict[str, Any], ...],
    ) -> ProviderTurn:
        contents: list[dict[str, Any]] = []
        for msg in messages:
            role = msg["role"]
            if role == "user":
                contents.append({"role": "user", "parts": [{"text": str(msg["content"])}]})
            elif role == "assistant":
                parts: list[dict[str, Any]] = []
                if msg.get("content"):
                    parts.append({"text": str(msg["content"])})
                for tc in msg.get("tool_calls", ()):
                    parts.append(
                        {"functionCall": {"name": tc["name"], "args": tc["arguments"]}}
                    )
                if parts:
                    contents.append({"role": "model", "parts": parts})
            elif role == "tool":
                fn_part = {
                    "functionResponse": {
                        "name": msg["name"],
                        "response": {"result": msg["content"]},
                    }
                }
                # Merge consecutive function responses into one user turn (Gemini contract).
                if (
                    contents
                    and contents[-1]["role"] == "user"
                    and all("functionResponse" in p for p in contents[-1]["parts"])
                ):
                    contents[-1]["parts"].append(fn_part)
                else:
                    contents.append({"role": "user", "parts": [fn_part]})

        body: dict[str, Any] = {
            "systemInstruction": {"parts": [{"text": system_prompt}]},
            "contents": contents,
            "tools": [
                {
                    "functionDeclarations": [
                        {
                            "name": tool["name"],
                            "description": tool["description"],
                            "parameters": tool["parameters"],
                        }
                        for tool in tools
                    ]
                }
            ],
            "generationConfig": {"temperature": 0.0, "maxOutputTokens": 400},
        }
        headers = {
            "Content-Type": "application/json",
            "x-goog-api-key": self._api_key,
        }
        data = await _post_json_with_retry(
            provider_name=self.name,
            url=_GEMINI_ENDPOINT,
            headers=headers,
            body=body,
            timeout_seconds=self._timeout_seconds,
            max_retries=self._max_retries,
            http_client=self._http_client,
        )
        return _parse_gemini_response(data)


def _parse_gemini_response(data: dict[str, Any]) -> ProviderTurn:
    candidates = data.get("candidates")
    if not isinstance(candidates, list) or not candidates:
        raise ProviderError("missing_candidates", provider="gemini")
    content = candidates[0].get("content") if isinstance(candidates[0], dict) else None
    parts = content.get("parts") if isinstance(content, dict) else None
    if not isinstance(parts, list):
        raise ProviderError("malformed_parts", provider="gemini")

    texts: list[str] = []
    calls: list[ToolCallRequest] = []
    for idx, part in enumerate(parts):
        if not isinstance(part, dict):
            continue
        if "functionCall" in part:
            fc = part["functionCall"]
            if not isinstance(fc, dict) or not isinstance(fc.get("name"), str):
                raise ProviderError("malformed_function_call", provider="gemini")
            calls.append(
                ToolCallRequest(
                    call_id=f"gemini_{idx}",
                    name=fc["name"],
                    arguments=fc.get("args", {}),
                )
            )
        elif isinstance(part.get("text"), str):
            texts.append(part["text"])

    combined_text = "\n".join(t.strip() for t in texts if t.strip()) or None
    if not calls and not combined_text:
        raise ProviderError("empty_response", provider="gemini")
    return ProviderTurn(text=combined_text, tool_calls=calls)


class OpenAISupportProvider:
    """OpenAI Chat Completions REST API adapter."""

    name: ProviderName = "openai"

    def __init__(
        self,
        api_key: str,
        *,
        timeout_seconds: float = DEFAULT_LLM_TIMEOUT_SECONDS,
        max_retries: int = DEFAULT_LLM_MAX_RETRIES,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self._api_key = api_key
        self._timeout_seconds = timeout_seconds
        self._max_retries = max_retries
        self._http_client = http_client

    async def generate(
        self,
        *,
        system_prompt: str,
        messages: list[dict[str, Any]],
        tools: tuple[dict[str, Any], ...],
    ) -> ProviderTurn:
        oai_messages: list[dict[str, Any]] = [{"role": "system", "content": system_prompt}]
        for msg in messages:
            role = msg["role"]
            if role == "user":
                oai_messages.append({"role": "user", "content": str(msg["content"])})
            elif role == "assistant":
                entry: dict[str, Any] = {"role": "assistant", "content": msg.get("content")}
                if msg.get("tool_calls"):
                    entry["tool_calls"] = [
                        {
                            "id": tc["call_id"],
                            "type": "function",
                            "function": {
                                "name": tc["name"],
                                "arguments": json.dumps(tc["arguments"]),
                            },
                        }
                        for tc in msg["tool_calls"]
                    ]
                oai_messages.append(entry)
            elif role == "tool":
                oai_messages.append(
                    {
                        "role": "tool",
                        "tool_call_id": msg["call_id"],
                        "content": json.dumps(msg["content"]),
                    }
                )

        body: dict[str, Any] = {
            "model": _OPENAI_MODEL,
            "temperature": 0.0,
            "max_tokens": 400,
            "messages": oai_messages,
            "tools": [
                {
                    "type": "function",
                    "function": {
                        "name": tool["name"],
                        "description": tool["description"],
                        "parameters": tool["parameters"],
                    },
                }
                for tool in tools
            ],
        }
        headers = {
            "Content-Type": "application/json",
            "Authorization": f"Bearer {self._api_key}",
        }
        data = await _post_json_with_retry(
            provider_name=self.name,
            url=_OPENAI_ENDPOINT,
            headers=headers,
            body=body,
            timeout_seconds=self._timeout_seconds,
            max_retries=self._max_retries,
            http_client=self._http_client,
        )
        return _parse_openai_response(data)


def _parse_openai_response(data: dict[str, Any]) -> ProviderTurn:
    choices = data.get("choices")
    if not isinstance(choices, list) or not choices or not isinstance(choices[0], dict):
        raise ProviderError("missing_choices", provider="openai")
    message = choices[0].get("message")
    if not isinstance(message, dict):
        raise ProviderError("malformed_message", provider="openai")

    calls: list[ToolCallRequest] = []
    raw_calls = message.get("tool_calls")
    if raw_calls is not None:
        if not isinstance(raw_calls, list):
            raise ProviderError("malformed_tool_calls", provider="openai")
        for idx, tc in enumerate(raw_calls):
            if not isinstance(tc, dict) or not isinstance(tc.get("function"), dict):
                raise ProviderError("malformed_tool_call", provider="openai")
            fn = tc["function"]
            fn_name = fn.get("name")
            if not isinstance(fn_name, str):
                raise ProviderError("malformed_tool_call_name", provider="openai")
            raw_args = fn.get("arguments", "{}")
            if isinstance(raw_args, str):
                try:
                    parsed_args = json.loads(raw_args) if raw_args.strip() else {}
                except ValueError as exc:
                    raise ProviderError("malformed_tool_arguments", provider="openai") from exc
            else:
                parsed_args = raw_args
            calls.append(
                ToolCallRequest(
                    call_id=str(tc.get("id") or f"openai_{idx}"),
                    name=fn_name,
                    arguments=parsed_args,
                )
            )

    raw_content = message.get("content")
    text = raw_content.strip() if isinstance(raw_content, str) and raw_content.strip() else None
    if not calls and not text:
        raise ProviderError("empty_response", provider="openai")
    return ProviderTurn(text=text, tool_calls=calls)


def select_support_provider(
    settings: Settings,
    *,
    http_client: httpx.AsyncClient | None = None,
) -> SupportLLMProvider | None:
    """Select the configured LLM provider adapter, or None to use deterministic fallback."""
    gemini_key = (
        settings.gemini_api_key.get_secret_value().strip()
        if settings.gemini_api_key is not None
        else ""
    )
    openai_key = (
        settings.openai_api_key.get_secret_value().strip()
        if settings.openai_api_key is not None
        else ""
    )

    preferred = settings.support_llm_provider
    if preferred == "gemini":
        return GeminiSupportProvider(gemini_key, http_client=http_client) if gemini_key else None
    if preferred == "openai":
        return OpenAISupportProvider(openai_key, http_client=http_client) if openai_key else None

    # Auto-detect whichever key is configured when SUPPORT_LLM_PROVIDER is unset.
    if gemini_key:
        return GeminiSupportProvider(gemini_key, http_client=http_client)
    if openai_key:
        return OpenAISupportProvider(openai_key, http_client=http_client)
    return None
