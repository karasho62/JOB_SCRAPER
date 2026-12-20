"""Unified LiteLLM + PydanticAI Gateway for all LLM providers.

Resolves Fernet-decrypted credentials from ``EffectiveAIRuntimeSettings`` into
LiteLLM model routes and executes strict Pydantic v2 structured extraction with
automatic PydanticAI validation retries.
"""

from __future__ import annotations

import ast
import asyncio
import base64
import hashlib
import importlib
import inspect
import json
import logging
import math
import os
import re
import sys
import time
from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, field
from threading import Lock
from typing import Any, NoReturn, TypeVar, cast, overload
from urllib.parse import urlsplit

from app.ai.attempt_window import current_window, record_gateway_cost, record_usage, server_wait
from app.utils.run_metrics import increment, timed
from pydantic import BaseModel, ValidationError
from starlette.concurrency import run_in_threadpool

os.environ.setdefault("PYDANTIC_AI_NO_BANNER", "1")

from pydantic_ai import Agent, ModelRetry, PromptedOutput, UnexpectedModelBehavior
from pydantic_ai.messages import (
    ModelMessage,
    ModelRequest,
    ModelResponse,
    RetryPromptPart,
    SystemPromptPart,
    TextPart,
    UserPromptPart,
)
from pydantic_ai.models.function import AgentInfo, FunctionModel

from app.services.ai_runtime_settings_service import EffectiveAIRuntimeSettings

logger = logging.getLogger(__name__)

ZHIPU_OPENAI_BASE_URL = "https://open.bigmodel.cn/api/paas/v4"
DEFAULT_ZHIPU_MODEL = "glm-4-flash"
DEFAULT_GEMINI_MODEL = "gemini-2.5-flash"
DEFAULT_ANTHROPIC_MODEL = "claude-3-5-sonnet-20241022"

DEFAULT_ANTHROPIC_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/124.0.0.0 Safari/537.36"
    )
}

TRANSIENT_STATUS_CODES = {429, 500, 502, 503, 504}
AUTH_ERROR_STATUS_CODES = frozenset({401, 403})
AUTH_ERROR_EXCEPTION_CLASS_NAMES = frozenset({
    "AuthenticationError",
    "PermissionDeniedError",
})
AUTH_CIRCUIT_BREAKER_THRESHOLD = 3
AUTH_CIRCUIT_BREAKER_COOLDOWN_SECONDS = 60.0
TRANSIENT_ERROR_TERMS = (
    "timeout",
    "timed out",
    "connection reset",
    "connection aborted",
    "connection refused",
    "connection error",
    "server disconnected",
    "peer closed",
    "incomplete body",
    "temporarily unavailable",
    "try again later",
    "rate limit",
    "too many requests",
    "resource_exhausted",
    "unavailable",
)
TRANSIENT_EXCEPTION_CLASS_NAMES = {
    "APIConnectionError",
    "APITimeoutError",
    "ConnectError",
    "ConnectTimeout",
    "ConnectionError",
    "InternalServerError",
    "NetworkError",
    "PoolTimeout",
    "RateLimitError",
    "ReadError",
    "ReadTimeout",
    "RemoteProtocolError",
    "ServiceUnavailableError",
    "Timeout",
    "TimeoutError",
    "TimeoutException",
    "TransportError",
    "WriteError",
    "WriteTimeout",
}
RETRY_DELAYS_SECONDS = (0.5, 1.0, 2.0)
CUSTOM_RETRY_DELAYS_SECONDS = (1.0, 2.0)
RATE_LIMIT_RETRY_DELAYS_SECONDS = (2.0, 5.0, 10.0)
DEFAULT_CUSTOM_RESPONSE_TIMEOUT_SECONDS = 300.0
ENRICHMENT_CONNECT_TIMEOUT_SECONDS = 10.0
WEB_SEARCH_CUSTOM_RESPONSE_TIMEOUT_SECONDS = 300.0
DEFAULT_CUSTOM_MAX_OUTPUT_TOKENS = 4096
MAX_OUTPUT_TOKEN_BUDGET = 65536
_PROMPT_CONTROL_CHARS_RE = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]")
_PROMPT_SURROGATE_RE = re.compile(r"[\ud800-\udfff]")


def sanitize_prompt_text(
    value: Any,
    *,
    max_chars: int | None = None,
    default: str = "",
    preserve_whitespace: bool = False,
) -> str:
    """Strip NUL, non-whitespace C0/DEL controls, and lone surrogates from LLM text."""
    if value is None or isinstance(value, bool):
        return default
    cleaned = _PROMPT_SURROGATE_RE.sub("", _PROMPT_CONTROL_CHARS_RE.sub("", str(value)))
    if not preserve_whitespace:
        cleaned = cleaned.strip()
    if not cleaned or not cleaned.strip():
        return default
    if max_chars is not None and max_chars >= 0 and len(cleaned) > max_chars:
        truncated = cleaned[:max_chars]
        return truncated if preserve_whitespace else truncated.rstrip()
    return cleaned


def _sanitize_messages_for_transport(
    messages: Sequence[dict[str, Any]],
) -> list[dict[str, Any]]:
    sanitized: list[dict[str, Any]] = []
    for msg in messages:
        copied = dict(msg)
        content = copied.get("content")
        if isinstance(content, str):
            copied["content"] = sanitize_prompt_text(content, preserve_whitespace=True)
        elif isinstance(content, list):
            new_blocks: list[Any] = []
            for block in content:
                if isinstance(block, dict) and block.get("type") == "text":
                    block_copy = dict(block)
                    block_copy["text"] = sanitize_prompt_text(
                        block_copy.get("text"), preserve_whitespace=True
                    )
                    new_blocks.append(block_copy)
                else:
                    new_blocks.append(block)
            copied["content"] = new_blocks
        sanitized.append(copied)
    return sanitized


class LLMUpstreamError(RuntimeError):
    """Raised when an upstream LLM request fails."""

    def __init__(
        self,
        message: str,
        *,
        provider_name: str,
        retryable: bool,
        status_code: int | None = None,
        abort_run: bool = False,
    ):
        super().__init__(message)
        self.provider_name = provider_name
        self.retryable = retryable
        self.status_code = status_code
        self.abort_run = abort_run


class LLMCapabilityError(RuntimeError):
    """Raised when a caller requests an unsupported LLM capability."""


class LLMProfileNotReadyError(RuntimeError):
    """Raised when a runtime profile is not ready to serve requests."""

    def __init__(self, scope: str, message: str, *, code: str):
        super().__init__(message)
        self.scope = scope
        self.code = code


def _safe_raw_response_preview(value: str | None) -> str:
    """Describe raw provider output without exposing generated or echoed content."""
    if value is None:
        return "<empty>"
    text = value.strip()
    if not text:
        return "<empty>"
    if text in {"{}", "[]"}:
        return text
    try:
        payload = json.loads(text)
    except json.JSONDecodeError:
        return f"<non-json body length={len(text.encode('utf-8'))}>"
    if isinstance(payload, dict):
        keys = sorted(str(key) for key in payload)[:20]
        return f"<json object keys={keys}>"
    if isinstance(payload, list):
        return f"<json array items={len(payload)}>"
    return f"<json {type(payload).__name__}>"


class LLMResponseFormatError(LLMUpstreamError):
    """Raised when an LLM returns a non-JSON payload for a JSON request."""

    def __init__(
        self,
        *,
        provider_name: str,
        raw_response: str,
        extracted_text: str,
        detail: str | None = None,
    ):
        raw_preview = _safe_raw_response_preview(raw_response)
        body_hash = hashlib.sha256(raw_response.encode("utf-8")).hexdigest()
        detail_segment = f" Validation detail: {detail}." if detail else ""
        message = (
            f"{provider_name} response was not valid JSON.{detail_segment} "
            f"Extracted text shape: {_safe_raw_response_preview(extracted_text)}. "
            f"Raw response preview: {raw_preview}. body_sha256={body_hash}"
        )
        super().__init__(
            message,
            provider_name=provider_name,
            retryable=False,
            status_code=None,
        )
        self.raw_response = raw_response
        self.extracted_text = extracted_text
        self.detail = detail


class LLMResponseShapeError(LLMUpstreamError):
    """Raised when a successful provider response has no usable final output."""

    def __init__(
        self,
        *,
        provider_name: str,
        detail: str,
        raw_response: str,
        retryable: bool = False,
    ):
        body_hash = hashlib.sha256(raw_response.encode("utf-8")).hexdigest()
        super().__init__(
            (
                f"{provider_name} response shape was invalid: {detail}. "
                f"Raw response preview: {_safe_raw_response_preview(raw_response)}. "
                f"body_sha256={body_hash}"
            ),
            provider_name=provider_name,
            retryable=retryable,
            status_code=None,
        )
        self.raw_response = raw_response


def _coerce_int(value: Any) -> int | None:
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    if isinstance(value, str) and value.isdigit():
        return int(value)
    return None


def _extract_status_code(exc: Exception) -> int | None:
    for attr_name in ("status_code", "status", "code"):
        status_code = _coerce_int(getattr(exc, attr_name, None))
        if status_code is not None:
            return status_code

    response = getattr(exc, "response", None)
    if response is not None:
        status_code = _coerce_int(getattr(response, "status_code", None))
        if status_code is not None:
            return status_code

    return None


def _is_auth_upstream_exception(exc: Exception) -> bool:
    if isinstance(exc, LLMUpstreamError):
        if exc.status_code in AUTH_ERROR_STATUS_CODES:
            return True
        if getattr(exc, "is_auth_error", False):
            return True
    status_code = _extract_status_code(exc)
    if status_code in AUTH_ERROR_STATUS_CODES:
        return True
    return any(
        cls.__name__ in AUTH_ERROR_EXCEPTION_CLASS_NAMES
        for cls in type(exc).__mro__
    )


def _is_transient_upstream_exception(exc: Exception) -> bool:
    if _is_auth_upstream_exception(exc):
        return False

    status_code = _extract_status_code(exc)
    if status_code is not None:
        if status_code in TRANSIENT_STATUS_CODES:
            return True
        if 400 <= status_code < 500 and status_code != 408:
            return False

    if any(
        cls.__name__ in TRANSIENT_EXCEPTION_CLASS_NAMES
        for cls in type(exc).__mro__
    ):
        return True

    message = str(exc).lower()
    return any(term in message for term in TRANSIENT_ERROR_TERMS)


def _extract_retry_after_seconds(exc: Exception) -> float | None:
    delay = server_wait(exc)
    return max(0.5, min(30.0, delay)) if delay is not None else None


def _resolve_positive_timeout(value: Any, default: float) -> float:
    if value is None:
        return default
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError("timeout must be a positive finite number")
    resolved = float(value)
    if not math.isfinite(resolved) or resolved <= 0:
        raise ValueError("timeout must be a positive finite number")
    return resolved


def _resolve_positive_token_budget(value: Any, default: int) -> int:
    if value is None:
        return min(default, MAX_OUTPUT_TOKEN_BUDGET)
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError("max_tokens must be a positive integer")
    if value <= 0:
        raise ValueError("max_tokens must be a positive integer")
    return min(value, MAX_OUTPUT_TOKEN_BUDGET)


def _raise_upstream_error(provider_name: str, exc: Exception) -> NoReturn:
    status_code = _extract_status_code(exc)
    retryable = _is_transient_upstream_exception(exc)
    message = f"{provider_name} upstream request failed"
    if status_code is not None:
        message += f" with status {status_code}"
    message += f" (error_type={type(exc).__name__})"
    error = LLMUpstreamError(
        message,
        provider_name=provider_name,
        retryable=retryable,
        status_code=status_code,
    )
    if _is_auth_upstream_exception(exc):
        error.is_auth_error = True  # type: ignore[attr-defined]
    raise error from exc


_T = TypeVar("_T")


def _request_recorder(retry_kind: object) -> Callable[[], None]:
    """Count actual adapter calls, after cooldown and circuit-breaker checks.

    Only the first adapter attempt of a repair or empty-response turn is
    additional. Later attempts in that turn already count as transport retries
    or parameter fallbacks. Each closure belongs to one call, never a client.
    """
    first = True

    def record() -> None:
        nonlocal first
        increment("provider_calls")
        if not first:
            return
        first = False
        if retry_kind == "validation":
            increment("validation_retries")
        elif retry_kind == "empty":
            increment("empty_response_retries")
        else:
            increment("initial_requests")
            return
        increment("retries")

    return record


@overload
async def _call_with_retry(
    provider_name: str,
    operation: Callable[[], Awaitable[_T]],
    *,
    retry_delays: tuple[float, ...] = RETRY_DELAYS_SECONDS,
) -> _T: ...


@overload
async def _call_with_retry(
    provider_name: str,
    operation: Callable[[], _T],
    *,
    retry_delays: tuple[float, ...] = RETRY_DELAYS_SECONDS,
) -> _T: ...


async def _call_with_retry(
    provider_name: str,
    operation: Callable[[], _T | Awaitable[_T]],
    *,
    retry_delays: tuple[float, ...] = RETRY_DELAYS_SECONDS,
) -> _T:
    """Retry transient upstream failures with bounded backoff."""
    standard_max_attempts = len(retry_delays) + 1
    rate_limit_max_attempts = max(len(retry_delays), len(RATE_LIMIT_RETRY_DELAYS_SECONDS)) + 1

    attempt = 0
    window = current_window()
    while True:
        if window is not None:
            await window.wait()
            if window.blocked:
                raise LLMUpstreamError(
                    "Provider dispatch suspended for this run", provider_name=provider_name,
                    retryable=False, abort_run=True,
                )
        attempt += 1
        if attempt > 1:
            increment("retries")
        try:
            result = operation()
            output = cast(_T, await result) if inspect.isawaitable(result) else result
            if window is not None:
                window.failures = 0
            return output
        except LLMCapabilityError:
            raise
        except Exception as exc:  # noqa: BLE001
            auth_failure = _is_auth_upstream_exception(exc)
            status = _extract_status_code(exc)
            typed = isinstance(exc, LLMUpstreamError)
            retryable = exc.retryable if isinstance(exc, LLMUpstreamError) else _is_transient_upstream_exception(exc)
            if auth_failure:
                increment("auth_errors")
            elif status == 429:
                increment("throttled")
            elif isinstance(exc, TimeoutError) or "timeout" in type(exc).__name__.lower():
                increment("timeouts")
            maximum = rate_limit_max_attempts if status == 429 else standard_max_attempts
            requested = server_wait(exc)
            if window is not None and requested and retryable and not auth_failure:
                window.defer(requested)

            if auth_failure or not retryable or attempt >= maximum or (
                window is not None and window.blocked
            ) or getattr(exc, "abort_run", False):
                if window is not None:
                    if auth_failure:
                        window.failed("authentication")
                    elif retryable and (status in TRANSIENT_STATUS_CODES or (
                        status is None and not isinstance(exc, (LLMResponseFormatError, LLMResponseShapeError))
                    )):
                        window.failed("provider_unavailable")
                    if window.blocked:
                        raise LLMUpstreamError(
                            f"{provider_name} upstream dispatch paused ({window.blocked}, status={status})",
                            provider_name=provider_name, status_code=status,
                            retryable=False, abort_run=True,
                        ) from exc
                if typed:
                    raise
                _raise_upstream_error(provider_name, exc)

            delays = RATE_LIMIT_RETRY_DELAYS_SECONDS if status == 429 else retry_delays
            delay = max(delays[min(attempt - 1, len(delays)-1)], _extract_retry_after_seconds(exc) or 0)
            logger.warning(
                "Transient %s upstream error on attempt %s/%s "
                "error_type=%s status=%s, retrying in %.1fs",
                provider_name, attempt, maximum, type(exc).__name__, status, delay,
            )
            if window is not None and status == 429:
                window.defer(delay)
            with timed("retry_wait"):
                await asyncio.sleep(delay)


def _log_custom_response_metadata(
    response: Any,
    *,
    endpoint_kind: str,
    elapsed_ms: int,
) -> None:
    body = response.text or ""
    headers = response.headers
    logger.debug(
        "Custom LLM response endpoint=%s status=%s content_type=%s "
        "content_length=%s received_length=%s request_id=%s elapsed_ms=%s body_sha256=%s",
        endpoint_kind,
        response.status_code,
        headers.get("content-type"),
        headers.get("content-length"),
        len(body.encode("utf-8")),
        headers.get("x-request-id") or headers.get("request-id"),
        elapsed_ms,
        hashlib.sha256(body.encode("utf-8")).hexdigest(),
    )


def safe_llm_error_message(exc: Exception) -> str:
    """Return a bounded error summary safe for logs, APIs, and persistence."""
    if isinstance(exc, LLMUpstreamError):
        return str(exc)
    from app.ai.searxng_client import SearXNGSearchError

    if isinstance(exc, SearXNGSearchError):
        return str(exc)
    status_code = _extract_status_code(exc)
    summary = f"LLM operation failed (error_type={type(exc).__name__}"
    if status_code is not None:
        summary += f", status={status_code}"
    return f"{summary})"


def _import_httpx():
    llm_mod = sys.modules.get("app.ai.llm_client")
    if llm_mod is not None:
        hook = getattr(llm_mod, "_import_httpx", None)
        if callable(hook) and hook is not _import_httpx:
            return hook()
    return importlib.import_module("httpx")


def _import_litellm():
    return importlib.import_module("litellm")


def _consume_web_search_flag(
    kwargs: dict[str, Any],
    *,
    provider_name: str,
    supported: bool,
) -> bool:
    web_search = bool(kwargs.pop("web_search", False))
    if web_search and not supported:
        raise LLMCapabilityError(
            f"{provider_name} client does not support web_search requests"
        )
    return web_search


def _consume_image_kwargs(
    kwargs: dict[str, Any],
    *,
    provider_name: str,
    supported: bool,
) -> dict[str, str] | None:
    image_base64 = kwargs.pop("image_base64", None)
    image_media_type = kwargs.pop("image_media_type", None)
    if image_base64 is None:
        return None
    if not supported:
        raise LLMCapabilityError(
            f"{provider_name} client does not support image-assisted requests"
        )
    normalized_image = str(image_base64).strip()
    if not normalized_image:
        return None
    normalized_media_type = str(image_media_type or "image/png").strip() or "image/png"
    return {
        "image_base64": normalized_image,
        "image_media_type": normalized_media_type,
    }


_WRAPPER_JSON_KEYS = frozenset({
    "data",
    "result",
    "output",
    "response",
    "insight",
    "payload",
})
_FENCE_BLOCK_RE = re.compile(r"```(?:json)?\s*\n?(.*?)```", re.IGNORECASE | re.DOTALL)


def _strip_markdown_code_fence(text: str) -> str:
    cleaned = text.strip()
    if cleaned.startswith("```json"):
        inner = cleaned[7:]
        end = inner.rfind("```")
        if end != -1:
            return inner[:end].strip()
        return inner.strip()
    if cleaned.startswith("```"):
        inner = cleaned[3:]
        end = inner.rfind("```")
        if end != -1:
            return inner[:end].strip()
        return inner.strip()
    return cleaned


def _strip_trailing_commas_outside_strings(text: str) -> str:
    """Remove trailing commas before ``}`` or ``]`` outside JSON string literals."""
    out: list[str] = []
    in_string = False
    escape = False
    length = len(text)
    index = 0
    while index < length:
        ch = text[index]
        if in_string:
            out.append(ch)
            if escape:
                escape = False
            elif ch == "\\":
                escape = True
            elif ch == '"':
                in_string = False
            index += 1
            continue
        if ch == '"':
            in_string = True
            out.append(ch)
            index += 1
            continue
        if ch == ",":
            lookahead = index + 1
            while lookahead < length and text[lookahead].isspace():
                lookahead += 1
            if lookahead < length and text[lookahead] in "}]":
                index += 1
                continue
        out.append(ch)
        index += 1
    return "".join(out)


def _extract_fenced_segments(text: str) -> list[str]:
    segments = [match.group(1).strip() for match in _FENCE_BLOCK_RE.finditer(text) if match.group(1).strip()]
    if not segments and "```" in text:
        marker = "```json" if "```json" in text.lower() else "```"
        lower_idx = text.lower().find(marker)
        if lower_idx != -1:
            remainder = text[lower_idx + len(marker) :].strip()
            if remainder:
                segments.append(remainder)
    return segments


def _strip_json_comments_outside_strings(text: str) -> str:
    """Remove JS-style `//` and `/* ... */` comments outside JSON strings."""
    out: list[str] = []
    in_string = False
    escape = False
    length = len(text)
    index = 0
    while index < length:
        ch = text[index]
        if in_string:
            out.append(ch)
            if escape:
                escape = False
            elif ch == "\\":
                escape = True
            elif ch == '"':
                in_string = False
            index += 1
            continue
        if ch == '"':
            in_string = True
            out.append(ch)
            index += 1
            continue
        if ch == "/" and index + 1 < length:
            nxt = text[index + 1]
            if nxt == "/":
                index += 2
                while index < length and text[index] not in "\r\n":
                    index += 1
                continue
            if nxt == "*":
                end = text.find("*/", index + 2)
                index = length if end == -1 else end + 2
                continue
        out.append(ch)
        index += 1
    return "".join(out)


def _close_unclosed_json_containers(text: str) -> str:
    """Append missing closing `}` / `]` for JSON truncated at EOF after complete tokens."""
    stack: list[str] = []
    in_string = False
    escape = False
    for ch in text:
        if in_string:
            if escape:
                escape = False
            elif ch == "\\":
                escape = True
            elif ch == '"':
                in_string = False
            continue
        if ch == '"':
            in_string = True
        elif ch == "{":
            stack.append("}")
        elif ch == "[":
            stack.append("]")
        elif ch in {"}", "]"} and stack and stack[-1] == ch:
            stack.pop()
    if in_string or not stack:
        return text
    trimmed = text.rstrip().rstrip(",")
    return trimmed + "".join(reversed(stack))


def _try_parse_json_or_literal(text: str) -> tuple[bool, Any]:
    try:
        return True, json.loads(text)
    except json.JSONDecodeError:
        pass
    stripped = text.strip()
    if stripped.startswith(("{", "[")):
        try:
            literal = ast.literal_eval(stripped)
        except (ValueError, SyntaxError, MemoryError, RecursionError):
            pass
        else:
            if isinstance(literal, (dict, list)):
                return True, literal
    return False, None


def _iter_json_candidates(text: str) -> list[Any]:
    raw = text.strip()
    if not raw:
        return []
    candidates: list[str] = []
    candidates.extend(_extract_fenced_segments(raw))
    stripped = _strip_markdown_code_fence(raw)
    if stripped and stripped not in candidates:
        candidates.append(stripped)
    if raw not in candidates:
        candidates.append(raw)

    parsed_values: list[Any] = []
    decoder = json.JSONDecoder()
    for candidate in candidates:
        comment_free = _strip_json_comments_outside_strings(candidate)
        variants: list[str] = []
        for base_text in (candidate, comment_free):
            for v in (
                base_text,
                _strip_trailing_commas_outside_strings(base_text),
                _close_unclosed_json_containers(_strip_trailing_commas_outside_strings(base_text)),
            ):
                if v and v not in variants:
                    variants.append(v)

        for variant in variants:
            ok, parsed = _try_parse_json_or_literal(variant)
            if ok:
                parsed_values.append(parsed)
                break
        else:
            for variant in variants:
                found = False
                for idx, ch in enumerate(variant):
                    if ch not in "{[":
                        continue
                    try:
                        value, _end = decoder.raw_decode(variant, idx)
                        parsed_values.append(value)
                        found = True
                        break
                    except json.JSONDecodeError:
                        continue
                if found:
                    break
    return parsed_values


def _coerce_experience_payload_object(value: Any) -> Any:
    """Coerce non-object LLM `experience` shapes (scalars, list of dicts) into a dict."""
    if isinstance(value, bool):
        return {
            "experience_level": "not_specified",
            "experience_min_years": None,
            "experience_max_years": None,
            "summary": None,
            "evidence": [],
        }
    if isinstance(value, (int, float)):
        if isinstance(value, float) and not math.isfinite(value):
            return {
                "experience_level": "not_specified",
                "experience_min_years": None,
                "experience_max_years": None,
                "summary": None,
                "evidence": [],
            }
        rendered = str(int(value)) if float(value).is_integer() else str(value)
        return {
            "experience_level": "not_specified",
            "experience_min_years": None,
            "experience_max_years": None,
            "summary": f"{rendered} years",
            "evidence": [f"{rendered} years"],
        }
    if isinstance(value, list):
        dict_items = [item for item in value if isinstance(item, dict)]
        if dict_items:
            return dict_items[0]
    return value


def _unwrap_json_object(
    payload: Any,
    *,
    output_type: type[BaseModel] | None = None,
) -> dict[str, Any] | None:
    if isinstance(payload, list):
        if len(payload) == 1 and isinstance(payload[0], dict):
            payload = payload[0]
        else:
            return None
    if not isinstance(payload, dict):
        return None
    obj: dict[str, Any] = payload
    if output_type is not None:
        model_fields = set(output_type.model_fields.keys())
        if not model_fields.intersection(obj.keys()) and len(obj) == 1:
            wrapper_key, inner = next(iter(obj.items()))
            if (
                str(wrapper_key).strip().lower() in _WRAPPER_JSON_KEYS
                and isinstance(inner, dict)
                and model_fields.intersection(inner.keys())
            ):
                obj = inner
        if "experience" in model_fields and "experience" in obj:
            coerced = _coerce_experience_payload_object(obj["experience"])
            if coerced is not obj["experience"]:
                obj = {**obj, "experience": coerced}
    return obj


def _try_extract_json_payload(
    text: str,
    *,
    output_type: type[BaseModel] | None = None,
) -> dict[str, Any] | None:
    for parsed in _iter_json_candidates(text):
        unwrapped = _unwrap_json_object(parsed, output_type=output_type)
        if unwrapped is not None:
            return unwrapped
    return None


def _normalize_structured_json_text(
    raw_text: str,
    *,
    output_type: type[BaseModel] | None = None,
) -> str:
    payload = _try_extract_json_payload(raw_text, output_type=output_type)
    if payload is not None:
        return json.dumps(payload, ensure_ascii=False)
    return _strip_markdown_code_fence(raw_text)


def _extract_json_payload(
    text: str,
    *,
    provider_name: str,
    raw_response: str | None = None,
    output_type: type[BaseModel] | None = None,
) -> dict[str, Any]:
    cleaned = _strip_markdown_code_fence(text)
    extracted = _try_extract_json_payload(text, output_type=output_type)
    if extracted is not None:
        return extracted

    raw_payload = raw_response if raw_response is not None else cleaned
    logger.warning(
        "Failed to parse JSON from %s response. "
        "Extracted text shape: %s | Raw response preview: %s",
        provider_name,
        _safe_raw_response_preview(cleaned),
        _safe_raw_response_preview(raw_payload),
    )
    raise LLMResponseFormatError(
        provider_name=provider_name,
        raw_response=raw_payload,
        extracted_text=cleaned,
    )


def _format_litellm_model(provider: str, model: str, api_format: str | None = None) -> str:
    cleaned = str(model or "").strip()
    if provider == "gemini":
        return cleaned if cleaned.startswith("gemini/") else f"gemini/{cleaned}"
    if provider in {"anthropic", "claude"}:
        return cleaned if cleaned.startswith("anthropic/") else f"anthropic/{cleaned}"
    if provider == "zhipu":
        if cleaned.startswith(("openai/", "zhipu/")):
            return cleaned
        return f"openai/{cleaned}"
    if provider == "custom":
        if api_format in {"openai_chat_completions", "openai_chat", "openai_responses"}:
            return cleaned if cleaned.startswith("openai/") else f"openai/{cleaned}"
        return cleaned if cleaned.startswith("anthropic/") else f"anthropic/{cleaned}"
    return cleaned


@dataclass(frozen=True)
class GatewayModelConfig:
    """Resolved provider credentials and LiteLLM routing metadata."""

    provider: str
    model: str
    litellm_model: str
    api_key: str | None = None
    api_base: str | None = None
    api_format: str | None = None
    extra_headers: dict[str, str] = field(default_factory=dict)


def _is_custom_anthropic_proxy(
    provider: str | None,
    api_base: str | None,
    api_format: str | None = None,
) -> bool:
    cleaned_base = str(api_base or "").strip()
    if not cleaned_base:
        return False
    normalized_provider = str(provider or "").strip().lower()
    normalized_format = str(api_format or "").strip().lower()
    is_anthropic_protocol = normalized_provider in {"anthropic", "claude"} or (
        normalized_provider == "custom" and normalized_format in {"", "anthropic"}
    )
    if not is_anthropic_protocol:
        return False
    host = (urlsplit(cleaned_base).hostname or "").strip().lower()
    if not host:
        return False
    return host != "api.anthropic.com" and not host.endswith(".anthropic.com")


def _is_official_anthropic_client(client: Any) -> bool:
    provider = str(getattr(client, "provider", "") or "").strip().lower()
    if provider not in {"anthropic", "claude"}:
        return False
    return not _is_custom_anthropic_proxy(
        provider,
        getattr(client, "api_base", None),
        getattr(client, "api_format", None),
    )


def _format_validation_error_items(errors: Sequence[Any]) -> str:
    parts: list[str] = []
    for err in list(errors)[:3]:
        if not isinstance(err, dict):
            continue
        raw_loc = err.get("loc") or ()
        loc = ".".join(str(segment) for segment in raw_loc) or "<root>"
        err_type = str(err.get("type") or "validation_error").strip()
        msg = str(err.get("msg") or "").strip()
        if msg:
            parts.append(f"{loc}: {err_type} ({msg[:80]})")
        else:
            parts.append(f"{loc}: {err_type}")
    return "; ".join(parts)


def _summarize_structured_output_failure(
    exc: Exception,
    retry_parts: Sequence[RetryPromptPart],
    output_type: type[BaseModel],
    last_raw: str | None,
) -> str:
    if last_raw:
        try:
            output_type.model_validate_json(last_raw)
        except ValidationError as val_exc:
            summary = _format_validation_error_items(
                val_exc.errors(include_url=False, include_input=False)
            )
            if summary:
                return summary
        except Exception:
            pass

    for part in reversed(retry_parts):
        content = getattr(part, "content", None)
        if isinstance(content, list):
            summary = _format_validation_error_items(content)
            if summary:
                return summary
        elif isinstance(content, str):
            first_line = content.splitlines()[0].strip()
            if "input_value=" in first_line:
                first_line = first_line.split("input_value=", 1)[0].strip()
            if first_line:
                return first_line[:200]

    cause = exc.__cause__
    if isinstance(cause, ValidationError):
        summary = _format_validation_error_items(
            cause.errors(include_url=False, include_input=False)
        )
        if summary:
            return summary
    if cause is not None:
        return f"{type(cause).__name__}: {str(exc)[:160]}"
    return str(exc)[:200]


def _required_value(value: str | None, field_name: str) -> str:
    if not value:
        raise ValueError(f"Missing required runtime setting: {field_name}")
    return value


def resolve_gateway_model_config(
    runtime_settings: EffectiveAIRuntimeSettings,
) -> GatewayModelConfig:
    """Resolve Fernet-decrypted ``EffectiveAIRuntimeSettings`` into LiteLLM routing config."""
    provider = (runtime_settings.llm_provider or "").strip().lower()
    if provider == "mock":
        return GatewayModelConfig(
            provider="mock",
            model="mock",
            litellm_model="mock",
        )
    if provider == "gemini":
        model = _required_value(runtime_settings.gemini_model, "gemini_model")
        return GatewayModelConfig(
            provider="gemini",
            model=model,
            litellm_model=_format_litellm_model("gemini", model),
            api_key=_required_value(runtime_settings.gemini_api_key, "gemini_api_key"),
        )
    if provider in {"anthropic", "claude"}:
        model = _required_value(runtime_settings.anthropic_model, "anthropic_model")
        api_base = (runtime_settings.anthropic_base_url or "").strip() or None
        extra_headers = (
            dict(DEFAULT_ANTHROPIC_HEADERS)
            if _is_custom_anthropic_proxy("anthropic", api_base)
            else {}
        )
        return GatewayModelConfig(
            provider="anthropic",
            model=model,
            litellm_model=_format_litellm_model("anthropic", model),
            api_key=_required_value(
                runtime_settings.anthropic_api_key, "anthropic_api_key"
            ),
            api_base=api_base,
            extra_headers=extra_headers,
        )
    if provider == "zhipu":
        model = DEFAULT_ZHIPU_MODEL
        return GatewayModelConfig(
            provider="zhipu",
            model=model,
            litellm_model=_format_litellm_model("zhipu", model),
            api_key=_required_value(runtime_settings.zhipu_api_key, "zhipu_api_key"),
            api_base=ZHIPU_OPENAI_BASE_URL,
        )
    if provider == "custom":
        api_format = (runtime_settings.custom_api_format or "anthropic").strip().lower()
        model = _required_value(runtime_settings.custom_model, "custom_model")
        api_key = _required_value(runtime_settings.custom_api_key, "custom_api_key")
        if api_format in {"openai_responses", "openai_chat_completions", "openai_chat"}:
            api_base = _required_value(
                runtime_settings.custom_base_url, "custom_base_url"
            ).rstrip("/")
            return GatewayModelConfig(
                provider="custom",
                model=model,
                litellm_model=_format_litellm_model("custom", model, api_format),
                api_key=api_key,
                api_base=api_base,
                api_format=api_format,
            )
        return GatewayModelConfig(
            provider="custom",
            model=model,
            litellm_model=_format_litellm_model("custom", model, "anthropic"),
            api_key=api_key,
            api_base=(runtime_settings.custom_base_url or "").strip() or None,
            api_format="anthropic",
            extra_headers=dict(DEFAULT_ANTHROPIC_HEADERS),
        )
    raise ValueError(f"Unsupported LLM provider: {provider}")


class LLMClient(ABC):
    """Abstract base class for LLM providers."""

    @abstractmethod
    async def generate(self, prompt: str, **kwargs) -> str:
        """Generate text from a prompt."""

    @abstractmethod
    async def generate_json(self, prompt: str, **kwargs) -> dict[str, Any]:
        """Generate structured JSON from a prompt."""

    def supports_web_search(self) -> bool:
        return False

    async def probe_web_search(self, prompt: str) -> dict[str, Any]:
        raise LLMCapabilityError("This provider does not support web search")

    def _extract_json(
        self,
        text: str,
        *,
        provider_name: str,
        raw_response: str | None = None,
    ) -> dict[str, Any]:
        return _extract_json_payload(
            text,
            provider_name=provider_name,
            raw_response=raw_response,
        )


def _extract_responses_text_from_json(payload: str) -> str | None:
    try:
        data = json.loads(payload)
    except json.JSONDecodeError:
        return None

    if not isinstance(data, dict):
        raise LLMResponseShapeError(
            provider_name="custom",
            detail="response envelope was not a JSON object",
            raw_response=payload,
        )

    if data.get("type") == "response.output_text.done":
        return (data.get("text") or "").strip()

    choices = data.get("choices") or []
    first_choice = choices[0] if isinstance(choices, list) and choices else {}
    if isinstance(first_choice, dict):
        message = first_choice.get("message") or {}
        if isinstance(message, dict):
            content = message.get("content")
            if isinstance(content, str) and content.strip():
                return content.strip()
            if isinstance(content, list):
                text_parts: list[str] = []
                for part in content:
                    if isinstance(part, str) and part.strip():
                        text_parts.append(part.strip())
                    elif isinstance(part, dict):
                        part_text = str(part.get("text") or "").strip()
                        if part_text:
                            text_parts.append(part_text)
                if text_parts:
                    return "\n".join(text_parts)

    raw_response_block = data.get("response")
    response: dict[str, Any] = (
        raw_response_block if isinstance(raw_response_block, dict) else {}
    )
    output = response.get("output") or data.get("output") or []
    if not isinstance(output, list):
        output = []

    last_message_text = None
    for item in output:
        if not isinstance(item, dict) or item.get("type") != "message":
            continue
        message_parts = [
            part["text"].strip()
            for part in (item.get("content") or [])
            if isinstance(part, dict)
            and part.get("type") == "output_text"
            and part.get("text")
        ]
        if message_parts:
            last_message_text = " ".join(part for part in message_parts if part).strip()

    if last_message_text is None:
        raw_error = response.get("error") or data.get("error")
        if raw_error is not None and raw_error != "" and raw_error != {}:
            err_code = (
                str(raw_error.get("code") or raw_error.get("type") or "").strip().lower()
                if isinstance(raw_error, dict)
                else ""
            )
            err_status = _coerce_int(
                raw_error.get("status") or raw_error.get("status_code")
                if isinstance(raw_error, dict)
                else None
            )
            is_auth = err_status in AUTH_ERROR_STATUS_CODES or err_code in {
                "invalid_api_key",
                "authentication_error",
                "permission_denied",
                "unauthorized",
                "forbidden",
            }
            is_retryable = (not is_auth) and (
                err_status in TRANSIENT_STATUS_CODES
                or err_code in {"rate_limit_error", "rate_limit_exceeded", "server_error", "overloaded", "timeout"}
            )
            detail_code = f" ({err_code})" if err_code else ""
            raise LLMUpstreamError(
                f"custom responses payload contained error{detail_code}",
                provider_name="custom",
                retryable=is_retryable,
                status_code=err_status,
                abort_run=is_auth,
            )

    return last_message_text


def _extract_responses_text(text: str) -> str:
    parsed = _extract_responses_text_from_json(text)
    if parsed is not None:
        return parsed

    deltas: list[str] = []
    latest_parsed: str | None = None
    saw_terminal_event = False
    for line in text.splitlines():
        if not line.startswith("data:"):
            continue
        payload = line[5:].strip()
        if not payload:
            continue
        if payload == "[DONE]":
            saw_terminal_event = True
            continue
        parsed = _extract_responses_text_from_json(payload)
        if parsed is not None:
            if parsed:
                latest_parsed = parsed
            try:
                parsed_event = json.loads(payload)
                if isinstance(parsed_event, dict) and parsed_event.get("type") in {
                    "response.completed",
                    "response.done",
                }:
                    saw_terminal_event = True
            except json.JSONDecodeError:
                pass
            continue
        try:
            event = json.loads(payload)
        except json.JSONDecodeError as exc:
            raise LLMResponseShapeError(
                provider_name="custom",
                detail="malformed SSE event",
                raw_response=text,
            ) from exc
        if not isinstance(event, dict):
            raise LLMResponseShapeError(
                provider_name="custom",
                detail="SSE event was not a JSON object",
                raw_response=text,
            )
        if event.get("type") == "response.output_text.delta":
            delta = event.get("delta")
            if isinstance(delta, str) and delta:
                deltas.append(delta)
        elif event.get("type") in {"response.completed", "response.done"}:
            saw_terminal_event = True

    if latest_parsed:
        return latest_parsed
    if deltas and not saw_terminal_event:
        raise LLMResponseShapeError(
            provider_name="custom",
            detail="incomplete SSE stream missing terminal event",
            raw_response=text,
        )
    return "".join(deltas).strip()


def _serialize_response_shape(response: Any) -> str:
    if isinstance(response, dict):
        return json.dumps(response, default=str)
    model_dump = getattr(response, "model_dump", None)
    if callable(model_dump):
        try:
            dumped = model_dump()
            if isinstance(dumped, dict):
                return json.dumps(dumped, default=str)
        except Exception:
            pass
    if response is None:
        return "{}"
    return json.dumps({"response_type": type(response).__name__}, default=str)


def _extract_text_blocks(content: Any) -> str | None:
    if isinstance(content, list):
        text_parts: list[str] = []
        for part in content:
            if isinstance(part, str):
                part_text = part.strip()
            elif isinstance(part, dict):
                part_text = str(part.get("text") or "").strip()
            else:
                part_text = str(getattr(part, "text", None) or "").strip()
            if part_text:
                text_parts.append(part_text)
        joined = "\n".join(text_parts).strip()
        return joined or None
    if isinstance(content, str):
        cleaned = content.strip()
        return cleaned or None
    return None


def _extract_completion_content(response: Any, *, provider_name: str) -> str:
    choices = (
        response.get("choices")
        if isinstance(response, dict)
        else getattr(response, "choices", None)
    )
    if isinstance(choices, list) and choices:
        first = choices[0]
        message = (
            first.get("message")
            if isinstance(first, dict)
            else getattr(first, "message", None)
        )
        raw_content = (
            message.get("content")
            if isinstance(message, dict)
            else getattr(message, "content", None)
        )
        if raw_content is None:
            raw_content = (
                first.get("text")
                if isinstance(first, dict)
                else getattr(first, "text", None)
            )
        extracted = _extract_text_blocks(raw_content)
        if extracted:
            return extracted
    else:
        # Some Anthropic-compatible proxies return native Messages API `{content: [...]}`.
        top_content = (
            response.get("content")
            if isinstance(response, dict)
            else getattr(response, "content", None)
        )
        extracted = _extract_text_blocks(top_content)
        if extracted:
            return extracted

    raise LLMResponseShapeError(
        provider_name=provider_name,
        detail="missing choices[0].message.content",
        raw_response=_serialize_response_shape(response),
        retryable=True,
    )


class GatewayLLMClient(LLMClient):
    """Unified async LLM client backed by LiteLLM + OpenAI Responses web search."""

    def __init__(
        self,
        *,
        provider: str,
        model: str,
        api_key: str,
        api_base: str | None = None,
        api_format: str | None = None,
        extra_headers: dict[str, str] | None = None,
        auth_circuit_threshold: int = AUTH_CIRCUIT_BREAKER_THRESHOLD,
        auth_circuit_cooldown_seconds: float = AUTH_CIRCUIT_BREAKER_COOLDOWN_SECONDS,
    ):
        self.provider = provider.strip().lower()
        self.model = model
        self.api_key = api_key
        self.base_url = api_base.rstrip("/") if api_base else None
        self.api_base = self.base_url
        self.api_format = api_format
        self.extra_headers = dict(extra_headers or {})
        self._omit_temperature = False
        self.litellm_model = _format_litellm_model(
            self.provider, self.model, self.api_format
        )
        self._circuit_lock = Lock()
        self._auth_circuit_threshold = max(1, int(auth_circuit_threshold))
        self._auth_circuit_cooldown_seconds = max(0.0, float(auth_circuit_cooldown_seconds))
        self._consecutive_auth_failures = 0
        self._auth_circuit_opened_at: float | None = None
        self._auth_circuit_last_status_code: int | None = None
        self._auth_circuit_last_error_type: str | None = None
        self._auth_circuit_probe_in_flight = False

    def reset_circuit_breaker(self) -> None:
        """Reset consecutive auth failure tracking and close the circuit."""
        with self._circuit_lock:
            self._consecutive_auth_failures = 0
            self._auth_circuit_opened_at = None
            self._auth_circuit_last_status_code = None
            self._auth_circuit_last_error_type = None
            self._auth_circuit_probe_in_flight = False

    def _check_auth_circuit(self) -> bool:
        with self._circuit_lock:
            if self._auth_circuit_probe_in_flight:
                status_info = (
                    f"status={self._auth_circuit_last_status_code}"
                    if self._auth_circuit_last_status_code is not None
                    else "status=auth_error"
                )
                error_type = self._auth_circuit_last_error_type or "AuthError"
                raise LLMUpstreamError(
                    (
                        f"{self._error_provider_name} auth circuit breaker half-open probe "
                        f"already in flight ({status_info}, error_type={error_type})"
                    ),
                    provider_name=self._error_provider_name,
                    retryable=False,
                    status_code=self._auth_circuit_last_status_code,
                    abort_run=True,
                )
            if self._auth_circuit_opened_at is None:
                return False
            elapsed = time.monotonic() - self._auth_circuit_opened_at
            if elapsed < self._auth_circuit_cooldown_seconds:
                status_info = (
                    f"status={self._auth_circuit_last_status_code}"
                    if self._auth_circuit_last_status_code is not None
                    else "status=auth_error"
                )
                error_type = self._auth_circuit_last_error_type or "AuthError"
                raise LLMUpstreamError(
                    (
                        f"{self._error_provider_name} auth circuit breaker open after "
                        f"{self._consecutive_auth_failures} consecutive auth failures "
                        f"({status_info}, error_type={error_type})"
                    ),
                    provider_name=self._error_provider_name,
                    retryable=False,
                    status_code=self._auth_circuit_last_status_code,
                    abort_run=True,
                )
            # Half-open after cooldown: serialize a single probe attempt.
            self._auth_circuit_opened_at = None
            self._auth_circuit_probe_in_flight = True
            self._consecutive_auth_failures = max(0, self._auth_circuit_threshold - 1)
            return True

    def _release_auth_probe(self) -> None:
        with self._circuit_lock:
            self._auth_circuit_probe_in_flight = False

    def _record_auth_success(self) -> None:
        with self._circuit_lock:
            if (
                self._consecutive_auth_failures
                or self._auth_circuit_opened_at is not None
                or self._auth_circuit_probe_in_flight
            ):
                self._consecutive_auth_failures = 0
                self._auth_circuit_opened_at = None
                self._auth_circuit_last_status_code = None
                self._auth_circuit_last_error_type = None
                self._auth_circuit_probe_in_flight = False

    def _record_auth_failure(self, exc: LLMUpstreamError) -> LLMUpstreamError:
        cause = exc.__cause__
        error_type = type(cause).__name__ if cause is not None else type(exc).__name__
        with self._circuit_lock:
            self._auth_circuit_probe_in_flight = False
            self._consecutive_auth_failures += 1
            self._auth_circuit_last_status_code = exc.status_code
            self._auth_circuit_last_error_type = error_type
            tripped = self._consecutive_auth_failures >= self._auth_circuit_threshold
            if tripped and self._auth_circuit_opened_at is None:
                self._auth_circuit_opened_at = time.monotonic()
                logger.error(
                    "Auth circuit breaker opened for provider=%s after %s consecutive auth failures "
                    "(status=%s, error_type=%s)",
                    self._error_provider_name,
                    self._consecutive_auth_failures,
                    exc.status_code,
                    error_type,
                )
        if tripped:
            exc.abort_run = True
        return exc

    @classmethod
    def from_config(cls, config: GatewayModelConfig) -> GatewayLLMClient:
        if config.provider == "gemini":
            return GeminiClient(config.api_key or "", config.model)
        if config.provider == "zhipu":
            return ZhipuClient(
                config.api_key or "",
                model=config.model,
                api_base=config.api_base or ZHIPU_OPENAI_BASE_URL,
            )
        if config.provider in {"anthropic", "claude"}:
            return AnthropicClient(
                config.api_key or "",
                config.model,
                config.api_base,
                config.extra_headers or None,
            )
        if config.provider == "custom":
            if config.api_format == "openai_responses":
                return OpenAIResponsesClient(
                    config.api_key or "", config.model, config.api_base or ""
                )
            if config.api_format in {"openai_chat_completions", "openai_chat"}:
                return OpenAIChatCompletionsClient(
                    config.api_key or "", config.model, config.api_base or ""
                )
            return AnthropicClient(
                config.api_key or "",
                config.model,
                config.api_base,
                config.extra_headers or DEFAULT_ANTHROPIC_HEADERS,
                provider="custom",
                api_format="anthropic",
            )
        return cls(
            provider=config.provider,
            model=config.model,
            api_key=config.api_key or "",
            api_base=config.api_base,
            api_format=config.api_format,
            extra_headers=config.extra_headers,
        )

    @property
    def _error_provider_name(self) -> str:
        if self.provider == "custom" and self.api_format in {
            "openai_chat_completions",
            "openai_chat",
        }:
            return "custom chat completions"
        return self.provider

    def supports_web_search(self) -> bool:
        return self.provider == "custom" and self.api_format in {
            "openai_responses",
            "openai_chat_completions",
            "openai_chat",
        }

    def _supports_images(self) -> bool:
        if self.provider in {"gemini", "anthropic", "claude"}:
            return True
        return self.provider == "custom" and self.api_format in {
            "openai_responses",
            "anthropic",
            None,
        }

    def _retry_delays(self) -> tuple[float, ...]:
        if self.provider == "custom":
            return CUSTOM_RETRY_DELAYS_SECONDS
        return RETRY_DELAYS_SECONDS

    def _request_timeout(self, value: Any, default: float) -> Any:
        """A stalled connection must not occupy a whole inference allowance."""
        seconds = _resolve_positive_timeout(value, default)
        if (
            current_window() is None or self.provider != "custom"
            or self.api_format not in {"openai_chat_completions", "openai_chat", "openai_responses"}
            or seconds <= ENRICHMENT_CONNECT_TIMEOUT_SECONDS
        ):
            return seconds
        import httpx

        return httpx.Timeout(seconds, connect=ENRICHMENT_CONNECT_TIMEOUT_SECONDS)

    async def _request_responses_text(self, prompt: str, **kwargs) -> str:
        httpx = _import_httpx()
        web_search = _consume_web_search_flag(
            kwargs,
            provider_name="custom",
            supported=True,
        )
        image_payload = _consume_image_kwargs(
            kwargs, provider_name="custom", supported=True
        )
        raw_image_urls = kwargs.pop("image_urls", None)
        extra_image_urls = [
            str(url).strip()
            for url in (raw_image_urls or ())
            if isinstance(url, str) and str(url).strip()
        ]
        headers = {
            "Authorization": f"Bearer {self.api_key}",
            "Content-Type": "application/json",
        }
        safe_prompt = sanitize_prompt_text(prompt, preserve_whitespace=True)
        input_payload: Any = safe_prompt
        if image_payload is not None or extra_image_urls:
            content_blocks: list[dict[str, Any]] = [
                {"type": "input_text", "text": safe_prompt}
            ]
            if image_payload is not None:
                content_blocks.append(
                    {
                        "type": "input_image",
                        "image_url": (
                            f"data:{image_payload['image_media_type']};base64,"
                            f"{image_payload['image_base64']}"
                        ),
                    }
                )
            for img_url in extra_image_urls:
                content_blocks.append({"type": "input_image", "image_url": img_url})
            input_payload = [{"role": "user", "content": content_blocks}]
        raw_max_output = kwargs.get("max_output_tokens")
        if raw_max_output is None:
            raw_max_output = kwargs.get("max_tokens")
        max_output_tokens = _resolve_positive_token_budget(
            raw_max_output,
            DEFAULT_CUSTOM_MAX_OUTPUT_TOKENS,
        )
        default_timeout = (
            WEB_SEARCH_CUSTOM_RESPONSE_TIMEOUT_SECONDS
            if web_search
            else DEFAULT_CUSTOM_RESPONSE_TIMEOUT_SECONDS
        )
        timeout_seconds = self._request_timeout(
            kwargs.get("timeout"),
            default_timeout,
        )
        payload: dict[str, Any] = {
            "model": self.model,
            "input": input_payload,
            "stream": False,
            "max_output_tokens": max_output_tokens,
        }
        if web_search:
            payload["tools"] = [{"type": "web_search"}]
            payload["reasoning"] = {"effort": "low"}

        record_request = _request_recorder(kwargs.get("_retry_kind"))

        async def do_request() -> str:
            started_at = time.perf_counter()
            async with httpx.AsyncClient(timeout=timeout_seconds) as client:
                record_request()
                response = await client.post(
                    f"{self.base_url}/responses",
                    headers=headers,
                    json=payload,
                )
            _log_custom_response_metadata(
                response,
                endpoint_kind="responses_web_search" if web_search else "responses",
                elapsed_ms=int((time.perf_counter() - started_at) * 1000),
            )
            response.raise_for_status()
            if current_window() is not None:
                record_gateway_cost(getattr(response, "headers", None))
                try:
                    record_usage(json.loads(response.text))
                except (TypeError, ValueError):
                    pass
            return str(response.text)

        return await _call_with_retry(
            "custom",
            do_request,
            retry_delays=CUSTOM_RETRY_DELAYS_SECONDS,
        )

    def _extract_response_text(self, text: str) -> str:
        return _extract_responses_text(text)

    async def complete_messages(
        self,
        messages: Sequence[dict[str, Any]],
        **kwargs,
    ) -> str:
        """Execute a multi-turn chat completion through LiteLLM (or Responses API)."""
        web_search = _consume_web_search_flag(
            kwargs,
            provider_name=self._error_provider_name,
            supported=self.supports_web_search(),
        )
        image_payload = _consume_image_kwargs(
            kwargs,
            provider_name=self._error_provider_name,
            supported=self._supports_images(),
        )
        raw_image_urls = kwargs.pop("image_urls", None)
        explicit_image_urls = [
            str(url).strip()
            for url in (raw_image_urls or ())
            if isinstance(url, str) and str(url).strip()
        ]
        if explicit_image_urls and not self._supports_images():
            raise LLMCapabilityError(
                f"{self._error_provider_name} client does not support image-assisted requests"
            )

        probe_acquired = self._check_auth_circuit()

        try:
            if self.api_format == "openai_responses" or web_search:
                text_parts: list[str] = []
                collected_image_urls: list[str] = list(explicit_image_urls)
                for m in messages:
                    role = m.get("role", "user").upper()
                    content = m.get("content", "")
                    if isinstance(content, list):
                        block_texts: list[str] = []
                        for block in content:
                            if not isinstance(block, dict):
                                block_texts.append(str(block))
                            elif block.get("type") == "text":
                                block_texts.append(str(block.get("text") or ""))
                            elif block.get("type") == "image_url":
                                img_val = block.get("image_url")
                                url_str = (
                                    img_val.get("url")
                                    if isinstance(img_val, dict)
                                    else img_val
                                )
                                if isinstance(url_str, str) and url_str.strip():
                                    collected_image_urls.append(url_str.strip())
                        rendered = "\n".join(part for part in block_texts if part)
                    else:
                        rendered = str(content)
                    text_parts.append(
                        f"{role}: {rendered}" if len(messages) > 1 else rendered
                    )
                flattened = "\n\n".join(text_parts)
                req_kwargs = dict(kwargs)
                if web_search:
                    req_kwargs["web_search"] = True
                if image_payload is not None:
                    req_kwargs.update(image_payload)
                if collected_image_urls:
                    req_kwargs["image_urls"] = collected_image_urls
                delays = self._retry_delays()
                for attempt in range(len(delays) + 1):
                    if attempt:
                        req_kwargs["_retry_kind"] = "empty"
                    raw_response = await self._request_responses_text(
                        flattened, **req_kwargs
                    )
                    text = _extract_responses_text(raw_response)
                    if text:
                        self._record_auth_success()
                        return text
                    if attempt < len(delays):
                        await asyncio.sleep(delays[attempt])
                        continue
                    raise LLMResponseShapeError(
                        provider_name="custom",
                        detail="missing final message text",
                        raw_response=raw_response,
                        retryable=True,
                    )

            prepared_messages = _sanitize_messages_for_transport(messages)
            if (image_payload is not None or explicit_image_urls) and prepared_messages:
                last = prepared_messages[-1]
                existing_content = last.get("content")
                if isinstance(existing_content, list):
                    content_blocks = list(existing_content)
                else:
                    content_blocks = [
                        {"type": "text", "text": str(existing_content or "")}
                    ]
                if image_payload is not None:
                    content_blocks.append(
                        {
                            "type": "image_url",
                            "image_url": {
                                "url": (
                                    f"data:{image_payload['image_media_type']};base64,"
                                    f"{image_payload['image_base64']}"
                                )
                            },
                        }
                    )
                for img_url in explicit_image_urls:
                    content_blocks.append(
                        {"type": "image_url", "image_url": {"url": img_url}}
                    )
                last["content"] = content_blocks

            litellm = _import_litellm()
            call_kwargs: dict[str, Any] = {
                "model": self.litellm_model,
                "messages": prepared_messages,
                "api_key": self.api_key,
                "max_tokens": _resolve_positive_token_budget(
                    kwargs.get("max_tokens"),
                    DEFAULT_CUSTOM_MAX_OUTPUT_TOKENS,
                ),
                "timeout": self._request_timeout(
                    kwargs.get("timeout"),
                    DEFAULT_CUSTOM_RESPONSE_TIMEOUT_SECONDS,
                ),
                "num_retries": 0,
            }
            if self.api_base:
                call_kwargs["api_base"] = self.api_base
            if self.extra_headers:
                call_kwargs["extra_headers"] = dict(self.extra_headers)
            if (
                "temperature" in kwargs
                and kwargs["temperature"] is not None
                and not self._omit_temperature
            ):
                call_kwargs["temperature"] = kwargs["temperature"]
                # Allow LiteLLM to drop unsupported params (e.g. temperature=0.0 on
                # reasoning / claude-*-5-* models that only accept default temperature).
                call_kwargs["drop_params"] = True
            if "response_format" in kwargs and kwargs["response_format"] is not None:
                call_kwargs["response_format"] = kwargs["response_format"]

            record_request = _request_recorder(kwargs.get("_retry_kind"))

            async def do_completion() -> str:
                try:
                    record_request()
                    response = await litellm.acompletion(**call_kwargs)
                except Exception as exc:
                    err_name = type(exc).__name__
                    err_text = str(exc).lower()
                    if "temperature" in call_kwargs and (
                        "unsupportedparam" in err_name.lower()
                        or "temperature" in err_text
                    ):
                        self._omit_temperature = True
                        call_kwargs.pop("temperature", None)
                        increment("retries")
                        increment("parameter_retries")
                        record_request()
                        response = await litellm.acompletion(**call_kwargs)
                    else:
                        raise
                record_usage(response, sdk_response=True)
                return _extract_completion_content(
                    response, provider_name=self._error_provider_name
                )

            text = await _call_with_retry(
                self._error_provider_name,
                do_completion,
                retry_delays=self._retry_delays(),
            )
            self._record_auth_success()
            return text
        except LLMUpstreamError as exc:
            if _is_auth_upstream_exception(exc):
                raise self._record_auth_failure(exc) from exc
            raise
        finally:
            if probe_acquired:
                self._release_auth_probe()

    async def generate(self, prompt: str, **kwargs) -> str:
        return await self.complete_messages(
            [{"role": "user", "content": prompt}], **kwargs
        )

    async def generate_json(self, prompt: str, **kwargs) -> dict[str, Any]:
        json_prompt = f"{prompt}\n\nRespond with valid JSON only, no markdown."
        text = await self.complete_messages(
            [{"role": "user", "content": json_prompt}], **kwargs
        )
        return self._extract_json(
            text,
            provider_name=self._error_provider_name,
            raw_response=text,
        )

    async def probe_web_search(self, prompt: str) -> dict[str, Any]:
        if not self.supports_web_search():
            raise LLMCapabilityError("This provider does not support web search")

        probe_acquired = self._check_auth_circuit()
        try:
            raw_response = await self._request_responses_text(prompt, web_search=True)
        except LLMUpstreamError as exc:
            if _is_auth_upstream_exception(exc):
                raise self._record_auth_failure(exc) from exc
            raise
        finally:
            if probe_acquired:
                self._release_auth_probe()
        self._record_auth_success()
        try:
            payload = json.loads(raw_response)
        except json.JSONDecodeError as exc:
            raise LLMResponseShapeError(
                provider_name="custom",
                detail="web search probe returned non-JSON output",
                raw_response=raw_response,
            ) from exc

        if not isinstance(payload, dict):
            raise LLMResponseShapeError(
                provider_name="custom",
                detail="web search probe returned a non-object JSON envelope",
                raw_response=raw_response,
            )

        raw_envelope = payload.get("response")
        response_envelope: dict[str, Any] = (
            raw_envelope if isinstance(raw_envelope, dict) else {}
        )
        output = response_envelope.get("output") or payload.get("output") or []
        if not isinstance(output, list):
            output = []
        output_types = [
            str(item.get("type") or "") for item in output if isinstance(item, dict)
        ]
        if "web_search_call" not in output_types:
            raise LLMResponseShapeError(
                provider_name="custom",
                detail="web search probe returned no web_search_call item",
                raw_response=raw_response,
            )

        final_text = _extract_responses_text(raw_response)
        if not final_text:
            raise LLMResponseShapeError(
                provider_name="custom",
                detail="web search probe returned no final message",
                raw_response=raw_response,
            )
        return {"ok": True, "output_types": output_types}


class GeminiClient(GatewayLLMClient):
    """Thin LiteLLM-backed compatibility wrapper for Google Gemini."""

    def __init__(self, api_key: str, model: str = DEFAULT_GEMINI_MODEL):
        super().__init__(provider="gemini", model=model, api_key=api_key)


class ZhipuClient(GatewayLLMClient):
    """Thin LiteLLM-backed OpenAI-compatible wrapper for Zhipu GLM."""

    def __init__(
        self,
        api_key: str,
        model: str = DEFAULT_ZHIPU_MODEL,
        api_base: str = ZHIPU_OPENAI_BASE_URL,
    ):
        super().__init__(
            provider="zhipu",
            model=model,
            api_key=api_key,
            api_base=api_base,
        )


class AnthropicClient(GatewayLLMClient):
    """Thin LiteLLM-backed compatibility wrapper for Anthropic Claude."""

    def __init__(
        self,
        api_key: str,
        model: str = DEFAULT_ANTHROPIC_MODEL,
        base_url: str | None = None,
        default_headers: dict[str, str] | None = None,
        *,
        provider: str = "anthropic",
        api_format: str | None = None,
    ):
        resolved_headers = (
            default_headers
            if default_headers is not None
            else (
                dict(DEFAULT_ANTHROPIC_HEADERS)
                if _is_custom_anthropic_proxy(provider, base_url, api_format)
                else None
            )
        )
        super().__init__(
            provider=provider,
            model=model,
            api_key=api_key,
            api_base=base_url,
            api_format=api_format,
            extra_headers=resolved_headers,
        )


class OpenAIResponsesClient(GatewayLLMClient):
    """Thin compatibility wrapper for OpenAI-compatible Responses endpoints."""

    def __init__(self, api_key: str, model: str, base_url: str):
        super().__init__(
            provider="custom",
            model=model,
            api_key=api_key,
            api_base=base_url,
            api_format="openai_responses",
        )


class OpenAIChatCompletionsClient(GatewayLLMClient):
    """Thin LiteLLM-backed Chat Completions wrapper with Responses Web Search."""

    def __init__(self, api_key: str, model: str, base_url: str):
        super().__init__(
            provider="custom",
            model=model,
            api_key=api_key,
            api_base=base_url,
            api_format="openai_chat_completions",
        )


class MockClient(LLMClient):
    """Deterministic Mock LLM client for testing."""

    model = "mock"

    async def generate(self, prompt: str, **kwargs) -> str:
        _consume_web_search_flag(kwargs, provider_name="mock", supported=False)
        _consume_image_kwargs(kwargs, provider_name="mock", supported=True)
        return "Mock LLM response for testing purposes."

    async def generate_json(self, prompt: str, **kwargs) -> dict[str, Any]:
        _consume_web_search_flag(kwargs, provider_name="mock", supported=False)
        _consume_image_kwargs(kwargs, provider_name="mock", supported=True)
        prompt_lower = prompt.lower()

        if 'items=["alpha", "beta", "gamma"]' in prompt_lower:
            return {"status": "ok", "items": ["alpha", "beta", "gamma"], "count": 3}

        if "canonical employer" in prompt_lower or "employer_kind" in prompt_lower:
            return {
                "ai_description": "Mock factual description of the employer based on hiring signals.",
                "employer_kind": "direct",
                "primary_industry_code": "technology_software",
                "confidence": 0.85,
            }

        if (
            "manual-verification" in prompt_lower
            or "manual verification" in prompt_lower
        ):
            return {
                "challenge_type": "unknown",
                "confidence": 0.5,
                "summary": "Mock manual-action analysis result.",
                "recommended_actions": [
                    "Open the verification browser and inspect the challenge."
                ],
                "should_resume": False,
            }

        if "related jobs ranking" in prompt_lower or "skill taxonomy candidate guidance" in prompt_lower:
            return {
                "summary": "Mock job insight summary.",
                "skills": [],
                "experience": {
                    "experience_level": "not_specified",
                    "experience_min_years": None,
                    "experience_max_years": None,
                    "summary": None,
                    "evidence": [],
                },
                "related_jobs": [],
                "confidence": 0.85,
            }

        if "allowed governed stable-code targets" in prompt_lower:
            target_code = next(
                (
                    line[2:].split(" | ", 1)[0].strip()
                    for line in prompt.splitlines()
                    if line.startswith("- ") and " | " in line
                ),
                None,
            )
            return {
                "classification": {
                    "decision": "select_existing" if target_code else "invalid",
                    "target_code": target_code,
                    "confidence": 0.85,
                    "reasoning": "Mock canonical classification",
                },
                "summary": "Mock job insight summary.",
                "skills": [],
                "experience": {
                    "experience_level": "not_specified",
                    "experience_min_years": None,
                    "experience_max_years": None,
                    "summary": None,
                    "evidence": [],
                },
                "confidence": 0.85,
            }

        if "status" in prompt_lower and "ok" in prompt_lower:
            return {"status": "ok"}

        if "skill" in prompt_lower or "extract" in prompt_lower:
            return {
                "skills": ["Python", "FastAPI", "PostgreSQL", "Docker"],
                "confidence": 0.9,
            }
        return {"result": "mock_response", "status": "success"}


def build_gateway_client(runtime_settings: EffectiveAIRuntimeSettings) -> LLMClient:
    """Build a ``GatewayLLMClient`` or ``MockClient`` from resolved runtime settings."""
    config = resolve_gateway_model_config(runtime_settings)
    if config.provider == "mock":
        return MockClient()
    return GatewayLLMClient.from_config(config)


def _part_content_to_litellm(
    content: Any,
    *,
    extra_image_urls: Sequence[str] = (),
) -> str | list[dict[str, Any]]:
    normalized_extras = [
        str(url).strip()
        for url in extra_image_urls
        if isinstance(url, str) and str(url).strip()
    ]
    blocks: list[dict[str, Any]] = []
    has_media = bool(normalized_extras)

    if isinstance(content, str):
        if not has_media:
            return content
        blocks.append({"type": "text", "text": content})
    elif isinstance(content, Sequence):
        for item in content:
            if isinstance(item, str):
                blocks.append({"type": "text", "text": item})
            elif isinstance(item, dict) and item.get("type") == "image_url":
                has_media = True
                blocks.append(dict(item))
            elif hasattr(item, "url") and isinstance(getattr(item, "url", None), str):
                has_media = True
                blocks.append(
                    {"type": "image_url", "image_url": {"url": str(item.url).strip()}}
                )
            elif hasattr(item, "data") and isinstance(
                getattr(item, "data", None), (bytes, bytearray)
            ):
                has_media = True
                media_type = (
                    str(getattr(item, "media_type", None) or "image/png").strip()
                    or "image/png"
                )
                encoded = base64.b64encode(bytes(item.data)).decode("ascii")
                blocks.append(
                    {
                        "type": "image_url",
                        "image_url": {"url": f"data:{media_type};base64,{encoded}"},
                    }
                )
            else:
                blocks.append({"type": "text", "text": str(item)})
    else:
        text = str(content)
        if not has_media:
            return text
        blocks.append({"type": "text", "text": text})

    for img_url in normalized_extras:
        blocks.append({"type": "image_url", "image_url": {"url": img_url}})

    if not has_media:
        return "\n".join(str(b.get("text") or "") for b in blocks)
    return blocks


def _pydantic_messages_to_litellm(
    messages: Sequence[ModelMessage],
    info: AgentInfo,
    *,
    image_urls: Sequence[str] | None = None,
    fold_system_into_user: bool = False,
    cache_system_prompt: bool = False,
) -> list[dict[str, Any]]:
    system_blocks: list[str] = []
    chat_messages: list[dict[str, Any]] = []
    pending_image_urls = [
        str(url).strip()
        for url in (image_urls or ())
        if isinstance(url, str) and str(url).strip()
    ]

    if info.instructions:
        system_blocks.append(info.instructions)

    for message in messages:
        if isinstance(message, ModelRequest):
            for part in message.parts:
                if isinstance(part, SystemPromptPart):
                    if part.content:
                        system_blocks.append(str(part.content))
                elif isinstance(part, RetryPromptPart):
                    chat_messages.append(
                        {"role": "user", "content": part.model_response()}
                    )
                elif isinstance(part, UserPromptPart):
                    extra_urls = pending_image_urls if pending_image_urls else ()
                    pending_image_urls = []
                    chat_messages.append(
                        {
                            "role": "user",
                            "content": _part_content_to_litellm(
                                part.content,
                                extra_image_urls=extra_urls,
                            ),
                        }
                    )
        elif isinstance(message, ModelResponse):
            text_parts = [
                part.content for part in message.parts if isinstance(part, TextPart)
            ]
            if text_parts:
                chat_messages.append(
                    {"role": "assistant", "content": "\n".join(text_parts)}
                )

    result: list[dict[str, Any]] = []
    if system_blocks:
        combined_system = "\n\n".join(system_blocks)
        if fold_system_into_user:
            folded = False
            for msg in chat_messages:
                if msg.get("role") != "user":
                    continue
                existing = msg.get("content")
                if isinstance(existing, list):
                    msg["content"] = [
                        {"type": "text", "text": combined_system},
                        *existing,
                    ]
                else:
                    msg["content"] = f"{combined_system}\n\n{existing or ''}"
                folded = True
                break
            if not folded:
                chat_messages.insert(0, {"role": "user", "content": combined_system})
        elif cache_system_prompt:
            result.append(
                {
                    "role": "system",
                    "content": [
                        {
                            "type": "text",
                            "text": combined_system,
                            "cache_control": {"type": "ephemeral"},
                        }
                    ],
                }
            )
        else:
            result.append({"role": "system", "content": combined_system})
    result.extend(chat_messages)
    return result


async def run_structured_output[T: BaseModel](
    output_type: type[T],
    prompt: str,
    *,
    runtime_config: EffectiveAIRuntimeSettings | GatewayModelConfig | None = None,
    client: Any = None,
    system_prompt: str | None = None,
    max_retries: int = 2,
    web_search: bool = False,
    image_urls: Sequence[str] | None = None,
    validator: Callable[[T], T | None] | None = None,
    scope: str = "jobs",
    temperature: float | None = None,
    cache_system_prompt: bool = False,
) -> T:
    """Run strict Pydantic v2 structured output extraction with PydanticAI retries.

    - Live ``GatewayLLMClient`` instances run through ``pydantic_ai.Agent`` with
      ``PromptedOutput(output_type)`` so malformed JSON or schema/domain
      validation errors automatically retry with corrective feedback.
    - Injected test doubles / ``MockClient`` invoke ``generate_json`` directly
      and validate against ``output_type`` without adding hidden extra calls.
    """
    normalized_image_urls = [
        str(url).strip()
        for url in (image_urls or ())
        if isinstance(url, str) and str(url).strip()
    ]
    resolved_client = client
    if resolved_client is None:
        if isinstance(runtime_config, GatewayModelConfig):
            resolved_client = (
                MockClient()
                if runtime_config.provider == "mock"
                else GatewayLLMClient.from_config(runtime_config)
            )
        elif runtime_config is not None:
            resolved_client = build_gateway_client(runtime_config)
        else:
            from app.ai.llm_client import resolve_current_llm_runtime

            resolved_client, _runtime = await run_in_threadpool(
                resolve_current_llm_runtime, scope
            )

    if isinstance(resolved_client, GatewayLLMClient) or callable(
        getattr(resolved_client, "complete_messages", None)
    ):
        last_validator_error: list[Exception] = []
        last_retry_parts: list[RetryPromptPart] = []
        last_raw_text: list[str] = []
        fold_system = _is_custom_anthropic_proxy(
            getattr(resolved_client, "provider", None),
            getattr(resolved_client, "api_base", None),
            getattr(resolved_client, "api_format", None),
        )
        use_system_cache = bool(
            cache_system_prompt and _is_official_anthropic_client(resolved_client)
        )
        accepts_temperature = isinstance(resolved_client, GatewayLLMClient)
        if not accepts_temperature and temperature is not None:
            try:
                sig = inspect.signature(resolved_client.complete_messages)
                accepts_temperature = "temperature" in sig.parameters or any(
                    param.kind == inspect.Parameter.VAR_KEYWORD
                    for param in sig.parameters.values()
                )
            except (TypeError, ValueError):
                accepts_temperature = False

        async def _model_fn(
            messages: list[ModelMessage], info: AgentInfo
        ) -> ModelResponse:
            last_validator_error.clear()
            for message in messages:
                if isinstance(message, ModelRequest):
                    for part in message.parts:
                        if isinstance(part, RetryPromptPart):
                            last_retry_parts.append(part)
            chat_messages = _pydantic_messages_to_litellm(
                messages,
                info,
                image_urls=normalized_image_urls or None,
                fold_system_into_user=fold_system,
                cache_system_prompt=use_system_cache,
            )
            complete_kwargs: dict[str, Any] = {"web_search": web_search}
            if temperature is not None and accepts_temperature:
                complete_kwargs["temperature"] = temperature
            if last_raw_text and isinstance(resolved_client, GatewayLLMClient):
                # A new turn in this structured extraction repairs an earlier
                # response. A separate search or generation starts its own run.
                complete_kwargs["_retry_kind"] = "validation"
            raw_text = await resolved_client.complete_messages(
                chat_messages,
                **complete_kwargs,
            )
            cleaned = _normalize_structured_json_text(
                raw_text, output_type=output_type
            )
            last_raw_text[:] = [cleaned]
            return ModelResponse(parts=[TextPart(cleaned)])

        agent: Agent[None, T] = Agent(
            model=FunctionModel(_model_fn),
            output_type=PromptedOutput(output_type),
            system_prompt=system_prompt or (),
            retries=max_retries,
        )

        if validator is not None:

            @agent.output_validator
            def _domain_validate(result: T) -> T:
                try:
                    updated = validator(result)
                except Exception as exc:
                    last_validator_error.clear()
                    last_validator_error.append(exc)
                    raise ModelRetry(str(exc)) from exc
                return result if updated is None else updated

        try:
            run_result = await agent.run(prompt)
            return run_result.output
        except UnexpectedModelBehavior as exc:
            if last_validator_error:
                raise last_validator_error[-1] from exc
            provider_name = getattr(
                resolved_client, "_error_provider_name", "gateway"
            )
            last_raw = last_raw_text[-1] if last_raw_text else None
            detail = _summarize_structured_output_failure(
                exc,
                last_retry_parts,
                output_type,
                last_raw,
            )
            raise LLMResponseFormatError(
                provider_name=provider_name,
                raw_response=last_raw if last_raw is not None else str(exc),
                extracted_text=last_raw or "",
                detail=detail,
            ) from exc

    # Injected test double / MockClient path: single call + strict validation.
    generate_json = getattr(resolved_client, "generate_json", None)
    if not callable(generate_json):
        raise LLMCapabilityError(
            "Configured client does not support structured JSON output"
        )
    call_kwargs: dict[str, Any] = {}
    if web_search:
        call_kwargs["web_search"] = True
    if normalized_image_urls:
        try:
            sig = inspect.signature(generate_json)
            accepts_image_urls = "image_urls" in sig.parameters or any(
                param.kind == inspect.Parameter.VAR_KEYWORD
                for param in sig.parameters.values()
            )
        except (TypeError, ValueError):
            accepts_image_urls = False
        if accepts_image_urls:
            call_kwargs["image_urls"] = normalized_image_urls
    raw_payload = await generate_json(prompt, **call_kwargs)
    if isinstance(raw_payload, str):
        raw_payload = _extract_json_payload(
            raw_payload,
            provider_name=getattr(resolved_client, "_error_provider_name", "gateway"),
            raw_response=raw_payload,
            output_type=output_type,
        )
    else:
        unwrapped = _unwrap_json_object(raw_payload, output_type=output_type)
        if unwrapped is not None:
            raw_payload = unwrapped
    validated = output_type.model_validate(raw_payload)
    if validator is not None:
        updated = validator(validated)
        if updated is not None:
            validated = updated
    return validated


__all__ = [
    "AUTH_CIRCUIT_BREAKER_THRESHOLD",
    "CUSTOM_RETRY_DELAYS_SECONDS",
    "DEFAULT_ANTHROPIC_HEADERS",
    "DEFAULT_ANTHROPIC_MODEL",
    "DEFAULT_CUSTOM_MAX_OUTPUT_TOKENS",
    "MAX_OUTPUT_TOKEN_BUDGET",
    "DEFAULT_CUSTOM_RESPONSE_TIMEOUT_SECONDS",
    "DEFAULT_GEMINI_MODEL",
    "DEFAULT_ZHIPU_MODEL",
    "RATE_LIMIT_RETRY_DELAYS_SECONDS",
    "RETRY_DELAYS_SECONDS",
    "WEB_SEARCH_CUSTOM_RESPONSE_TIMEOUT_SECONDS",
    "ZHIPU_OPENAI_BASE_URL",
    "AnthropicClient",
    "GatewayLLMClient",
    "GatewayModelConfig",
    "GeminiClient",
    "LLMCapabilityError",
    "LLMClient",
    "LLMProfileNotReadyError",
    "LLMResponseFormatError",
    "LLMResponseShapeError",
    "LLMUpstreamError",
    "MockClient",
    "OpenAIChatCompletionsClient",
    "OpenAIResponsesClient",
    "ZhipuClient",
    "_call_with_retry",
    "_consume_image_kwargs",
    "_consume_web_search_flag",
    "_extract_json_payload",
    "_extract_responses_text",
    "_import_httpx",
    "_import_litellm",
    "_safe_raw_response_preview",
    "build_gateway_client",
    "resolve_gateway_model_config",
    "run_structured_output",
    "safe_llm_error_message",
    "sanitize_prompt_text",
]
