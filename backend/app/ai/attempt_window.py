"""One interactive run's provider cooldown. No requests or payloads are retained."""
from __future__ import annotations

import asyncio
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from email.utils import parsedate_to_datetime
import math
import re
import time
from typing import Any

from app.utils.run_metrics import increment, timed


def server_wait(exc: Exception) -> float | None:
    explicit = getattr(exc, "retry_after_seconds", None)
    if isinstance(explicit, (float, int)) and not isinstance(explicit, bool):
        if math.isfinite(explicit) and explicit > 0:
            return float(explicit)
    return retry_after_seconds(getattr(getattr(exc, "response", None), "headers", None))


def retry_after_seconds(headers: Mapping[str, str] | None) -> float | None:
    """Parse either form of Retry-After without keeping the response or its body."""
    if not headers:
        return None
    value = headers.get("retry-after") or headers.get("Retry-After")
    if value is None:
        return None
    try:
        delay = float(str(value).strip())
    except ValueError:
        try:
            deadline = parsedate_to_datetime(str(value))
            delay = (deadline - datetime.now(UTC)).total_seconds()
        except (ValueError, OverflowError, TypeError):
            return None
    return delay if math.isfinite(delay) and delay > 0 else None


@dataclass
class AttemptWindow:
    """Shared only by concurrent coroutines in one execution, never across tenants."""

    next_attempt: float = 0.0
    failures: int = 0
    strict_auth: bool = False
    blocked: str | None = None
    retry_after: float = 0.0

    def defer(self, seconds: float) -> None:
        self.next_attempt = max(self.next_attempt, time.monotonic() + seconds)
        if seconds > 30:
            # Do not occupy a process or truncate a provider's long Retry-After.
            self.retry_after = max(self.retry_after, seconds)
            self.blocked = "provider_cooldown"

    def failed(self, reason: str) -> None:
        self.failures += 1
        if self.strict_auth and reason == "authentication":
            self.blocked = reason
        elif self.failures >= 3 and not self.blocked:
            self.blocked = reason

    async def wait(self) -> None:
        while not self.blocked and (delay := self.next_attempt - time.monotonic()) > 0:
            with timed("retry_wait"):
                await asyncio.sleep(delay)


_active: ContextVar[AttemptWindow | None] = ContextVar("provider_attempt_window", default=None)


def current_window() -> AttemptWindow | None:
    return _active.get()


@contextmanager
def provider_window() -> Iterator[AttemptWindow]:
    window = AttemptWindow()
    token = _active.set(window)
    try:
        yield window
    finally:
        _active.reset(token)


def _field(obj: Any, key: str) -> Any:
    return obj.get(key) if isinstance(obj, Mapping) else getattr(obj, key, None)


def record_gateway_cost(headers: Any) -> None:
    """Accept only an unambiguous upstream USD receipt. Never use a local price estimate."""
    if not isinstance(headers, Mapping):
        return
    values = [
        value for key, value in headers.items()
        if isinstance(key, str) and key.lower() == "x-litellm-response-cost"
    ]
    if len(values) != 1 or not isinstance(values[0], str) or len(values[0]) > 64:
        return
    raw = values[0].strip()
    if not re.fullmatch(r"[0-9]+(?:\.[0-9]+)?(?:[eE][+-]?[0-9]{1,3})?", raw):
        return
    try:
        cost = Decimal(raw)
        # Keep the counters integral and bounded. Never round a positive
        # sub-nanodollar receipt down to an apparent zero cost.
        if cost > 10000 or (cost and cost < Decimal("1e-9")):
            return
        nanos = int((cost * 1_000_000_000).to_integral_value())
    except InvalidOperation:
        return
    increment("gateway_cost_reports")
    increment("gateway_cost_nanos", nanos)


def record_usage(response: Any, *, sdk_response: bool = False) -> None:
    """Capture numerical usage only. Absent provider figures stay unknown."""
    if sdk_response:
        hidden = getattr(response, "_hidden_params", None)
        if isinstance(hidden, Mapping):
            record_gateway_cost(hidden.get("headers"))
    usage = _field(response, "usage")
    if usage is None:
        return
    for key, fallback in (("input_tokens", "prompt_tokens"), ("output_tokens", "completion_tokens")):
        value = _field(usage, key)
        if value is None:
            value = _field(usage, fallback)
        # LiteLLM normalizes missing usage fields to zero. Only an explicit
        # raw Responses API field distinguishes zero from an absent report.
        if type(value) is int and 0 <= value <= 2**31 - 1 and (value or not sdk_response):
            increment("input_tokens" if key == "input_tokens" else "output_tokens", value)
            increment("input_reports" if key == "input_tokens" else "output_reports")
    details = _field(usage, "prompt_tokens_details") or _field(usage, "input_tokens_details")
    cached = _field(details, "cached_tokens")
    if type(cached) is int and 0 < cached <= 2**31 - 1:
        increment("cached_tokens", cached)
