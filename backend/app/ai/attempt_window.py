"""One interactive run's provider cooldown. No requests or payloads are retained."""
from __future__ import annotations

import asyncio
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
import math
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


def record_usage(response: Any) -> None:
    """Capture numerical usage only. Absent provider figures stay unknown."""
    usage = _field(response, "usage")
    if usage is None:
        return
    for key, fallback in (("input_tokens", "prompt_tokens"), ("output_tokens", "completion_tokens")):
        value = _field(usage, key)
        if value is None:
            value = _field(usage, fallback)
        if type(value) is int and value >= 0:
            increment("input_tokens" if key == "input_tokens" else "output_tokens", value)
            increment("input_reports" if key == "input_tokens" else "output_reports")
    details = _field(usage, "prompt_tokens_details") or _field(usage, "input_tokens_details")
    cached = _field(details, "cached_tokens")
    if type(cached) is int and cached > 0:
        increment("cached_tokens", cached)
