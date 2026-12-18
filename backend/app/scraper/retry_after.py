"""Server-directed delays shared by the workers of a single crawl."""

import asyncio
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from email.utils import parsedate_to_datetime
from threading import Lock
import time

import httpx


def retry_after_seconds(value: str | None, *, now: datetime | None = None) -> float | None:
    raw = (value or "").strip()
    if not raw:
        return None
    if raw.isascii() and raw.isdecimal():
        # float avoids constructing an unbounded integer on a bad header.
        try:
            return float(raw)
        except (ValueError, OverflowError):
            return float("inf")
    try:
        date = parsedate_to_datetime(raw)
        if not date.tzinfo:
            date = date.replace(tzinfo=UTC)
        return max(0.0, (date - (now or datetime.now(UTC))).total_seconds())
    except (TypeError, ValueError, OverflowError):
        return None


def manual_retry_deadline(action: Mapping) -> datetime | None:
    """Only expose the site deadline from worker evidence, never the raw headers."""
    evidence = action.get("evidence")
    value = evidence.get("retry_after_utc") if isinstance(evidence, Mapping) else None
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value)
        return parsed.astimezone(UTC) if parsed.tzinfo is not None else None
    except (ValueError, OverflowError):
        return None


def server_wait_message(action: Mapping) -> str | None:
    until = manual_retry_deadline(action)
    if until is not None and until > datetime.now(UTC):
        return f"The source requested a pause. Retry after {until.isoformat()}."
    return None


class RetryAfterTooLong(RuntimeError):
    """An active worker must stop instead of ignoring an excessive wait."""


class RetryWindow:
    """A server can extend the wait while a sibling request is asleep."""

    def __init__(self, source: str) -> None:
        self.source = source
        self._lock = Lock()
        self._until = 0.0

    def defer(self, seconds: float) -> None:
        with self._lock:
            self._until = max(self._until, time.monotonic() + seconds)

    def remaining(self) -> float:
        with self._lock:
            return max(0.0, self._until - time.monotonic())

    def resume_deadline(self) -> str | None:
        """Persist an absolute time so an operator pause counts towards the wait."""
        seconds = self.remaining()
        if not seconds:
            return None
        try:
            deadline = datetime.now(UTC) + timedelta(seconds=seconds)
        except OverflowError:
            deadline = datetime.max.replace(tzinfo=UTC)
        return deadline.isoformat()

    def restore_deadline(self, value: str | None) -> None:
        if not value:
            return
        try:
            parsed = datetime.fromisoformat(str(value).strip())
        except (TypeError, ValueError, OverflowError):
            return
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=UTC)
        self.defer((parsed - datetime.now(UTC)).total_seconds())

    def observe(self, value: str | None) -> None:
        seconds = retry_after_seconds(value)
        if seconds:
            self.defer(seconds)

    async def before_request(self, _request: httpx.Request) -> None:
        await self.wait()

    async def after_response(self, response: httpx.Response) -> None:
        self.observe(response.headers.get("retry-after"))

    def watch(self, client: httpx.AsyncClient) -> None:
        # HTTPX invokes these for each hop, including automatic redirects and
        # connector-internal page requests. The flow owns the client lifetime.
        client.event_hooks["request"].append(self.before_request)
        client.event_hooks["response"].insert(0, self.after_response)

    async def wait(self) -> None:
        while True:
            remaining = self.remaining()
            if remaining <= 0:
                return
            if remaining > 3600:
                # Keep a bad header from parking a worker indefinitely. End
                # this run instead of retrying before the server permits it.
                raise RetryAfterTooLong(
                    f"{self.source} requested a wait over one hour. Retry this run later."
                )
            await asyncio.sleep(remaining)
