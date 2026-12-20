"""Cooperative waits on the Playwright thread that owns the page."""

from collections.abc import Callable, Mapping
from typing import Any


def challenge_headers(response: Any) -> dict[str, str]:
    """Keep only the explicit verification indicator, never cookies or page content."""
    headers = getattr(response, "headers", None)
    if not isinstance(headers, Mapping):
        all_headers = getattr(response, "all_headers", None)
        headers = all_headers() if callable(all_headers) else None
    return explicit_challenge(headers)


def explicit_challenge(headers: Any) -> dict[str, str]:
    if isinstance(headers, Mapping):
        for name, value in headers.items():
            if str(name).lower() == "cf-mitigated" and str(value).strip().lower() == "challenge":
                return {"cf-mitigated": "challenge"}
    return {}


def wait_for_page(
    page: Any,
    cancellation_token: Any,
    timeout_ms: int,
    *,
    ready: Callable[[], bool] | None = None,
    poll_interval_ms: int = 100,
) -> None:
    """Poll the DOM frequently without hitting the database on every frame."""
    remaining = max(int(timeout_ms), 0)
    check_interval = 500 if ready is not None else 1000
    step = max(25, int(poll_interval_ms)) if ready is not None else check_interval
    until_check = 0
    stopped = getattr(cancellation_token, "is_cancelled", None)
    while remaining > 0:
        if until_check <= 0 or (callable(stopped) and stopped()):
            cancellation_token.raise_if_cancelled()
            until_check = check_interval
        if ready is not None and ready():
            if until_check < check_interval:
                cancellation_token.raise_if_cancelled()
            return
        delay = min(remaining, step, until_check)
        page.wait_for_timeout(delay)
        remaining -= delay
        until_check -= delay
    cancellation_token.raise_if_cancelled()


def wait_for_attachment(page: Any, cancellation_token: Any) -> None:
    """An operator tab is usually already interactive when CDP connects."""
    def ready() -> bool:
        try:
            return page.evaluate("() => document.readyState !== 'loading'") is True
        except Exception:
            # Navigation can replace the execution context during attachment.
            return False

    wait_for_page(page, cancellation_token, 1500, ready=ready)
