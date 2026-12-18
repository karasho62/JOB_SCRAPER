"""Shared detail-page block, redirect, and soft-404 guards for HK board connectors."""

from __future__ import annotations

import re

from app.sources.connectors.base import SourceBlockedError, clean_text, detect_waf_or_block

_CHALLENGE_BODY_MARKERS: tuple[str, ...] = (
    "just a moment",
    "cf-browser-verification",
    "cf_chl_opt",
    "challenge-platform",
    "px-captcha",
    "geo.captcha-delivery.com",
    "datadome",
    "verify you are human",
    "are you a robot",
    "attention required! | cloudflare",
    "access to this page has been denied",
    "enable javascript and cookies to continue",
)

_ERROR_HEADING_RE = re.compile(
    r"\b(?:404|410|not\s+found|page\s+not\s+found|job\s+not\s+found|no\s+longer\s+available|"
    r"expired|log\s*in|sign\s*in|scheduled\s+maintenance|under\s+maintenance|"
    r"service\s+unavailable|temporarily\s+unavailable|access\s+denied|server\s+error)\b"
    r"|已過期|找不到|不存在",
    re.IGNORECASE,
)

_SOFT_404_BODY_MARKERS: tuple[str, ...] = (
    "this job is no longer available",
    "this job posting has expired",
    "this job advertisement has expired",
    "job has been closed",
    "job is no longer active",
    "page not found",
    "couldn't find the page",
    "could not find the page",
    "log in to wellfound",
    "sign in to continue",
    "此職位已過期",
    "職位已經過期",
)


def contains_block_challenge_markers(text: str | None) -> str | None:
    """Return the matching WAF/CAPTCHA/challenge marker if present in text."""
    if not text:
        return None
    lowered = text.lower()
    for marker in _CHALLENGE_BODY_MARKERS:
        if marker in lowered:
            return marker
    return None


def raise_if_blocked_html(
    raw_html: str | None,
    *,
    source_site: str,
    source_url: str,
    status_code: int = 200,
) -> None:
    """Raise SourceBlockedError if HTML represents a WAF/CAPTCHA block of any size."""
    body = raw_html or ""
    blocked = detect_waf_or_block(
        source_site=source_site,
        status_code=status_code,
        url=source_url,
        body=body,
    )
    if blocked is not None:
        raise blocked
    marker = contains_block_challenge_markers(body[:60000])
    if marker is not None:
        raise SourceBlockedError(
            f"{source_site} returned an access challenge page ({marker})",
            source_site=source_site,
            classification="waf_challenge",
            blocked_url=source_url,
            http_status=status_code,
            evidence={"marker": marker, "http_status": status_code},
        )


def is_error_or_expired_heading(text: str | None) -> bool:
    """Return True if a heading/title looks like a 404/login/expired/maintenance banner."""
    cleaned = clean_text(text)
    if not cleaned:
        return False
    return bool(_ERROR_HEADING_RE.search(cleaned))


def has_soft_404_body(text: str | None) -> bool:
    """Return True if extracted page text indicates an expired/404/login-gated page."""
    if not text:
        return False
    lowered = text.lower()
    return any(marker in lowered for marker in _SOFT_404_BODY_MARKERS)
