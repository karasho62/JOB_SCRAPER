from __future__ import annotations

from collections.abc import Mapping
from typing import Literal
from urllib.parse import urlsplit

from app.scraper.access_block import (
    PublicAccessEvidence,
    classify_public_access_evidence,
)

_AUTHWALL_URL_PATHS: tuple[str, ...] = (
    "/authwall",
    "/uas/login",
    "/login",
    "/checkpoint/challenge",
    "/checkpoint/lg/sign-in",
)

_AUTHWALL_HTML_MARKERS: tuple[str, ...] = (
    "authwall",
    "auth_wall",
    "sign in to linkedin",
    "join linkedin",
    "session_redirect",
    "/uas/login",
    "/checkpoint/challenge",
    "security verification",
)

_SEARCH_GUEST_DOM_MARKERS: tuple[str, ...] = (
    "base-search-card",
    "urn:li:jobposting:",
    "job-search-card",
)

_DETAIL_GUEST_DOM_MARKERS: tuple[str, ...] = (
    "show-more-less-html__markup",
    "description__text",
    "top-card-layout__title",
    "topcard__title",
    "urn:li:jobposting:",
)


def _has_expected_guest_dom(
    html_lower: str,
    *,
    kind: Literal["search", "detail"],
) -> bool:
    markers = (
        _SEARCH_GUEST_DOM_MARKERS if kind == "search" else _DETAIL_GUEST_DOM_MARKERS
    )
    return any(marker in html_lower for marker in markers)


def classify_linkedin_guest_response(
    status_code: int | None,
    final_url: str | None,
    html: str | None,
    *,
    kind: Literal["search", "detail"] = "search",
    start_offset: int = 0,
    headers: Mapping[str, str] | None = None,
) -> PublicAccessEvidence | None:
    """Classify LinkedIn guest endpoint responses for access blocks, authwalls, or empty-DOM anomalies.

    A missing guest DOM alone does not prove an access restriction.
    An empty response at a positive search offset can mark the end of results.
    """

    normalized_status = (
        status_code
        if isinstance(status_code, int) and not isinstance(status_code, bool)
        else None
    )
    normalized_url = str(final_url or "").strip() or None
    html_text = str(html or "")
    html_lower = html_text.lower()

    if normalized_status in {403, 429, 999} or (headers and headers.get("cf-mitigated")):
        positive = classify_public_access_evidence(
            status_code=normalized_status, final_url=normalized_url, text=html_text, headers=headers,
        )
        if positive is not None and positive.classification in {"waf_challenge", "source_blocked"}:
            return positive
    if normalized_status == 429:
        return PublicAccessEvidence(
            classification="ip_blocked",
            status_code=429,
            final_url=normalized_url,
            reason="http_status_429",
        )

    if normalized_status == 999:
        return PublicAccessEvidence(
            classification="ip_blocked",
            status_code=999,
            final_url=normalized_url,
            reason="http_status_999",
        )

    if normalized_status == 403:
        return PublicAccessEvidence(
            classification="access_denied",
            status_code=403,
            final_url=normalized_url,
            reason="http_status_403",
        )

    url_path = ""
    if normalized_url:
        try:
            url_path = urlsplit(normalized_url).path.lower()
        except ValueError:
            url_path = normalized_url.lower()

    if any(path_marker in url_path for path_marker in _AUTHWALL_URL_PATHS):
        return PublicAccessEvidence(
            classification="waf_challenge",
            status_code=normalized_status,
            final_url=normalized_url,
            reason="linkedin_authwall",
        )

    has_guest_dom = _has_expected_guest_dom(html_lower, kind=kind)
    if not has_guest_dom and any(
        marker in html_lower for marker in _AUTHWALL_HTML_MARKERS
    ):
        return PublicAccessEvidence(
            classification="waf_challenge",
            status_code=normalized_status,
            final_url=normalized_url,
            reason="linkedin_authwall",
        )

    generic_evidence = classify_public_access_evidence(
        status_code=normalized_status,
        final_url=normalized_url,
        text=html_text,
    )
    if generic_evidence is not None:
        return generic_evidence

    if normalized_status == 200 and not has_guest_dom:
        if kind == "search" and int(start_offset or 0) > 0:
            return None
        reason = (
            "linkedin_empty_markup"
            if not html_text.strip()
            else "linkedin_missing_guest_dom"
        )
        return PublicAccessEvidence(
            classification="content_anomaly",
            status_code=200,
            final_url=normalized_url,
            reason=reason,
        )

    return None
