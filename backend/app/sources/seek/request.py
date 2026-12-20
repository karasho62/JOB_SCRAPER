from __future__ import annotations

import re
from typing import Any, cast
from urllib.parse import urlencode

import httpx

from app.scraper.access_block import classify_public_access_evidence
from app.scraper.manual_action import build_session_recovery_manual_action
from app.sources.vacancy_url import VacancyRedirectError, same_vacancy
from app.sources.seek.config import (
    JOBSDB_HK_CONFIG,
    SeekSiteConfig,
    get_seek_site_config,
)

SEEK_LISTING_PAGE_SIZE = 32
_TITLE_RE = re.compile(r"<title[^>]*>(.*?)</title>", re.IGNORECASE | re.DOTALL)


def build_seek_search_params(
    classification_id: int | str,
    *,
    site_config: SeekSiteConfig | str = JOBSDB_HK_CONFIG,
    page: int = 1,
    page_size: int = SEEK_LISTING_PAGE_SIZE,
) -> dict[str, int | str]:
    """Build the authoritative SEEK APAC v5 listing search query parameters."""
    config = get_seek_site_config(site_config)
    try:
        native_id = int(classification_id)
        normalized_page = int(page)
        normalized_page_size = int(page_size)
    except (TypeError, ValueError) as exc:
        raise ValueError(
            "SEEK classification, page, and page size must be integers"
        ) from exc
    if native_id <= 0 or normalized_page <= 0 or normalized_page_size <= 0:
        raise ValueError(
            "SEEK classification, page, and page size must be positive"
        )
    return {
        "siteKey": config.site_key,
        "sourcesystem": "houston",
        "classification": native_id,
        "pageSize": normalized_page_size,
        "page": normalized_page,
        "locale": config.locale,
        "sortmode": "ListedDate",
    }


def build_seek_search_url(
    classification_id: int | str,
    *,
    site_config: SeekSiteConfig | str = JOBSDB_HK_CONFIG,
    page: int = 1,
    page_size: int = SEEK_LISTING_PAGE_SIZE,
) -> str:
    """Build the full SEEK APAC v5 listing search URL."""
    config = get_seek_site_config(site_config)
    params = build_seek_search_params(
        classification_id,
        site_config=config,
        page=page,
        page_size=page_size,
    )
    return f"{config.listing_api_url}?{urlencode(params)}"


def build_seek_request_headers(
    site_config: SeekSiteConfig | str = JOBSDB_HK_CONFIG,
    *,
    accept: str = "application/json, text/plain, */*",
) -> dict[str, str]:
    """Build standard HTTP request headers for one SEEK APAC site."""
    config = get_seek_site_config(site_config)
    origin = config.base_url.rstrip("/")
    return {
        "Accept": accept,
        "Accept-Language": config.accept_language,
        "Origin": origin,
        "Referer": f"{origin}/",
    }


def _extract_html_title(text: str) -> str | None:
    match = _TITLE_RE.search(text or "")
    if not match:
        return None
    return " ".join(match.group(1).split()) or None


def _is_valid_seek_2xx_payload(
    response: httpx.Response,
    *,
    site_config: SeekSiteConfig,
    stage: str,
) -> bool:
    if not (200 <= response.status_code < 300):
        return False
    if stage == "listing":
        try:
            payload = response.json()
        except Exception:  # noqa: BLE001
            return False
        return isinstance(payload, dict) and isinstance(payload.get("data"), list)
    if stage == "detail":
        from app.sources.seek.parsers import parse_seek_detail_page

        match = re.search(r"/job/(\d+)", str(response.url or ""))
        parsed = parse_seek_detail_page(
            response.text or "",
            job_id=match.group(1) if match else "0",
            site_config=site_config,
        )
        return bool(
            parsed
            and (
                parsed.get("title")
                or parsed.get("description_html")
                or parsed.get("advertiser_name")
            )
        )
    return False


def raise_if_seek_access_blocked(
    response: httpx.Response,
    *,
    site_config: SeekSiteConfig | str = JOBSDB_HK_CONFIG,
    stage: str,
) -> None:
    """Classify block/challenge pages via access_block.py and raise ManualActionRequiredError."""
    config = get_seek_site_config(site_config)
    content_type = str(response.headers.get("content-type") or "").lower()
    skip_body_fallback = (
        "application/json" in content_type and response.status_code < 400
    ) or _is_valid_seek_2xx_payload(response, site_config=config, stage=stage)
    body_text = "" if skip_body_fallback else (response.text or "")[:8192]
    evidence = classify_public_access_evidence(
        status_code=response.status_code,
        final_url=str(response.url),
        title=_extract_html_title(body_text) if body_text else None,
        text=body_text,
        headers=response.headers,
    )
    if evidence is not None:
        raise build_session_recovery_manual_action(
            source_site=config.source_site,
            stage=stage,
            blocked_url=str(response.url),
            referer=f"{config.base_url.rstrip('/')}/",
            classification=evidence.classification,
            evidence=evidence.to_payload(),
        )


async def fetch_seek_listing_page(
    classification_id: int | str,
    *,
    site_config: SeekSiteConfig | str = JOBSDB_HK_CONFIG,
    page: int = 1,
    page_size: int = SEEK_LISTING_PAGE_SIZE,
    client: httpx.AsyncClient | None = None,
    timeout: float = 30.0,
) -> dict[str, Any]:
    """Fetch one SEEK APAC listing API page over standard httpx."""
    config = get_seek_site_config(site_config)
    params = build_seek_search_params(
        classification_id,
        site_config=config,
        page=page,
        page_size=page_size,
    )
    headers = build_seek_request_headers(
        config, accept="application/json, text/plain, */*"
    )
    should_close = client is None
    active_client = client or httpx.AsyncClient(timeout=timeout, trust_env=False)
    try:
        response = await active_client.get(
            config.listing_api_url,
            params=params,
            headers=headers,
        )
        raise_if_seek_access_blocked(response, site_config=config, stage="listing")
        response.raise_for_status()
        return cast(dict[str, Any], response.json())
    finally:
        if should_close:
            await active_client.aclose()


async def fetch_seek_detail_html(
    job_id: str | int,
    *,
    site_config: SeekSiteConfig | str = JOBSDB_HK_CONFIG,
    client: httpx.AsyncClient | None = None,
    timeout: float = 30.0,
) -> str:
    """Fetch one SEEK APAC job detail page HTML over standard httpx."""
    config = get_seek_site_config(site_config)
    url = config.job_detail_url(job_id)
    headers = build_seek_request_headers(
        config,
        accept="text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    )
    should_close = client is None
    active_client = client or httpx.AsyncClient(timeout=timeout, trust_env=False)
    try:
        response = await active_client.get(url, headers=headers)
        raise_if_seek_access_blocked(response, site_config=config, stage="detail")
        response.raise_for_status()
        if not same_vacancy(url, str(response.url)):
            raise VacancyRedirectError()
        return response.text
    finally:
        if should_close:
            await active_client.aclose()


__all__ = [
    "SEEK_LISTING_PAGE_SIZE",
    "build_seek_request_headers",
    "build_seek_search_params",
    "build_seek_search_url",
    "fetch_seek_detail_html",
    "fetch_seek_listing_page",
    "raise_if_seek_access_blocked",
]
