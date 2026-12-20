"""Production CTgoodjobs list scraper (SSR HTML-first).

Parsing logic is extracted from the validated research probe implementation.
"""

from __future__ import annotations

import logging
from typing import Any
from urllib.parse import parse_qs, urlsplit

import httpx
from bs4 import BeautifulSoup

from app.utils.run_metrics import timed
from app.sources.connectors.base import extract_active_pagination_page

from app.scraper.ctgoodjobs.category_registry import CTGOODJOBS_BASE_URL
from app.scraper.ctgoodjobs.html_fetcher import fetch_html_document
from app.scraper.log_events import build_scrape_log_event
from app.sources.ctgoodjobs.parsers import (
    CTCategoryDocument,
    parse_category_page as parse_ctgoodjobs_category_page,
)

logger = logging.getLogger(__name__)


def category_page_url(base_url: str, *, page: int) -> str:
    if page <= 1:
        return base_url
    if "?" in base_url:
        return f"{base_url}&page={page}"
    return f"{base_url}?page={page}"


async def fetch_category_page_html(
    url: str,
    *,
    client: httpx.AsyncClient | None = None,
    timeout_s: float = 30.0,
) -> str:
    stage = "registry" if url.rstrip("/") == f"{CTGOODJOBS_BASE_URL}/jobs" else "category_page"
    referer = f"{CTGOODJOBS_BASE_URL}/" if stage == "registry" else f"{CTGOODJOBS_BASE_URL}/jobs"
    logger.debug(
        build_scrape_log_event(
            "SCRAPE_LISTING_START",
            source="ctgoodjobs",
            stage=stage,
            url=url,
        )
    )
    html = await fetch_html_document(
        url,
        stage=stage,
        client=client,
        timeout_s=timeout_s,
        referer=referer,
    )
    logger.debug(
        build_scrape_log_event(
            "SCRAPE_LISTING_OK",
            source="ctgoodjobs",
            stage=stage,
            url=url,
        )
    )
    return html


@timed("parse")
def parse_category_page(
    page_html: str | CTCategoryDocument,
    *,
    category_slug: str,
    source_classification_id: str,
    source_classification_name: str,
    page: int,
    url: str,
) -> dict[str, Any]:
    """Parse a CTgoodjobs category page into a stable list-summary payload."""

    payload = parse_ctgoodjobs_category_page(
        page_html,
        category_slug=category_slug,
        source_classification_id=source_classification_id,
        source_classification_name=source_classification_name,
        page=page,
        url=url,
    )
    job_ids = list(payload.get("job_ids") or [])
    logger.info(
        build_scrape_log_event(
            "SCRAPE_LISTING_PAGE",
            source="ctgoodjobs",
            category_id=source_classification_id,
            page=page,
            jobs=len(job_ids),
        )
    )
    for job_id in job_ids:
        logger.debug(
            build_scrape_log_event(
                "SCRAPE_LISTING_JOB",
                source="ctgoodjobs",
                category_id=source_classification_id,
                source_job_id=job_id,
            )
        )
    return payload


def verify_category_page(
    html: str, parsed: dict[str, Any], *, page: int, requested_url: str, final_url: str | None,
) -> bool:
    """Reject stale/partial responses. Only explicit terminal evidence ends a category."""
    ids = parsed.get("job_ids") or []
    if not ids:
        if parsed.get("total_count") != 0 or "missing_item_list_json_ld" in (parsed.get("errors") or ()):
            raise ValueError("CTgoodjobs returned an incomplete category page without an explicit zero count")
    if final_url:
        expected, observed = urlsplit(requested_url), urlsplit(final_url)
        cursor = parse_qs(observed.query).get("page")
        if (
            observed.hostname != expected.hostname
            or observed.path.rstrip("/") != expected.path.rstrip("/")
            or (cursor and cursor != [str(page)])
            or (page > 1 and not cursor)
        ):
            raise ValueError("CTgoodjobs category redirected away from the requested page")

    if "aria-current" in html or "pagination" in html:
        soup = BeautifulSoup(html, "html.parser")
        active = extract_active_pagination_page(soup)
        if active is not None and active != page:
            raise ValueError("CTgoodjobs active page differs from requested page")
        if active == page and soup.select_one(
            '.pagination [rel~="next"][aria-disabled="true"], '
            '.pagination [aria-label="Next"][aria-disabled="true"], '
            '.pagination button[aria-label="Next"][disabled]'
        ):
            return True
    return not ids
