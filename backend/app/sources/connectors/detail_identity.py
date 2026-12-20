"""Match a detail document to its listing before copying any job fields."""

from collections.abc import Mapping
import re
from typing import Any
from urllib.parse import urlsplit

from bs4 import BeautifulSoup

from app.sources.connectors.base import clean_text, iter_json_ld_job_postings, normalize_url


_LISTING_INDEX_PATHS = frozenset({
    "/jobs",
    "/jobs.html",
    "/job-search",
    "/find-a-job",
    "/en-hk",
    "/en-hk/jobs",
    "/en-hk/jobs.html",
    "/hk/en/jobs",
    "/hk/en/jobs.html",
})


def _url_id(url: str, pattern: re.Pattern[str] | None) -> str | None:
    if url and pattern:
        match = pattern.search(urlsplit(url).path.rstrip("/"))
        if match:
            return next((value.casefold() for value in match.groups() if value), None)
    return None


def _url_key(url: str) -> tuple[str, str, str] | None:
    parsed = urlsplit(url)
    if not parsed.hostname or not parsed.path.strip("/"):
        return None
    return parsed.hostname.removeprefix("www."), parsed.path.rstrip("/"), parsed.query


def _posting_url(posting: Mapping[str, Any]) -> str:
    for key in ("url", "mainEntityOfPage", "@id"):
        value = posting.get(key)
        if isinstance(value, Mapping):
            value = value.get("@id") or value.get("url")
        if isinstance(value, str) and value.strip() and not value.startswith("#"):
            return value.strip()
    return ""


def select_detail_posting(
    document: str | BeautifulSoup,
    *,
    card: Mapping[str, Any],
    source_url: str,
    url_pattern: re.Pattern[str] | None = None,
    strict: bool = True,
    graph_by_id: dict[str, dict[str, Any]] | None = None,
) -> dict[str, Any] | None:
    """Prefer the requested job over related posts, including across redirects.

    Compare a site's URL IDs only to other URL IDs. A schema.org identifier may
    instead be the recruiter's own reference, so it can confirm but not veto.
    """
    requested = str(card.get("source_url") or card.get("canonical_job_url") or "").strip()
    requested_key = _url_key(requested)
    if requested_key is not None and source_url.strip():
        final_parsed = urlsplit(source_url)
        final_path = final_parsed.path.rstrip("/").casefold()
        requested_path = urlsplit(requested).path.rstrip("/").casefold()
        if (final_parsed.hostname and _url_key(source_url) is None) or (
            final_path in _LISTING_INDEX_PATHS and requested_path not in _LISTING_INDEX_PATHS
        ):
            raise ValueError("Detail redirected off job page")
    requested_id = _url_id(requested, url_pattern)
    final_id = _url_id(source_url, url_pattern)
    if requested_id and final_id and requested_id != final_id:
        raise ValueError("Detail redirected to a different job ID")
    expected_id = requested_id or final_id
    expected_urls = {_url_key(requested), _url_key(source_url)} - {None}
    card_id = clean_text(card.get("source_job_id"))
    title = (clean_text(card.get("title")) or "").casefold()
    best = None
    best_rank = None
    ambiguous = False
    found = False
    for posting, in_list in iter_json_ld_job_postings(document, strict=strict, graph_by_id=graph_by_id):
        found = True
        href = _posting_url(posting)
        url = normalize_url(href, source_url) if href else ""
        native_id = _url_id(url, url_pattern)
        if expected_id and native_id and native_id != expected_id:
            continue
        matches_url = bool(native_id and native_id == expected_id) or _url_key(url) in expected_urls
        identifier = posting.get("identifier")
        if isinstance(identifier, Mapping):
            identifier = identifier.get("value")
        matches_id = bool(card_id and card_id == clean_text(identifier))
        if in_list and not (matches_url or matches_id):
            continue
        matches_title = bool(title and title == (clean_text(posting.get("title")) or "").casefold())
        rank = (matches_url, matches_id, not in_list, matches_title)
        if best_rank is None or rank > best_rank:
            best, best_rank, ambiguous = posting, rank, False
        elif rank == best_rank and posting != best:
            ambiguous = True

    if ambiguous or (found and best is None):
        raise ValueError("Cannot identify the requested job in the detail page")
    return best
