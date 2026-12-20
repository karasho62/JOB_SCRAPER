"""HKSTP Corporate Careers (SAP SuccessFactors) connector (ADR-0017)."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime
import re
from typing import Any
from urllib.parse import parse_qs, urlsplit

from bs4 import BeautifulSoup
import httpx

from app.scraper.isolated_worker_pool import run_worker_io
from app.sources.connectors.base import (
    BaseSourceConnector,
    ConnectorCategory,
    JobDetailData,
    ListingCard,
    ListingPageResult,
    clean_text,
    extract_main_description,
    html_to_text,
    normalize_url,
    parse_json_ld_to_detail,
    stable_slug_id,
)
from app.sources.connectors.boards._detail_guards import (
    has_soft_404_body,
    raise_if_blocked_html,
)
from app.sources.connectors.boards._evidence_helpers import (
    extract_raw_employment_tokens,
    merge_classification_paths,
)
from app.sources.connectors.detail_identity import select_detail_posting

HKSTP_CAREERS_BASE_URL = "https://careers.hkstp.org"
HKSTP_CAREERS_LATEST_PATH = "/go/LATEST-JOB/7846910/"
HKSTP_CAREERS_SEARCH_PATH = "/search/"
HKSTP_CAREERS_COMPANY_NAME = "Hong Kong Science and Technology Parks Corporation"
HKSTP_CAREERS_PAGE_SIZE = 25

HKSTP_CAREERS_CATEGORIES: tuple[tuple[str, str, str, str | None], ...] = (
    ("all", "All HKSTP Corporate Jobs", HKSTP_CAREERS_LATEST_PATH, None),
    (
        "ecosystem_development",
        "Ecosystem Development Division",
        HKSTP_CAREERS_SEARCH_PATH,
        "Ecosystem Development Division",
    ),
    (
        "business_development",
        "Business Development Division",
        HKSTP_CAREERS_SEARCH_PATH,
        "Business Development Division",
    ),
    (
        "operations",
        "Operations Division",
        HKSTP_CAREERS_SEARCH_PATH,
        "Operations Division",
    ),
    (
        "marketing",
        "Marketing Division",
        HKSTP_CAREERS_SEARCH_PATH,
        "Marketing Division",
    ),
    (
        "corporate_management",
        "Corporate Management Division",
        HKSTP_CAREERS_SEARCH_PATH,
        "Corporate Management Division",
    ),
    (
        "project_development",
        "Project Development Division",
        HKSTP_CAREERS_SEARCH_PATH,
        "Project Development Division",
    ),
    (
        "talents_hr",
        "Talents and Human Resources Division",
        HKSTP_CAREERS_SEARCH_PATH,
        "Talents and Human Resources Division",
    ),
)

_CATEGORY_BY_ID: dict[str, tuple[str, str, str | None]] = {
    native_id: (label, url_path, search_term)
    for native_id, label, url_path, search_term in HKSTP_CAREERS_CATEGORIES
}

_JOB_ID_PATH_RE = re.compile(r"/job/[^/]+/(\d+)/?(?:\?.*)?$", re.IGNORECASE)
_RESULTS_RANGE_RE = re.compile(
    r"Results\s+([\d,]+)\s*[\u2013\u2014-]\s*([\d,]+)\s+of\s+([\d,]+)",
    re.IGNORECASE,
)
_ERROR_HEADING_RE = re.compile(
    r"\b(?:404|not\s+found|page\s+not\s+found|scheduled\s+maintenance|under\s+maintenance|"
    r"service\s+unavailable|temporarily\s+unavailable|access\s+denied|system\s+error|"
    r"no\s+longer\s+available)\b",
    re.IGNORECASE,
)


def _parse_sf_date_to_iso(raw_value: str | None) -> str | None:
    cleaned = clean_text(raw_value)
    if not cleaned:
        return None
    # e.g. "4 Dec 2026" or "04 Dec 2026"
    for fmt in ("%d %b %Y", "%d %B %Y", "%b %d, %Y", "%B %d, %Y", "%Y-%m-%d"):
        try:
            return datetime.strptime(cleaned, fmt).date().isoformat()
        except ValueError:
            continue
    # e.g. "Fri Dec 04 00:00:00 UTC 2026"
    m = re.search(
        r"([A-Za-z]{3})\s+(\d{1,2})\s+\d{2}:\d{2}:\d{2}\s+\w+\s+(\d{4})",
        cleaned,
    )
    if m:
        try:
            return datetime.strptime(
                f"{m.group(2)} {m.group(1)} {m.group(3)}",
                "%d %b %Y",
            ).date().isoformat()
        except ValueError:
            pass
    return cleaned


def _extract_job_id_from_url(url: str, fallback_title: str) -> str:
    match = _JOB_ID_PATH_RE.search(url)
    if match:
        return match.group(1)
    parsed = urlsplit(url)
    qs = parse_qs(parsed.query)
    for key in ("id", "jobId", "job_id"):
        if key in qs and qs[key]:
            val = clean_text(qs[key][0])
            if val:
                return val
    return stable_slug_id("hkstp_careers", url, fallback_title)


def _parse_pagination_bounds(soup: BeautifulSoup) -> tuple[int | None, int | None, int | None]:
    for node in soup.select(".paginationLabel, .pagination-well, .pagination"):
        text = clean_text(node.get_text(" ", strip=True)) or ""
        match = _RESULTS_RANGE_RE.search(text)
        if match:
            start_idx = int(match.group(1).replace(",", ""))
            end_idx = int(match.group(2).replace(",", ""))
            total_count = int(match.group(3).replace(",", ""))
            return start_idx, end_idx, total_count
    return None, None, None


def _has_next_startrow_link(soup: BeautifulSoup, next_startrow: int) -> bool:
    for anchor in soup.find_all("a", href=True):
        href = str(anchor["href"])
        if "startrow=" not in href.lower():
            continue
        parsed = urlsplit(href)
        qs = parse_qs(parsed.query)
        raw_vals = qs.get("startrow") or qs.get("startRow") or []
        for raw_val in raw_vals:
            try:
                if int(raw_val) == next_startrow:
                    return True
            except ValueError:
                continue
    return False


def parse_hkstp_careers_listing(
    raw_html: str,
    *,
    page: int = 1,
    page_size: int = HKSTP_CAREERS_PAGE_SIZE,
    classification_id: str | None = None,
    classification_name: str | None = None,
    base_url: str = HKSTP_CAREERS_BASE_URL,
) -> ListingPageResult:
    """Parse a SuccessFactors HTML listing page from careers.hkstp.org."""
    if not raw_html:
        return ListingPageResult(cards=[], has_more=False, next_page=None, total_count=0)

    soup = BeautifulSoup(raw_html, "html.parser")
    start_idx, end_idx, total_count = _parse_pagination_bounds(soup)
    expected_start = max(1, (page - 1) * page_size + 1)

    # SuccessFactors clamps out-of-range startrow back to page 1 (e.g. Results 1 - 23 of 23).
    if (page > 1 and start_idx is not None and start_idx < expected_start
            and total_count is not None and expected_start > total_count):
        return ListingPageResult(
            cards=[],
            has_more=False,
            next_page=None,
            total_count=total_count,
        )

    if start_idx is not None and total_count and start_idx != expected_start:
        raise ValueError(f"hkstp_careers returned start {start_idx}, expected {expected_start}")

    rows = soup.select("tr.data-row")
    cards: list[ListingCard] = []
    seen_ids: set[str] = set()

    for row in rows:
        link = row.select_one("a.jobTitle-link[href]") or row.select_one("a[href*='/job/']")
        if link is None:
            continue
        title = clean_text(link.get_text(" ", strip=True))
        if not title:
            continue
        source_url = normalize_url(str(link["href"]), base_url)
        source_job_id = _extract_job_id_from_url(source_url, title)
        if source_job_id in seen_ids:
            continue
        seen_ids.add(source_job_id)

        dept_el = row.select_one("td.colDepartment .jobDepartment") or row.select_one(
            ".jobDepartment"
        )
        facility_el = row.select_one("td.colFacility .jobFacility") or row.select_one(
            ".jobFacility"
        )
        loc_el = row.select_one("td.colLocation .jobLocation") or row.select_one(
            ".jobLocation"
        )
        date_el = row.select_one("td.colDate .jobDate") or row.select_one(".jobDate")

        division = clean_text(dept_el.get_text(" ", strip=True)) if dept_el else None
        team = clean_text(facility_el.get_text(" ", strip=True)) if facility_el else None
        location = (
            clean_text(loc_el.get_text(" ", strip=True))
            if loc_el
            else "Hong Kong"
        )
        posted_date = (
            _parse_sf_date_to_iso(date_el.get_text(" ", strip=True))
            if date_el
            else None
        )

        cls_paths = merge_classification_paths(
            "hkstp_careers",
            base_id=classification_id,
            base_name=classification_name or division,
            extra=[
                (None, division) if division else (None, None),
                (None, team) if team else (None, None),
            ],
        )
        raw_card_data: dict[str, Any] = {
            "division": division,
            "team": team,
            "source_company_id": "hkstp-corporation",
        }
        if cls_paths:
            raw_card_data["source_classifications"] = cls_paths
        cards.append(
            ListingCard(
                source_job_id=source_job_id,
                source_url=source_url,
                title=title,
                company_name=HKSTP_CAREERS_COMPANY_NAME,
                location=location or "Hong Kong",
                posted_date=posted_date,
                source_classification_id=classification_id,
                source_classification_name=classification_name or division,
                source_industry_label="Innovation & Technology",
                raw_data=raw_card_data,
                has_full_detail=False,
            )
        )

    next_startrow = page * page_size
    if not cards:
        has_more = False
    elif end_idx is not None and total_count is not None:
        has_more = end_idx < total_count
    else:
        has_more = _has_next_startrow_link(soup, next_startrow)

    return ListingPageResult(
        cards=cards,
        has_more=has_more,
        next_page=(page + 1) if has_more else None,
        total_count=total_count if total_count is not None else len(cards),
        observed_page=page if start_idx == expected_start else None,
    )


def _format_sf_location(soup: BeautifulSoup, fallback: str | None) -> str:
    locality_meta = soup.find("meta", attrs={"itemprop": "addressLocality"})
    locality = clean_text(locality_meta.get("content")) if locality_meta else None
    if locality:
        if "hong kong" in locality.lower():
            return locality
        return f"{locality}, Hong Kong"
    loc_el = soup.select_one("[data-careersite-propertyid='location'], .jobLocation")
    if loc_el is not None:
        loc_text = clean_text(loc_el.get_text(" ", strip=True))
        if loc_text:
            return loc_text
    return clean_text(fallback) or "Hong Kong"


def parse_hkstp_careers_detail(
    raw_html: str,
    *,
    source_url: str,
    fallback_job_id: str = "",
    fallback_title: str = "",
    card: Mapping[str, Any] | None = None,
) -> JobDetailData:
    """Parse a SuccessFactors job detail page from careers.hkstp.org."""
    raise_if_blocked_html(raw_html, source_site="hkstp_careers", source_url=source_url)
    card_map = dict(card or {})
    resolved_id = (
        str(fallback_job_id or card_map.get("source_job_id") or "").strip()
        or _extract_job_id_from_url(source_url, fallback_title)
    )
    resolved_fallback_title = (
        clean_text(fallback_title) or clean_text(card_map.get("title")) or ""
    )

    posting = select_detail_posting(
        raw_html, card=card_map, source_url=source_url,
        url_pattern=_JOB_ID_PATH_RE,
    )
    if posting:
        detail = parse_json_ld_to_detail(
            posting,
            fallback_id=resolved_id,
            fallback_url=source_url,
            fallback_title=resolved_fallback_title,
        )
        resolved_description = detail.description or clean_text(card_map.get("description"))
        if not resolved_description:
            raise ValueError("hkstp_careers detail page has empty job description")
        raw_detail_data: dict[str, Any] = {
            **card_map,
            **detail.raw_data,
            "source_company_id": "hkstp-corporation",
        }
        emp_tokens = extract_raw_employment_tokens(
            posting.get("employmentType"),
            detail.employment_type,
            card_map.get("employment_types"),
            card_map.get("employment_type"),
        )
        if emp_tokens:
            raw_detail_data["employment_types"] = emp_tokens
        cls_paths = merge_classification_paths(
            "hkstp_careers",
            base_id=clean_text(card_map.get("source_classification_id")),
            base_name=clean_text(card_map.get("source_classification_name")),
            existing=card_map.get("source_classifications"),
            extra=[
                (None, clean_text(card_map.get("division"))),
                (None, clean_text(card_map.get("team"))),
            ],
        )
        if cls_paths:
            raw_detail_data["source_classifications"] = cls_paths
        return JobDetailData(
            source_job_id=resolved_id or detail.source_job_id,
            source_url=source_url or detail.source_url,
            title=detail.title or resolved_fallback_title,
            description=resolved_description,
            company_name=HKSTP_CAREERS_COMPANY_NAME,
            location=detail.location or clean_text(card_map.get("location")) or "Hong Kong",
            salary_range=detail.salary_range or clean_text(card_map.get("salary_range")),
            employment_type=detail.employment_type or clean_text(card_map.get("employment_type")),
            posted_date=_parse_sf_date_to_iso(detail.posted_date)
            or clean_text(card_map.get("posted_date")),
            source_classification_id=clean_text(card_map.get("source_classification_id")),
            source_classification_name=clean_text(card_map.get("source_classification_name")),
            work_arrangement=detail.work_arrangement,
            source_industry_label=detail.source_industry_label or "Innovation & Technology",
            raw_data=raw_detail_data,
        )

    soup = BeautifulSoup(raw_html, "html.parser")

    scoped_title_el = (
        soup.select_one("[data-careersite-propertyid='title']")
        or soup.select_one("[itemprop='title']")
    )
    h1_el = soup.find("h1")
    h1_text = clean_text(h1_el.get_text(" ", strip=True)) if h1_el is not None else None
    has_error_h1 = bool(h1_text and _ERROR_HEADING_RE.search(h1_text))

    title = (
        clean_text(scoped_title_el.get_text(" ", strip=True))
        if scoped_title_el is not None
        else (None if has_error_h1 else h1_text)
    )

    desc_el = (
        soup.select_one("[data-careersite-propertyid='description']")
        or soup.select_one(".jobdescription")
        or soup.select_one("[itemprop='description']")
    )
    body_text = clean_text(soup.get_text(" ", strip=True))
    if scoped_title_el is None and desc_el is None and has_soft_404_body(body_text):
        raise ValueError("hkstp_careers detail page is missing job content")
    description = (
        html_to_text(str(desc_el))
        if desc_el is not None
        else extract_main_description(soup, (".jobDisplay", ".job"))
    )
    if scoped_title_el is None and desc_el is None and (has_error_h1 or not description):
        raise ValueError("hkstp_careers detail page is missing job content")
    resolved_description = description or clean_text(card_map.get("description"))
    if not resolved_description:
        raise ValueError("hkstp_careers detail page has empty job description")
    title = title or resolved_fallback_title

    # Only the corporate careers portal belongs to this employer. Park
    # tenants are ingested by the independent HKSTP open data connector.
    company_name = HKSTP_CAREERS_COMPANY_NAME

    date_meta = soup.find("meta", attrs={"itemprop": "datePosted"})
    date_prop = soup.select_one("[data-careersite-propertyid='date']")
    posted_date = (
        _parse_sf_date_to_iso(clean_text(date_meta.get("content")) if date_meta else None)
        or _parse_sf_date_to_iso(date_prop.get_text(" ", strip=True) if date_prop else None)
        or clean_text(card_map.get("posted_date"))
    )

    valid_through_meta = soup.find("meta", attrs={"itemprop": "validThrough"})
    valid_through = (
        _parse_sf_date_to_iso(clean_text(valid_through_meta.get("content")))
        if valid_through_meta
        else None
    )

    job_code_el = soup.select_one("[data-careersite-propertyid='customfield3']")
    job_code = clean_text(job_code_el.get_text(" ", strip=True)) if job_code_el else None

    location = _format_sf_location(soup, clean_text(card_map.get("location")))

    raw_data: dict[str, Any] = {
        **card_map,
        "source_company_id": "hkstp-corporation",
    }
    if job_code:
        raw_data["job_code"] = job_code
    if valid_through:
        raw_data["valid_through"] = valid_through
    emp_tokens = extract_raw_employment_tokens(
        card_map.get("employment_types"),
        card_map.get("employment_type"),
    )
    if emp_tokens:
        raw_data["employment_types"] = emp_tokens
    cls_paths = merge_classification_paths(
        "hkstp_careers",
        base_id=clean_text(card_map.get("source_classification_id")),
        base_name=clean_text(card_map.get("source_classification_name")),
        existing=card_map.get("source_classifications"),
        extra=[
            (None, clean_text(card_map.get("division"))),
            (None, clean_text(card_map.get("team"))),
        ],
    )
    if cls_paths:
        raw_data["source_classifications"] = cls_paths

    return JobDetailData(
        source_job_id=resolved_id,
        source_url=source_url,
        title=title,
        description=resolved_description,
        company_name=company_name,
        location=location,
        salary_range=clean_text(card_map.get("salary_range")),
        employment_type=clean_text(card_map.get("employment_type")),
        posted_date=posted_date,
        source_classification_id=clean_text(card_map.get("source_classification_id")),
        source_classification_name=clean_text(card_map.get("source_classification_name")),
        work_arrangement=clean_text(card_map.get("work_arrangement")),
        source_industry_label="Innovation & Technology",
        raw_data=raw_data,
    )


class HKSTPCareersConnector(BaseSourceConnector):
    """HTTP connector for HKSTP Corporate Careers (SAP SuccessFactors)."""

    source_site = "hkstp_careers"
    payload_hydrates_detail = False
    allowed_hosts = ("hkstp.org",)

    def categories(self) -> tuple[ConnectorCategory, ...]:
        return tuple(
            ConnectorCategory(
                native_id=native_id,
                label=label,
                query_kind="all" if native_id == "all" else "category",
                url_path=url_path,
                search_term=search_term,
                country_code="HK",
            )
            for native_id, label, url_path, search_term in HKSTP_CAREERS_CATEGORIES
        )

    async def fetch_listing_page(
        self,
        client: httpx.AsyncClient,
        target: Mapping[str, Any],
        page: int,
        *,
        browser_runner: Any = None,
    ) -> ListingPageResult:
        native_id = str(target.get("native_id") or "all").strip() or "all"
        cat_info = _CATEGORY_BY_ID.get(native_id)
        url_path = (
            clean_text(target.get("url_path"))
            or (cat_info[1] if cat_info else HKSTP_CAREERS_LATEST_PATH)
        )
        division = clean_text(target.get("search_term")) or (cat_info[2] if cat_info else None)
        classification_id = str(
            target.get("classification_id") or f"{self.source_site}:{native_id}"
        )
        classification_name = (
            clean_text(target.get("classification_name"))
            or (cat_info[0] if cat_info else native_id)
        )

        startrow = max(0, (max(1, int(page)) - 1) * HKSTP_CAREERS_PAGE_SIZE)
        params: dict[str, Any] = {}
        if division:
            url = normalize_url(HKSTP_CAREERS_SEARCH_PATH, HKSTP_CAREERS_BASE_URL)
            params = {
                "q": "",
                "optionsFacetsDD_department": division,
                "sortColumn": "referencedate",
                "sortDirection": "desc",
            }
            if startrow > 0:
                params["startrow"] = startrow
        else:
            url = normalize_url(url_path, HKSTP_CAREERS_BASE_URL)
            if startrow > 0:
                params = {
                    "q": "",
                    "sortColumn": "referencedate",
                    "sortDirection": "desc",
                    "startrow": startrow,
                }

        url = self.validate_request_url(url)
        html, _final_url = await self.get_html(
            client,
            url,
            params=params or None,
            browser_runner=browser_runner,
        )
        return await run_worker_io(
            parse_hkstp_careers_listing,
            html,
            page=max(1, int(page)),
            page_size=HKSTP_CAREERS_PAGE_SIZE,
            classification_id=classification_id,
            classification_name=classification_name,
            base_url=HKSTP_CAREERS_BASE_URL,
        )

    async def fetch_job_detail(
        self,
        client: httpx.AsyncClient,
        card: Mapping[str, Any],
        *,
        browser_runner: Any = None,
    ) -> JobDetailData:
        source_url = str(
            card.get("source_url") or card.get("canonical_job_url") or ""
        ).strip()
        if not source_url:
            raise ValueError("hkstp_careers card missing source_url")
        source_url = self.validate_request_url(source_url)

        html, final_url = await self.get_html(
            client,
            source_url,
            browser_runner=browser_runner,
        )
        return await run_worker_io(
            parse_hkstp_careers_detail,
            html,
            source_url=final_url or source_url,
            fallback_job_id=str(card.get("source_job_id") or "").strip(),
            fallback_title=str(card.get("title") or "").strip(),
            card=card,
        )
