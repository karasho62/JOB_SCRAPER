"""cpjobs Hong Kong connector (direct SSR HTML listing + JSON-LD detail)."""

from __future__ import annotations

from collections.abc import Mapping
import re
from typing import Any
from urllib.parse import parse_qs, urlsplit

from bs4 import BeautifulSoup, Tag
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

CPJOBS_BASE_URL = "https://www.cpjobs.com"

# Verified industry slugs from https://www.cpjobs.com/hk/en
CPJOBS_HK_INDUSTRIES: tuple[tuple[str, str, str], ...] = (
    (
        "information-technology-jobs",
        "Information Technology",
        "/hk/en/industry/information-technology-jobs",
    ),
    ("banking-jobs", "Banking", "/hk/en/industry/banking-jobs"),
    (
        "financial-services-investment-securities-jobs",
        "Financial Services / Investment / Securities",
        "/hk/en/industry/financial-services-investment-securities-jobs",
    ),
    (
        "insurance-pension-funding-mpf-jobs",
        "Insurance / Pension Funding (MPF)",
        "/hk/en/industry/insurance-pension-funding-mpf-jobs",
    ),
    (
        "advertising-marketing-digital-marketing-jobs",
        "Advertising / Marketing / Digital Marketing",
        "/hk/en/industry/advertising-marketing-digital-marketing-jobs",
    ),
    (
        "building-construction-engineering-jobs",
        "Building / Construction / Engineering",
        "/hk/en/industry/building-construction-engineering-jobs",
    ),
    (
        "education-training-jobs",
        "Education / Training",
        "/hk/en/industry/education-training-jobs",
    ),
    (
        "freight-forwarding-logistics-delivery-warehousing-jobs",
        "Freight Forwarding / Logistics / Delivery / Warehousing",
        "/hk/en/industry/freight-forwarding-logistics-delivery-warehousing-jobs",
    ),
    (
        "hospitality-hotel-services-jobs",
        "Hospitality / Hotel Services",
        "/hk/en/industry/hospitality-hotel-services-jobs",
    ),
    ("legal-services-jobs", "Legal Services", "/hk/en/industry/legal-services-jobs"),
    (
        "medical-services-pharmaceutical-hospitals-jobs",
        "Medical Services / Pharmaceutical / Hospitals",
        "/hk/en/industry/medical-services-pharmaceutical-hospitals-jobs",
    ),
    (
        "property-real-estate-development-jobs",
        "Property / Real Estate Development",
        "/hk/en/industry/property-real-estate-development-jobs",
    ),
    (
        "trading-merchandising-wholesale-jobs",
        "Trading / Merchandising / Wholesale",
        "/hk/en/industry/trading-merchandising-wholesale-jobs",
    ),
    ("all_hk", "All Hong Kong Jobs", "/hk/en/jobs"),
)

_CPJOBS_JOB_HREF_RE = re.compile(
    r"^(?:https?://[^/]+)?(?://[^/]+)?/hk/(?:en|zh)/job/([^/?#]+)",
    re.IGNORECASE,
)
_ERROR_HEADING_RE = re.compile(
    r"\b(?:404|not\s+found|page\s+not\s+found|scheduled\s+maintenance|under\s+maintenance|"
    r"service\s+unavailable|temporarily\s+unavailable|access\s+denied)\b",
    re.IGNORECASE,
)
_CPJOBS_ID_SUFFIX_RE = re.compile(r"-(\d+)$")
_CPJOBS_EMPLOYMENT_TOKENS = {
    "full time",
    "full-time",
    "part time",
    "part-time",
    "contract",
    "temporary",
    "internship",
    "freelance",
    "permanent",
}
_CPJOBS_DATE_RE = re.compile(
    r"(?:\bago\b|\btoday\b|\byesterday\b|\bpublished\b|\bposted\b|\d{4}-\d{2}-\d{2}|\b\d{1,2}/\d{1,2}/\d{2,4}\b|\d+\s*(?:day|hr|hour|wk|week|mo|month)s?)",
    re.IGNORECASE,
)


def _is_disabled_anchor(anchor: Tag) -> bool:
    if anchor.has_attr("disabled") or str(anchor.get("aria-disabled") or "").lower() == "true":
        return True
    classes = [str(c).lower() for c in (anchor.get("class") or [])]
    if "disabled" in classes:
        return True
    parent = anchor.parent
    if isinstance(parent, Tag) and "disabled" in [str(c).lower() for c in (parent.get("class") or [])]:
        return True
    href = str(anchor.get("href") or "").strip().lower()
    return href in {"", "#"} or href.startswith("javascript:")


def _active_cpjobs_page(soup: BeautifulSoup) -> int | None:
    for selector in (
        ".pagination li.active a",
        ".pagination li.active span",
        ".pagination .active",
        "li.active a",
        "[aria-current='page']",
    ):
        node = soup.select_one(selector)
        if node is None:
            continue
        text = clean_text(node.get_text(" ", strip=True))
        if text and text.isdigit():
            return int(text)
    return None


def extract_cpjobs_job_id(href: str) -> str:
    path = urlsplit(str(href or "")).path.rstrip("/")
    match = _CPJOBS_ID_SUFFIX_RE.search(path)
    if match:
        return match.group(1)
    return stable_slug_id("cpjobs", path)


def parse_cpjobs_listing_html(
    raw_html: str,
    *,
    base_url: str = CPJOBS_BASE_URL,
    page: int = 1,
    classification_id: str | None = None,
    classification_name: str | None = None,
) -> ListingPageResult:
    """Parse cpjobs industry/jobs listing HTML into ListingPageResult."""
    soup = BeautifulSoup(raw_html or "", "html.parser")
    anchors = soup.find_all("a", href=_CPJOBS_JOB_HREF_RE)

    cards: list[ListingCard] = []
    seen_ids: set[str] = set()

    # Prefer full job cards containing an <h3> title, then fall back to plain anchors.
    ordered_anchors = sorted(
        anchors,
        key=lambda a: 0 if a.find(["h2", "h3", "h4"]) is not None else 1,
    )

    for anchor in ordered_anchors:
        href = str(anchor.get("href") or "").strip()
        if not href:
            continue
        source_job_id = extract_cpjobs_job_id(href)
        if source_job_id in seen_ids:
            continue

        heading = anchor.find(["h3", "h2", "h4"])
        title = (
            clean_text(heading.get_text(" ", strip=True))
            if heading is not None
            else clean_text(anchor.get_text(" ", strip=True))
        )
        if not title:
            continue
        seen_ids.add(source_job_id)

        paragraphs = [
            clean_text(p.get_text(" ", strip=True))
            for p in anchor.find_all("p")
            if clean_text(p.get_text(" ", strip=True))
        ]
        company_name = paragraphs[0] if len(paragraphs) >= 1 else None
        location = paragraphs[1] if len(paragraphs) >= 2 else "Hong Kong"

        # Extract pills/badges (industry, employment_type, posted_date) from bottom spans.
        spans = [
            clean_text(sp.get_text(" ", strip=True))
            for sp in anchor.find_all("span")
            if clean_text(sp.get_text(" ", strip=True))
        ]
        # Exclude location span if duplicated inside <p>.
        badge_texts = [s for s in spans if s and s != location and s != company_name]

        employment_tokens: list[str] = []
        posted_date: str | None = None
        industry_label: str | None = None
        for token in badge_texts:
            lower = token.lower()
            if lower in _CPJOBS_EMPLOYMENT_TOKENS:
                if token not in employment_tokens:
                    employment_tokens.append(token)
            elif _CPJOBS_DATE_RE.search(token):
                posted_date = token
            elif industry_label is None:
                industry_label = token
        employment_type = ", ".join(employment_tokens) or None

        source_url = normalize_url(href, base_url)
        raw_card_data: dict[str, Any] = {"href": href}
        if employment_tokens:
            raw_card_data["employment_types"] = employment_tokens
        cls_paths = merge_classification_paths(
            "cpjobs",
            base_id=classification_id,
            base_name=classification_name,
        )
        if cls_paths:
            raw_card_data["source_classifications"] = cls_paths

        cards.append(
            ListingCard(
                source_job_id=source_job_id,
                source_url=source_url,
                title=title,
                company_name=company_name,
                location=location or "Hong Kong",
                employment_type=employment_type,
                posted_date=posted_date,
                source_classification_id=classification_id,
                source_classification_name=classification_name,
                source_industry_label=industry_label,
                raw_data=raw_card_data,
                has_full_detail=False,
            )
        )

    next_page_num = page + 1
    active_page = _active_cpjobs_page(soup)
    has_next_rel = any(
        not _is_disabled_anchor(a)
        for a in soup.find_all("a", attrs={"rel": lambda v: bool(v and "next" in v)})
    )
    next_href_re = re.compile(rf"(?:[?&]|^)page={next_page_num}(?:&|$)")
    has_next_href = any(
        not _is_disabled_anchor(a) and next_href_re.search(str(a.get("href") or "")) is not None
        for a in soup.find_all("a", href=True)
    )
    has_more = bool(cards) and (has_next_rel or has_next_href)

    result = ListingPageResult(
        cards=cards,
        has_more=has_more,
        next_page=next_page_num if has_more else None,
        observed_page=active_page,
    )
    result.require_page("cpjobs", page)
    return result


def parse_cpjobs_detail_html(
    raw_html: str,
    *,
    source_url: str,
    fallback_card: Mapping[str, Any] | None = None,
) -> JobDetailData:
    """Parse cpjobs job detail HTML page (JSON-LD JobPosting primary + HTML fallback)."""
    card = fallback_card or {}
    raise_if_blocked_html(raw_html, source_site="cpjobs", source_url=source_url)
    fallback_id = str(card.get("source_job_id") or "").strip() or extract_cpjobs_job_id(
        source_url
    )
    fallback_title = clean_text(card.get("title")) or ""

    posting = select_detail_posting(
        raw_html, card=card, source_url=source_url,
        url_pattern=_CPJOBS_ID_SUFFIX_RE,
    )
    if posting:
        detail = parse_json_ld_to_detail(
            posting,
            fallback_id=fallback_id,
            fallback_url=source_url,
            fallback_title=fallback_title,
        )
        raw_data = {**dict(card), **detail.raw_data}
        emp_tokens = extract_raw_employment_tokens(
            posting.get("employmentType"),
            detail.employment_type,
            card.get("employment_types"),
            card.get("employment_type"),
        )
        if emp_tokens:
            raw_data["employment_types"] = emp_tokens
        occ_cat = clean_text(posting.get("occupationalCategory"))
        cls_paths = merge_classification_paths(
            "cpjobs",
            base_id=clean_text(card.get("source_classification_id")),
            base_name=clean_text(card.get("source_classification_name")),
            existing=card.get("source_classifications"),
            extra=[(None, occ_cat)] if occ_cat else (),
        )
        if cls_paths:
            raw_data["source_classifications"] = cls_paths
        return JobDetailData(
            source_job_id=fallback_id or detail.source_job_id,
            source_url=detail.source_url or source_url,
            title=detail.title or fallback_title,
            description=detail.description,
            company_name=detail.company_name or clean_text(card.get("company_name")),
            location=detail.location or clean_text(card.get("location")) or "Hong Kong",
            salary_range=detail.salary_range or clean_text(card.get("salary_range")),
            employment_type=detail.employment_type or clean_text(card.get("employment_type")),
            posted_date=detail.posted_date or clean_text(card.get("posted_date")),
            source_classification_id=clean_text(card.get("source_classification_id")),
            source_classification_name=clean_text(card.get("source_classification_name")),
            work_arrangement=detail.work_arrangement or clean_text(card.get("work_arrangement")),
            source_industry_label=(
                detail.source_industry_label or clean_text(card.get("source_industry_label"))
            ),
            raw_data=raw_data,
        )

    soup = BeautifulSoup(raw_html or "", "html.parser")
    h1 = soup.find("h1")
    h1_title = clean_text(h1.get_text(" ", strip=True)) if isinstance(h1, Tag) else None
    if h1_title and _ERROR_HEADING_RE.search(h1_title):
        h1_title = None
    body_text = clean_text(soup.get_text(" ", strip=True))
    if h1_title is None and has_soft_404_body(body_text):
        raise ValueError("cpjobs detail page is unavailable or expired")
    description = extract_main_description(
        soup,
        selectors=(
            "[data-testid='job-description']",
            ".job-description",
            ".prose",
        ),
    )
    if h1_title is None and description is None:
        raise ValueError("cpjobs detail page is missing job content")
    title = h1_title or fallback_title
    raw_data = dict(card)
    emp_tokens = extract_raw_employment_tokens(
        card.get("employment_types"),
        card.get("employment_type"),
    )
    if emp_tokens:
        raw_data["employment_types"] = emp_tokens
    cls_paths = merge_classification_paths(
        "cpjobs",
        base_id=clean_text(card.get("source_classification_id")),
        base_name=clean_text(card.get("source_classification_name")),
        existing=card.get("source_classifications"),
    )
    if cls_paths:
        raw_data["source_classifications"] = cls_paths
    return JobDetailData(
        source_job_id=fallback_id,
        source_url=source_url,
        title=title or fallback_title,
        description=description,
        company_name=clean_text(card.get("company_name")),
        location=clean_text(card.get("location")) or "Hong Kong",
        salary_range=clean_text(card.get("salary_range")),
        employment_type=clean_text(card.get("employment_type")),
        posted_date=clean_text(card.get("posted_date")),
        source_classification_id=clean_text(card.get("source_classification_id")),
        source_classification_name=clean_text(card.get("source_classification_name")),
        work_arrangement=clean_text(card.get("work_arrangement")),
        source_industry_label=clean_text(card.get("source_industry_label")),
        raw_data=raw_data,
    )


class CPJobsConnector(BaseSourceConnector):
    """Direct HTTP connector for cpjobs.com Hong Kong."""

    source_site = "cpjobs"
    allowed_hosts = ("cpjobs.com",)

    def categories(self) -> tuple[ConnectorCategory, ...]:
        return tuple(
            ConnectorCategory(
                native_id=native_id,
                label=label,
                query_kind="industry",
                url_path=url_path,
                country_code="HK",
            )
            for native_id, label, url_path in CPJOBS_HK_INDUSTRIES
        )

    def _resolve_listing_url(self, target: Mapping[str, Any]) -> str:
        url_path = str(target.get("url_path") or "").strip()
        if url_path:
            return normalize_url(url_path, CPJOBS_BASE_URL)
        native_id = str(target.get("native_id") or "all_hk").strip()
        for cat in self.categories():
            if cat.native_id == native_id and cat.url_path:
                return normalize_url(cat.url_path, CPJOBS_BASE_URL)
        if native_id and native_id != "all_hk":
            return f"{CPJOBS_BASE_URL}/hk/en/industry/{native_id}"
        return f"{CPJOBS_BASE_URL}/hk/en/jobs"

    async def fetch_listing_page(
        self,
        client: httpx.AsyncClient,
        target: Mapping[str, Any],
        page: int,
        *,
        browser_runner: Any = None,
    ) -> ListingPageResult:
        del browser_runner
        native_id = str(target.get("native_id") or "all_hk").strip()
        classification_id = str(
            target.get("classification_id") or f"{self.source_site}:{native_id}"
        )
        classification_name = str(target.get("classification_name") or native_id)

        url = self.validate_request_url(self._resolve_listing_url(target))
        page_num = max(1, int(page))
        params = {"page": page_num} if page_num > 1 else None
        raw_html, final_url = await self.get_html(client, url, params=params)
        if page_num > 1 and final_url:
            req_split = urlsplit(url)
            fin_split = urlsplit(final_url)
            fin_pages = parse_qs(fin_split.query).get("page") or []
            if req_split.path.rstrip("/") != fin_split.path.rstrip("/") or str(page_num) not in fin_pages:
                return ListingPageResult(cards=[], has_more=False, next_page=None)
        return await run_worker_io(
            parse_cpjobs_listing_html,
            raw_html,
            base_url=CPJOBS_BASE_URL,
            page=page_num,
            classification_id=classification_id,
            classification_name=classification_name,
        )

    async def fetch_job_detail(
        self,
        client: httpx.AsyncClient,
        card: Mapping[str, Any],
        *,
        browser_runner: Any = None,
    ) -> JobDetailData:
        del browser_runner
        source_url = str(
            card.get("source_url") or card.get("canonical_job_url") or ""
        ).strip()
        if not source_url:
            raise ValueError("cpjobs card is missing source_url")
        source_url = self.validate_request_url(source_url)
        raw_html, final_url = await self.get_html(client, source_url)
        return await run_worker_io(
            parse_cpjobs_detail_html,
            raw_html,
            source_url=final_url or source_url,
            fallback_card=card,
        )
