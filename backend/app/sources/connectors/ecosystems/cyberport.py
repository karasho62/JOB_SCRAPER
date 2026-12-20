"""Cyberport Careers browser-backed connector (ADR-0017).

Cyberport's careers portal is fronted by Cloudflare on plain HTTP requests.
This connector ALWAYS routes through `self.get_html(..., browser_runner=browser_runner)`,
never attempts to bypass CAPTCHAs or Cloudflare Turnstile challenges, raises
`SourceBlockedError` cleanly when challenged, and parses JSON-LD or HTML career
listings/details when genuine page HTML is delivered.
"""

from __future__ import annotations

from collections.abc import Mapping
import re
from typing import Any
from urllib.parse import parse_qs, urlencode, urlsplit, urlunsplit

from bs4 import BeautifulSoup, Tag
import httpx

from app.scraper.isolated_worker_pool import run_worker_io
from app.sources.connectors.base import (
    BaseSourceConnector,
    ConnectorCategory,
    JobDetailData,
    ListingCard,
    ListingPageResult,
    SourceBlockedError,
    VacancyExpiredError,
    clean_text,
    extract_json_ld_job_postings,
    extract_main_description,
    format_json_ld_location,
    format_json_ld_salary,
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

CYBERPORT_BASE_URL = "https://www.cyberport.hk"
CYBERPORT_CAREERS_PATH = "/en/news/career_opportunities/"
CYBERPORT_CAREERS_URL = f"{CYBERPORT_BASE_URL}{CYBERPORT_CAREERS_PATH}"
CYBERPORT_COMPANY_NAME = "Hong Kong Cyberport Management Company Limited"
CYBERPORT_DEFAULT_LOCATION = "Cyberport, Hong Kong"

CYBERPORT_CATEGORIES: tuple[tuple[str, str, str, str | None], ...] = (
    ("all", "All Cyberport Careers", CYBERPORT_CAREERS_PATH, None),
)

_CATEGORY_BY_ID: dict[str, tuple[str, str, str | None]] = {
    native_id: (label, url_path, search_term)
    for native_id, label, url_path, search_term in CYBERPORT_CATEGORIES
}

_JOB_REF_RE = re.compile(
    r"(?:Ref(?:erence)?\.?\s*(?:No\.?)?|Job\s*ID|Code)\s*[:#]?\s*([A-Za-z0-9/_-]{3,32})",
    re.IGNORECASE,
)
_NAV_PATH_EXCLUSIONS = frozenset(
    {
        "/en/about_cyberport/careers",
        "/en/about_cyberport/careers/",
        "/en/news/career_opportunities",
        "/en/news/career_opportunities/",
        "/zh-hk/news/career_opportunities/",
        "/zh-cn/news/career_opportunities/",
        "/zh_tw/about_cyberport/careers",
        "/zh_cn/about_cyberport/careers",
    }
)


_ERROR_TITLE_RE = re.compile(
    r"\b(?:404|not\s+found|page\s+not\s+found|scheduled\s+maintenance|under\s+maintenance|"
    r"service\s+unavailable|temporarily\s+unavailable|access\s+denied)\b",
    re.IGNORECASE,
)

_CLOUDFLARE_CHALLENGE_MARKERS: tuple[str, ...] = (
    "/cdn-cgi/challenge-platform",
    "cf-turnstile",
    "challenges.cloudflare.com",
    "attention required! | cloudflare",
    "enable javascript and cookies to continue",
)


def _raise_if_cyberport_blocked(raw_html: str, *, url: str) -> None:
    """Catch large (>15KB) Cloudflare challenge pages skipped by detect_waf_or_block."""
    lowered = raw_html.lower()
    if (
        any(marker in lowered for marker in _CLOUDFLARE_CHALLENGE_MARKERS)
        or ("just a moment..." in lowered and "cloudflare" in lowered)
    ):
        raise SourceBlockedError(
            "Cyberport returned a Cloudflare challenge interstitial",
            source_site="cyberport",
            classification="waf_challenge",
            blocked_url=url,
        )


def _append_page_query(url: str, page: int) -> str:
    if page <= 1:
        return url
    parts = urlsplit(url)
    qs = parse_qs(parts.query, keep_blank_values=True)
    qs["page"] = [str(page)]
    new_query = urlencode(qs, doseq=True)
    return urlunsplit((parts.scheme, parts.netloc, parts.path, new_query, parts.fragment))


def _strip_page_query(url: str) -> str:
    parts = urlsplit(url)
    qs = parse_qs(parts.query, keep_blank_values=True)
    qs.pop("page", None)
    new_query = urlencode(qs, doseq=True)
    return urlunsplit((parts.scheme, parts.netloc, parts.path, new_query, ""))


def _extract_id_from_node_or_url(
    *,
    node: Tag | None,
    url: str,
    title: str,
    text_context: str = "",
) -> str:
    if node is not None:
        for attr in ("data-job-id", "data-id", "data-vacancy-id", "data-ref"):
            val = clean_text(node.get(attr))
            if val:
                return val
    ref_match = _JOB_REF_RE.search(text_context)
    if ref_match:
        return ref_match.group(1).strip()

    parsed = urlsplit(url)
    qs = parse_qs(parsed.query)
    for key in ("job_id", "jobId", "id", "vacancy", "ref"):
        if key in qs and qs[key]:
            val = clean_text(qs[key][0])
            if val:
                return val

    path_segments = [seg for seg in parsed.path.split("/") if seg]
    if path_segments:
        tail = path_segments[-1]
        if tail.lower() not in {"careers", "career", "jobs", "job", "community", "en"}:
            return re.sub(r"[^A-Za-z0-9_-]+", "-", tail).strip("-") or stable_slug_id(
                "cyberport", url, title
            )
    return stable_slug_id("cyberport", url, title)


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


def _active_cyberport_page(soup: BeautifulSoup) -> int | None:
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


def _detect_has_next_page(soup: BeautifulSoup, page: int) -> bool:
    for anchor in soup.select("a[rel='next'], .pagination a.next, li.next > a"):
        if not _is_disabled_anchor(anchor):
            return True
    next_page_re = re.compile(rf"(?:[?&]|^)page={page + 1}(?:&|$)")
    for anchor in soup.find_all("a", href=True):
        if _is_disabled_anchor(anchor):
            continue
        if next_page_re.search(str(anchor["href"])):
            return True
    return False


def _parse_cards_from_json_ld(
    soup: BeautifulSoup,
    *,
    base_url: str,
    classification_id: str | None,
    classification_name: str | None,
) -> list[ListingCard]:
    postings = extract_json_ld_job_postings(soup)
    if not postings:
        return []
    cards: list[ListingCard] = []
    seen_ids: set[str] = set()
    for posting in postings:
        title = clean_text(posting.get("title"))
        if not title:
            continue
        raw_ident = posting.get("identifier")
        ident = (
            clean_text(raw_ident.get("value"))
            if isinstance(raw_ident, Mapping)
            else clean_text(raw_ident)
        )
        source_url = normalize_url(clean_text(posting.get("url")), base_url)
        source_job_id = ident or _extract_id_from_node_or_url(
            node=None,
            url=source_url,
            title=title,
        )
        if source_job_id in seen_ids:
            continue
        seen_ids.add(source_job_id)

        org = posting.get("hiringOrganization")
        company_name = (
            clean_text(org.get("name"))
            if isinstance(org, Mapping)
            else clean_text(org)
        ) or CYBERPORT_COMPANY_NAME

        description = html_to_text(str(posting.get("description") or ""))
        emp_type = posting.get("employmentType")
        if isinstance(emp_type, list):
            employment_type = (
                ", ".join(str(x).strip() for x in emp_type if str(x).strip()) or None
            )
        else:
            employment_type = clean_text(emp_type)

        emp_tokens = extract_raw_employment_tokens(emp_type)
        cls_paths = merge_classification_paths(
            "cyberport",
            base_id=classification_id,
            base_name=classification_name,
            extra=[(None, clean_text(posting.get("occupationalCategory")))],
        )
        raw_ld_data: dict[str, Any] = {"json_ld": dict(posting)}
        if emp_tokens:
            raw_ld_data["employment_types"] = emp_tokens
        if cls_paths:
            raw_ld_data["source_classifications"] = cls_paths
        cards.append(
            ListingCard(
                source_job_id=source_job_id,
                source_url=source_url,
                title=title,
                company_name=company_name,
                location=format_json_ld_location(posting.get("jobLocation"))
                or CYBERPORT_DEFAULT_LOCATION,
                salary_range=format_json_ld_salary(posting.get("baseSalary")),
                employment_type=employment_type,
                posted_date=clean_text(posting.get("datePosted")),
                description=description,
                source_classification_id=classification_id,
                source_classification_name=classification_name,
                source_industry_label=clean_text(posting.get("industry"))
                or "Digital Technology & Innovation",
                raw_data=raw_ld_data,
                has_full_detail=bool(description and len(description) >= 60),
            )
        )
    return cards


def parse_cyberport_listing(
    raw_html: str,
    *,
    page: int = 1,
    base_url: str = CYBERPORT_CAREERS_URL,
    classification_id: str | None = None,
    classification_name: str | None = None,
) -> ListingPageResult:
    """Parse Cyberport careers listing HTML (supports JSON-LD, career cards, and accordions)."""
    if not raw_html:
        return ListingPageResult(cards=[], has_more=False, next_page=None, total_count=0)

    soup = BeautifulSoup(raw_html, "html.parser")
    observed_page = _active_cyberport_page(soup)
    raw_has_next = _detect_has_next_page(soup, page)
    stable_base = _strip_page_query(base_url)

    ld_cards = _parse_cards_from_json_ld(
        soup,
        base_url=stable_base,
        classification_id=classification_id,
        classification_name=classification_name,
    )
    if ld_cards:
        has_more = bool(ld_cards) and raw_has_next
        result = ListingPageResult(
            cards=ld_cards,
            has_more=has_more,
            next_page=(page + 1) if has_more else None,
            total_count=len(ld_cards),
            observed_page=observed_page,
        )
        result.require_page("cyberport", page)
        return result

    cards: list[ListingCard] = []
    seen_ids: set[str] = set()

    # Strategy 1: Structured job cards / accordion items / career rows
    card_nodes = soup.select(
        ".career-item, .job-item, .job-card, .vacancy-item, "
        "article.job, .career-list .accordion-item, .jobs-list li, "
        "table.career-table tbody tr, table.job-table tbody tr, "
        "ul li.border-b-2"
    )
    for node in card_nodes:
        is_tailwind_accordion = (
            node.name == "li" and "border-b-2" in (node.get("class") or [])
        )
        if is_tailwind_accordion and node.find(["h2", "h3", "h4"]) is None:
            continue
        link = None if is_tailwind_accordion else node.select_one("a[href]")
        title_el = (
            node.select_one(
                ".job-title, .career-title, .vacancy-title, "
                "h2, h3, h4, .accordion-header button, .accordion-button"
            )
            or link
        )
        title = clean_text(title_el.get_text(" ", strip=True)) if title_el else None
        if not title:
            continue

        raw_href = str(link["href"]) if link and link.get("href") else ""
        if raw_href and not raw_href.startswith(("#", "javascript:", "mailto:")):
            source_url = normalize_url(raw_href, stable_base)
        else:
            source_url = stable_base

        node_text = node.get_text(" ", strip=True)
        source_job_id = _extract_id_from_node_or_url(
            node=node,
            url=source_url,
            title=title,
            text_context=node_text,
        )
        if source_job_id in seen_ids:
            continue
        seen_ids.add(source_job_id)

        if source_url == stable_base:
            source_url = f"{stable_base}#{source_job_id}"

        company_el = node.select_one(".company, .company-name, .employer, .department")
        loc_el = node.select_one(".location, .job-location")
        date_el = node.select_one(".date, .post-date, .posted-date, time")
        emp_el = node.select_one(".employment-type, .job-type")
        desc_el = node.select_one(
            ".job-description, .career-description, .accordion-body, .vacancy-detail"
        )

        inline_desc = html_to_text(str(desc_el)) if desc_el is not None else None
        if inline_desc is None and is_tailwind_accordion:
            full_item_text = html_to_text(str(node)) or ""
            if full_item_text.startswith(title):
                full_item_text = full_item_text[len(title) :].strip()
            if len(full_item_text) >= 100:
                inline_desc = full_item_text
        has_full = bool(inline_desc and len(inline_desc) >= 60)

        company_name = (
            clean_text(company_el.get_text(" ", strip=True)) if company_el else None
        ) or CYBERPORT_COMPANY_NAME
        location = (
            clean_text(loc_el.get_text(" ", strip=True)) if loc_el else None
        ) or CYBERPORT_DEFAULT_LOCATION
        posted_date = (
            clean_text(date_el.get("datetime") or date_el.get_text(" ", strip=True))
            if date_el
            else None
        )
        employment_type = (
            clean_text(emp_el.get_text(" ", strip=True)) if emp_el else None
        )

        ref_match = _JOB_REF_RE.search(node_text)
        emp_tokens = extract_raw_employment_tokens(employment_type)
        cls_paths = merge_classification_paths(
            "cyberport",
            base_id=classification_id,
            base_name=classification_name,
        )
        raw_card_data: dict[str, Any] = {
            "job_ref": ref_match.group(1) if ref_match else None,
        }
        if emp_tokens:
            raw_card_data["employment_types"] = emp_tokens
        if cls_paths:
            raw_card_data["source_classifications"] = cls_paths
        cards.append(
            ListingCard(
                source_job_id=source_job_id,
                source_url=source_url,
                title=title,
                company_name=company_name,
                location=location,
                employment_type=employment_type,
                posted_date=posted_date,
                description=inline_desc,
                source_classification_id=classification_id,
                source_classification_name=classification_name,
                source_industry_label="Digital Technology & Innovation",
                raw_data=raw_card_data,
                has_full_detail=has_full,
            )
        )

    # Strategy 2: Fallback link sweep for career/job detail anchors when CMS uses plain lists
    if not cards:
        for anchor in soup.find_all("a", href=True):
            href = str(anchor["href"]).strip()
            if not href or href.startswith(("#", "javascript:", "mailto:")):
                continue
            full_url = normalize_url(href, base_url)
            parsed = urlsplit(full_url)
            lower_path = parsed.path.lower()
            if lower_path in _NAV_PATH_EXCLUSIONS:
                continue
            if not any(
                token in lower_path
                for token in ("/careers/", "/career/", "/job/", "/jobs/", "/vacancy/")
            ):
                continue
            title = clean_text(anchor.get_text(" ", strip=True))
            if not title or len(title) < 3 or title.lower() in {"apply", "apply now", "read more", "details"}:
                continue
            source_job_id = _extract_id_from_node_or_url(
                node=anchor,
                url=full_url,
                title=title,
            )
            if source_job_id in seen_ids:
                continue
            seen_ids.add(source_job_id)
            fallback_cls = merge_classification_paths(
                "cyberport",
                base_id=classification_id,
                base_name=classification_name,
            )
            cards.append(
                ListingCard(
                    source_job_id=source_job_id,
                    source_url=full_url,
                    title=title,
                    company_name=CYBERPORT_COMPANY_NAME,
                    location=CYBERPORT_DEFAULT_LOCATION,
                    source_classification_id=classification_id,
                    source_classification_name=classification_name,
                    source_industry_label="Digital Technology & Innovation",
                    raw_data={"source_classifications": fallback_cls} if fallback_cls else {},
                    has_full_detail=False,
                )
            )

    has_more = bool(cards) and raw_has_next
    result = ListingPageResult(
        cards=cards,
        has_more=has_more,
        next_page=(page + 1) if has_more else None,
        total_count=len(cards),
        observed_page=observed_page,
    )
    result.require_page("cyberport", page)
    return result


def parse_cyberport_detail(
    raw_html: str,
    *,
    source_url: str,
    fallback_job_id: str = "",
    fallback_title: str = "",
    card: Mapping[str, Any] | None = None,
) -> JobDetailData:
    """Parse a Cyberport job detail page via JSON-LD or semantic HTML containers."""
    raise_if_blocked_html(raw_html, source_site="cyberport", source_url=source_url)
    card_map = dict(card or {})
    resolved_id = (
        str(fallback_job_id or card_map.get("source_job_id") or "").strip()
        or _extract_id_from_node_or_url(
            node=None,
            url=source_url,
            title=fallback_title,
        )
    )
    resolved_fallback_title = (
        clean_text(fallback_title) or clean_text(card_map.get("title")) or ""
    )

    posting = select_detail_posting(
        raw_html, card=card_map, source_url=source_url,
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
            raise ValueError("cyberport detail page has empty job description")
        raw_detail_data = {**card_map, **detail.raw_data}
        emp_tokens = extract_raw_employment_tokens(
            posting.get("employmentType"),
            detail.employment_type,
            card_map.get("employment_types"),
            card_map.get("employment_type"),
        )
        if emp_tokens:
            raw_detail_data["employment_types"] = emp_tokens
        cls_paths = merge_classification_paths(
            "cyberport",
            base_id=clean_text(card_map.get("source_classification_id")),
            base_name=clean_text(card_map.get("source_classification_name")),
            existing=card_map.get("source_classifications"),
            extra=[(None, clean_text(posting.get("occupationalCategory")))],
        )
        if cls_paths:
            raw_detail_data["source_classifications"] = cls_paths
        return JobDetailData(
            source_job_id=resolved_id or detail.source_job_id,
            source_url=source_url or detail.source_url,
            title=detail.title or resolved_fallback_title,
            description=resolved_description,
            company_name=detail.company_name
            or clean_text(card_map.get("company_name"))
            or CYBERPORT_COMPANY_NAME,
            location=detail.location
            or clean_text(card_map.get("location"))
            or CYBERPORT_DEFAULT_LOCATION,
            salary_range=detail.salary_range or clean_text(card_map.get("salary_range")),
            employment_type=detail.employment_type
            or clean_text(card_map.get("employment_type")),
            posted_date=detail.posted_date or clean_text(card_map.get("posted_date")),
            source_classification_id=clean_text(card_map.get("source_classification_id")),
            source_classification_name=clean_text(
                card_map.get("source_classification_name")
            ),
            work_arrangement=detail.work_arrangement
            or clean_text(card_map.get("work_arrangement")),
            source_industry_label=detail.source_industry_label
            or "Digital Technology & Innovation",
            raw_data=raw_detail_data,
        )

    soup = BeautifulSoup(raw_html, "html.parser")
    title_el = soup.select_one("h1.job-title, h1.career-title, .vacancy-title, h1")
    raw_heading = clean_text(title_el.get_text(" ", strip=True)) if title_el else None
    if raw_heading and re.fullmatch(
        r"(?:(?:this )?(?:job|job posting|vacancy|position) (?:is |has )?"
        r"(?:expired|closed|no longer available)|此職位已過期)[.!。]?",
        raw_heading, re.I,
    ):
        raise VacancyExpiredError("cyberport vacancy explicitly closed")
    if raw_heading and _ERROR_TITLE_RE.search(raw_heading):
        raw_heading = None
    body_text = clean_text(soup.get_text(" ", strip=True))
    if raw_heading is None and has_soft_404_body(body_text):
        raise ValueError("cyberport detail page is unavailable or expired")

    extracted_desc = extract_main_description(
        soup,
        (
            ".job-description",
            ".career-detail",
            ".vacancy-detail",
            ".entry-content",
            ".page-content",
        ),
    )
    if raw_heading is None and extracted_desc is None:
        raise ValueError("cyberport detail page is missing job content")

    title = raw_heading or resolved_fallback_title
    description = extracted_desc or clean_text(card_map.get("description"))
    if not description:
        raise ValueError("cyberport detail page has empty job description")

    company_el = soup.select_one(".company-name, .employer, .hiring-organization")
    loc_el = soup.select_one(".job-location, .location")
    emp_el = soup.select_one(".employment-type, .job-type")
    salary_el = soup.select_one(".salary, .job-salary")
    date_el = soup.select_one(".posted-date, .post-date, time")

    page_text = soup.get_text(" ", strip=True)
    ref_match = _JOB_REF_RE.search(page_text)

    raw_data = dict(card_map)
    if ref_match:
        raw_data["job_ref"] = ref_match.group(1)
    resolved_emp = (
        clean_text(emp_el.get_text(" ", strip=True)) if emp_el else None
    ) or clean_text(card_map.get("employment_type"))
    emp_tokens = extract_raw_employment_tokens(
        clean_text(emp_el.get_text(" ", strip=True)) if emp_el else None,
        card_map.get("employment_types"),
        card_map.get("employment_type"),
    )
    if emp_tokens:
        raw_data["employment_types"] = emp_tokens
    cls_paths = merge_classification_paths(
        "cyberport",
        base_id=clean_text(card_map.get("source_classification_id")),
        base_name=clean_text(card_map.get("source_classification_name")),
        existing=card_map.get("source_classifications"),
    )
    if cls_paths:
        raw_data["source_classifications"] = cls_paths

    return JobDetailData(
        source_job_id=resolved_id,
        source_url=source_url,
        title=title,
        description=description,
        company_name=(
            clean_text(company_el.get_text(" ", strip=True)) if company_el else None
        )
        or clean_text(card_map.get("company_name"))
        or CYBERPORT_COMPANY_NAME,
        location=(clean_text(loc_el.get_text(" ", strip=True)) if loc_el else None)
        or clean_text(card_map.get("location"))
        or CYBERPORT_DEFAULT_LOCATION,
        salary_range=(
            clean_text(salary_el.get_text(" ", strip=True)) if salary_el else None
        )
        or clean_text(card_map.get("salary_range")),
        employment_type=resolved_emp,
        posted_date=(
            clean_text(date_el.get("datetime") or date_el.get_text(" ", strip=True))
            if date_el
            else None
        )
        or clean_text(card_map.get("posted_date")),
        source_classification_id=clean_text(card_map.get("source_classification_id")),
        source_classification_name=clean_text(card_map.get("source_classification_name")),
        work_arrangement=clean_text(card_map.get("work_arrangement")),
        source_industry_label="Digital Technology & Innovation",
        raw_data=raw_data,
    )


class CyberportConnector(BaseSourceConnector):
    """Browser-backed connector for Cyberport Careers (raises SourceBlockedError on Cloudflare)."""

    source_site = "cyberport"
    payload_hydrates_detail = False
    allowed_hosts = ("cyberport.hk",)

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
            for native_id, label, url_path, search_term in CYBERPORT_CATEGORIES
        )

    async def fetch_listing_page(
        self,
        client: httpx.AsyncClient,
        target: Mapping[str, Any],
        page: int,
        *,
        browser_runner: Any = None,
    ) -> ListingPageResult:
        page_num = max(1, int(page))
        native_id = str(target.get("native_id") or "all").strip() or "all"
        cat_info = _CATEGORY_BY_ID.get(native_id)
        url_path = clean_text(target.get("url_path")) or (
            cat_info[1] if cat_info else CYBERPORT_CAREERS_PATH
        )
        classification_id = str(
            target.get("classification_id") or f"{self.source_site}:{native_id}"
        )
        classification_name = (
            clean_text(target.get("classification_name"))
            or (cat_info[0] if cat_info else native_id)
        )

        target_url = self.validate_request_url(
            _append_page_query(
                normalize_url(url_path, CYBERPORT_BASE_URL),
                page_num,
            )
        )
        html, final_url = await self.get_html(
            client,
            target_url,
            browser_runner=browser_runner,
            wait_selector=".career-item, .job-item, .job-card, main",
        )
        _raise_if_cyberport_blocked(html, url=final_url or target_url)
        if page_num > 1 and final_url:
            req_split = urlsplit(target_url)
            fin_split = urlsplit(final_url)
            fin_pages = parse_qs(fin_split.query).get("page") or []
            if req_split.path.rstrip("/") != fin_split.path.rstrip("/") or str(page_num) not in fin_pages:
                return ListingPageResult(cards=[], has_more=False, next_page=None)
        return await run_worker_io(
            parse_cyberport_listing,
            html,
            page=page_num,
            base_url=final_url or target_url,
            classification_id=classification_id,
            classification_name=classification_name,
        )

    def hydrate_detail_from_listing(self, card: Mapping[str, Any]) -> JobDetailData | None:
        description = clean_text(card.get("description"))
        if (not card.get("has_full_detail") or not description or len(description) < 60
                or description.endswith(("...", "…"))):
            return None
        return super().hydrate_detail_from_listing(card)

    async def fetch_job_detail(
        self,
        client: httpx.AsyncClient,
        card: Mapping[str, Any],
        *,
        browser_runner: Any = None,
    ) -> JobDetailData:
        hydrated = self.hydrate_detail_from_listing(card)
        if hydrated is not None and bool(card.get("has_full_detail")):
            return hydrated

        source_url = str(
            card.get("source_url") or card.get("canonical_job_url") or ""
        ).strip()
        if not source_url:
            raise ValueError("cyberport card missing source_url")
        source_url = self.validate_request_url(source_url)

        html, final_url = await self.get_html(
            client,
            source_url,
            browser_runner=browser_runner,
            wait_selector="h1, .job-description, .career-detail, main",
        )
        _raise_if_cyberport_blocked(html, url=final_url or source_url)
        if final_url:
            req_path = urlsplit(source_url).path.lower()
            fin_path = urlsplit(final_url).path.lower()
            if req_path not in _NAV_PATH_EXCLUSIONS and fin_path in _NAV_PATH_EXCLUSIONS:
                raise ValueError(
                    f"cyberport detail redirected to listing hub {final_url!r} when {source_url!r} was requested"
                )
        return await run_worker_io(
            parse_cyberport_detail,
            html,
            source_url=final_url or source_url,
            fallback_job_id=str(card.get("source_job_id") or "").strip(),
            fallback_title=str(card.get("title") or "").strip(),
            card=card,
        )
