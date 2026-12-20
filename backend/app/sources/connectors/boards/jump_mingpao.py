"""JUMP (Ming Pao) Hong Kong connector (browser-backed, WAF-safe, never bypasses CAPTCHA)."""

from __future__ import annotations

from collections.abc import Mapping
import re
from typing import Any
from urllib.parse import urlencode
from weakref import WeakKeyDictionary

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
    extract_json_ld_job_postings,
    extract_main_description,
    normalize_url,
    parse_json_ld_to_detail,
    stable_slug_id,
)
from app.sources.connectors.boards._evidence_helpers import (
    extract_raw_employment_tokens,
    merge_classification_paths,
)
from app.sources.connectors.detail_identity import select_detail_posting

JUMP_BASE_URL = "https://jump.mingpao.com"
JUMP_SEARCH_URL = f"{JUMP_BASE_URL}/job/search/Jobs"

JUMP_HK_CATEGORIES: tuple[tuple[str, str, str | None], ...] = (
    ("all_hk", "All Hong Kong Jobs", None),
    ("education", "Education & Training", "Education"),
    ("social_welfare", "Social Services & NGO", "Social Worker"),
    ("healthcare_medical", "Healthcare & Medical", "Nurse"),
    ("it_engineering", "IT & Engineering", "IT"),
    ("banking_finance", "Banking, Finance & Accounting", "Accounting"),
    ("marketing_media", "Marketing, Media & PR", "Marketing"),
    ("admin_hr", "Administration & HR", "Admin"),
    ("government_public", "Government & Public Sector", "Officer"),
)

_JUMP_JOB_PATH_RE = re.compile(
    r"/job/detail/(?:Jobs/)?(?:\d+/([A-Za-z0-9_-]{3,40})(?:/|$)|(\d+)(?:/|$))", re.I,
)
_JUMP_SEGMENT_CODE_RE = re.compile(
    r"/job/detail/Jobs/\d+/([A-Za-z0-9_-]{3,40})(?:/|$|\?)",
    re.IGNORECASE,
)
_JUMP_DETAIL_HREF_RE = re.compile(
    r"(?:/job/detail/Jobs/|/job/detail/|jobid=|id=)(\d+)",
    re.IGNORECASE,
)
_JUMP_JOB_LINK_RE = re.compile(r"/job/detail/", re.IGNORECASE)
_JUMP_DATE_RE = re.compile(r"\d{4}[-/]\d{1,2}[-/]\d{1,2}|\d{1,2}[-/]\d{1,2}[-/]\d{4}")
_JUMP_SALARY_RE = re.compile(
    r"(?:HK\$|\$|HKD)\s*[\d,]+(?:\.\d+)?(?:\s*[Kk])?"
    r"(?:\s*(?:[-–—]|to|至)\s*(?:(?:HK\$|\$|HKD)\s*)?[\d,]+(?:\.\d+)?(?:\s*[Kk])?)?"
    r"(?:\s*(?:per\s+(?:month|annum|year|day|hour)|p\.?\s*[ma]\.?|/\s*(?:mo|mth|month|yr|year|hr|hour|day)))?",
    re.IGNORECASE,
)


def _is_disabled_next(node: Tag) -> bool:
    if node.has_attr("disabled") or str(node.get("aria-disabled") or "").lower() == "true":
        return True
    classes = [str(c).lower() for c in (node.get("class") or [])]
    if "disabled" in classes:
        return True
    parent = node.parent
    return isinstance(parent, Tag) and "disabled" in [
        str(c).lower() for c in (parent.get("class") or [])
    ]


def extract_jump_job_id(href: str) -> str:
    seg_match = _JUMP_SEGMENT_CODE_RE.search(href or "")
    if seg_match:
        return seg_match.group(1)
    match = _JUMP_DETAIL_HREF_RE.search(href or "")
    if match:
        return match.group(1)
    tail = str(href or "").split("?", 1)[0].rstrip("/").rsplit("/", 1)[-1]
    if tail and re.fullmatch(r"[A-Za-z0-9_-]{3,40}", tail):
        return tail
    return stable_slug_id("jump_mingpao", href)


def _active_jump_pagination_page(soup: BeautifulSoup) -> int | None:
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


def parse_jump_mingpao_listing_html(
    raw_html: str,
    *,
    base_url: str = JUMP_BASE_URL,
    page: int = 1,
    classification_id: str | None = None,
    classification_name: str | None = None,
) -> ListingPageResult:
    """Parse JUMP (Ming Pao) search results HTML into ListingPageResult."""
    soup = BeautifulSoup(raw_html or "", "html.parser")
    cards: list[ListingCard] = []
    seen_ids: set[str] = set()

    # 1. Structured JSON-LD JobPosting items if embedded on listing page.
    for posting in extract_json_ld_job_postings(soup):
        try:
            url = clean_text(posting.get("url")) or ""
            title = clean_text(posting.get("title")) or ""
            if not title:
                continue
            job_id = extract_jump_job_id(url) if url else stable_slug_id("jump_mingpao", title)
            if job_id in seen_ids:
                continue
            detail = parse_json_ld_to_detail(
                posting,
                fallback_id=job_id,
                fallback_url=normalize_url(url, base_url) if url else JUMP_SEARCH_URL,
                fallback_title=title,
            )
            seen_ids.add(job_id)
        except (ValueError, TypeError, AttributeError):
            continue
        raw_ld_data = dict(detail.raw_data)
        emp_tokens = extract_raw_employment_tokens(
            posting.get("employmentType"), detail.employment_type
        )
        if emp_tokens:
            raw_ld_data["employment_types"] = emp_tokens
        cls_paths = merge_classification_paths(
            "jump_mingpao", base_id=classification_id, base_name=classification_name
        )
        if cls_paths:
            raw_ld_data["source_classifications"] = cls_paths
        cards.append(
            ListingCard(
                source_job_id=detail.source_job_id,
                source_url=detail.source_url,
                title=detail.title,
                company_name=detail.company_name,
                location=detail.location or "Hong Kong",
                salary_range=detail.salary_range,
                employment_type=detail.employment_type,
                posted_date=detail.posted_date,
                description=detail.description,
                source_classification_id=classification_id,
                source_classification_name=classification_name,
                source_industry_label=detail.source_industry_label,
                raw_data=raw_ld_data,
                has_full_detail=bool(detail.description),
            )
        )

    # 2. HTML job cards linking to /job/detail/...
    card_containers = soup.select(
        ".job-item, .job-card, .job-list-item, .search-result-item, article.job, tr.job-row"
    )
    for container in card_containers:
        anchor = container.find("a", href=_JUMP_JOB_LINK_RE)
        if anchor is None:
            continue
        href = str(anchor.get("href") or "").strip()
        title = clean_text(anchor.get_text(" ", strip=True)) or ""
        if not href or not title:
            continue
        job_id = extract_jump_job_id(href)
        if job_id in seen_ids:
            continue
        seen_ids.add(job_id)

        company_el = container.select_one(
            ".company, .company-name, .employer, .employer-name, [data-field='company']"
        )
        loc_el = container.select_one(".location, .job-location, [data-field='location']")
        sal_el = container.select_one(".salary, .job-salary, [data-field='salary']")
        date_el = container.select_one(".date, .post-date, .posted-date, time")
        emp_el = container.select_one(".job-type, .employment-type")

        container_text = clean_text(container.get_text(" ", strip=True)) or ""
        salary_range = (
            clean_text(sal_el.get_text(" ", strip=True)) if sal_el is not None else None
        )
        if not salary_range:
            sal_match = _JUMP_SALARY_RE.search(container_text)
            if sal_match:
                salary_range = sal_match.group(0)

        posted_date = (
            clean_text(date_el.get_text(" ", strip=True)) if date_el is not None else None
        )
        if not posted_date:
            date_match = _JUMP_DATE_RE.search(container_text)
            if date_match:
                posted_date = date_match.group(0)

        raw_emp = clean_text(emp_el.get_text(" ", strip=True)) if emp_el is not None else None
        emp_tokens = extract_raw_employment_tokens(raw_emp)
        raw_card_data: dict[str, Any] = {"href": href}
        if emp_tokens:
            raw_card_data["employment_types"] = emp_tokens
        cls_paths = merge_classification_paths(
            "jump_mingpao", base_id=classification_id, base_name=classification_name
        )
        if cls_paths:
            raw_card_data["source_classifications"] = cls_paths
        cards.append(
            ListingCard(
                source_job_id=job_id,
                source_url=normalize_url(href, base_url),
                title=title,
                company_name=(
                    clean_text(company_el.get_text(" ", strip=True))
                    if company_el is not None
                    else None
                ),
                location=(
                    clean_text(loc_el.get_text(" ", strip=True))
                    if loc_el is not None
                    else "Hong Kong"
                ),
                salary_range=salary_range,
                employment_type=raw_emp,
                posted_date=posted_date,
                source_classification_id=classification_id,
                source_classification_name=classification_name,
                raw_data=raw_card_data,
                has_full_detail=False,
            )
        )

    # 3. Direct anchor fallback if cards use custom wrapper classes.
    if not cards:
        for anchor in soup.find_all("a", href=_JUMP_JOB_LINK_RE):
            href = str(anchor.get("href") or "").strip()
            title = clean_text(anchor.get_text(" ", strip=True)) or ""
            if not href or not title or len(title) < 3:
                continue
            job_id = extract_jump_job_id(href)
            if job_id in seen_ids:
                continue
            seen_ids.add(job_id)
            fallback_cls = merge_classification_paths(
                "jump_mingpao", base_id=classification_id, base_name=classification_name
            )
            fallback_raw: dict[str, Any] = {"href": href}
            if fallback_cls:
                fallback_raw["source_classifications"] = fallback_cls
            cards.append(
                ListingCard(
                    source_job_id=job_id,
                    source_url=normalize_url(href, base_url),
                    title=title,
                    location="Hong Kong",
                    source_classification_id=classification_id,
                    source_classification_name=classification_name,
                    raw_data=fallback_raw,
                    has_full_detail=False,
                )
            )

    next_page_num = page + 1
    active_page = _active_jump_pagination_page(soup)
    stalled_on_earlier_page = active_page is not None and active_page < page
    has_next = (
        not stalled_on_earlier_page
        and (
            any(
                not _is_disabled_next(a)
                for a in soup.find_all("a", attrs={"rel": lambda v: bool(v and "next" in v)})
            )
            or any(
                not _is_disabled_next(a)
                for a in soup.find_all(
                    "a",
                    href=re.compile(
                        rf"(?:/job/search/Jobs/{next_page_num}(?:[/?#]|$)|[?&](?:p|page)={next_page_num}(?:&|$))",
                        re.I,
                    ),
                )
            )
            or any(
                not _is_disabled_next(a)
                for a in soup.select("a.next, li.next a, a[aria-label*='Next']")
            )
        )
    )
    has_more = bool(cards) and has_next

    return ListingPageResult(
        cards=cards,
        has_more=has_more,
        next_page=next_page_num if has_more else None,
        observed_page=active_page,
    )


def parse_jump_mingpao_detail_html(
    raw_html: str,
    *,
    source_url: str,
    fallback_card: Mapping[str, Any] | None = None,
) -> JobDetailData:
    """Parse JUMP (Ming Pao) detail HTML (JSON-LD primary + HTML selectors fallback)."""
    card = fallback_card or {}
    fallback_id = str(card.get("source_job_id") or "").strip() or extract_jump_job_id(
        source_url
    )
    fallback_title = clean_text(card.get("title")) or ""

    posting = select_detail_posting(
        raw_html, card=card, source_url=source_url,
        url_pattern=_JUMP_JOB_PATH_RE,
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
            "jump_mingpao",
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
    # Real JUMP detail pages render company name in `h1.cn_wrap` and job title in
    # `.color_position h1` (or `h1:not(.cn_wrap)`).
    title_el = (
        soup.select_one(".color_position h1")
        or soup.select_one("h1:not(.cn_wrap)")
        or soup.find("h1")
    )
    title = clean_text(title_el.get_text(" ", strip=True)) if title_el else fallback_title
    company_el = (
        soup.select_one("h1.cn_wrap")
        or soup.select_one(
            ".company-name, .employer-name, .job-company, [data-field='company']"
        )
    )
    loc_el = soup.select_one(".job-location, .location, [data-field='location']")
    sal_el = soup.select_one(".job-salary, .salary, [data-field='salary']")
    date_el = soup.select_one(".post-date, .posted-date, time")
    emp_el = soup.select_one(".employment-type, .job-type")

    # Parse structured inline metadata (`Post Date: ... Functions: ... Salary: ... Location: ...`)
    meta_loc: str | None = None
    meta_sal: str | None = None
    meta_date: str | None = None
    meta_emp: str | None = None
    meta_functions: str | None = None
    meta_box = soup.select_one(".col-xs-9.txt_12px")
    if meta_box is not None:
        meta_text = clean_text(meta_box.get_text(" ", strip=True)) or ""
        m_date = re.search(r"Post Date:\s*([^\n]+?)(?=\s+(?:Functions|Types|Education|Salary|Location|Website):|$)", meta_text)
        m_loc = re.search(r"Location:\s*([^\n]+?)(?=\s+(?:Website|Post Date|Functions|Types|Education|Salary):|$)", meta_text)
        m_sal = re.search(r"Salary:\s*([^\n]+?)(?=\s+(?:Location|Website|Post Date|Functions|Types|Education):|$)", meta_text)
        m_emp = re.search(r"Types:\s*([^\n]+?)(?=\s+(?:Education|Salary|Location|Website|Post Date|Functions):|$)", meta_text)
        m_func = re.search(r"Functions:\s*([^\n]+?)(?=\s+(?:Types|Education|Salary|Location|Website|Post Date):|$)", meta_text)
        for attr_name, match in (
            ("date", m_date),
            ("loc", m_loc),
            ("sal", m_sal),
            ("emp", m_emp),
            ("func", m_func),
        ):
            val = clean_text(match.group(1)) if match else None
            if val and val not in {"-", "N/A", "n/a"}:
                if attr_name == "date":
                    meta_date = val
                elif attr_name == "loc":
                    meta_loc = val
                elif attr_name == "sal":
                    meta_sal = val
                elif attr_name == "emp":
                    meta_emp = val
                elif attr_name == "func":
                    meta_functions = val

    description = extract_main_description(
        soup,
        selectors=(
            ".job-description",
            ".job-detail-content",
            "#job-description",
            ".job-content",
        ),
    )
    if not description and title_el is not None:
        # Walk up to the JUMP detail card container and collect body paragraphs/blocks
        # following the title header.
        container = title_el.find_parent("div", class_="margin1em0")
        detail_col = container.parent if container is not None else None
        if detail_col is not None:
            parts: list[str] = []
            passed_title = False
            for child in detail_col.find_all(["p", "div", "ul", "ol"], recursive=False):
                if child is container:
                    passed_title = True
                    continue
                if not passed_title:
                    continue
                chunk = clean_text(child.get_text(" ", strip=True))
                if chunk and chunk not in parts:
                    parts.append(chunk)
            if parts:
                description = "\n\n".join(parts)

    resolved_emp = (
        meta_emp
        or (clean_text(emp_el.get_text(" ", strip=True)) if emp_el is not None else None)
        or clean_text(card.get("employment_type"))
    )
    raw_data = dict(card)
    emp_tokens = extract_raw_employment_tokens(
        meta_emp,
        clean_text(emp_el.get_text(" ", strip=True)) if emp_el is not None else None,
        card.get("employment_types"),
        card.get("employment_type"),
    )
    if emp_tokens:
        raw_data["employment_types"] = emp_tokens
    extra_fn_paths: list[tuple[str | None, str | None]] = []
    if meta_functions:
        raw_data["functions_raw"] = meta_functions
        for part in re.split(r"\s*[,、]\s*", meta_functions):
            cleaned_part = clean_text(part)
            if cleaned_part:
                extra_fn_paths.append((None, cleaned_part))
    cls_paths = merge_classification_paths(
        "jump_mingpao",
        base_id=clean_text(card.get("source_classification_id")),
        base_name=clean_text(card.get("source_classification_name")),
        existing=card.get("source_classifications"),
        extra=extra_fn_paths,
    )
    if cls_paths:
        raw_data["source_classifications"] = cls_paths

    return JobDetailData(
        source_job_id=fallback_id,
        source_url=source_url,
        title=title or fallback_title,
        description=description,
        company_name=(
            clean_text(company_el.get_text(" ", strip=True))
            if company_el is not None
            else clean_text(card.get("company_name"))
        ),
        location=(
            meta_loc
            or (clean_text(loc_el.get_text(" ", strip=True)) if loc_el is not None else None)
            or clean_text(card.get("location"))
            or "Hong Kong"
        ),
        salary_range=(
            meta_sal
            or (clean_text(sal_el.get_text(" ", strip=True)) if sal_el is not None else None)
            or clean_text(card.get("salary_range"))
        ),
        employment_type=resolved_emp,
        posted_date=(
            meta_date
            or (clean_text(date_el.get_text(" ", strip=True)) if date_el is not None else None)
            or clean_text(card.get("posted_date"))
        ),
        source_classification_id=clean_text(card.get("source_classification_id")),
        source_classification_name=clean_text(card.get("source_classification_name")),
        work_arrangement=clean_text(card.get("work_arrangement")),
        source_industry_label=clean_text(card.get("source_industry_label")),
        raw_data=raw_data,
    )


class JumpMingPaoConnector(BaseSourceConnector):
    """Browser-backed connector for JUMP (Ming Pao) Hong Kong.

    Uses `self.get_html(..., browser_runner=browser_runner)` and surfaces
    Cloudflare/Turnstile challenges cleanly via `SourceBlockedError` without
    ever attempting CAPTCHA bypass.
    """

    source_site = "jump_mingpao"
    allowed_hosts = ("mingpao.com",)

    def __init__(self) -> None:
        self._last_page: WeakKeyDictionary[
            httpx.AsyncClient, tuple[str, int, tuple[str, ...]]
        ] = WeakKeyDictionary()

    def categories(self) -> tuple[ConnectorCategory, ...]:
        return tuple(
            ConnectorCategory(
                native_id=native_id,
                label=label,
                query_kind="keyword" if keyword else "all",
                url_path="/job/search/Jobs",
                search_term=keyword,
                country_code="HK",
            )
            for native_id, label, keyword in JUMP_HK_CATEGORIES
        )

    def _build_listing_url(self, target: Mapping[str, Any], page: int) -> str:
        url_path = str(target.get("url_path") or "/job/search/Jobs").strip().rstrip("/")
        page_num = max(1, int(page))
        if page_num > 1 and not url_path.endswith(f"/{page_num}"):
            url_path = f"{url_path}/{page_num}"
        base = normalize_url(url_path, JUMP_BASE_URL)
        native_id = str(target.get("native_id") or "all_hk").strip()
        search_term = str(target.get("search_term") or "").strip()
        if not search_term:
            for cat_id, _label, kw in JUMP_HK_CATEGORIES:
                if cat_id == native_id and kw:
                    search_term = kw
                    break
        if not search_term:
            return base
        sep = "&" if "?" in base else "?"
        return f"{base}{sep}{urlencode({'Keyword': search_term})}"

    async def fetch_listing_page(
        self,
        client: httpx.AsyncClient,
        target: Mapping[str, Any],
        page: int,
        *,
        browser_runner: Any = None,
    ) -> ListingPageResult:
        native_id = str(target.get("native_id") or "all_hk").strip()
        classification_id = str(
            target.get("classification_id") or f"{self.source_site}:{native_id}"
        )
        classification_name = str(target.get("classification_name") or native_id)
        page_num = max(1, int(page))
        wait_selector = "a[href*='/job/detail/']"

        base_url = self.validate_request_url(self._build_listing_url(target, 1))
        click = getattr(browser_runner, "click_pagination_item", None)

        async def click_page():
            if not callable(click):
                return None
            return await click(
                base_url=base_url,
                item_selectors=(
                    ".pagination li a", ".pagination a", "a.next", "li.next a",
                    "a[aria-label*='Next']",
                ),
                target_page=page_num,
                wait_selector=wait_selector,
            )

        def parse(html: str) -> ListingPageResult:
            return parse_jump_mingpao_listing_html(
                html, base_url=JUMP_BASE_URL, page=page_num,
                classification_id=classification_id, classification_name=classification_name,
            )

        # After a confirmed JS-only fallback, a fresh direct URL can silently
        # return page 1 again, even though the previous page was page 2.
        can_continue = getattr(browser_runner, "can_continue_pagination", None)
        clicked = None
        if page_num > 1 and click and can_continue and can_continue(base_url, page_num):
            clicked = await click_page()
        if clicked is None:
            raw_html, _ = await self.get_html(
                client, self._build_listing_url(target, page_num),
                browser_runner=browser_runner, wait_selector=wait_selector,
            )
        else:
            raw_html = clicked.html
        result = await run_worker_io(parse, raw_html)
        target_key = f"{classification_id}:{base_url}"
        previous = self._last_page.get(client)
        # Retried requests and concurrent workers may share a target, not a cursor.
        prev_ids = previous[2] if previous and previous[:2] == (target_key, page_num - 1) else None
        current_ids = tuple(card.source_job_id for card in result.cards)
        stale = result.observed_page is not None and result.observed_page < page_num
        if page_num > 1 and clicked is None and click and (stale or (current_ids and prev_ids and set(current_ids) == set(prev_ids))):
            clicked = await click_page()
            if clicked is not None:
                result = await run_worker_io(parse, clicked.html)
                current_ids = tuple(card.source_job_id for card in result.cards)

        result.require_page(self.source_site, page_num)
        if current_ids and prev_ids and set(current_ids) == set(prev_ids):
            raise ValueError("JUMP pagination repeated the previous page")
        self._last_page[client] = (target_key, page_num, current_ids)
        return result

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
            raise ValueError("jump_mingpao card is missing source_url")
        source_url = self.validate_request_url(source_url)
        raw_html, final_url = await self.get_html(
            client,
            source_url,
            browser_runner=browser_runner,
            wait_selector="h1, .job-description, script[type='application/ld+json']",
        )
        return await run_worker_io(
            parse_jump_mingpao_detail_html,
            raw_html,
            source_url=final_url or source_url,
            fallback_card=card,
        )
