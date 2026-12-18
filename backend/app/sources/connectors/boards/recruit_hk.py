"""Recruit.com.hk connector (HTML category listings + ASP.NET postback + lenient JSON-LD)."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
import re
from typing import Any
from urllib.parse import urlsplit
from weakref import WeakKeyDictionary

from bs4 import BeautifulSoup
import httpx

from app.scraper.isolated_worker_pool import run_worker_io
from app.sources.connectors.base import (
    DEFAULT_HTTP_HEADERS,
    BaseSourceConnector,
    ConnectorCategory,
    JobDetailData,
    ListingCard,
    ListingPageResult,
    clean_text,
    detect_waf_or_block,
    extract_main_description,
    html_to_text,
    normalize_listing_page,
    normalize_url,
    parse_json_ld_to_detail,
    stable_slug_id,
)
from app.sources.connectors.boards._detail_guards import (
    has_soft_404_body,
    is_error_or_expired_heading,
    raise_if_blocked_html,
)
from app.sources.connectors.boards._evidence_helpers import attach_source_evidence
from app.sources.connectors.detail_identity import select_detail_posting

RECRUIT_HK_BASE_URL = "https://www.recruit.com.hk"

# Verified top-level categories from homepage #JobCatFuncList
RECRUIT_HK_CATEGORIES: tuple[tuple[str, str, str], ...] = (
    ("26000", "Information Technology (IT)", "/job-category/資訊科技-it/26000"),
    ("11000", "Accounting / Auditing", "/job-category/會計-審計-accounting-auditing/11000"),
    (
        "13000",
        "Banking / Finance / Securities",
        "/job-category/銀行-金融-證券-banking-finance-securities/13000",
    ),
    (
        "12000",
        "Administration / Secretary",
        "/job-category/行政-秘書-administration-secretary/12000",
    ),
    ("20000", "Engineering", "/job-category/工程-engineering/20000"),
    ("14000", "Building / Architectural", "/job-category/樓宇-建築-building-architectural/14000"),
    ("41000", "Marketing / Public Relations", "/job-category/市場營銷-公共關係-marketing-public-relations/41000"),
    ("44000", "Sales", "/job-category/銷售-sales/44000"),
    ("43000", "Retail", "/job-category/零售-retail/43000"),
    ("17000", "Customer Service", "/job-category/客戶服務-customer-service/17000"),
    ("18000", "Design", "/job-category/設計-design/18000"),
    ("19000", "Education", "/job-category/教育-education/19000"),
    ("23000", "Catering", "/job-category/餐飲-catering/23000"),
    ("53460", "Hospitality / Hotel", "/job-category/款待-酒店-hospitality-hotel/53460"),
    ("24000", "Human Resources", "/job-category/人力資源-human-resources/24000"),
    ("25000", "Insurance", "/job-category/保險-insurance/25000"),
    (
        "28000",
        "Logistics / Transportation / Shipping",
        "/job-category/物流-運輸-船務-logistics-transportation-shipping/28000",
    ),
    ("29000", "Manufacturing", "/job-category/製造-manufacturing/29000"),
    (
        "30000",
        "Hospital / Medical / Pharmaceutical",
        "/job-category/醫院-醫療-醫藥-hospital-medical-pharmaceutical/30000",
    ),
    (
        "31000",
        "Merchandising / Purchasing",
        "/job-category/採購-merchandising-purchasing/31000",
    ),
    (
        "32000",
        "Property / Estate Management / Security",
        "/job-category/物業-物業管理-保安-property-estate-management-security/32000",
    ),
    ("27000", "Professional Services", "/job-category/專業服務-professional-services/27000"),
    ("53600", "NGO / Social Services", "/job-category/非政府組織-社會服務-ngo-social-services/53600"),
    ("53700", "Government", "/job-category/政府-government/53700"),
    ("54000", "Sciences / Lab / R&D", "/job-category/科學-實驗室-研究及開發-sciences-lab-r-d/54000"),
)

_POSTBACK_RE = re.compile(
    r"""__doPostBack\(\s*['"]([^'"]+)['"]\s*,\s*['"]([^'"]*)['"]\s*\)"""
)
_JOB_ID_RE = re.compile(r"/job-detail/[^/]+/[^/]+/([A-Za-z0-9_-]+)")
_MISSING_SALARY_TOKENS = {"--", "-", "n/a", "na", "negotiable", "hkd n/a per month"}


def _clean_recruit_salary(value: str | None) -> str | None:
    cleaned = clean_text(value)
    if not cleaned:
        return None
    lower = cleaned.lower()
    if (
        lower in _MISSING_SALARY_TOKENS
        or "n/a" in lower
        or "negotiable" in lower
        or "unspecified" in lower
    ):
        return None
    return cleaned


def extract_recruit_job_id(href: str, row_id: str | None = None) -> str:
    if row_id and str(row_id).strip():
        return str(row_id).strip()
    match = _JOB_ID_RE.search(href or "")
    if match:
        return match.group(1)
    return stable_slug_id("recruit_hk", href)


@dataclass(repr=False)
class _RecruitPager:
    fields: dict[str, str]
    actions: dict[int | None, tuple[str, str]]
    active_page: int | None

    def payload(self, page: int | None) -> dict[str, str] | None:
        action = self.actions.get(page)
        if not action:
            return None
        target, argument = action
        return {**self.fields, "__EVENTTARGET": target, "__EVENTARGUMENT": argument}


def _read_pager(soup: BeautifulSoup) -> _RecruitPager:
    form = soup.find("form")
    pager = soup.find(id=re.compile(r"pagerBottom|pagerTop", re.I)) or soup
    current = pager.find(class_=re.compile(r"^CurrentPage$", re.I))
    text = current.get_text(strip=True) if current else ""
    active_page = int(text) if text.isdecimal() else None
    actions: dict[int | None, tuple[str, str]] = {}
    for anchor in pager.find_all("a", href=_POSTBACK_RE):
        classes = anchor.get("class")
        has_disabled_class = (
            isinstance(classes, list) and "disabled" in classes
        ) or (
            isinstance(classes, str) and "disabled" in classes.split()
        )
        if (
            anchor.has_attr("disabled")
            or str(anchor.get("aria-disabled") or "").lower() == "true"
            or has_disabled_class
        ):
            continue
        match = _POSTBACK_RE.search(str(anchor["href"]))
        if not match:
            continue
        groups = match.groups()
        if len(groups) != 2:
            continue
        action_pair = (str(groups[0]), str(groups[1]))
        text = anchor.get_text(strip=True)
        if text.isdecimal():
            actions[int(text)] = action_pair
        if "next-page" in str(anchor.get("class") or "").lower():
            actions[None] = action_pair
    if not actions:
        return _RecruitPager({}, {}, active_page)
    if not form:
        raise ValueError("RecruitHK pagination is missing its form")
    data: dict[str, str] = {}
    for inp in form.find_all("input"):
        name = clean_text(inp.get("name"))
        if not name:
            continue
        inp_type = str(inp.get("type") or "").lower()
        if inp_type in {"submit", "button", "image", "reset", "file"}:
            continue
        if inp_type in {"checkbox", "radio"} and not inp.has_attr("checked"):
            continue
        data[name] = str(inp.get("value") or "")

    return _RecruitPager(data, actions, active_page)


def extract_recruit_postback_payload(
    raw_html: str, *, target_page: int | None = None,
) -> dict[str, str] | None:
    """Extract a numbered action if present, otherwise the Next action."""
    pager = _read_pager(BeautifulSoup(raw_html or "", "html.parser"))
    return pager.payload(target_page) or pager.payload(None)


def parse_recruit_hk_listing_html(
    raw_html: str | BeautifulSoup,
    *,
    base_url: str = RECRUIT_HK_BASE_URL,
    page: int = 1,
    classification_id: str | None = None,
    classification_name: str | None = None,
    pager: _RecruitPager | None = None,
) -> ListingPageResult:
    """Parse Recruit.com.hk category listing HTML into ListingPageResult."""
    soup = raw_html if isinstance(raw_html, BeautifulSoup) else BeautifulSoup(raw_html or "", "html.parser")
    cards: list[ListingCard] = []
    seen_ids: set[str] = set()

    rows = soup.select("tr.JobGrid, tr.box.JobGrid")
    for row in rows:
        title_link = row.select_one("a.title[href]") or row.find(
            "a", href=re.compile(r"^/job-detail/", re.I)
        )
        if title_link is None:
            continue
        href = str(title_link.get("href") or "").strip()
        title = clean_text(title_link.get_text(" ", strip=True))
        if not href or not title:
            continue
        source_job_id = extract_recruit_job_id(href, row_id=clean_text(row.get("id")))
        if source_job_id in seen_ids:
            continue
        seen_ids.add(source_job_id)

        company_link = row.select_one("a.company")
        company_name = (
            clean_text(company_link.get_text(" ", strip=True))
            if company_link is not None
            else None
        )
        salary_node = row.select_one("td.salary-col")
        salary_range = (
            _clean_recruit_salary(salary_node.get_text(" ", strip=True))
            if salary_node is not None
            else None
        )
        date_node = row.select_one("td.post-date-col") or row.select_one("li.post-date")
        posted_date = (
            clean_text(date_node.get_text(" ", strip=True))
            if date_node is not None
            else None
        )
        exp_node = row.select_one("td.exp-col") or row.select_one("li.work-exp")
        edu_node = row.select_one("td.edu-col") or row.select_one("li.edu-level")

        raw_card_data = attach_source_evidence(
            {
                "work_exp": (
                    clean_text(exp_node.get_text(" ", strip=True))
                    if exp_node is not None
                    else None
                ),
                "edu_level": (
                    clean_text(edu_node.get_text(" ", strip=True))
                    if edu_node is not None
                    else None
                ),
            },
            "recruit_hk",
            classification_id=classification_id,
            classification_name=classification_name,
        )
        cards.append(
            ListingCard(
                source_job_id=source_job_id,
                source_url=normalize_url(href, base_url),
                title=title,
                company_name=company_name,
                location="Hong Kong",
                salary_range=salary_range,
                posted_date=posted_date,
                source_classification_id=classification_id,
                source_classification_name=classification_name,
                raw_data=raw_card_data,
                has_full_detail=False,
            )
        )

    # Fallback if rows use non-table markup.
    if not cards:
        for anchor in soup.find_all("a", href=re.compile(r"^/job-detail/", re.I)):
            href = str(anchor.get("href") or "").strip()
            title = clean_text(anchor.get_text(" ", strip=True))
            if not href or not title:
                continue
            source_job_id = extract_recruit_job_id(href)
            if source_job_id in seen_ids:
                continue
            seen_ids.add(source_job_id)
            cards.append(
                ListingCard(
                    source_job_id=source_job_id,
                    source_url=normalize_url(href, base_url),
                    title=title,
                    location="Hong Kong",
                    source_classification_id=classification_id,
                    source_classification_name=classification_name,
                    raw_data=attach_source_evidence(
                        {},
                        "recruit_hk",
                        classification_id=classification_id,
                        classification_name=classification_name,
                    ),
                    has_full_detail=False,
                )
            )

    total_count: int | None = None
    count_node = soup.select_one(".result-count, .result-summary")
    if count_node is not None:
        digits = re.search(r"(\d[\d,]*)", count_node.get_text(" ", strip=True))
        if digits:
            total_count = int(digits.group(1).replace(",", ""))

    pager = pager or _read_pager(soup)
    has_more = bool(cards) and (page + 1 in pager.actions or None in pager.actions)

    return ListingPageResult(
        cards=cards,
        has_more=has_more,
        next_page=(page + 1) if has_more else None,
        total_count=total_count,
        observed_page=pager.active_page,
    )


def parse_recruit_hk_detail_html(
    raw_html: str,
    *,
    source_url: str,
    fallback_card: Mapping[str, Any] | None = None,
) -> JobDetailData:
    """Parse Recruit.com.hk detail HTML (lenient JSON-LD primary + HTML fallback)."""
    card = fallback_card or {}
    raise_if_blocked_html(
        raw_html,
        source_site="recruit_hk",
        source_url=source_url,
    )
    requested_url = str(card.get("source_url") or card.get("canonical_job_url") or "").strip()
    if (
        requested_url
        and _JOB_ID_RE.search(urlsplit(requested_url).path)
        and not _JOB_ID_RE.search(urlsplit(source_url or "").path)
    ):
        raise ValueError("Detail redirected away from RecruitHK job page")

    fallback_id = str(card.get("source_job_id") or "").strip() or extract_recruit_job_id(
        source_url
    )
    fallback_title = clean_text(card.get("title")) or ""

    # RecruitHK sometimes embeds literal line breaks in JSON strings.
    posting = select_detail_posting(
        raw_html, card=card, source_url=source_url,
        url_pattern=_JOB_ID_RE, strict=False,
    )
    if posting:
        detail = parse_json_ld_to_detail(
            posting,
            fallback_id=fallback_id,
            fallback_url=source_url,
            fallback_title=fallback_title,
        )
        card_desc = str(card.get("description") or "").strip() or None
        resolved_desc = detail.description or card_desc
        if not resolved_desc:
            raise ValueError("recruit_hk detail page has an empty description")
        location = detail.location
        # Prefer streetAddress (e.g. "Central") if present in JSON-LD PostalAddress.
        raw_loc = posting.get("jobLocation")
        first_loc = raw_loc[0] if isinstance(raw_loc, list) and raw_loc else raw_loc
        if isinstance(first_loc, Mapping):
            addr = first_loc.get("address")
            if isinstance(addr, Mapping):
                street = clean_text(addr.get("streetAddress"))
                locality = clean_text(addr.get("addressLocality"))
                if street and locality and street.lower() != locality.lower():
                    location = f"{street}, {locality}"
                elif street:
                    location = street

        occ_cat = clean_text(posting.get("occupationalCategory"))
        raw_detail_data = attach_source_evidence(
            {
                **dict(card),
                **detail.raw_data,
                "occupational_category": occ_cat,
            },
            "recruit_hk",
            classification_id=clean_text(card.get("source_classification_id")),
            classification_name=clean_text(card.get("source_classification_name")),
            existing_classifications=card.get("source_classifications"),
            extra_classifications=[(None, occ_cat)] if occ_cat else (),
            employment_sources=(
                posting.get("employmentType"),
                detail.employment_type,
                card.get("employment_types"),
                card.get("employment_type"),
            ),
        )
        return JobDetailData(
            source_job_id=fallback_id or detail.source_job_id,
            source_url=detail.source_url or source_url,
            title=detail.title or fallback_title,
            description=resolved_desc,
            company_name=detail.company_name or clean_text(card.get("company_name")),
            location=location or clean_text(card.get("location")) or "Hong Kong",
            salary_range=(
                _clean_recruit_salary(detail.salary_range)
                or _clean_recruit_salary(card.get("salary_range"))
            ),
            employment_type=detail.employment_type or clean_text(card.get("employment_type")),
            posted_date=detail.posted_date or clean_text(card.get("posted_date")),
            source_classification_id=clean_text(card.get("source_classification_id")),
            source_classification_name=clean_text(card.get("source_classification_name")),
            work_arrangement=detail.work_arrangement or clean_text(card.get("work_arrangement")),
            source_industry_label=(
                detail.source_industry_label or clean_text(card.get("source_industry_label"))
            ),
            raw_data=raw_detail_data,
        )

    soup = BeautifulSoup(raw_html or "", "html.parser")
    h1 = soup.find(["h1", "h2"])
    heading_title = clean_text(h1.get_text(" ", strip=True)) if h1 else None
    if is_error_or_expired_heading(heading_title):
        heading_title = None
    body_text = clean_text(soup.get_text(" ", strip=True))
    if heading_title is None and has_soft_404_body(body_text):
        raise ValueError("recruit_hk detail page is unavailable or expired")

    description = None
    for selector in (
        ".jobad_job_description",
        ".job-description",
        "#jobDetailContent",
        ".jobad_company_description",
    ):
        node = soup.select_one(selector)
        if node is not None:
            text = html_to_text(str(node))
            if text and len(text) >= 40:
                description = text
                break
    if description is None and heading_title is not None and not has_soft_404_body(body_text):
        description = extract_main_description(soup, selectors=())
    card_desc = str(card.get("description") or "").strip() or None
    resolved_desc = description or card_desc
    if not resolved_desc:
        raise ValueError("recruit_hk detail page has an empty description")
    title = heading_title or fallback_title
    return JobDetailData(
        source_job_id=fallback_id,
        source_url=source_url,
        title=title or fallback_title,
        description=resolved_desc,
        company_name=clean_text(card.get("company_name")),
        location=clean_text(card.get("location")) or "Hong Kong",
        salary_range=_clean_recruit_salary(card.get("salary_range")),
        employment_type=clean_text(card.get("employment_type")),
        posted_date=clean_text(card.get("posted_date")),
        source_classification_id=clean_text(card.get("source_classification_id")),
        source_classification_name=clean_text(card.get("source_classification_name")),
        work_arrangement=clean_text(card.get("work_arrangement")),
        source_industry_label=clean_text(card.get("source_industry_label")),
        raw_data=attach_source_evidence(
            dict(card),
            "recruit_hk",
            classification_id=clean_text(card.get("source_classification_id")),
            classification_name=clean_text(card.get("source_classification_name")),
            existing_classifications=card.get("source_classifications"),
            employment_sources=(
                card.get("employment_types"),
                card.get("employment_type"),
            ),
        ),
    )


@dataclass(repr=False)
class _RecruitCursor:
    category_url: str
    final_url: str
    page: int
    pager: _RecruitPager
    response_hash: int


def _read_category(
    html: str, page: int, requested: int, classification_id: str, classification_name: str,
) -> tuple[_RecruitPager, ListingPageResult | None]:
    soup = BeautifulSoup(html or "", "html.parser")
    pager = _read_pager(soup)
    if pager.active_page is not None and pager.active_page != page:
        raise ValueError(f"RecruitHK returned page {pager.active_page} when page {page} was requested")
    if page < requested:
        return pager, None
    return pager, parse_recruit_hk_listing_html(
        soup, page=page, classification_id=classification_id,
        classification_name=classification_name, pager=pager,
    )


class RecruitHKConnector(BaseSourceConnector):
    """Direct HTTP connector for Recruit.com.hk."""

    source_site = "recruit_hk"
    allowed_hosts = ("recruit.com.hk",)

    def __init__(self) -> None:
        # Keep only one form per client. Different sessions cannot exchange
        # WebForms state even when their category URLs match.
        self._pager_state: WeakKeyDictionary[httpx.AsyncClient, _RecruitCursor] = WeakKeyDictionary()

    def categories(self) -> tuple[ConnectorCategory, ...]:
        return tuple(
            ConnectorCategory(
                native_id=native_id,
                label=label,
                query_kind="job_category",
                url_path=url_path,
                country_code="HK",
            )
            for native_id, label, url_path in RECRUIT_HK_CATEGORIES
        )

    def _resolve_listing_url(self, target: Mapping[str, Any]) -> str:
        url_path = str(target.get("url_path") or "").strip()
        if url_path:
            return normalize_url(url_path, RECRUIT_HK_BASE_URL)
        native_id = str(target.get("native_id") or "26000").strip()
        for cat in self.categories():
            if cat.native_id == native_id and cat.url_path:
                return normalize_url(cat.url_path, RECRUIT_HK_BASE_URL)
        return normalize_url(RECRUIT_HK_CATEGORIES[0][2], RECRUIT_HK_BASE_URL)

    async def _post_webforms(
        self,
        client: httpx.AsyncClient,
        url: str,
        form_data: Mapping[str, str],
    ) -> tuple[str, str]:
        validated_url = self.validate_request_url(url)
        headers = {
            **DEFAULT_HTTP_HEADERS,
            "Content-Type": "application/x-www-form-urlencoded",
            "Referer": validated_url,
        }
        response = await client.post(
            validated_url,
            data=dict(form_data),
            headers=headers,
            follow_redirects=True,
        )
        final_url = str(response.url)
        self.validate_request_url(final_url, label="recruit_hk redirect URL")
        blocked = detect_waf_or_block(
            source_site=self.source_site,
            status_code=response.status_code,
            url=final_url,
            body=response.text,
            headers=response.headers,
        )
        if blocked is not None:
            raise blocked
        response.raise_for_status()
        return response.text, final_url

    async def fetch_listing_page(
        self,
        client: httpx.AsyncClient,
        target: Mapping[str, Any],
        page: int,
        *,
        browser_runner: Any = None,
    ) -> ListingPageResult:
        del browser_runner
        native_id = str(target.get("native_id") or "26000").strip()
        classification_id = str(
            target.get("classification_id") or f"{self.source_site}:{native_id}"
        )
        classification_name = str(target.get("classification_name") or native_id)
        page_num = normalize_listing_page(page)
        url = self.validate_request_url(self._resolve_listing_url(target))

        try:
            cursor = self._pager_state.get(client)
        except TypeError:
            cursor = None
        if cursor and (cursor.category_url != url or cursor.page >= page_num):
            try:
                self._pager_state.pop(client, None)
            except TypeError:
                pass
            cursor = None

        steps = 0
        while True:
            steps += 1
            if steps > page_num:
                raise ValueError("RecruitHK pagination exceeded target page limit")
            if cursor is None:
                current = 1
                html, final_url = await self.get_html(client, url)
            else:
                # A fallback Next advances ONE page, even if a later number
                # was requested. Never stage an intermediate page as the target.
                payload = cursor.pager.payload(page_num)
                current = page_num
                if payload is None:
                    current = cursor.page + 1
                    payload = cursor.pager.payload(current) or cursor.pager.payload(None)
                if payload is None:
                    return ListingPageResult(cards=[], has_more=False, next_page=None)
                if current <= cursor.page:
                    raise ValueError("RecruitHK pagination did not advance")
                html, final_url = await self._post_webforms(client, cursor.final_url, payload)

            # Some error responses silently replay the previous form without a CurrentPage.
            response_hash = hash(html)
            if cursor and cursor.response_hash == response_hash and cursor.pager.active_page is None:
                raise ValueError("RecruitHK pagination returned the previous document")
            pager, result = await run_worker_io(
                _read_category, html, current, page_num, classification_id, classification_name,
            )
            cursor = _RecruitCursor(url, final_url, current, pager, response_hash)
            try:
                self._pager_state[client] = cursor
            except TypeError:
                pass
            if result is not None:
                return result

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
            raise ValueError("recruit_hk card is missing source_url")
        source_url = self.validate_request_url(source_url)
        raw_html, final_url = await self.get_html(client, source_url)
        return await run_worker_io(
            parse_recruit_hk_detail_html,
            raw_html,
            source_url=final_url or source_url,
            fallback_card=card,
        )
