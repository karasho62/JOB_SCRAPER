"""Hong Kong Labour Department Interactive Employment Service (jobs.gov.hk) connector."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime
import re
from typing import Any
from weakref import WeakKeyDictionary

from bs4 import BeautifulSoup, Tag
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
    normalize_url,
    stable_slug_id,
)
from app.sources.connectors.boards._detail_guards import raise_if_blocked_html
from app.sources.connectors.boards._evidence_helpers import (
    attach_source_evidence,
    extract_raw_employment_tokens,
    merge_classification_paths,
)

JOBS_GOV_HK_BASE_URL = "https://www1.jobs.gov.hk"
JOBS_GOV_HK_LIST_URL = "https://www1.jobs.gov.hk/0/en/jobseeker/jobsearch/joblist/"
JOBS_GOV_HK_SIMPLE_SEARCH_URL = "https://www1.jobs.gov.hk/0/en/jobseeker/jobsearch/simple/"

# Real Criteria.jobType dropdown options verified from live jobs.gov.hk HTML.
JOBS_GOV_HK_CATEGORIES: tuple[tuple[str, str, str | None], ...] = (
    ("all", "All Vacancies", None),
    ("jobtype_5", "Computer and Information Technology", "5"),
    ("jobtype_1", "Accounting", "1"),
    ("jobtype_13", "Engineering", "13"),
    ("jobtype_15", "Management / Administration", "15"),
    ("jobtype_22", "Marketing Representative / Sales", "22"),
    ("jobtype_3", "Clerk", "3"),
    ("jobtype_7", "Customer Service", "7"),
    ("jobtype_9", "Design / Draftsworker", "9"),
    ("jobtype_6", "Construction / Survey", "6"),
    ("jobtype_8", "Cook / Waiter", "8"),
    ("jobtype_26", "Teacher / Tutor", "26"),
    ("jobtype_27", "Technician", "27"),
    ("jobtype_18", "Other Professional / Associate Professional", "18"),
    ("jobtype_16", "Merchandiser", "16"),
    ("jobtype_25", "Secretary", "25"),
    ("jobtype_11", "Driver", "11"),
    ("jobtype_10", "Delivery Worker", "10"),
    ("jobtype_31", "Security Guard", "31"),
    ("jobtype_23", "Stockkeeper", "23"),
    ("jobtype_4", "Cleaner", "4"),
    ("jobtype_2", "Cashier", "2"),
    ("jobtype_21", "Receptionist", "21"),
    ("jobtype_19", "Office Assistant", "19"),
    ("jobtype_20", "Production / Factory", "20"),
)

_CATEGORY_BY_ID: dict[str, tuple[str, str | None]] = {
    native_id: (label, job_type_id)
    for native_id, label, job_type_id in JOBS_GOV_HK_CATEGORIES
}

_RESULTS_RANGE_RE = re.compile(
    r"Results\s+([\d,]+)\s+to\s+([\d,]+)\s+of\s+([\d,]+)",
    re.IGNORECASE,
)
_ORDER_NO_RE = re.compile(r"\b(\d{2}-\d{2}-\d{7})\b")
_CURRENCY_TOKEN = r"(?:(?:HK|US|SG|S|AU|CA|NZ|TW)?\$|(?:HKD|USD|SGD|RMB|CNY)\s*\$?)"
_SALARY_IN_TERM_RE = re.compile(
    rf"({_CURRENCY_TOKEN}\s?[\d,]+(?:\.\d+)?"
    rf"(?:\s*[-–—]\s*(?:{_CURRENCY_TOKEN})?\s?[\d,]+(?:\.\d+)?)?"
    r"\s*(?:per\s+(?:month|hour|day|week|year|annum|session))?)",
    re.IGNORECASE,
)


def _parse_hk_date_to_iso(raw_value: str | None) -> str | None:
    cleaned = clean_text(raw_value)
    if not cleaned:
        return None
    for fmt in ("%d/%m/%Y", "%Y-%m-%d", "%d-%m-%Y"):
        try:
            return datetime.strptime(cleaned, fmt).date().isoformat()
        except ValueError:
            continue
    return cleaned


def _normalize_hk_salary(raw_value: str | None) -> str | None:
    cleaned = clean_text(raw_value)
    if not cleaned or cleaned.lower() in {"-", "--", "n/a", "na"}:
        return None
    # Preserve bare "$" per CONTEXT.md so Source Salary Currency stays unknown (None)
    # and Effective Salary Currency projects HKD with currency_inferred=True.
    return cleaned


def _extract_order_no(raw_value: str | None) -> str | None:
    cleaned = clean_text(raw_value)
    if not cleaned:
        return None
    match = _ORDER_NO_RE.search(cleaned)
    if match:
        return match.group(1)
    return cleaned.split()[0]


_JOBS_GOV_HK_EMP_TERM_RE = re.compile(
    r"\b(full[\s-]*time|part[\s-]*time|permanent|contract|temporary|internship|freelance)\b"
    r"|(全職|全职|兼職|兼职|長工|長期|合約|合约|臨時|临时|實習|实习)",
    re.IGNORECASE,
)


def _extract_jobs_gov_hk_employment_labels(
    emp_term: str | None,
    fallback: str | None = None,
) -> list[str]:
    text = clean_text(emp_term) or ""
    matches: list[str] = []
    seen: set[str] = set()
    for match in _JOBS_GOV_HK_EMP_TERM_RE.finditer(text):
        token = clean_text(match.group(0))
        if token and token.lower() not in seen:
            seen.add(token.lower())
            matches.append(token)
    for extra in extract_raw_employment_tokens(fallback):
        if extra.lower() not in seen:
            seen.add(extra.lower())
            matches.append(extra)
    return matches


def _infer_employment_type(emp_term: str | None) -> str | None:
    text = (emp_term or "").lower()
    if not text:
        return None
    if "full-time" in text or "full time" in text:
        return "Full-time"
    if "part-time" in text or "part time" in text:
        return "Part-time"
    if "internship" in text:
        return "Internship"
    if "freelance" in text:
        return "Freelance"
    if "temporary" in text:
        return "Temporary"
    if "contract" in text:
        return "Contract"
    if "per hour" in text:
        return "Part-time"
    if "per month" in text or "working days per week" in text:
        return "Full-time"
    return None


def _parse_results_bounds(soup: BeautifulSoup) -> tuple[int | None, int | None, int | None]:
    text = soup.get_text(" ", strip=True)
    match = _RESULTS_RANGE_RE.search(text)
    if not match:
        return None, None, None
    start_idx = int(match.group(1).replace(",", ""))
    end_idx = int(match.group(2).replace(",", ""))
    total_count = int(match.group(3).replace(",", ""))
    return start_idx, end_idx, total_count


def _page_selector(soup: BeautifulSoup) -> tuple[int | None, int | None]:
    goto = soup.find("select", id="GoToPage")
    if goto is None:
        return None, None
    highest = selected = None
    for opt in goto.find_all("option"):
        value = clean_text(opt.get("value")) or clean_text(opt.get_text(" ", strip=True))
        if value and value.isdigit() and int(value) > 0:
            number = int(value)
            highest = max(highest or 0, number)
            if opt.has_attr("selected") and selected is None:
                selected = number
    return highest, selected


def _parse_table_rows(
    soup: BeautifulSoup,
    *,
    base_url: str,
    classification_id: str | None,
    classification_name: str | None,
) -> list[ListingCard]:
    cards: list[ListingCard] = []
    seen_ids: set[str] = set()

    for tr in soup.find_all("tr"):
        link = tr.find("a", href=re.compile("jobCard"))
        if link is None or tr.find_parent("table") is None:
            continue

        order_no = _extract_order_no(link.get_text(" ", strip=True))
        if not order_no:
            clip_el = tr.select_one("[data-ordno]")
            order_no = _extract_order_no(clean_text(clip_el.get("data-ordno")) if clip_el else None)

        source_url = normalize_url(str(link["href"]), base_url)

        title: str | None = None
        cols = tr.select(".row > .col")
        if cols:
            first_span = cols[0].select_one("span.d-flex > span")
            if first_span:
                title = clean_text(first_span.get_text(" ", strip=True))
        if not title:
            title_container = link.find_parent("span", class_=re.compile(r"d-flex"))
            if title_container:
                spans = title_container.find_all("span", recursive=False)
                if spans:
                    title = clean_text(spans[0].get_text(" ", strip=True))
        if not title:
            continue

        source_job_id = order_no or stable_slug_id("jobs_gov_hk", source_url, title)
        if source_job_id in seen_ids:
            continue
        seen_ids.add(source_job_id)

        posted_date: str | None = None
        salary_range: str | None = None
        location: str | None = None
        experience: str | None = None
        education: str | None = None

        for idx, col in enumerate(cols[1:], start=1):
            img = col.find("img")
            img_src = str(img.get("src") or "").lower() if img else ""
            val_span = col.find("span")
            val_text = clean_text(
                val_span.get_text(" ", strip=True)
                if val_span is not None
                else col.get_text(" ", strip=True)
            )
            if "ies_job_icon1" in img_src or (not img_src and idx == 1):
                posted_date = _parse_hk_date_to_iso(val_text)
            elif "ies_job_icon2" in img_src or (not img_src and idx == 2):
                salary_range = _normalize_hk_salary(val_text)
            elif "ies_job_fill_but3" in img_src or (not img_src and idx == 3):
                location = val_text
            elif "ies_job_icon3" in img_src or (not img_src and idx == 4):
                experience = val_text
            elif "ies_job_icon4" in img_src or (not img_src and idx == 5):
                education = val_text

        inferred_emp = _infer_employment_type(salary_range)
        raw_card_data = attach_source_evidence(
            {
                "order_no": source_job_id,
                "relevant_experience": experience,
                "education_level": education,
            },
            "jobs_gov_hk",
            classification_id=classification_id,
            classification_name=classification_name,
            employment_sources=(inferred_emp,) if inferred_emp else (),
        )
        cards.append(
            ListingCard(
                source_job_id=source_job_id,
                source_url=source_url,
                title=title,
                company_name=None,
                location=location or "Hong Kong",
                salary_range=salary_range,
                employment_type=inferred_emp,
                posted_date=posted_date,
                source_classification_id=classification_id,
                source_classification_name=classification_name,
                raw_data=raw_card_data,
                has_full_detail=False,
            )
        )

    return cards


def _parse_quickview_items(
    soup: BeautifulSoup,
    *,
    base_url: str,
    classification_id: str | None,
    classification_name: str | None,
) -> list[ListingCard]:
    cards: list[ListingCard] = []
    seen_ids: set[str] = set()

    for item in soup.find_all(True, attrs={"data-jobcard": True}):
        raw_href = clean_text(item.get("data-jobcard"))
        if not raw_href or "jobcard" not in raw_href.lower():
            continue
        source_url = normalize_url(raw_href, base_url)

        clip_el = item.select_one("[data-ordno]")
        ord_input = item.select_one("input[id^='ord_no_']")
        order_no = _extract_order_no(
            (clean_text(clip_el.get("data-ordno")) if clip_el else None)
            or (clean_text(ord_input.get("value")) if ord_input else None)
        )

        title_el = item.select_one(".d-flex.justify-content-between > div")
        title = clean_text(title_el.get_text(" ", strip=True)) if title_el else None
        if not title:
            continue

        source_job_id = order_no or stable_slug_id("jobs_gov_hk", source_url, title)
        if source_job_id in seen_ids:
            continue
        seen_ids.add(source_job_id)

        salary_el = item.select_one(".icon_salary")
        loc_el = item.select_one(".icon_address")
        salary_range = _normalize_hk_salary(
            salary_el.get_text(" ", strip=True) if salary_el else None
        )
        location = clean_text(loc_el.get_text(" ", strip=True)) if loc_el else None

        inferred_emp = _infer_employment_type(salary_range)
        raw_card_data = attach_source_evidence(
            {"order_no": source_job_id},
            "jobs_gov_hk",
            classification_id=classification_id,
            classification_name=classification_name,
            employment_sources=(inferred_emp,) if inferred_emp else (),
        )
        cards.append(
            ListingCard(
                source_job_id=source_job_id,
                source_url=source_url,
                title=title,
                company_name=None,
                location=location or "Hong Kong",
                salary_range=salary_range,
                employment_type=inferred_emp,
                source_classification_id=classification_id,
                source_classification_name=classification_name,
                raw_data=raw_card_data,
                has_full_detail=False,
            )
        )

    return cards


def parse_jobs_gov_hk_listing(
    raw_html: str,
    *,
    page: int = 1,
    classification_id: str | None = None,
    classification_name: str | None = None,
    base_url: str = JOBS_GOV_HK_BASE_URL,
) -> ListingPageResult:
    """Parse Labour Department IES listing HTML (supports both joblist table & quickview DOM)."""
    if not raw_html:
        return ListingPageResult(cards=[], has_more=False, next_page=None, total_count=0)

    soup = BeautifulSoup(raw_html, "html.parser")
    cards = _parse_table_rows(
        soup,
        base_url=base_url,
        classification_id=classification_id,
        classification_name=classification_name,
    )
    if not cards:
        cards = _parse_quickview_items(
            soup,
            base_url=base_url,
            classification_id=classification_id,
            classification_name=classification_name,
        )

    start_idx, end_idx, total_count = _parse_results_bounds(soup)
    max_page, observed_page = _page_selector(soup)
    # GoToPage sometimes has no selected option. Use the reported range
    # before treating a repeated first page as new or a short last page as full.
    if cards and start_idx and end_idx and total_count:
        span = end_idx - start_idx + 1
        if span < 1 or end_idx > total_count:
            raise ValueError("jobs_gov_hk returned inconsistent result bounds")
        inferred = None
        if start_idx == 1:
            inferred = 1
        elif end_idx == total_count:
            inferred = max_page
        elif (start_idx - 1) % span == 0:
            inferred = 1 + (start_idx - 1) // span
        if observed_page and inferred and observed_page != inferred:
            raise ValueError("jobs_gov_hk range disagrees with the selected page")
        observed_page = observed_page or inferred

    if not cards:
        has_more = False
    elif end_idx is not None and total_count is not None:
        has_more = end_idx < total_count
    elif max_page is not None:
        has_more = page < max_page
    else:
        next_page_re = re.compile(rf"(?:[?&]|^)page={page + 1}(?:&|$)")
        has_more = any(
            not (
                a.has_attr("disabled")
                or str(a.get("aria-disabled") or "").lower() == "true"
                or "disabled" in (a.get("class") or [])
            )
            and next_page_re.search(str(a.get("href") or "")) is not None
            for a in soup.find_all("a", href=True)
        )

    result = ListingPageResult(
        cards=cards,
        has_more=has_more,
        next_page=(page + 1) if has_more else None,
        total_count=total_count,
        observed_page=observed_page,
    )
    result.require_page("jobs_gov_hk", page)
    return result


def parse_jobs_gov_hk_detail(
    raw_html: str,
    *,
    source_url: str,
    fallback_job_id: str = "",
    fallback_title: str = "",
    card: Mapping[str, Any] | None = None,
) -> JobDetailData:
    """Parse Labour Department IES jobCard HTML into structured JobDetailData."""
    raise_if_blocked_html(raw_html, source_site="jobs_gov_hk", source_url=source_url)
    card_map = dict(card or {})
    soup = BeautifulSoup(raw_html, "html.parser")

    # One traversal for the order number and detail fields. Preserve the
    # first occurrence as BeautifulSoup.find did for a repeated ID.
    by_id: dict[str, Tag] = {}
    for element in soup.find_all(id=True):
        by_id.setdefault(str(element.get("id")), element)

    def _by_id(elem_id: str) -> str | None:
        node = by_id.get(elem_id)
        if node is None:
            return None
        return clean_text(node.get_text(" ", strip=True))

    raw_ord = _by_id("ordNo")
    parsed_title = _by_id("jobTitle")
    if (
        "jobOrderTableContainer" not in by_id
        and parsed_title is None
        and raw_ord is None
    ):
        raise ValueError("jobs_gov_hk detail page is missing job order content")

    expected_order_no = str(fallback_job_id or card_map.get("source_job_id") or "").strip()
    extracted_ord = _extract_order_no(raw_ord)
    if expected_order_no and extracted_ord and extracted_ord != expected_order_no:
        raise ValueError(
            f"jobs_gov_hk detail returned order {extracted_ord} when {expected_order_no} was requested"
        )
    order_no = (
        extracted_ord
        or expected_order_no
        or stable_slug_id("jobs_gov_hk", source_url, fallback_title)
    )
    title = (
        parsed_title
        or clean_text(fallback_title)
        or clean_text(card_map.get("title"))
        or ""
    )

    raw_employer = _by_id("empName")
    company_name = (
        raw_employer
        if raw_employer and raw_employer not in {"-", "N/A", "Confidential"}
        else clean_text(card_map.get("company_name"))
    )

    location = _by_id("locDesc") or clean_text(card_map.get("location")) or "Hong Kong"
    industry = _by_id("indsDesc")
    posted_date = (
        _parse_hk_date_to_iso(_by_id("postedDt"))
        or clean_text(card_map.get("posted_date"))
    )
    vacancies = _by_id("noVac")
    responsibilities = _by_id("jobRemark")
    requirements = _by_id("eduRemark")
    emp_terms = _by_id("empTerm")
    application_info = _by_id("openupRemark")
    remarks = _by_id("propRemark")

    salary_range = _normalize_hk_salary(card_map.get("salary_range"))
    if not salary_range and emp_terms:
        salary_match = _SALARY_IN_TERM_RE.search(emp_terms)
        if salary_match:
            salary_range = _normalize_hk_salary(salary_match.group(1))

    employment_type = (
        _infer_employment_type(emp_terms)
        or clean_text(card_map.get("employment_type"))
    )

    sections: list[str] = []
    if responsibilities and responsibilities != "-":
        sections.append(f"Responsibilities:\n{responsibilities}")
    if requirements and requirements != "-":
        sections.append(f"Requirements:\n{requirements}")
    if emp_terms and emp_terms != "-":
        sections.append(f"Employment Terms:\n{emp_terms}")
    if vacancies and vacancies != "-":
        sections.append(f"Number of Vacancies: {vacancies}")
    if application_info and application_info != "-":
        sections.append(f"Application Information:\n{application_info}")
    if remarks and remarks != "-":
        sections.append(f"Remarks:\n{remarks}")
    description = "\n\n".join(sections).strip() or None
    if not description:
        raise ValueError("jobs_gov_hk detail page has empty job description")

    raw_data: dict[str, Any] = {
        **card_map,
        "order_no": order_no,
        "order_no_raw": raw_ord,
        "vacancies": vacancies,
        "responsibilities": responsibilities,
        "requirements": requirements,
        "employment_terms": emp_terms,
        "application_info": application_info,
        "remarks": remarks if remarks != "-" else None,
        "industry": industry,
    }
    emp_labels = _extract_jobs_gov_hk_employment_labels(emp_terms, employment_type)
    if emp_labels:
        raw_data["employment_types"] = emp_labels
    cls_paths = merge_classification_paths(
        "jobs_gov_hk",
        base_id=clean_text(card_map.get("source_classification_id")),
        base_name=clean_text(card_map.get("source_classification_name")),
        existing=card_map.get("source_classifications"),
        extra=[(None, industry)] if industry and industry != "-" else (),
    )
    if cls_paths:
        raw_data["source_classifications"] = cls_paths

    return JobDetailData(
        source_job_id=order_no,
        source_url=source_url,
        title=title,
        description=description,
        company_name=company_name,
        location=location,
        salary_range=salary_range,
        employment_type=employment_type,
        posted_date=posted_date,
        source_classification_id=clean_text(card_map.get("source_classification_id")),
        source_classification_name=clean_text(card_map.get("source_classification_name")),
        work_arrangement=clean_text(card_map.get("work_arrangement")),
        source_industry_label=industry,
        raw_data=raw_data,
    )


class JobsGovHKConnector(BaseSourceConnector):
    """HTTP connector for Hong Kong Labour Department IES (www1.jobs.gov.hk)."""

    source_site = "jobs_gov_hk"
    payload_hydrates_detail = False
    allowed_hosts = ("jobs.gov.hk",)

    def __init__(self) -> None:
        self._primed_filters: WeakKeyDictionary[httpx.AsyncClient, str] = (
            WeakKeyDictionary()
        )

    def categories(self) -> tuple[ConnectorCategory, ...]:
        return tuple(
            ConnectorCategory(
                native_id=native_id,
                label=label,
                query_kind="all" if native_id == "all" else "category",
                search_term=job_type_id,
                country_code="HK",
            )
            for native_id, label, job_type_id in JOBS_GOV_HK_CATEGORIES
        )

    @staticmethod
    def _parse_job_type_form(seed_html: str, job_type_id: str) -> dict[str, str]:
        soup = BeautifulSoup(seed_html, "html.parser")
        form = soup.find("form", action=re.compile(r"simple", re.IGNORECASE))
        form_data: dict[str, str] = {}
        if form is not None:
            for inp in form.find_all("input"):
                name = inp.get("name")
                if not name:
                    continue
                inp_type = str(inp.get("type") or "").lower()
                if inp_type in {"button", "reset"}:
                    continue
                if inp_type == "checkbox":
                    continue
                form_data[str(name)] = str(inp.get("value") or "")
        form_data["Criteria.jobType"] = str(job_type_id)
        form_data.setdefault("Criteria.searchByOption", "1")
        form_data.setdefault("RefineSearch", "True")
        form_data.setdefault("IsMobile", "False")
        form_data.setdefault("isMobile", "false")
        form_data["Search"] = "Search"
        return form_data

    async def _prime_job_type_filter(
        self,
        client: httpx.AsyncClient,
        job_type_id: str,
    ) -> None:
        seed_html, _ = await self.get_html(client, JOBS_GOV_HK_LIST_URL)
        form_data = await run_worker_io(self._parse_job_type_form, seed_html, job_type_id)
        search_url = self.validate_request_url(JOBS_GOV_HK_SIMPLE_SEARCH_URL)
        response = await client.post(
            search_url,
            data=form_data,
            headers={
                **DEFAULT_HTTP_HEADERS,
                "Referer": JOBS_GOV_HK_LIST_URL,
            },
            follow_redirects=True,
        )
        final_url = str(response.url)
        self.validate_request_url(final_url, label="jobs_gov_hk redirect URL")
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
        try:
            self._primed_filters[client] = job_type_id
        except TypeError:
            pass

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
        job_type_id = clean_text(target.get("search_term")) or (
            cat_info[1] if cat_info else None
        )
        classification_id = str(
            target.get("classification_id") or f"{self.source_site}:{native_id}"
        )
        classification_name = (
            clean_text(target.get("classification_name"))
            or (cat_info[0] if cat_info else native_id)
        )

        if job_type_id and native_id != "all":
            try:
                current_filter = self._primed_filters.get(client)
            except TypeError:
                current_filter = None
            if page_num == 1 or current_filter != job_type_id:
                await self._prime_job_type_filter(client, job_type_id)
            params: dict[str, Any] = {"direct": "False", "page": page_num}
        else:
            try:
                self._primed_filters.pop(client, None)
            except TypeError:
                pass
            params = {"page": page_num} if page_num > 1 else {}

        html, _final_url = await self.get_html(
            client,
            JOBS_GOV_HK_LIST_URL,
            params=params or None,
            browser_runner=browser_runner,
        )
        return await run_worker_io(
            parse_jobs_gov_hk_listing,
            html,
            page=page_num,
            classification_id=classification_id,
            classification_name=classification_name,
            base_url=JOBS_GOV_HK_BASE_URL,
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
            raise ValueError("jobs_gov_hk card missing source_url")
        source_url = self.validate_request_url(source_url)

        html, final_url = await self.get_html(
            client,
            source_url,
            browser_runner=browser_runner,
        )
        return await run_worker_io(
            parse_jobs_gov_hk_detail,
            html,
            source_url=final_url or source_url,
            fallback_job_id=str(card.get("source_job_id") or "").strip(),
            fallback_title=str(card.get("title") or "").strip(),
            card=card,
        )
