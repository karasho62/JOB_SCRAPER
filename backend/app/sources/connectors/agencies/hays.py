"""Hays Hong Kong recruitment agency connector (ADR-0012 + ADR-0017)."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
import json
import math
import re
from typing import Any, TYPE_CHECKING
from urllib.parse import parse_qs, urlsplit
from weakref import WeakKeyDictionary

from bs4 import BeautifulSoup
import httpx

from app.sources.connectors.agencies._detail_guards import (
    extract_raw_employment_tokens,
    merge_classification_paths,
    validate_detail_html_and_description,
)
from app.sources.connectors.agency_base import RecruitmentAgencyConnector
from app.scraper.isolated_worker_pool import run_worker_io
from app.sources.connectors.base import (
    DEFAULT_HTTP_HEADERS,
    ConnectorCategory,
    JobDetailData,
    ListingCard,
    ListingPageResult,
    SourceBlockedError,
    clean_text,
    detect_waf_or_block,
    extract_main_description,
    format_json_ld_salary,
    html_to_text,
    normalize_listing_page,
    normalize_url,
    parse_json_ld_to_detail,
    stable_slug_id,
)
from app.sources.connectors.detail_identity import select_detail_posting

if TYPE_CHECKING:
    from app.sources.connectors.browser_runner import GenericBrowserSourceRunner

BASE_URL = "https://www.hays.com.hk"
SEARCH_URL = "https://www.hays.com.hk/job-search"
JOBS_API_URL = (
    "https://mapi.hays.com.au/jobportalapi/int/s/hkg/en/jobportal/job/browse/v1/jobsv2"
)

_JOB_REF_FROM_URL_RE = re.compile(r"_(\d{5,})(?:[/?#]|$)")
_JOB_ID_FROM_URL_RE = re.compile(r"(JOB_\d+)", re.IGNORECASE)
_DETAIL_URL_ID_RE = re.compile(r"(?:(JOB_\d+)|_(\d{5,}))$", re.IGNORECASE)
_EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@hays[A-Za-z0-9.-]*", re.IGNORECASE)
_FOOTER_SIGNATURE_RE = re.compile(r"#(\d{5,})\s*-\s*([A-Za-z][A-Za-z .'-]{1,60})\s*$")

_EMP_TYPE_MAP: dict[str, str] = {
    "P": "Permanent",
    "T": "Temporary",
    "C": "Contract",
    "PERM": "Permanent",
    "TEMP": "Temporary",
    "CONT": "Contract",
    "PERMANENT": "Permanent",
    "TEMPORARY": "Temporary",
    "CONTRACT": "Contract",
    "FULL_TIME": "Permanent",
    "CONTRACTOR": "Contract",
}

HAYS_CATEGORIES: tuple[tuple[str, str, str], ...] = (
    ("BankFinServ", "Banking & Financial Services", "BankFinServ"),
    (
        "AccountingFinXAccountingFin",
        "Accountancy & Finance",
        "AccountingFinXAccountingFin",
    ),
    ("Technology", "Technology", "Technology"),
    ("InsuranceXAccountingFin", "Insurance", "InsuranceXAccountingFin"),
    ("Sales", "Sales", "Sales"),
    ("LifeScience", "Life Sciences", "LifeScience"),
    ("HRXHRLegal", "Human Resources", "HRXHRLegal"),
    ("ExecXExec", "Executive", "ExecXExec"),
    ("SupplyChnXSupChn", "Supply Chain", "SupplyChnXSupChn"),
    ("LegalXHRLegal", "Legal", "LegalXHRLegal"),
    ("Marketing", "Marketing & Digital", "Marketing"),
    ("OffProfXSuppSvs", "Office Professionals", "OffProfXSuppSvs"),
    ("Engine", "Engineering", "Engine"),
    ("Construction", "Construction & Property", "Construction"),
    ("ProcXProcSuppCh", "Procurement", "ProcXProcSuppCh"),
)


def _unescape_angular_state(raw: str) -> str:
    return (
        raw.replace("&q;", '"')
        .replace("&s;", "'")
        .replace("&l;", "<")
        .replace("&g;", ">")
        .replace("&a;", "&")
    )


def _extract_server_app_state(soup: BeautifulSoup) -> dict[str, Any] | None:
    script = soup.find("script", id="serverApp-state")
    if script is None:
        return None
    raw = (script.string or script.get_text() or "").strip()
    if not raw:
        return None
    try:
        parsed = json.loads(_unescape_angular_state(raw))
        return parsed if isinstance(parsed, dict) else None
    except json.JSONDecodeError:
        return None


def _custom_field(job: Mapping[str, Any], key: str) -> str | None:
    for container_key in ("filterableCustomFields", "nonFilterableCustomFields"):
        container = job.get(container_key)
        if isinstance(container, Mapping):
            entry = container.get(key)
            if isinstance(entry, Mapping):
                values = entry.get("values")
                if isinstance(values, list) and values:
                    val = clean_text(values[0])
                    if val:
                        return val
            elif entry is not None:
                val = clean_text(entry)
                if val:
                    return val
    return None


def _normalize_hays_location(raw: str | None) -> str:
    cleaned = clean_text(raw)
    if not cleaned:
        return "Hong Kong"
    if cleaned.lower().replace(" ", "") == "hongkong":
        return "Hong Kong"
    return cleaned


def _parse_int_part(raw: Any) -> int | None:
    if raw is None or isinstance(raw, bool):
        return None
    try:
        return int(raw)
    except (TypeError, ValueError, OverflowError):
        return None


def _format_hays_date(raw_date: Any, fallback: str | None = None) -> str | None:
    if fallback:
        return clean_text(fallback)
    if isinstance(raw_date, Mapping):
        year = _parse_int_part(raw_date.get("year"))
        month = _parse_int_part(raw_date.get("month"))
        day = _parse_int_part(raw_date.get("day"))
        if (
            year is not None
            and month is not None
            and day is not None
            and 1 <= year <= 9999
            and 1 <= month <= 12
            and 1 <= day <= 31
        ):
            return f"{year:04d}-{month:02d}-{day:02d}"
        return None
    if isinstance(raw_date, (bool, list, tuple, set)):
        return None
    return clean_text(raw_date)


def _parse_positive_salary_units(raw: Any) -> int | None:
    if raw is None or isinstance(raw, bool):
        return None
    try:
        num = float(str(raw).replace(",", "").strip())
    except ValueError:
        return None
    if not math.isfinite(num) or num <= 0:
        return None
    return int(num)


def _format_hays_salary(job: Mapping[str, Any]) -> str | None:
    comp_min = job.get("compensationAmountMin")
    comp_max = job.get("compensationAmountMax")
    currency = ""
    min_val: int | None = None
    max_val: int | None = None

    if isinstance(comp_min, Mapping):
        currency = clean_text(comp_min.get("currencyCode")) or currency
        min_val = _parse_positive_salary_units(comp_min.get("units"))
    if isinstance(comp_max, Mapping):
        currency = clean_text(comp_max.get("currencyCode")) or currency
        max_val = _parse_positive_salary_units(comp_max.get("units"))

    if min_val is None:
        raw_min = _custom_field(job, "SalaryRangeMin") or _custom_field(job, "MonthlySalaryMin")
        min_val = _parse_positive_salary_units(raw_min)
    if max_val is None:
        raw_max = _custom_field(job, "SalaryRangeMax") or _custom_field(job, "MonthlySalaryMax")
        max_val = _parse_positive_salary_units(raw_max)

    if not currency:
        currency = _custom_field(job, "SalaryCurrency") or ""
    if currency.lower() == "doller":
        currency = "HKD"

    if min_val is None and max_val is None:
        return None

    comp_type = (_custom_field(job, "CompensationType") or _custom_field(job, "SalaryRangeUnit") or "").lower()
    suffix = ""
    if "month" in comp_type:
        suffix = " per month"
    elif "year" in comp_type or "annum" in comp_type or "annual" in comp_type:
        suffix = " per annum"
    elif "day" in comp_type or "daily" in comp_type:
        suffix = " per day"
    elif "hour" in comp_type:
        suffix = " per hour"

    prefix = f"{currency} " if currency else ""
    if min_val is not None and max_val is not None:
        return clean_text(f"{prefix}{min_val:,} - {max_val:,}{suffix}")
    val = min_val if min_val is not None else max_val
    assert val is not None
    return clean_text(f"{prefix}{val:,}{suffix}")


def _extract_hays_employment_type(job: Mapping[str, Any]) -> str | None:
    tokens: list[str] = []
    seen: set[str] = set()

    def _add(raw_val: Any) -> None:
        cleaned = clean_text(raw_val)
        if not cleaned:
            return
        mapped = _EMP_TYPE_MAP.get(cleaned.upper(), cleaned)
        if mapped.casefold() not in seen:
            seen.add(mapped.casefold())
            tokens.append(mapped)

    _add(_custom_field(job, "xjobType") or _custom_field(job, "4"))
    emp_types = job.get("employmentTypes")
    if isinstance(emp_types, list):
        for entry in emp_types:
            _add(entry)
    elif emp_types is not None:
        _add(emp_types)
    return ", ".join(tokens) if tokens else None


def _extract_detail_summary_fields(soup: BeautifulSoup) -> dict[str, str]:
    fields: dict[str, str] = {}
    summary = soup.select_one(".summary, [class*='job-summary'], [class*='summary']")
    if summary is None:
        return fields
    text_parts = [clean_text(t) for t in summary.stripped_strings]
    cleaned = [t for t in text_parts if t]
    known_labels = {
        "job type",
        "industry",
        "location",
        "specialism",
        "sub specialism",
        "sub-specialism",
        "ref",
        "ref:",
        "reference",
        "salary",
        "pay",
    }
    idx = 0
    while idx < len(cleaned):
        key = cleaned[idx].rstrip(":").lower()
        if key in known_labels and idx + 1 < len(cleaned):
            fields[key] = cleaned[idx + 1]
            idx += 2
            continue
        if ":" in cleaned[idx]:
            k_part, _, v_part = cleaned[idx].partition(":")
            k_norm = k_part.strip().lower()
            v_norm = clean_text(v_part)
            if k_norm in known_labels and v_norm:
                fields[k_norm] = v_norm
        idx += 1
    return fields


@dataclass(repr=False)
class _HaysCursor:
    specialism: str
    page: int = 1
    token: str = ""
    session: str = ""
    next_token: str | None = None
    used_tokens: set[str] = field(default_factory=set)


class HaysHKConnector(RecruitmentAgencyConnector):
    """HTTP connector for Hays Hong Kong (Angular SSR + public jobsv2 cursor pagination)."""

    source_site = "hays"
    canonical_agency_name = "Hays"

    def __init__(self) -> None:
        # A cursor is tied to the anonymous session that received it.
        self._page_state: WeakKeyDictionary[httpx.AsyncClient, _HaysCursor] = WeakKeyDictionary()

    def categories(self) -> tuple[ConnectorCategory, ...]:
        return tuple(
            ConnectorCategory(
                native_id=native_id,
                label=label,
                query_kind="specialism",
                search_term=specialism_id,
                country_code="HK",
            )
            for native_id, label, specialism_id in HAYS_CATEGORIES
        )

    def _resolve_target(self, target: Mapping[str, Any]) -> tuple[str, str, str]:
        raw_native = str(target.get("native_id") or "").strip()
        if raw_native.startswith(f"{self.source_site}:"):
            raw_native = raw_native.split(":", 1)[1]
        cat_by_id = {cat.native_id: cat for cat in self.categories()}
        matched = cat_by_id.get(raw_native)

        native_id = raw_native or "all"
        specialism_id = str(target.get("search_term") or "").strip()
        if not specialism_id:
            if matched is not None and matched.search_term:
                specialism_id = matched.search_term
            elif raw_native and raw_native != "all":
                specialism_id = raw_native

        raw_label = clean_text(target.get("classification_name"))
        if raw_label and raw_label != raw_native:
            label = raw_label
        elif matched is not None:
            label = matched.label
        else:
            label = raw_label or "All Specialisms"
        return native_id, label, specialism_id

    def _build_card_from_api_job(
        self,
        job: Mapping[str, Any],
        *,
        classification_native_id: str,
        classification_label: str,
        html_url_by_apply_id: Mapping[str, str] | None = None,
    ) -> ListingCard | None:
        title = clean_text(job.get("title") or _custom_field(job, "JobTitle"))
        if not title:
            return None

        job_ref = _custom_field(job, "JobRef")
        job_id = _custom_field(job, "JobId")
        if not job_id:
            req_url = str(job.get("trackingUrl") or job.get("jobRequisitionId") or "")
            m = _JOB_ID_FROM_URL_RE.search(req_url)
            if m:
                job_id = m.group(1)

        source_job_id = job_ref or job_id or stable_slug_id(self.source_site, title)

        canonical_url = None
        if html_url_by_apply_id and job_id and job_id in html_url_by_apply_id:
            canonical_url = html_url_by_apply_id[job_id]
        if not canonical_url:
            tracking_url = clean_text(job.get("trackingUrl") or job.get("jobRequisitionId"))
            if tracking_url and tracking_url.startswith("http"):
                canonical_url = tracking_url
            elif job_id:
                canonical_url = f"{BASE_URL}/job-detail/{job_id}"
            else:
                canonical_url = SEARCH_URL

        # Strip noisy tracking query params while preserving canonical path.
        parsed_u = urlsplit(canonical_url)
        clean_url = f"{parsed_u.scheme}://{parsed_u.netloc}{parsed_u.path}" if parsed_u.scheme else canonical_url

        location = _normalize_hays_location(
            _custom_field(job, "xlocation")
            or _custom_field(job, "xLocationDescription")
            or clean_text(job.get("location"))
        )
        salary_range = _format_hays_salary(job)
        employment_type = _extract_hays_employment_type(job)
        posted_date = _format_hays_date(
            job.get("publishDate") or job.get("createDate"),
            fallback=_custom_field(job, "xReleaseDate"),
        )
        description = html_to_text(str(job.get("description") or "")) or clean_text(
            job.get("summary")
        )

        consultant_name = _custom_field(job, "JobOwnerName") or _custom_field(
            job, "ConsultantFirstName"
        )
        consultant_email = None
        app_emails = job.get("applicationEmails")
        if isinstance(app_emails, Mapping):
            emails = app_emails.get("emails")
            if isinstance(emails, list) and emails:
                consultant_email = clean_text(emails[0])

        work_arrangement = None
        if job.get("allowTelecommute") is True:
            work_arrangement = "Remote"
        elif str(_custom_field(job, "FlexibleWorking") or "").lower() == "true":
            work_arrangement = "Hybrid"

        job_sector = (
            _custom_field(job, "xCategory")
            or clean_text(job.get("department"))
            or classification_label
        )
        job_specialism_id = _custom_field(job, "xSpecialism") or classification_native_id
        sub_specialism = _custom_field(job, "xSubSpecialism")

        extra_raw: dict[str, Any] = {}
        if job_id:
            extra_raw["hays_job_id"] = job_id
        client_industry = _custom_field(job, "xIndustry")
        if client_industry:
            extra_raw["client_sector"] = client_industry
        cls_paths = merge_classification_paths(
            self.source_site,
            (classification_native_id, classification_native_id, classification_label),
            (None, job_specialism_id, job_sector),
            (None, None, sub_specialism),
        )
        if cls_paths:
            extra_raw["source_classifications"] = cls_paths
        emp_tokens = extract_raw_employment_tokens(employment_type)
        if emp_tokens:
            extra_raw["employment_types"] = emp_tokens

        return self.build_agency_card(
            source_job_id=source_job_id,
            source_url=clean_url,
            title=title,
            location=location,
            salary_range=salary_range,
            employment_type=employment_type,
            posted_date=posted_date,
            description=description,
            classification_native_id=classification_native_id or job_specialism_id,
            classification_label=classification_label or job_sector,
            work_arrangement=work_arrangement,
            job_ref=job_ref,
            consultant_name=consultant_name,
            consultant_email=consultant_email,
            extra_raw=extra_raw,
            has_full_detail=False,
        )

    def parse_api_jobs_payload(
        self,
        result: Mapping[str, Any],
        *,
        classification_native_id: str,
        classification_label: str,
        page: int,
        html_url_by_apply_id: Mapping[str, str] | None = None,
    ) -> tuple[ListingPageResult, str | None]:
        raw_jobs = result.get("jobs") or []
        cards: list[ListingCard] = []
        seen_ids: set[str] = set()
        if isinstance(raw_jobs, list):
            for item in raw_jobs:
                if not isinstance(item, Mapping):
                    continue
                card = self._build_card_from_api_job(
                    item,
                    classification_native_id=classification_native_id,
                    classification_label=classification_label,
                    html_url_by_apply_id=html_url_by_apply_id,
                )
                if card is None or card.source_job_id in seen_ids:
                    continue
                seen_ids.add(card.source_job_id)
                cards.append(card)

        next_token = clean_text(result.get("nextPageToken"))
        total_raw = result.get("resultCount")
        if total_raw is None:
            total_raw = result.get("pageableCount")
        total_count = (
            int(total_raw)
            if not isinstance(total_raw, bool)
            and isinstance(total_raw, (int, float))
            and math.isfinite(float(total_raw))
            else None
        )
        if not cards and (raw_jobs or next_token):
            raise ValueError("Hays cursor returned no usable jobs before the end")
        has_more = bool(next_token) and len(cards) > 0
        return (
            ListingPageResult(
                cards=cards,
                has_more=has_more,
                next_page=(page + 1) if has_more else None,
                total_count=total_count,
            ),
            next_token,
        )

    def parse_listing_html(
        self,
        raw_html: str,
        *,
        classification_native_id: str,
        classification_label: str,
        page: int,
        cursor: _HaysCursor | None = None,
    ) -> ListingPageResult:
        soup = BeautifulSoup(raw_html, "html.parser")

        # Map applyId -> clean detail URL from SSR anchor links.
        html_url_by_apply_id: dict[str, str] = {}
        for anchor in soup.select('a[href*="/job-detail/"]'):
            href = normalize_url(str(anchor.get("href") or ""), BASE_URL)
            qs = parse_qs(urlsplit(href).query)
            apply_ids = qs.get("applyId")
            apply_id = apply_ids[0] if apply_ids else None
            if apply_id:
                parsed = urlsplit(href)
                html_url_by_apply_id[apply_id] = f"{parsed.scheme}://{parsed.netloc}{parsed.path}"

        state = _extract_server_app_state(soup)
        if state:
            token: str | None = None
            user_session: str | None = None
            best_result: Mapping[str, Any] | None = None

            for key, raw_val in state.items():
                val = raw_val
                if isinstance(val, str):
                    try:
                        val = json.loads(val)
                    except json.JSONDecodeError:
                        continue
                if not isinstance(val, Mapping):
                    continue
                if "usermanagement/create/v1/token" in key:
                    data = val.get("data")
                    if isinstance(data, Mapping):
                        token = clean_text(data.get("token"))
                        user_session = clean_text(data.get("userSession"))
                elif "job/browse/v1/jobsv2" in key:
                    data = val.get("data")
                    res = data.get("result") if isinstance(data, Mapping) else None
                    if isinstance(res, Mapping) and res.get("jobs"):
                        # Prefer the main non-sponsored result set (more jobs / higher resultCount).
                        if best_result is None or len(res.get("jobs") or []) >= len(
                            best_result.get("jobs") or []
                        ):
                            best_result = res

            if best_result is not None:
                page_result, next_token = self.parse_api_jobs_payload(
                    best_result,
                    classification_native_id=classification_native_id,
                    classification_label=classification_label,
                    page=page,
                    html_url_by_apply_id=html_url_by_apply_id,
                )
                if cursor is not None and page_result.has_more:
                    if not token or not user_session:
                        raise ValueError("Hays returned a page cursor without session data")
                    cursor.token = token
                    cursor.session = user_session
                    cursor.next_token = next_token
                return page_result

        # Fallback: parse server-rendered HTML job containers directly.
        cards: list[ListingCard] = []
        seen_ids: set[str] = set()
        containers = list(soup.select("div.job-container, li.job-card, article.job-card"))
        if not containers:
            containers = [
                a.parent
                for a in soup.select('a[href*="/job-detail/"]')
                if a.parent is not None
            ]

        for node in containers:
            link = node.select_one('a[href*="/job-detail/"]')
            if link is None:
                continue
            title = clean_text(link.get_text(" ", strip=True))
            href = str(link.get("href") or "").strip()
            if not title or not href:
                continue

            full_url = normalize_url(href, BASE_URL)
            parsed_u = urlsplit(full_url)
            qs = parse_qs(parsed_u.query)
            apply_ids = qs.get("applyId")
            apply_id = apply_ids[0] if apply_ids else None
            ref_match = _JOB_REF_FROM_URL_RE.search(parsed_u.path)
            job_ref = ref_match.group(1) if ref_match else None
            source_job_id = job_ref or apply_id or stable_slug_id(self.source_site, full_url, title)
            if source_job_id in seen_ids:
                continue
            seen_ids.add(source_job_id)

            clean_url = f"{parsed_u.scheme}://{parsed_u.netloc}{parsed_u.path}"
            loc_node = node.select_one(".location, .job-location")
            location = _normalize_hays_location(
                loc_node.get_text(" ", strip=True) if loc_node else None
            )
            desc_node = node.select_one(".job-descp p, .job-summary")
            snippet = clean_text(desc_node.get_text(" ", strip=True)) if desc_node else None

            cards.append(
                self.build_agency_card(
                    source_job_id=source_job_id,
                    source_url=clean_url,
                    title=title,
                    location=location,
                    description=snippet,
                    classification_native_id=classification_native_id,
                    classification_label=classification_label,
                    job_ref=job_ref,
                    extra_raw={"hays_job_id": apply_id} if apply_id else None,
                    has_full_detail=False,
                )
            )

        return ListingPageResult(cards=cards, has_more=False, next_page=None)

    def parse_detail_html(
        self,
        raw_html: str,
        *,
        card: Mapping[str, Any],
        source_url: str,
    ) -> JobDetailData:
        soup = BeautifulSoup(raw_html, "html.parser")
        summary = _extract_detail_summary_fields(soup)

        fallback_id = str(card.get("source_job_id") or "").strip()
        fallback_title = clean_text(card.get("title")) or ""

        jld_raw: dict[str, Any] = {}
        jld_detail: JobDetailData | None = None
        posting = select_detail_posting(
            soup, card=card, source_url=source_url, url_pattern=_DETAIL_URL_ID_RE,
        )
        if posting:
            jld_raw = dict(posting)
            # Hays JSON-LD sometimes uses "doller" instead of "HKD".
            base_sal = jld_raw.get("baseSalary")
            if isinstance(base_sal, Mapping) and str(base_sal.get("currency") or "").lower() == "doller":
                jld_raw["baseSalary"] = {**dict(base_sal), "currency": "HKD"}
            jld_detail = parse_json_ld_to_detail(
                jld_raw,
                fallback_id=fallback_id or stable_slug_id(self.source_site, source_url),
                fallback_url=source_url,
                fallback_title=fallback_title,
            )

        h1 = soup.select_one("h1")
        title = (
            (jld_detail.title if jld_detail and jld_detail.title else None)
            or (clean_text(h1.get_text(" ", strip=True)) if h1 is not None else None)
            or fallback_title
        )

        dom_description = (
            (jld_detail.description if jld_detail else None)
            or extract_main_description(
                soup,
                selectors=(".job-description", "[class*='job-detail']", "article"),
            )
        )
        description = dom_description or clean_text(card.get("description"))
        validate_detail_html_and_description(
            source_site=self.source_site,
            soup=soup,
            has_structured_detail=bool(dom_description),
            description=description,
        )

        # Extract Job Ref & Consultant signature (e.g. "#1292042 - Elsa Lam").
        sig_match = _FOOTER_SIGNATURE_RE.search(description or "")
        url_ref_match = _JOB_REF_FROM_URL_RE.search(source_url)
        job_ref = (
            summary.get("ref")
            or summary.get("reference")
            or (sig_match.group(1) if sig_match else None)
            or (url_ref_match.group(1) if url_ref_match else None)
            or clean_text(card.get("job_ref"))
        )

        consultant_name = (
            clean_text(card.get("consultant_name"))
            or (clean_text(sig_match.group(2)) if sig_match else None)
        )
        consultant_email = clean_text(card.get("consultant_email"))
        if not consultant_email:
            mailto = soup.select_one('a[href^="mailto:"]')
            if mailto is not None:
                candidate = clean_text(str(mailto.get("href") or "").split(":", 1)[-1].split("?", 1)[0])
                if candidate and "@hays" in candidate.lower():
                    consultant_email = candidate
        if not consultant_email:
            email_match = _EMAIL_RE.search(description or raw_html)
            if email_match:
                consultant_email = email_match.group(0)

        location = _normalize_hays_location(
            summary.get("location")
            or (jld_detail.location if jld_detail else None)
            or clean_text(card.get("location"))
        )
        salary_range = (
            format_json_ld_salary(jld_raw.get("baseSalary"))
            or summary.get("salary")
            or clean_text(card.get("salary_range"))
        )
        employment_type = (
            summary.get("job type")
            or (jld_detail.employment_type if jld_detail else None)
            or clean_text(card.get("employment_type"))
        )
        posted_date = (
            (jld_detail.posted_date if jld_detail else None)
            or clean_text(card.get("posted_date"))
        )

        # ADR-0012: Specialism maps to Source Classification, NEVER source_industry_label.
        specialism_label = summary.get("specialism")
        sub_specialism_label = (
            summary.get("sub-specialism") or summary.get("sub specialism")
        )
        classification_id = clean_text(card.get("source_classification_id"))
        classification_label = (
            clean_text(card.get("source_classification_name"))
            or specialism_label
        )
        if not classification_id and specialism_label:
            classification_id = re.sub(r"[^a-z0-9]+", "_", specialism_label.lower()).strip("_")

        canonical_url = clean_text(jld_raw.get("url")) or source_url
        source_job_id = fallback_id or job_ref or stable_slug_id(self.source_site, canonical_url, title)

        extra_raw: dict[str, Any] = {}
        if summary:
            extra_raw["summary_fields"] = summary
        client_sector = summary.get("industry") or clean_text(jld_raw.get("industry"))
        if client_sector:
            extra_raw["client_sector"] = client_sector
        if card.get("hays_job_id"):
            extra_raw["hays_job_id"] = card["hays_job_id"]
        raw_occ = jld_raw.get("occupationalCategory")
        occ_cats = (
            raw_occ
            if isinstance(raw_occ, list)
            else ([raw_occ] if raw_occ else [])
        )
        cls_paths = merge_classification_paths(
            self.source_site,
            (classification_id, None, classification_label),
            (None, None, specialism_label),
            (None, None, sub_specialism_label),
            *((None, None, clean_text(cat_val)) for cat_val in occ_cats),
        )
        if cls_paths:
            extra_raw["source_classifications"] = cls_paths
        emp_tokens = extract_raw_employment_tokens(
            summary.get("job type"),
            jld_raw.get("employmentType"),
            card.get("employment_types"),
            card.get("employment_type"),
        )
        if emp_tokens:
            extra_raw["employment_types"] = emp_tokens

        return self.build_agency_detail(
            source_job_id=source_job_id,
            source_url=canonical_url,
            title=title,
            description=description,
            location=location,
            salary_range=salary_range,
            employment_type=employment_type,
            posted_date=posted_date,
            classification_id=classification_id,
            classification_label=classification_label,
            work_arrangement=(
                (jld_detail.work_arrangement if jld_detail else None)
                or clean_text(card.get("work_arrangement"))
            ),
            job_ref=job_ref,
            consultant_name=consultant_name,
            consultant_email=consultant_email,
            extra_raw=extra_raw,
        )

    async def _fetch_ssr_page(
        self,
        client: httpx.AsyncClient,
        *,
        specialism_id: str,
        browser_runner: GenericBrowserSourceRunner | None = None,
    ) -> str:
        params = {"specialismId": specialism_id} if specialism_id else None
        try:
            html, _final_url = await self.get_html(
                client,
                SEARCH_URL,
                params=params,
                headers={"Connection": "close"},
                browser_runner=browser_runner,
            )
            return html
        except TypeError as exc:
            if "classify_public_access_evidence" in str(exc):
                raise SourceBlockedError(
                    f"{self.source_site} blocked listing request at {SEARCH_URL}",
                    source_site=self.source_site,
                    classification="waf_challenge",
                    blocked_url=SEARCH_URL,
                    http_status=403,
                ) from exc
            raise

    async def fetch_listing_page(
        self,
        client: httpx.AsyncClient,
        target: Mapping[str, Any],
        page: int,
        *,
        browser_runner: GenericBrowserSourceRunner | None = None,
    ) -> ListingPageResult:
        target_page = normalize_listing_page(page)
        native_id, label, specialism_id = self._resolve_target(target)
        try:
            cursor = self._page_state.get(client)
        except TypeError:
            cursor = None
        if cursor is None or cursor.specialism != specialism_id or cursor.page >= target_page:
            try:
                self._page_state.pop(client, None)
            except TypeError:
                pass
            html = await self._fetch_ssr_page(
                client, specialism_id=specialism_id, browser_runner=browser_runner,
            )
            cursor = _HaysCursor(specialism=specialism_id)
            first = await run_worker_io(
                self.parse_listing_html, html, classification_native_id=native_id,
                classification_label=label, page=1, cursor=cursor,
            )
            try:
                self._page_state[client] = cursor
            except TypeError:
                pass
            if target_page <= 1:
                return first

        # A fresh worker has only page 2's token, even if the durable checkpoint
        # requests a later page. Traverse preceding pages without publishing them.
        steps = 0
        while True:
            steps += 1
            if steps > target_page:
                raise ValueError("Hays pagination exceeded target page limit")
            page_token = cursor.next_token
            if not page_token:
                return ListingPageResult(cards=[], has_more=False, next_page=None)
            if page_token in cursor.used_tokens:
                raise ValueError("Hays pagination did not advance")
            page_result, next_token = await self._fetch_cursor_page(
                client, cursor=cursor, page_token=page_token, native_id=native_id, label=label,
            )
            cursor.used_tokens.add(page_token)
            if page_result.has_more and next_token in cursor.used_tokens:
                raise ValueError("Hays pagination did not advance")
            cursor.next_token = next_token if page_result.has_more else None
            cursor.page += 1
            if cursor.page >= target_page:
                return page_result

    async def _fetch_cursor_page(
        self, client: httpx.AsyncClient, *, cursor: _HaysCursor, page_token: str,
        native_id: str, label: str,
    ) -> tuple[ListingPageResult, str | None]:
        payload = {
            "facetLocation": "",
            "flexibleWorking": "false",
            "fullTime": "false",
            "industry": [""],
            "isSponsored": False,
            "jobType": [""],
            "partTime": "false",
            "query": "",
            "locations": "",
            "salMax": "",
            "salMin": "",
            "sortType": "RELEVANCE_DESC",
            "specialismId": cursor.specialism,
            "subSpecialismId": "",
            "typeOnlyFilter": "",
            "userAgent": "-Desktop",
            "radius": 100,
            "isCrossCountry": False,
            "isResponseCountry": False,
            "responseSiteLocale": "",
            "pageToken": page_token,
            "jobId": "",
            "jobRefrence": "",
            "crossCountryUrl": "",
            "payType": "",
            "type": "search",
            "cookieDomain": ".hays.com.hk",
        }
        headers = {
            **DEFAULT_HTTP_HEADERS,
            "Accept": "application/json, text/plain, */*",
            "Content-Type": "application/json",
            "Authorization": f"Bearer {cursor.token}",
            "x-session": cursor.session,
            "Origin": BASE_URL,
            "Referer": f"{BASE_URL}/",
        }
        response = await client.post(
            JOBS_API_URL,
            json=payload,
            headers=headers,
            follow_redirects=True,
        )
        try:
            blocked = detect_waf_or_block(
                source_site=self.source_site,
                status_code=response.status_code,
                url=str(response.url),
                body=response.text,
                headers=response.headers,
            )
        except TypeError:
            blocked = SourceBlockedError(
                f"{self.source_site} blocked pagination API request (HTTP {response.status_code})",
                source_site=self.source_site,
                classification="waf_challenge",
                blocked_url=str(response.url),
                http_status=response.status_code,
            )
        if blocked is not None:
            raise blocked
        response.raise_for_status()

        body = await run_worker_io(response.json)
        data = body.get("data") if isinstance(body, Mapping) else None
        result = data.get("result") if isinstance(data, Mapping) else None
        if not isinstance(result, Mapping) or not isinstance(result.get("jobs"), list):
            raise ValueError("Hays pagination response is missing job results")
        return await run_worker_io(
            self.parse_api_jobs_payload, result, classification_native_id=native_id,
            classification_label=label, page=cursor.page + 1,
        )

    async def fetch_job_detail(
        self,
        client: httpx.AsyncClient,
        card: Mapping[str, Any],
        *,
        browser_runner: GenericBrowserSourceRunner | None = None,
    ) -> JobDetailData:
        source_url = normalize_url(
            str(card.get("source_url") or card.get("canonical_job_url") or ""),
            BASE_URL,
        )
        try:
            html, final_url = await self.get_html(
                client,
                source_url,
                headers={"Connection": "close"},
                browser_runner=browser_runner,
            )
        except TypeError as exc:
            if "classify_public_access_evidence" in str(exc):
                raise SourceBlockedError(
                    f"{self.source_site} blocked detail request at {source_url}",
                    source_site=self.source_site,
                    classification="waf_challenge",
                    blocked_url=source_url,
                    http_status=403,
                ) from exc
            raise
        return await run_worker_io(
            self.parse_detail_html, html, card=card, source_url=final_url or source_url,
        )
