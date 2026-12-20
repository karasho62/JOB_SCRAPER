"""JobMarket HK connector (public /api/app/jobs/search/es & /api/app/jobs/{id} JSON API)."""

from __future__ import annotations

from collections.abc import Mapping
import math
import re
from typing import Any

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
    html_to_text,
    require_job_rows,
    validate_safe_path_segment,
)
from app.sources.connectors.boards._evidence_helpers import attach_source_evidence

JOBMARKET_API_BASE = "https://www.jobmarket.com.hk/api/app"
JOBMARKET_SEARCH_URL = f"{JOBMARKET_API_BASE}/jobs/search/es"
JOBMARKET_DETAIL_API_BASE = f"{JOBMARKET_API_BASE}/jobs"
JOBMARKET_WEB_DETAIL_BASE = "https://www.jobmarket.com.hk/en/Jobs/Details"
JOBMARKET_PAGE_SIZE = 15

# Verified against live GET https://www.jobmarket.com.hk/api/app/job-industry
JOBMARKET_HK_INDUSTRIES: tuple[tuple[str, str], ...] = (
    ("11", "Information Technology"),
    ("4", "Banking / Finance / Investment"),
    ("2", "Accounting / Auditing / Taxation"),
    ("12", "Insurance"),
    ("3", "Marketing / Advertising/ PR"),
    ("24", "Architecture / Surveying"),
    ("5", "Building / Construction"),
    ("6", "Design / Production House"),
    ("7", "Education / Training"),
    ("25", "Entertainment / Arts / Recreation"),
    ("26", "Food & Beverage"),
    ("8", "Government & Related"),
    ("9", "Health and Beauty"),
    ("10", "Hotel / Catering"),
    ("31", "Human Resources Management"),
    ("13", "Legal Service"),
    ("27", "Logistics / Warehousing"),
    ("14", "Manufacturing"),
    ("15", "Media / Communication / Printing / Publishing"),
    ("28", "Medical / Pharmaceutical"),
    ("16", "Property / Estate"),
    ("17", "Public Utilities"),
    ("18", "Retail"),
    ("19", "Shipping / Freight Forwarding"),
    ("20", "Social Services / Charity"),
    ("21", "Telecommunications"),
    ("29", "Trading"),
    ("30", "Transportation"),
    ("22", "Travel / Tourism"),
    ("23", "Others"),
    ("all_hk", "All Hong Kong Jobs"),
)

JOBMARKET_HK_INDUSTRY_MAP: dict[str, str] = {
    code: label for code, label in JOBMARKET_HK_INDUSTRIES if code != "all_hk"
}

_EMPLOYMENT_LABELS: dict[str, str] = {
    "full-time": "Full-time",
    "part-time": "Part-time",
    "contract": "Contract",
    "temporary": "Temporary",
    "freelance": "Freelance",
    "internship": "Internship",
}

_WORKPLACE_LABELS: dict[str, str] = {
    "on-site": "On-site",
    "onsite": "On-site",
    "hybrid": "Hybrid",
    "remote": "Remote",
    "work-from-home": "Remote",
}

_SALARY_TYPE_LABELS: dict[str, str] = {
    "m": "per month",
    "month": "per month",
    "monthly": "per month",
    "y": "per annum",
    "year": "per annum",
    "yearly": "per annum",
    "annual": "per annum",
    "h": "per hour",
    "hour": "per hour",
    "hourly": "per hour",
    "d": "per day",
    "day": "per day",
    "daily": "per day",
}


def _extract_jobmarket_company_name(item: Mapping[str, Any]) -> str | None:
    subsidiary = item.get("companySubsidiary")
    if isinstance(subsidiary, Mapping):
        sub_name = (
            clean_text(subsidiary.get("companyDisplayName"))
            or clean_text(subsidiary.get("companyDisplayNameTc"))
            or clean_text(subsidiary.get("name"))
        )
        if sub_name:
            return sub_name
    company = item.get("company")
    if isinstance(company, Mapping):
        return (
            clean_text(company.get("companyDisplayName"))
            or clean_text(company.get("companyDisplayNameTc"))
            or clean_text(company.get("companyName"))
            or clean_text(company.get("name"))
        )
    return clean_text(company)


def _format_jobmarket_salary(item: Mapping[str, Any]) -> str | None:
    sal_from = item.get("salaryFrom")
    sal_to = item.get("salaryTo")
    if sal_from is None and sal_to is None:
        return None

    def _parse_amount(raw: Any) -> int | None:
        if raw is None or isinstance(raw, bool) or raw == "":
            return None
        try:
            num = float(raw)
        except (TypeError, ValueError):
            return None
        if not math.isfinite(num) or num <= 0:
            return None
        return int(num)

    min_v = _parse_amount(sal_from)
    max_v = _parse_amount(sal_to)
    if min_v is None and max_v is None:
        return None
    if min_v is not None and max_v is not None and min_v > max_v:
        return None

    raw_type = str(item.get("salaryType") or "").strip().lower()
    period = _SALARY_TYPE_LABELS.get(raw_type, "per month" if raw_type == "" else raw_type)
    suffix = f" {period}" if period else ""
    if min_v is not None and max_v is not None and min_v != max_v:
        return clean_text(f"HKD {min_v:,} - {max_v:,}{suffix}")
    val = min_v if min_v is not None else max_v
    return clean_text(f"HKD {val:,}{suffix}") if val is not None else None


def _format_jobmarket_employment(raw_types: Any) -> str | None:
    if isinstance(raw_types, str):
        values = [raw_types]
    elif isinstance(raw_types, list):
        values = [str(v or "").strip() for v in raw_types if str(v or "").strip()]
    else:
        return None
    formatted = [
        _EMPLOYMENT_LABELS.get(v.lower(), v.replace("-", " ").title())
        for v in values
    ]
    return ", ".join(dict.fromkeys(formatted)) or None


def _format_jobmarket_workplace(value: Any) -> str | None:
    raw = clean_text(value)
    if not raw:
        return None
    return _WORKPLACE_LABELS.get(raw.lower(), raw)


def _jobmarket_sections(item: Mapping[str, Any]) -> tuple[str | None, bool]:
    parts: list[str] = []
    sections = 0
    for key in ("jobIntro", "jobDesc1", "jobDesc2"):
        val = html_to_text(str(item.get(key) or ""))
        if val and val not in parts:
            parts.append(val)
            sections += int(key != "jobIntro")
    if not parts:
        for key in ("jobDesc1Tc", "jobDesc2Tc"):
            val = html_to_text(str(item.get(key) or ""))
            if val and val not in parts:
                parts.append(val)
    if not parts:
        comp_desc = html_to_text(str(item.get("companyDescription") or ""))
        if comp_desc:
            parts.append(comp_desc)
    return "\n\n".join(parts) or None, sections == 2


def _extract_jobmarket_location(item: Mapping[str, Any]) -> str:
    company = item.get("company")
    if isinstance(company, Mapping):
        addr = clean_text(company.get("companyAddress"))
        if addr and len(addr) <= 120:
            return addr
    return "Hong Kong"


def _parse_int_header(headers: Mapping[str, str] | None, name: str) -> int | None:
    if not headers:
        return None
    for key, val in headers.items():
        if str(key).lower() == name.lower():
            try:
                return int(str(val).strip())
            except ValueError:
                return None
    return None


def parse_jobmarket_hk_search_payload(
    payload: Mapping[str, Any],
    *,
    headers: Mapping[str, str] | None = None,
    page: int = 1,
    classification_id: str | None = None,
    classification_name: str | None = None,
) -> ListingPageResult:
    """Parse JobMarket HK /api/app/jobs/search/es JSON + pagination headers."""
    items = require_job_rows(payload, "data", "jobmarket_hk")

    cards: list[ListingCard] = []
    seen_ids: set[str] = set()
    for item in items:
        title = clean_text(item.get("jobTitle"))
        source_job_id = clean_text(item.get("_id")) or clean_text(item.get("shortId"))
        if not title or not source_job_id:
            raise ValueError("JobMarket listing is missing a title or job ID")
        if source_job_id in seen_ids:
            continue
        seen_ids.add(source_job_id)

        validate_safe_path_segment(source_job_id, label="jobmarket_hk source_job_id")
        source_url = f"{JOBMARKET_WEB_DETAIL_BASE}/{source_job_id}"
        industry_code = clean_text(item.get("jobIndustry"))
        industry_label = (
            JOBMARKET_HK_INDUSTRY_MAP.get(industry_code) if industry_code else None
        )
        raw_company = item.get("company")
        company_obj: Mapping[str, Any] = (
            raw_company if isinstance(raw_company, Mapping) else {}
        )
        description, complete_sections = _jobmarket_sections(item)
        company_name = _extract_jobmarket_company_name(item)
        # Restrict reuse to complete two-section search documents. An intro,
        # company blurb or truncated search result still needs its own detail.
        complete = bool(
            company_name and clean_text(company_obj.get("_id"))
            and clean_text(item.get("_id")) and clean_text(item.get("postStartDate"))
            and description and not any(mark in description for mark in ("...", "…"))
            and complete_sections
        )
        raw_card_data = attach_source_evidence(
            {
                "job_market_ref": clean_text(item.get("jobMarketRef")),
                "short_id": item.get("shortId"),
                "source_company_id": clean_text(company_obj.get("_id")),
                "career_level": clean_text(item.get("careerLevel")),
                "qualification_id": clean_text(item.get("qualificationID")),
                "min_year_experience": item.get("minimumYearExperience"),
                "job_industry_code": industry_code,
                "is_priority_slot": bool(item.get("isPrioritySlot")),
            },
            "jobmarket_hk",
            classification_id=classification_id,
            classification_name=classification_name,
            extra_classifications=(
                [(industry_code, industry_label)] if (industry_code or industry_label) else ()
            ),
            employment_sources=(item.get("employmentTypeList"),),
        )

        cards.append(
            ListingCard(
                source_job_id=source_job_id,
                source_url=source_url,
                title=title,
                company_name=company_name,
                location=_extract_jobmarket_location(item),
                salary_range=_format_jobmarket_salary(item),
                employment_type=_format_jobmarket_employment(item.get("employmentTypeList")),
                posted_date=clean_text(item.get("postStartDate") or item.get("createdAt")),
                description=description,
                source_classification_id=classification_id,
                source_classification_name=classification_name,
                work_arrangement=_format_jobmarket_workplace(item.get("workplace")),
                source_industry_label=industry_label,
                raw_data=raw_card_data,
                has_full_detail=complete,
            )
        )

    current_page = _parse_int_header(headers, "x-pagination-current-page")
    last_page = _parse_int_header(headers, "x-pagination-last-page")
    total_count = _parse_int_header(headers, "x-pagination-total")
    has_more = page < last_page if last_page is not None else len(items) >= JOBMARKET_PAGE_SIZE
    result = ListingPageResult(
        cards=cards,
        has_more=has_more,
        next_page=(page + 1) if has_more else None,
        total_count=total_count,
        observed_page=current_page,
    )
    result.require_page("jobmarket_hk", page)
    if not cards and has_more:
        raise ValueError("JobMarket returned an empty intermediate page")
    return result


def parse_jobmarket_hk_detail_payload(
    payload: Mapping[str, Any],
    *,
    source_url: str | None = None,
    fallback_card: Mapping[str, Any] | None = None,
) -> JobDetailData:
    """Parse JobMarket HK /api/app/jobs/{id} JSON response into JobDetailData."""
    card = fallback_card or {}
    item = payload.get("data", payload)
    if payload.get("success") is False or not isinstance(item, Mapping):
        raise ValueError("JobMarket returned an unsuccessful detail response")
    native_id = clean_text(item.get("_id"))
    short_id = clean_text(item.get("shortId"))
    title = clean_text(item.get("jobTitle"))
    if not title or not (native_id or short_id):
        raise ValueError("JobMarket detail is missing a title or job ID")
    url_id = re.search(r"/Details/([^/?#]+)", source_url or "")
    requested = clean_text(card.get("source_job_id")) or (url_id.group(1) if url_id else None)
    if requested and requested not in (native_id, short_id):
        raise ValueError("JobMarket detail returned a different job ID")
    raw_id = str(requested or native_id or short_id)
    resolved_url = (
        source_url
        or str(card.get("source_url") or "").strip()
        or f"{JOBMARKET_WEB_DETAIL_BASE}/{raw_id}"
    )
    industry_code = clean_text(item.get("jobIndustry"))
    industry_label = (
        (JOBMARKET_HK_INDUSTRY_MAP.get(industry_code) if industry_code else None)
        or clean_text(card.get("source_industry_label"))
    )
    raw_company = item.get("company")
    company_obj: Mapping[str, Any] = (
        raw_company if isinstance(raw_company, Mapping) else {}
    )
    raw_detail_data = attach_source_evidence(
        {
            **dict(card),
            "job_market_ref": clean_text(item.get("jobMarketRef")),
            "short_id": item.get("shortId"),
            "source_company_id": clean_text(company_obj.get("_id")),
            "career_level": clean_text(item.get("careerLevel")),
            "qualification_id": clean_text(item.get("qualificationID")),
            "min_year_experience": item.get("minimumYearExperience"),
            "job_industry_code": industry_code,
        },
        "jobmarket_hk",
        classification_id=clean_text(card.get("source_classification_id")),
        classification_name=clean_text(card.get("source_classification_name")),
        existing_classifications=card.get("source_classifications"),
        extra_classifications=(
            [(industry_code, industry_label)] if (industry_code or industry_label) else ()
        ),
        employment_sources=(
            item.get("employmentTypeList"),
            card.get("employment_types"),
            card.get("employment_type"),
        ),
    )

    return JobDetailData(
        source_job_id=raw_id,
        source_url=resolved_url,
        title=title,
        description=(
            _jobmarket_sections(item)[0]
            or html_to_text(card.get("description"))
        ),
        company_name=(
            _extract_jobmarket_company_name(item) or clean_text(card.get("company_name"))
        ),
        location=_extract_jobmarket_location(item) or clean_text(card.get("location")) or "Hong Kong",
        salary_range=_format_jobmarket_salary(item) or clean_text(card.get("salary_range")),
        employment_type=(
            _format_jobmarket_employment(item.get("employmentTypeList"))
            or clean_text(card.get("employment_type"))
        ),
        posted_date=(
            clean_text(item.get("postStartDate") or item.get("createdAt"))
            or clean_text(card.get("posted_date"))
        ),
        source_classification_id=clean_text(card.get("source_classification_id")),
        source_classification_name=clean_text(card.get("source_classification_name")),
        work_arrangement=(
            _format_jobmarket_workplace(item.get("workplace"))
            or clean_text(card.get("work_arrangement"))
        ),
        source_industry_label=industry_label,
        raw_data=raw_detail_data,
    )


class JobMarketHKConnector(BaseSourceConnector):
    """Direct HTTP connector for JobMarket HK (Nuxt API /api/app)."""

    source_site = "jobmarket_hk"
    allowed_hosts = ("jobmarket.com.hk",)

    def categories(self) -> tuple[ConnectorCategory, ...]:
        return tuple(
            ConnectorCategory(
                native_id=code,
                label=label,
                query_kind="industry",
                country_code="HK",
            )
            for code, label in JOBMARKET_HK_INDUSTRIES
        )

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
        page_num = max(1, int(page))

        params: dict[str, Any] = {
            "page": page_num,
            "limit": JOBMARKET_PAGE_SIZE,
        }
        if native_id and native_id != "all_hk":
            params["jobIndustry[]"] = native_id
        search_term = str(target.get("search_term") or "").strip()
        if search_term:
            params["search"] = search_term

        headers = {
            **DEFAULT_HTTP_HEADERS,
            "Accept": "application/json, text/plain, */*",
        }
        search_url = self.validate_request_url(JOBMARKET_SEARCH_URL)
        response = await client.get(
            search_url,
            params=params,
            headers=headers,
            follow_redirects=True,
        )
        final_url = str(response.url)
        self.validate_request_url(final_url, label="jobmarket_hk redirect URL")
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
        payload = await run_worker_io(response.json)
        return await run_worker_io(
            parse_jobmarket_hk_search_payload,
            payload,
            headers=response.headers,
            page=page_num,
            classification_id=classification_id,
            classification_name=classification_name,
        )

    def hydrate_detail_from_listing(self, card: Mapping[str, Any]) -> JobDetailData | None:
        if not card.get("has_full_detail") or not clean_text(card.get("description")):
            return None
        key = validate_safe_path_segment(str(card.get("source_job_id") or ""), label="jobmarket_hk source_job_id")
        if card.get("source_url") != f"{JOBMARKET_WEB_DETAIL_BASE}/{key}":
            raise ValueError("JobMarket listing URL has a different job ID")
        return super().hydrate_detail_from_listing(card)

    async def fetch_job_detail(
        self,
        client: httpx.AsyncClient,
        card: Mapping[str, Any],
        *,
        browser_runner: Any = None,
    ) -> JobDetailData:
        del browser_runner
        source_job_id = str(card.get("source_job_id") or "").strip()
        source_url = str(
            card.get("source_url") or card.get("canonical_job_url") or ""
        ).strip()
        if not source_job_id and source_url:
            match = re.search(r"/Details/([^/?#]+)", source_url)
            if match:
                source_job_id = match.group(1)
        if not source_job_id:
            raise ValueError("jobmarket_hk card is missing source_job_id")
        safe_job_id = validate_safe_path_segment(source_job_id, label="jobmarket_hk source_job_id")

        detail_api_url = f"{JOBMARKET_DETAIL_API_BASE}/{safe_job_id}"
        payload = await self.get_json(client, detail_api_url)
        if not isinstance(payload, Mapping):
            raise ValueError("jobmarket_hk detail API returned non-mapping payload")
        return await run_worker_io(
            parse_jobmarket_hk_detail_payload,
            payload,
            source_url=source_url or f"{JOBMARKET_WEB_DETAIL_BASE}/{safe_job_id}",
            fallback_card=card,
        )
