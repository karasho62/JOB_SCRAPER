"""Adecco Hong Kong recruitment agency connector (ADR-0012 + ADR-0017)."""

from __future__ import annotations

from collections.abc import Mapping
import json
import math
from typing import Any

import httpx

from app.sources.connectors.agencies._detail_guards import (
    extract_raw_employment_tokens,
    merge_classification_paths,
)
from app.sources.connectors.agency_base import RecruitmentAgencyConnector
from app.scraper.isolated_worker_pool import run_worker_io
from app.sources.connectors.base import (
    DEFAULT_HTTP_HEADERS,
    ConnectorCategory,
    JobDetailData,
    ListingCard,
    ListingPageResult,
    clean_text,
    detect_waf_or_block,
    html_to_text,
    normalize_listing_page,
    normalize_url,
    require_job_rows,
)

ADECCO_BASE_URL = "https://www.adecco.com"
ADECCO_JOBS_PAGE_URL = f"{ADECCO_BASE_URL}/en-hk/jobs"
ADECCO_SEARCH_API_URL = f"{ADECCO_BASE_URL}/api/data/jobs/summarized"
ADECCO_DETAIL_API_TEMPLATE = (
    f"{ADECCO_BASE_URL}/api/data/jobs/job-description-details/"
    "{job_id}/adecco/hk/en-HK/job-details"
)
ADECCO_PAGE_SIZE = 10

# Verified live HK categories from Adecco's /api/data/jobs/summarized facets.category.buckets
ADECCO_HK_DISCIPLINES: tuple[tuple[str, str], ...] = (
    ("ADCAPACCAT014", "IT"),
    ("ADCAPACCAT021", "Sales"),
    ("ADCAPACCAT002", "Banking & Financial Services"),
    ("ADCAPACCAT019", "Office Admin & Business Support"),
    ("ADCAPACCAT018", "Marketing & Communication"),
    ("ADCAPACCAT020", "Procurement & Supply Chain"),
    ("ADCAPACCAT010", "Finance & Accounting"),
    ("ADCAPACCAT013", "Human Resources"),
    ("ADCAPACCAT017", "Logistics"),
    ("ADCAPACCAT008", "Engineering & Manufacturing"),
    ("ADCAPACCAT012", "Healthcare & Therapy"),
    ("ADCAPACCAT006", "Digital"),
    ("ADCAPACCAT016", "Life Sciences"),
    ("ADCAPACCAT015", "Legal, Compliance & Tax"),
    ("ADCAPACCAT005", "Construction & Real Estate"),
    ("ADCAPACCAT007", "Education & Research"),
    ("ADCAPACCAT023", "Sports & Events"),
    ("ADCAPACCAT009", "Executive Management"),
    ("ADCAPACCAT004", "Commodity Trading"),
)

_DISCIPLINE_BY_ID: dict[str, str] = dict(ADECCO_HK_DISCIPLINES)


def _parse_positive_salary_float(raw: Any) -> float:
    if raw is None or raw == "" or isinstance(raw, (bool, Mapping, list, tuple)):
        return 0.0
    try:
        parsed = float(raw)
    except (TypeError, ValueError):
        return 0.0
    return parsed if math.isfinite(parsed) and parsed > 0 else 0.0


def _format_adecco_salary(record: Mapping[str, Any]) -> str | None:
    min_val = _parse_positive_salary_float(record.get("minsalary") or record.get("minSalary"))
    max_val = _parse_positive_salary_float(record.get("maxsalary") or record.get("maxSalary"))

    if min_val <= 0 and max_val <= 0:
        return None

    currency = (
        clean_text(record.get("salaryCurrency"))
        or clean_text(record.get("salaryCurrencySymbol"))
        or ""
    )
    raw_scale = (
        clean_text(record.get("salaryTimeScale"))
        or clean_text(record.get("salaryTimeScaleID"))
        or ""
    ).upper()
    scale_map = {
        "PERYEAR": "per annum",
        "YEARLY": "per annum",
        "ANNUAL": "per annum",
        "PERMONTH": "per month",
        "MONTHLY": "per month",
        "PERWEEK": "per week",
        "WEEKLY": "per week",
        "PERDAY": "per day",
        "DAILY": "per day",
        "PERHOUR": "per hour",
        "HOURLY": "per hour",
    }
    period = scale_map.get(raw_scale, raw_scale.lower() if raw_scale else "")
    suffix = f" {period}" if period else ""

    def _fmt_num(val: float) -> str:
        return f"{int(val):,}" if val.is_integer() else f"{val:,.2f}"

    prefix = f"{currency} " if currency else ""
    if min_val > 0 and max_val > 0:
        return clean_text(f"{prefix}{_fmt_num(min_val)} - {_fmt_num(max_val)}{suffix}")
    val = min_val if min_val > 0 else max_val
    return clean_text(f"{prefix}{_fmt_num(val)}{suffix}")


def _format_adecco_employment_type(record: Mapping[str, Any]) -> str | None:
    parts: list[str] = []
    for key in ("contractTypeTitle", "jobType", "contract", "employmentTypeTitle"):
        val = clean_text(record.get(key))
        if val and val.lower() not in {p.lower() for p in parts}:
            parts.append(val)
    return ", ".join(parts) if parts else None


def _format_adecco_location(record: Mapping[str, Any]) -> str:
    direct = clean_text(record.get("jobLocation")) or clean_text(record.get("location"))
    if direct:
        return direct
    city = clean_text(record.get("cityName"))
    state = clean_text(record.get("stateName"))
    parts = [p for p in (city, state) if p]
    return ", ".join(parts) if parts else "Hong Kong"


class AdeccoHKConnector(RecruitmentAgencyConnector):
    """HTTP JSON API connector for Adecco Hong Kong (www.adecco.com/en-hk)."""

    source_site = "adecco_hk"
    canonical_agency_name = "Adecco"

    def categories(self) -> tuple[ConnectorCategory, ...]:
        return tuple(
            ConnectorCategory(
                native_id=code,
                label=label,
                query_kind="adecco_category",
                url_path="/en-hk/jobs",
                country_code="HK",
            )
            for code, label in ADECCO_HK_DISCIPLINES
        )

    def _resolve_target_meta(self, target: Mapping[str, Any]) -> tuple[str, str]:
        native_id = str(target.get("native_id") or "all").strip()
        if native_id.startswith(f"{self.source_site}:"):
            native_id = native_id.split(":", 1)[1]
        label = (
            clean_text(target.get("classification_name"))
            or _DISCIPLINE_BY_ID.get(native_id)
            or ("All Jobs" if native_id == "all" else native_id)
        )
        return native_id, label

    def parse_listing_response(
        self,
        data: Mapping[str, Any],
        *,
        page: int,
        target_native_id: str,
        target_label: str,
    ) -> ListingPageResult:
        jobs = require_job_rows(data, "jobs", self.source_site)
        cards: list[ListingCard] = []
        seen_ids: set[str] = set()

        for item in jobs:
            title = clean_text(item.get("jobTitle") or item.get("jobName"))
            source_job_id = clean_text(item.get("jobId")) or clean_text(item.get("externalReference"))
            if not title or not source_job_id:
                raise ValueError("Adecco listing is missing a title or job ID")
            if source_job_id in seen_ids:
                continue
            seen_ids.add(source_job_id)

            raw_url = clean_text(item.get("jobDescriptionUrl"))
            source_url = (
                normalize_url(raw_url, ADECCO_BASE_URL)
                if raw_url
                else f"{ADECCO_JOBS_PAGE_URL}/{source_job_id.lower()}"
            )

            sub_cat_id = clean_text(
                item.get("jobSubCategoryId") or item.get("jobSubCategoryID")
            )
            sub_cat_title = clean_text(
                item.get("jobSubCategoryTitle") or item.get("jobCategoryTitle")
            )
            cat_id = clean_text(item.get("jobCategoryId") or item.get("jobCategoryID"))
            cat_title = clean_text(item.get("jobCategoryTitle"))
            cls_native_id = (
                sub_cat_id
                if sub_cat_id and sub_cat_id.upper() != "NA"
                else (target_native_id if target_native_id != "all" else None)
            )
            cls_label = sub_cat_title or (
                target_label if target_native_id != "all" else None
            )
            employment_type = _format_adecco_employment_type(item)
            emp_tokens = extract_raw_employment_tokens(employment_type)
            cls_paths = merge_classification_paths(
                self.source_site,
                (
                    None,
                    sub_cat_id if sub_cat_id and sub_cat_id.upper() != "NA" else None,
                    clean_text(item.get("jobSubCategoryTitle")),
                ),
                (None, cat_id if cat_id and cat_id.upper() != "NA" else None, cat_title),
                (
                    None,
                    target_native_id if target_native_id != "all" else None,
                    target_label if target_native_id != "all" else None,
                ),
            )
            card_extra_raw: dict[str, Any] = {
                "cis_job_id": clean_text(item.get("cisJobId")),
                "apply_uri": clean_text(item.get("applyUri")),
                "experience_duration": clean_text(item.get("expDurationTitle")),
                "education_level": clean_text(item.get("educationLevelTitle")),
            }
            if cls_paths:
                card_extra_raw["source_classifications"] = cls_paths
            if emp_tokens:
                card_extra_raw["employment_types"] = emp_tokens

            work_arrangement = (
                "Remote"
                if item.get("isRemote") is True
                else clean_text(item.get("workLocationTitle"))
            )
            description = html_to_text(
                str(item.get("description") or item.get("clientJobDescription") or "")
            )

            cards.append(
                self.build_agency_card(
                    source_job_id=source_job_id,
                    source_url=source_url,
                    title=title,
                    location=_format_adecco_location(item),
                    salary_range=_format_adecco_salary(item),
                    employment_type=employment_type,
                    posted_date=clean_text(
                        item.get("postedDate") or item.get("jobCreationDate")
                    ),
                    description=description,
                    classification_native_id=cls_native_id,
                    classification_label=cls_label,
                    work_arrangement=work_arrangement,
                    job_ref=clean_text(item.get("externalReference")) or source_job_id,
                    consultant_name=clean_text(item.get("recruiterName")),
                    consultant_email=clean_text(item.get("recruiterEmail")),
                    extra_raw=card_extra_raw,
                    has_full_detail=False,
                )
            )

        raw_pagination = data.get("pagination")
        pagination: Mapping[str, Any] = (
            raw_pagination if isinstance(raw_pagination, Mapping) else {}
        )
        raw_total = pagination.get("total")
        total_count = (
            int(raw_total)
            if isinstance(raw_total, (int, float))
            and not isinstance(raw_total, bool)
            and math.isfinite(float(raw_total))
            else None
        )
        raw_next_range = pagination.get("nextRange")
        page_num = normalize_listing_page(page)
        offset = max(0, (page_num - 1) * ADECCO_PAGE_SIZE)
        reported = pagination.get("offset", pagination.get("start"))
        if reported is not None and (not str(reported).isdigit() or int(reported) != offset):
            raise ValueError("Adecco returned a different search offset")
        if len(jobs) > ADECCO_PAGE_SIZE or (cards and total_count is not None and offset >= total_count):
            raise ValueError("Adecco result window disagrees with the requested offset")
        if not cards:
            if total_count is not None and total_count > offset:
                raise ValueError("Adecco returned an empty intermediate page")
            has_more = False
        elif total_count is not None:
            has_more = (offset + len(jobs)) < total_count
        elif (
            isinstance(raw_next_range, (int, float))
            and not isinstance(raw_next_range, bool)
            and math.isfinite(float(raw_next_range))
        ):
            has_more = int(raw_next_range) > offset and len(jobs) >= ADECCO_PAGE_SIZE
        else:
            has_more = len(jobs) >= ADECCO_PAGE_SIZE

        return ListingPageResult(
            cards=cards,
            has_more=has_more,
            next_page=(page_num + 1) if has_more else None,
            total_count=total_count,
            observed_page=page_num if reported is not None else None,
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
        native_id, label = self._resolve_target_meta(target)
        page_num = normalize_listing_page(page)
        offset = (page_num - 1) * ADECCO_PAGE_SIZE
        query_string = (
            f"&fq=JobCategoryId:{native_id}"
            if native_id and native_id != "all"
            else "&display=10"
        )
        payload = {
            "baseSearchQuery": "",
            "filtersToDisplay": "",
            "queryString": query_string,
            "range": offset,
            "siteName": "AdeccoHK",
            "brand": "adecco",
            "countryCookie": "HK",
            "langCookie": "en-HK",
        }
        headers = {
            **DEFAULT_HTTP_HEADERS,
            "Accept": "application/json, text/plain, */*",
            "Content-Type": "application/json",
            "Origin": ADECCO_BASE_URL,
            "Referer": ADECCO_JOBS_PAGE_URL,
        }
        response = await client.post(
            ADECCO_SEARCH_API_URL,
            content=json.dumps(payload),
            headers=headers,
            follow_redirects=True,
        )
        blocked = detect_waf_or_block(
            source_site=self.source_site,
            status_code=response.status_code,
            url=str(response.url),
            body=response.text,
            headers=response.headers,
        )
        if blocked is not None:
            raise blocked
        response.raise_for_status()
        data = await run_worker_io(response.json)
        return await run_worker_io(
            self.parse_listing_response,
            data,
            page=page_num,
            target_native_id=native_id,
            target_label=label,
        )

    def parse_detail_response(
        self,
        data: Mapping[str, Any],
        *,
        card: Mapping[str, Any],
    ) -> JobDetailData:
        fallback_id = str(card.get("source_job_id") or "").strip()
        fallback_url = str(
            card.get("source_url") or card.get("canonical_job_url") or ""
        ).strip()
        job_id = clean_text(data.get("jobId"))
        reference = clean_text(data.get("externalReference"))
        title = clean_text(data.get("jobName") or data.get("jobTitle"))
        if data.get("success") is False or not title or not (job_id or reference):
            raise ValueError("Adecco returned an invalid job detail")
        if fallback_id and fallback_id not in (job_id, reference):
            raise ValueError("Adecco detail returned a different job ID")
        source_job_id = str(fallback_id or job_id or reference)
        raw_url = clean_text(data.get("jobDescriptionUrl") or data.get("jobUrl"))
        source_url = normalize_url(raw_url, ADECCO_BASE_URL) if raw_url else fallback_url
        description = (
            html_to_text(str(data.get("jobDescription") or ""))
            or html_to_text(str(data.get("clientJobDescription") or ""))
            or clean_text(card.get("description"))
        )

        sub_cat_id = clean_text(
            data.get("jobSubCategoryID") or data.get("jobSubCategoryId")
        )
        cat_id = clean_text(data.get("jobCategoryID") or data.get("jobCategoryId"))
        cat_title = clean_text(data.get("jobCategoryTitle"))
        cls_id = (
            sub_cat_id
            if sub_cat_id and sub_cat_id.upper() != "NA"
            else clean_text(card.get("source_classification_id"))
        )
        cls_label = (
            clean_text(data.get("jobSubCategoryTitle") or cat_title)
            or clean_text(card.get("source_classification_name"))
            or clean_text(card.get("agency_sector"))
        )
        work_arrangement = (
            "Remote"
            if data.get("isRemote") is True
            else clean_text(data.get("workLocationTitle"))
            or clean_text(card.get("work_arrangement"))
        )
        detail_emp_type = _format_adecco_employment_type(data) or clean_text(
            card.get("employment_type")
        )
        emp_tokens = extract_raw_employment_tokens(
            _format_adecco_employment_type(data),
            card.get("employment_types"),
            card.get("employment_type"),
        )
        cls_paths = merge_classification_paths(
            self.source_site,
            (
                None,
                sub_cat_id if sub_cat_id and sub_cat_id.upper() != "NA" else None,
                clean_text(data.get("jobSubCategoryTitle")),
            ),
            (None, cat_id if cat_id and cat_id.upper() != "NA" else None, cat_title),
            (
                clean_text(card.get("source_classification_id")),
                None,
                clean_text(card.get("source_classification_name"))
                or clean_text(card.get("agency_sector")),
            ),
        )
        detail_extra_raw: dict[str, Any] = {
            "cis_job_id": clean_text(data.get("cisJobId")) or card.get("cis_job_id"),
            "apply_uri": clean_text(data.get("applyUri")) or card.get("apply_uri"),
            "experience_duration": clean_text(data.get("expDurationTitle")),
            "education_level": clean_text(data.get("educationLevelTitle")),
            "posting_end_date": clean_text(data.get("postingEndDate")),
        }
        if cls_paths:
            detail_extra_raw["source_classifications"] = cls_paths
        if emp_tokens:
            detail_extra_raw["employment_types"] = emp_tokens

        return self.build_agency_detail(
            source_job_id=source_job_id,
            source_url=source_url,
            title=title,
            description=description,
            location=_format_adecco_location(data)
            if (data.get("location") or data.get("jobLocation") or data.get("cityName"))
            else clean_text(card.get("location")),
            salary_range=_format_adecco_salary(data) or clean_text(card.get("salary_range")),
            employment_type=detail_emp_type,
            posted_date=clean_text(
                data.get("postedDate")
                or data.get("jobCreatedDate")
                or card.get("posted_date")
            ),
            classification_id=cls_id,
            classification_label=cls_label,
            work_arrangement=work_arrangement,
            job_ref=clean_text(data.get("externalReference"))
            or clean_text(card.get("job_ref"))
            or source_job_id,
            consultant_name=clean_text(data.get("recruiterName"))
            or clean_text(card.get("consultant_name")),
            consultant_email=clean_text(data.get("recruiterEmail"))
            or clean_text(card.get("consultant_email")),
            extra_raw=detail_extra_raw,
        )

    async def fetch_job_detail(
        self,
        client: httpx.AsyncClient,
        card: Mapping[str, Any],
        *,
        browser_runner: Any = None,
    ) -> JobDetailData:
        del browser_runner
        source_job_id = str(card.get("source_job_id") or "").strip()
        if not source_job_id:
            raise ValueError("AdeccoHKConnector requires source_job_id to fetch detail")

        detail_url = ADECCO_DETAIL_API_TEMPLATE.format(job_id=source_job_id)
        data = await self.get_json(
            client,
            detail_url,
            headers={"Referer": ADECCO_JOBS_PAGE_URL},
        )
        if not isinstance(data, Mapping):
            raise ValueError(f"Unexpected Adecco detail payload for {source_job_id}")
        return await run_worker_io(self.parse_detail_response, data, card=card)
