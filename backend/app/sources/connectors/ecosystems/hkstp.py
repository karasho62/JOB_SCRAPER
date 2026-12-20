"""HKSTP Park Companies OpenData recruitment connector (ADR-0017)."""

from __future__ import annotations

from collections import Counter
from collections.abc import Mapping
from dataclasses import dataclass
import json
import re
from typing import Any
from urllib.parse import quote

import httpx

from app.sources.connectors.ecosystems.feed import PublicFeedConnector
from app.scraper.isolated_worker_pool import run_worker_io
from app.sources.connectors.base import (
    DEFAULT_HTTP_HEADERS,
    ConnectorCategory,
    ListingCard,
    ListingPageResult,
    clean_text,
    detect_waf_or_block,
    stable_slug_id,
)
from app.sources.connectors.boards._evidence_helpers import (
    extract_raw_employment_tokens,
    merge_classification_paths,
)

HKSTP_OPENDATA_URL = "https://opendata.hkstp.org/corporate/recruitment/v1/"
HKSTP_BASE_JOB_URL = "https://www.hkstp.org/en/how-we-serve/talent/"

_EMPTY_SENTINELS = frozenset({"", "n/a", "na", "none", "null", "not available", "-"})

# Top-level Source Classifications derived from live HKSTP OpenData Job_Industry buckets.
HKSTP_CATEGORIES: tuple[tuple[str, str, str | None], ...] = (
    ("all", "All Park Companies", None),
    ("information_technology", "Information Technology", "Information Technology"),
    (
        "biotechnology_chemicals",
        "Biotechnology / Chemicals / Testing / Laboratory",
        "Biotechnology / Chemicals / Testing / Laboratory",
    ),
    (
        "engineering_technical",
        "Engineering / Technical Services",
        "Engineering / Technical Services",
    ),
    (
        "internet_digital",
        "Internet / Digital / eCommerce",
        "Internet / Digital / eCommerce",
    ),
    (
        "manufacturing_electronics",
        "Manufacturing - Electronics / Electrical",
        "Manufacturing - Electronics / Electrical",
    ),
    ("telecommunications", "Telecommunications", "Telecommunications"),
    (
        "medical_pharma",
        "Medical Services / Pharmaceutical / Hospitals",
        "Medical Services / Pharmaceutical / Hospitals",
    ),
    (
        "machinery_automation",
        "Machinery / Automation Equipment",
        "Machinery / Automation Equipment",
    ),
    (
        "building_construction",
        "Building / Construction / Engineering",
        "Building / Construction / Engineering",
    ),
    ("environmental_science", "Environmental Science", "Environmental Science"),
    (
        "financial_services",
        "Financial Services / Investment / Securities",
        "Financial Services / Investment / Securities",
    ),
    ("business_consulting", "Business Services / Consulting Services", "Business Services"),
    ("education_training", "Education / Training", "Education / Training"),
    ("energy_resources", "Energy / Resources / Waste Management", "Energy"),
    ("health_fitness", "Beauty / Health Care / Sports / Fitness", "Health Care"),
    ("research_survey", "Research / Survey", "Research / Survey"),
)

_CATEGORY_LOOKUP: dict[str, tuple[str, str | None]] = {
    native_id: (label, match_term) for native_id, label, match_term in HKSTP_CATEGORIES
}


def _meaningful_text(value: Any) -> str | None:
    cleaned = clean_text(value)
    if cleaned is None:
        return None
    if cleaned.lower() in _EMPTY_SENTINELS:
        return None
    return cleaned


def _normalize_ref_no(value: Any) -> str | None:
    cleaned = _meaningful_text(value)
    if cleaned is None:
        return None
    normalized = re.sub(r"\s+", "-", cleaned).strip("-")
    return normalized or None


def decode_hkstp_payload(raw_payload: Any) -> list[dict[str, Any]]:
    """Decode HKSTP OpenData payload handling raw lists, double-encoded JSON strings, or wrappers."""
    current: Any = raw_payload
    for _ in range(3):
        if isinstance(current, (bytes, bytearray)):
            current = current.decode("utf-8", errors="replace")
        if isinstance(current, str):
            stripped = current.strip()
            if not stripped:
                raise ValueError("hkstp returned an empty response body")
            current = json.loads(stripped)
            continue
        break

    if isinstance(current, Mapping):
        if current.get("success") is False:
            raise ValueError("hkstp returned an unsuccessful OpenData response")
        for key in ("data", "records", "jobs", "items", "vacancies"):
            nested = current.get(key)
            if isinstance(nested, (list, str)):
                return decode_hkstp_payload(nested)
        raise ValueError("hkstp returned an invalid OpenData payload")

    if isinstance(current, list):
        return [dict(item) for item in current if isinstance(item, Mapping)]
    raise ValueError("hkstp returned an invalid OpenData payload")


def build_hkstp_description(record: Mapping[str, Any]) -> str:
    """Build a structured, readable job description from HKSTP OpenData record fields."""
    lines: list[str] = []

    position = _meaningful_text(record.get("Job_Position"))
    company = _meaningful_text(record.get("Company_Name"))
    industry = _meaningful_text(record.get("Job_Industry"))
    career_level = _meaningful_text(record.get("Career_Level"))
    work_exp = _meaningful_text(record.get("Work_Experience"))
    education = _meaningful_text(record.get("Education_Level"))
    emp_type = _meaningful_text(record.get("Employment_Type"))
    emp_term = _meaningful_text(record.get("Employment_Term"))
    location = _meaningful_text(record.get("Work_Location"))
    salary = _meaningful_text(record.get("Salary"))
    ref_no = _normalize_ref_no(record.get("Job_Ref_No"))
    start_date = _meaningful_text(record.get("Post_Start_Date"))
    end_date = _meaningful_text(record.get("Post_End_Date"))

    if position and company:
        lines.append(f"{position} at {company} (HKSTP Park Company).")
    elif position:
        lines.append(f"{position} (HKSTP Park Company).")

    detail_pairs: tuple[tuple[str, str | None], ...] = (
        ("Company", company),
        ("Job Reference", ref_no),
        ("Industry", industry),
        ("Career Level", career_level),
        ("Work Experience", f"{work_exp} year(s)" if work_exp and work_exp[0].isdigit() and "year" not in work_exp.lower() else work_exp),
        ("Education Level", education),
        ("Employment Type", emp_type),
        ("Employment Term", emp_term),
        ("Work Location", location),
        ("Salary", salary),
        ("Posted Date", start_date[:10] if start_date and len(start_date) >= 10 else start_date),
        ("Closing Date", end_date[:10] if end_date and len(end_date) >= 10 else end_date),
    )

    bullet_lines = [f"- {label}: {val}" for label, val in detail_pairs if val]
    if bullet_lines:
        lines.append("")
        lines.append("Role Details:")
        lines.extend(bullet_lines)

    return "\n".join(lines).strip()


def _matches_industry_filter(
    job_industry: str | None,
    *,
    category_native_id: str,
    search_term: str | None,
) -> bool:
    normalized_id = str(category_native_id or "all").strip().lower()
    if normalized_id in {"", "all"} and not clean_text(search_term):
        return True

    industry_lower = (job_industry or "").strip().lower()
    if not industry_lower:
        return False

    needle = clean_text(search_term)
    if not needle and normalized_id in _CATEGORY_LOOKUP:
        needle = _CATEGORY_LOOKUP[normalized_id][1]
    if not needle:
        needle = normalized_id.replace("_", " ")

    return needle.lower() in industry_lower


@dataclass(frozen=True)
class _ParkFeed:
    records: list[dict[str, Any]]
    counts: Counter[str]


def _decode_and_count(payload: Any) -> _ParkFeed:
    records = decode_hkstp_payload(payload)
    # Count across the entire feed so IDs stay stable across local categories.
    counts = Counter(
        ref for row in records if (ref := _normalize_ref_no(row.get("Job_Ref_No")))
    )
    return _ParkFeed(records, counts)


def parse_hkstp_feed(
    raw_payload: Any,
    *,
    category_native_id: str = "all",
    classification_id: str | None = None,
    classification_name: str | None = None,
    search_term: str | None = None,
) -> ListingPageResult:
    """Parse HKSTP OpenData recruitment JSON into feed-complete ListingCard objects."""
    feed = raw_payload if isinstance(raw_payload, _ParkFeed) else _decode_and_count(raw_payload)
    records, ref_counts = feed.records, feed.counts
    if not records:
        return ListingPageResult(cards=[], has_more=False, next_page=None, total_count=0)

    normalized_native_id = str(category_native_id or "all").strip() or "all"
    default_label = (
        _CATEGORY_LOOKUP[normalized_native_id][0]
        if normalized_native_id in _CATEGORY_LOOKUP
        else normalized_native_id
    )
    resolved_cls_id = (
        str(classification_id).strip()
        if classification_id
        else f"hkstp:{normalized_native_id}"
    )
    if not resolved_cls_id.startswith("hkstp:"):
        resolved_cls_id = f"hkstp:{resolved_cls_id}"
    resolved_cls_name = clean_text(classification_name) or default_label

    cards: list[ListingCard] = []
    seen_ids: set[str] = set()

    for rec in records:
        if not isinstance(rec, Mapping):
            continue
        title = _meaningful_text(rec.get("Job_Position"))
        if not title:
            continue

        industry = _meaningful_text(rec.get("Job_Industry"))
        if not _matches_industry_filter(
            industry,
            category_native_id=normalized_native_id,
            search_term=search_term,
        ):
            continue

        company = _meaningful_text(rec.get("Company_Name"))
        post_start = _meaningful_text(rec.get("Post_Start_Date"))
        post_end = _meaningful_text(rec.get("Post_End_Date"))
        ref_no = _normalize_ref_no(rec.get("Job_Ref_No"))

        if ref_no and ref_counts[ref_no] == 1:
            source_job_id = ref_no
        else:
            fallback = stable_slug_id(company, title, post_start)
            source_job_id = f"{ref_no}-{fallback[:8]}" if ref_no else fallback

        if source_job_id in seen_ids:
            continue
        seen_ids.add(source_job_id)

        source_url = f"{HKSTP_BASE_JOB_URL}?job_id={quote(source_job_id, safe='')}"
        location = _meaningful_text(rec.get("Work_Location")) or "Hong Kong Science Park, Hong Kong"
        salary_range = _meaningful_text(rec.get("Salary"))
        employment_type = _meaningful_text(rec.get("Employment_Type"))
        employment_term = _meaningful_text(rec.get("Employment_Term"))
        if employment_term and employment_type and employment_term.lower() not in employment_type.lower():
            employment_type = f"{employment_type}, {employment_term}"
        elif employment_term and not employment_type:
            employment_type = employment_term

        description = build_hkstp_description(rec)
        emp_labels = extract_raw_employment_tokens(
            _meaningful_text(rec.get("Employment_Type")),
            employment_term,
        )
        cls_paths = merge_classification_paths(
            "hkstp",
            base_id=resolved_cls_id,
            base_name=resolved_cls_name,
            extra=[(None, industry)] if industry else (),
        )
        raw_card_data: dict[str, Any] = {
            "job_ref_no": ref_no,
            "post_start_date": post_start,
            "post_end_date": post_end,
            "career_level": _meaningful_text(rec.get("Career_Level")),
            "work_experience": _meaningful_text(rec.get("Work_Experience")),
            "education_level": _meaningful_text(rec.get("Education_Level")),
            "employment_term": employment_term,
            "job_industry": industry,
            "hkstp_record": dict(rec),
        }
        if emp_labels:
            raw_card_data["employment_types"] = emp_labels
        if cls_paths:
            raw_card_data["source_classifications"] = cls_paths

        cards.append(
            ListingCard(
                source_job_id=source_job_id,
                source_url=source_url,
                title=title,
                company_name=company,
                location=location,
                salary_range=salary_range,
                employment_type=employment_type,
                posted_date=post_start,
                description=description,
                source_classification_id=resolved_cls_id,
                source_classification_name=resolved_cls_name,
                source_industry_label=industry,
                raw_data=raw_card_data,
                has_full_detail=True,
            )
        )

    return ListingPageResult(
        cards=cards,
        has_more=False,
        next_page=None,
        total_count=len(cards),
    )


class HKSTPOpenDataConnector(PublicFeedConnector[_ParkFeed]):
    """HTTP-only feed-complete connector for HKSTP Park Companies OpenData JSON API."""

    source_site = "hkstp"
    payload_hydrates_detail = True
    allowed_hosts = ("hkstp.org",)

    def categories(self) -> tuple[ConnectorCategory, ...]:
        return tuple(
            ConnectorCategory(
                native_id=native_id,
                label=label,
                query_kind="all" if native_id == "all" else "category",
                search_term=match_term,
                country_code="HK",
            )
            for native_id, label, match_term in HKSTP_CATEGORIES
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
        if page > 1:
            return ListingPageResult(cards=[], has_more=False, next_page=None)

        native_id = str(target.get("native_id") or "all").strip() or "all"
        classification_id = str(
            target.get("classification_id") or f"{self.source_site}:{native_id}"
        )
        classification_name = clean_text(target.get("classification_name"))
        search_term = clean_text(target.get("search_term"))

        return await run_worker_io(
            parse_hkstp_feed,
            await self.load_feed(client),
            category_native_id=native_id,
            classification_id=classification_id,
            classification_name=classification_name,
            search_term=search_term,
        )

    async def _download(self, client: httpx.AsyncClient) -> _ParkFeed:
        opendata_url = self.validate_request_url(HKSTP_OPENDATA_URL)
        response = await client.get(
            opendata_url,
            headers={
                **DEFAULT_HTTP_HEADERS,
                "Accept": "application/json, text/plain, */*",
            },
            follow_redirects=True,
        )
        final_url = str(response.url)
        self.validate_request_url(final_url, label="hkstp redirect URL")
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

        return await run_worker_io(_decode_and_count, response.text)
