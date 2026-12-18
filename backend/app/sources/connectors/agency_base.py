"""Shared base class for Recruitment Agency / Headhunter connectors (ADR-0012 + ADR-0017)."""

from __future__ import annotations

from collections.abc import Mapping
import re
from typing import Any

from app.sources.connectors.base import (
    BaseSourceConnector,
    JobDetailData,
    ListingCard,
    clean_text,
)
from app.sources.registry import get_source_spec


_SOFT_404_HEADING_RE = re.compile(
    r"\b(?:404|page not found|job not found|job has expired|no longer available|"
    r"position has been filled|vacancy has been filled|job expired)\b",
    re.IGNORECASE,
)


class RecruitmentAgencyConnector(BaseSourceConnector):
    """Enforces ADR-0012 agency attribution for recruitment agency official websites.

    Rules enforced automatically:
    - `company_name` is always set to the canonical agency brand (e.g., "Michael Page"),
      linking to the agency's global `CanonicalEmployer(employer_kind="agency")` and
      enabling automatic cross-source duplicate folding against JobsDB/LinkedIn reposts.
    - Agency disciplines/sectors map to `Source Classification` (never `company.industry`).
    - Consultant details, reference numbers, and sector tags are preserved in `raw_data`.
    """

    canonical_agency_name: str = ""

    def resolved_agency_name(self) -> str:
        if self.canonical_agency_name:
            return self.canonical_agency_name
        spec = get_source_spec(self.source_site)
        if spec is not None and spec.canonical_agency_name:
            return spec.canonical_agency_name
        return self.source_site

    def build_agency_card(
        self,
        *,
        source_job_id: str,
        source_url: str,
        title: str,
        location: str | None = None,
        salary_range: str | None = None,
        employment_type: str | None = None,
        posted_date: str | None = None,
        description: str | None = None,
        classification_native_id: str | None = None,
        classification_label: str | None = None,
        work_arrangement: str | None = None,
        job_ref: str | None = None,
        consultant_name: str | None = None,
        consultant_email: str | None = None,
        extra_raw: Mapping[str, Any] | None = None,
        has_full_detail: bool = False,
    ) -> ListingCard:
        agency_name = self.resolved_agency_name()
        cls_id = (
            f"{self.source_site}:{classification_native_id}"
            if classification_native_id
            and not str(classification_native_id).startswith(f"{self.source_site}:")
            else classification_native_id
        )
        raw_data: dict[str, Any] = {
            **dict(extra_raw or {}),
            "source_company_id": "agency",
            "agency_brand": agency_name,
            "agency_source": self.source_site,
        }
        if job_ref:
            raw_data["job_ref"] = clean_text(job_ref)
        if consultant_name:
            raw_data["consultant_name"] = clean_text(consultant_name)
        if consultant_email:
            raw_data["consultant_email"] = clean_text(consultant_email)
        if classification_label:
            raw_data["agency_sector"] = clean_text(classification_label)
        # ADR-0012: never emit source_industry_label from agency client sectors.
        raw_data.pop("source_industry_label", None)

        return ListingCard(
            source_job_id=str(source_job_id).strip(),
            source_url=source_url,
            title=clean_text(title) or "",
            company_name=agency_name,
            location=clean_text(location) or "Hong Kong",
            salary_range=clean_text(salary_range),
            employment_type=clean_text(employment_type),
            posted_date=clean_text(posted_date),
            description=description,
            source_classification_id=cls_id,
            source_classification_name=clean_text(classification_label),
            work_arrangement=clean_text(work_arrangement),
            source_industry_label=None,
            raw_data=raw_data,
            has_full_detail=has_full_detail,
        )

    def validate_agency_detail_document(
        self,
        *,
        soup: Any,
        has_structured_detail: bool,
        description: str | None,
    ) -> None:
        """Reject soft-404/expired agency pages and empty detail descriptions."""
        if not has_structured_detail:
            heading_parts = [
                clean_text(node.get_text(" ", strip=True))
                for node in soup.select("title, h1, h2")
            ]
            body_text = clean_text(soup.get_text(" ", strip=True)) or ""
            probe = " ".join(p for p in (*heading_parts, body_text[:600]) if p)
            if probe and _SOFT_404_HEADING_RE.search(probe):
                raise ValueError(
                    f"{self.source_site} detail page unavailable (soft 404/expired)"
                )
        if not clean_text(description):
            raise ValueError(f"{self.source_site} detail page missing job description")

    def build_agency_detail(
        self,
        *,
        source_job_id: str,
        source_url: str,
        title: str,
        description: str | None,
        location: str | None = None,
        salary_range: str | None = None,
        employment_type: str | None = None,
        posted_date: str | None = None,
        classification_id: str | None = None,
        classification_label: str | None = None,
        work_arrangement: str | None = None,
        job_ref: str | None = None,
        consultant_name: str | None = None,
        consultant_email: str | None = None,
        extra_raw: Mapping[str, Any] | None = None,
    ) -> JobDetailData:
        agency_name = self.resolved_agency_name()
        cls_id = (
            f"{self.source_site}:{classification_id}"
            if classification_id
            and not str(classification_id).startswith(f"{self.source_site}:")
            else classification_id
        )
        raw_data: dict[str, Any] = {
            **dict(extra_raw or {}),
            "source_company_id": "agency",
            "agency_brand": agency_name,
            "agency_source": self.source_site,
        }
        if job_ref:
            raw_data["job_ref"] = clean_text(job_ref)
        if consultant_name:
            raw_data["consultant_name"] = clean_text(consultant_name)
        if consultant_email:
            raw_data["consultant_email"] = clean_text(consultant_email)
        if classification_label:
            raw_data["agency_sector"] = clean_text(classification_label)
        raw_data.pop("source_industry_label", None)

        return JobDetailData(
            source_job_id=str(source_job_id).strip(),
            source_url=source_url,
            title=clean_text(title) or "",
            description=description,
            company_name=agency_name,
            location=clean_text(location) or "Hong Kong",
            salary_range=clean_text(salary_range),
            employment_type=clean_text(employment_type),
            posted_date=clean_text(posted_date),
            source_classification_id=cls_id,
            source_classification_name=clean_text(classification_label),
            work_arrangement=clean_text(work_arrangement),
            source_industry_label=None,
            raw_data=raw_data,
        )
