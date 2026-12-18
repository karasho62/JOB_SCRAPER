from __future__ import annotations

from collections.abc import Mapping
from dataclasses import asdict, dataclass
import hashlib
from datetime import datetime
from typing import Any

from app.sources.offertoday.detail_identity import (
    OfferTodayDetailIdentity,
    OfferTodayIdentityError,
    resolve_offertoday_listing_identity,
    validate_offertoday_detail_identity,
)
from app.utils.data_mapper import parse_listing_date, parse_salary_range
from app.utils.salary_currency import (
    resolve_default_country_code,
    resolve_effective_salary_and_monthly,
)
from app.utils.source_identity import (
    build_compat_company_id,
    build_compat_job_id,
    derive_source_company_id_from_raw_data,
    normalize_source_site,
    strip_source_prefix,
)
from app.utils.time import utc_now


def _normalize_salary_range(value: Any) -> str | None:
    if isinstance(value, str):
        normalized = value.strip()
        return normalized or None
    if isinstance(value, dict):
        for key in ("label", "display", "text"):
            label = value.get(key)
            if isinstance(label, str) and label.strip():
                return label.strip()
    return None


def _join_work_types(values: Any) -> str | None:
    if not isinstance(values, list):
        return None
    normalized = [str(value).strip() for value in values if str(value).strip()]
    if not normalized:
        return None
    return ", ".join(normalized)


def _build_listing_description(teaser: Any, bullet_points: Any) -> str | None:
    teaser_text = (
        str(teaser).strip() if isinstance(teaser, str) and teaser.strip() else ""
    )
    bullets = [
        str(point).strip() for point in (bullet_points or []) if str(point).strip()
    ]
    if teaser_text and bullets:
        return teaser_text + "\n\nHighlights:\n- " + "\n- ".join(bullets)
    if teaser_text:
        return teaser_text
    if bullets:
        return "Highlights:\n- " + "\n- ".join(bullets)
    return None


@dataclass(frozen=True)
class CanonicalScrapedJob:
    source_site: str
    source_job_id: str
    source_url: str
    title: str
    description: str | None
    company_name: str | None
    location: str | None
    salary_range: str | None
    employment_type: str | None
    source_classification_id: str | int | None
    source_classification_name: str | None
    source_subclassification_id: str | int | None
    source_subclassification_name: str | None
    posted_date: str | None
    raw_data: dict[str, Any]
    source_attribute_evidence: dict[str, Any] | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def build_seek_canonical_job(
    parsed_job: dict[str, Any],
    *,
    source_url: str,
    source_site: str | None = None,
) -> CanonicalScrapedJob:
    resolved_source = normalize_source_site(
        source_site or parsed_job.get("source_site") or "jobsdb"
    )
    source_job_id = str(
        parsed_job.get("source_job_id")
        or parsed_job.get("jobsdb_id")
        or parsed_job.get("external_id")
        or ""
    ).strip()
    return CanonicalScrapedJob(
        source_site=resolved_source,
        source_job_id=source_job_id,
        source_url=source_url,
        title=parsed_job.get("title") or "",
        description=parsed_job.get("description_html") or parsed_job.get("abstract"),
        company_name=parsed_job.get("advertiser_name"),
        location=parsed_job.get("location"),
        salary_range=_normalize_salary_range(parsed_job.get("salary")),
        employment_type=parsed_job.get("work_type"),
        source_classification_id=parsed_job.get("classification_id"),
        source_classification_name=parsed_job.get("classification"),
        source_subclassification_id=parsed_job.get("subclassification_id"),
        source_subclassification_name=parsed_job.get("subclassification"),
        posted_date=parsed_job.get("listing_date"),
        raw_data=dict(parsed_job),
        source_attribute_evidence=parsed_job.get("source_attribute_evidence"),
    )


def build_seek_listing_canonical_job(
    parsed_job: dict[str, Any],
    *,
    source_url: str,
    source_site: str | None = None,
) -> CanonicalScrapedJob:
    resolved_source = normalize_source_site(
        source_site or parsed_job.get("source_site") or "jobsdb"
    )
    source_job_id = str(
        parsed_job.get("external_id")
        or parsed_job.get("source_job_id")
        or parsed_job.get("jobsdb_id")
        or ""
    ).strip()
    return CanonicalScrapedJob(
        source_site=resolved_source,
        source_job_id=source_job_id,
        source_url=source_url,
        title=parsed_job.get("title") or "",
        description=_build_listing_description(
            parsed_job.get("teaser"),
            parsed_job.get("bullet_points"),
        ),
        company_name=parsed_job.get("company_name"),
        location=parsed_job.get("location"),
        salary_range=_normalize_salary_range(parsed_job.get("salary_label")),
        employment_type=_join_work_types(parsed_job.get("work_types")),
        source_classification_id=parsed_job.get("classification_id"),
        source_classification_name=parsed_job.get("classification_name"),
        source_subclassification_id=parsed_job.get("subclassification_id"),
        source_subclassification_name=parsed_job.get("subclassification"),
        posted_date=parsed_job.get("listing_date"),
        raw_data=dict(parsed_job),
        source_attribute_evidence=parsed_job.get("source_attribute_evidence"),
    )


def build_jobsdb_canonical_job(
    parsed_job: dict[str, Any],
    *,
    source_url: str,
) -> CanonicalScrapedJob:
    return build_seek_canonical_job(
        parsed_job,
        source_url=source_url,
        source_site="jobsdb",
    )


def build_jobsdb_listing_canonical_job(
    parsed_job: dict[str, Any],
    *,
    source_url: str,
) -> CanonicalScrapedJob:
    return build_seek_listing_canonical_job(
        parsed_job,
        source_url=source_url,
        source_site="jobsdb",
    )


def _resolve_offertoday_canonical_identity(
    parsed_job: dict[str, Any],
    identity: OfferTodayDetailIdentity | None,
) -> OfferTodayDetailIdentity:
    if identity is None:
        return resolve_offertoday_listing_identity(parsed_job)

    owned_identity_payload: dict[str, Any] = {
        field_name: parsed_job[field_name]
        for field_name in (
            "job_id",
            "encrypted_job_id",
            "encrypted_job_id_source",
        )
        if field_name in parsed_job
    }
    payload_identity = resolve_offertoday_listing_identity(owned_identity_payload)
    if payload_identity != identity:
        raise OfferTodayIdentityError(
            "OfferToday canonical identity ownership mismatch: "
            f"requested jobId={identity.job_id!r}, "
            f"requested encryptJobId={identity.encrypted_job_id!r}, "
            f"requested source={identity.encrypted_job_id_source!r}; "
            f"response jobId={payload_identity.job_id!r}, "
            f"response encryptJobId={payload_identity.encrypted_job_id!r}, "
            f"response source={payload_identity.encrypted_job_id_source!r}",
            classification="canonical_identity_mismatch",
        )

    raw_data = parsed_job.get("raw_data")
    has_response_identity_evidence = any(
        field_name in parsed_job for field_name in ("jobId", "encryptJobId")
    ) or (
        isinstance(raw_data, Mapping)
        and any(field_name in raw_data for field_name in ("jobId", "encryptJobId"))
    )
    if has_response_identity_evidence:
        response_identity_payload: dict[str, Any] = {
            field_name: parsed_job[field_name]
            for field_name in ("jobId", "encryptJobId")
            if field_name in parsed_job
        }
        if isinstance(raw_data, Mapping):
            response_identity_payload["raw_data"] = raw_data
        validate_offertoday_detail_identity(identity, response_identity_payload)
    return identity


def build_offertoday_canonical_job(
    parsed_job: dict[str, Any],
    *,
    identity: OfferTodayDetailIdentity | None = None,
) -> CanonicalScrapedJob:
    """Build a CanonicalScrapedJob from an OfferToday parsed job dict.

    Supports both listing and detail response formats.
    Takes the union of all fields and uses whichever is available.
    """
    from app.sources.offertoday.parsers import build_offertoday_job_url

    identity = _resolve_offertoday_canonical_identity(parsed_job, identity)
    normalized_job = {
        **dict(parsed_job),
        "job_id": identity.job_id,
        "encrypted_job_id": identity.encrypted_job_id,
        "encrypted_job_id_source": identity.encrypted_job_id_source,
    }

    # Extract classification from job_functions (available in listing + detail)
    job_functions = (
        normalized_job.get("job_functions")
        or normalized_job.get("jobFunctions")
        or []
    )
    source_classification_id = None
    source_classification_name = None
    source_subclassification_id = None
    source_subclassification_name = None
    if job_functions and isinstance(job_functions, list) and len(job_functions) > 0:
        jf = job_functions[0]
        raw_code = str(jf.get("code") or "")
        source_classification_id = f"offertoday:{raw_code}" if raw_code else None
        source_classification_name = str(jf.get("name") or "")
        children = jf.get("children") or []
        if children and isinstance(children, list) and len(children) > 0:
            child = children[0]
            source_subclassification_id = (
                f"offertoday:{str(child.get('code') or '')}"
                if child.get("code")
                else None
            )
            source_subclassification_name = str(child.get("name") or "")

    return CanonicalScrapedJob(
        source_site="offertoday",
        source_job_id=identity.job_id,
        source_url=build_offertoday_job_url(identity.encrypted_job_id),
        title=normalized_job.get("title") or normalized_job.get("jobName") or "",
        description=(
            normalized_job.get("description_html")
            or normalized_job.get("description_text")
            or normalized_job.get("jobDesc")
            or normalized_job.get("abstract")
        ),
        company_name=(
            normalized_job.get("company_name")
            or normalized_job.get("companyName")
            or normalized_job.get("brandName")
        ),
        location=(
            normalized_job.get("location")
            or normalized_job.get("locationDesc")
            or normalized_job.get("level3_location")
        ),
        salary_range=normalized_job.get("salary_range")
        or normalized_job.get("salaryDesc"),
        employment_type=(
            normalized_job.get("employment_type")
            or normalized_job.get("jobTypeDesc")
            or normalized_job.get("employ_type")
        ),
        source_classification_id=source_classification_id or None,
        source_classification_name=source_classification_name or None,
        source_subclassification_id=source_subclassification_id or None,
        source_subclassification_name=source_subclassification_name or None,
        posted_date=(
            normalized_job.get("posted_desc")
            or normalized_job.get("postDateDesc")
            or normalized_job.get("posted_at")
        ),
        raw_data=normalized_job,
        source_attribute_evidence=normalized_job.get("source_attribute_evidence"),
    )


def build_offertoday_company_data(
    canonical_job: CanonicalScrapedJob,
) -> dict[str, Any]:
    source_company_id = derive_source_company_id_from_raw_data(
        canonical_job.source_site,
        canonical_job.raw_data,
    )
    company_name = str(canonical_job.company_name or "").strip()
    if not source_company_id:
        source_company_id = _derive_fallback_source_company_id(
            source_site=canonical_job.source_site,
            company_name=company_name,
        )

    return {
        "source_site": canonical_job.source_site,
        "source_company_id": source_company_id,
        "company_id": build_compat_company_id(
            canonical_job.source_site, source_company_id
        ),
        "name": company_name,
        "location": canonical_job.location,
    }


def build_offertoday_job_data(
    canonical_job: CanonicalScrapedJob,
    company_id: Any,
) -> dict[str, Any]:
    salary_range = _normalize_salary_range(canonical_job.salary_range)
    salary_min, salary_max, salary_currency = parse_salary_range(
        salary_range if isinstance(salary_range, str) else None
    )
    resolved_country = (
        resolve_default_country_code(
            country_code=canonical_job.raw_data.get("country_code")
            if isinstance(canonical_job.raw_data, Mapping)
            else None,
            source_site=canonical_job.source_site,
        )
        or "HK"
    )
    projection = resolve_effective_salary_and_monthly(
        salary_label=salary_range if isinstance(salary_range, str) else None,
        salary_min=salary_min,
        salary_max=salary_max,
        salary_currency=salary_currency,
        country_code=resolved_country,
        source_site=canonical_job.source_site,
    )
    posted_date = _parse_optional_datetime(canonical_job.posted_date)

    return {
        "job_id": build_compat_job_id(
            canonical_job.source_site, canonical_job.source_job_id
        ),
        "source_site": canonical_job.source_site,
        "source_job_id": canonical_job.source_job_id,
        "company_id": company_id,
        "title": canonical_job.title,
        "description": canonical_job.description,
        "salary_range": salary_range,
        "salary_min": salary_min,
        "salary_max": salary_max,
        "salary_currency": salary_currency,
        "salary_period": projection.salary_period,
        "effective_salary_currency": projection.effective_salary_currency,
        "currency_inferred": projection.currency_inferred,
        "normalized_monthly_salary_min": projection.normalized_monthly_salary_min,
        "normalized_monthly_salary_max": projection.normalized_monthly_salary_max,
        "country_code": resolved_country,
        "location": canonical_job.location,
        "posted_date": posted_date,
        "raw_data": canonical_job.raw_data,
    }


def _derive_fallback_source_company_id(*, source_site: str, company_name: str) -> str:
    normalized_company_name = " ".join(str(company_name or "").strip().lower().split())
    digest = hashlib.sha1(
        f"{source_site}:{normalized_company_name}".encode("utf-8")
    ).hexdigest()[:16]
    return f"fallback:name:{digest}"


def _parse_optional_datetime(value: Any) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value
    if isinstance(value, str):
        parsed = parse_listing_date(value)
        if parsed is not None:
            return parsed
        try:
            return datetime.fromisoformat(value)
        except ValueError:
            return None
    return None


def build_ctgoodjobs_canonical_job(parsed_job: dict[str, Any]) -> CanonicalScrapedJob:
    raw_job_id = str(parsed_job.get("job_id") or "").strip()
    source_job_id = raw_job_id.removeprefix("ctgoodjobs:")
    return CanonicalScrapedJob(
        source_site="ctgoodjobs",
        source_job_id=source_job_id,
        source_url=parsed_job.get("url")
        or f"https://jobs.ctgoodjobs.hk/job/{source_job_id}",
        title=parsed_job.get("title") or "",
        description=parsed_job.get("description_html")
        or parsed_job.get("description_text"),
        company_name=parsed_job.get("company_name"),
        location=parsed_job.get("location"),
        salary_range=parsed_job.get("salary_range"),
        employment_type=parsed_job.get("employment_type"),
        source_classification_id=parsed_job.get("source_classification_id"),
        source_classification_name=parsed_job.get("source_classification_name"),
        source_subclassification_id=parsed_job.get("source_subclassification_id"),
        source_subclassification_name=parsed_job.get("source_subclassification_name"),
        posted_date=parsed_job.get("posted_date"),
        raw_data=dict(parsed_job),
        source_attribute_evidence=parsed_job.get("source_attribute_evidence"),
    )


def build_linkedin_canonical_job(
    parsed_job: Mapping[str, Any],
    *,
    source_url: str | None = None,
    captured_at: datetime | None = None,
) -> CanonicalScrapedJob:
    """Build a CanonicalScrapedJob from a parsed LinkedIn guest or JobSpy job payload."""

    from app.job_intelligence.foundation import Provenance
    from app.job_intelligence.source_attributes.adapters import (
        LinkedInSourceEvidenceAdapter,
    )
    from app.sources.linkedin.constants import (
        LINKEDIN_JOB_VIEW_BASE_URL,
        resolve_linkedin_job_function,
    )

    raw_job_id = str(
        parsed_job.get("source_job_id") or parsed_job.get("job_id") or ""
    ).strip()
    source_job_id = strip_source_prefix(raw_job_id, "linkedin")
    resolved_url = (
        str(
            source_url
            or parsed_job.get("source_url")
            or parsed_job.get("canonical_job_url")
            or ""
        ).strip()
        or f"{LINKEDIN_JOB_VIEW_BASE_URL}/{source_job_id}"
    )

    country_code = (
        resolve_default_country_code(
            country_code=parsed_job.get("country_code") or parsed_job.get("country"),
            source_site="linkedin",
        )
        or "HK"
    )
    source_industry_label = (
        str(
            parsed_job.get("source_industry_label")
            or parsed_job.get("industry")
            or parsed_job.get("company_industry")
            or ""
        ).strip()
        or None
    )
    raw_job_functions = parsed_job.get("job_functions")
    if isinstance(raw_job_functions, (list, tuple)):
        job_functions = [
            str(item).strip() for item in raw_job_functions if str(item).strip()
        ]
    elif isinstance(raw_job_functions, str) and raw_job_functions.strip():
        job_functions = [raw_job_functions.strip()]
    else:
        job_functions = []

    workplace_type = (
        str(parsed_job.get("workplace_type") or "").strip() or None
    )

    raw_data = {
        **dict(parsed_job),
        "source_site": "linkedin",
        "source_job_id": source_job_id,
        "source_url": resolved_url,
        "canonical_job_url": resolved_url,
        "country_code": country_code,
        "source_industry_label": source_industry_label,
        "job_functions": job_functions,
        "workplace_type": workplace_type,
    }

    source_attribute_evidence = parsed_job.get("source_attribute_evidence")
    if source_attribute_evidence is None:
        provenance = Provenance(
            method="source_parser",
            source_site="linkedin",
            mapping_id="linkedin-guest-v1",
            evidence_refs=(
                {
                    "kind": "linkedin_job_posting",
                    "source_job_id": source_job_id,
                    "source_url": resolved_url,
                },
            ),
            captured_at=captured_at or utc_now(),
        )
        source_attribute_evidence = (
            LinkedInSourceEvidenceAdapter()
            .extract(raw_data, provenance=provenance)
            .to_payload()
        )

    first_fn = None
    for candidate in job_functions or (
        [str(parsed_job.get("function_code"))]
        if parsed_job.get("function_code")
        else []
    ):
        resolved = resolve_linkedin_job_function(str(candidate))
        if resolved is not None:
            first_fn = resolved
            break

    return CanonicalScrapedJob(
        source_site="linkedin",
        source_job_id=source_job_id,
        source_url=resolved_url,
        title=str(parsed_job.get("title") or "").strip(),
        description=(
            parsed_job.get("description")
            or parsed_job.get("description_html")
            or None
        ),
        company_name=(
            str(parsed_job.get("company_name") or "").strip() or None
        ),
        location=str(parsed_job.get("location") or "").strip() or None,
        salary_range=_normalize_salary_range(parsed_job.get("salary_range")),
        employment_type=(
            str(parsed_job.get("employment_type") or "").strip() or None
        ),
        source_classification_id=(
            first_fn.classification_id if first_fn is not None else None
        ),
        source_classification_name=(
            first_fn.label if first_fn is not None else None
        ),
        source_subclassification_id=None,
        source_subclassification_name=None,
        posted_date=(
            str(parsed_job.get("posted_date")).strip()
            if parsed_job.get("posted_date") is not None
            else None
        ),
        raw_data=raw_data,
        source_attribute_evidence=source_attribute_evidence,
    )


def build_linkedin_company_data(
    canonical_job: CanonicalScrapedJob,
) -> dict[str, Any]:
    """Build Source-scoped Company upsert dict preserving LinkedIn Source Industry Label."""

    source_company_id = derive_source_company_id_from_raw_data(
        "linkedin",
        canonical_job.raw_data,
    )
    company_name = str(canonical_job.company_name or "").strip()
    if not source_company_id:
        source_company_id = _derive_fallback_source_company_id(
            source_site="linkedin",
            company_name=company_name,
        )

    source_industry_label = None
    if isinstance(canonical_job.raw_data, Mapping):
        raw_industry = (
            canonical_job.raw_data.get("source_industry_label")
            or canonical_job.raw_data.get("industry")
            or canonical_job.raw_data.get("company_industry")
        )
        if isinstance(raw_industry, str) and raw_industry.strip():
            source_industry_label = raw_industry.strip()

    return {
        "source_site": "linkedin",
        "source_company_id": source_company_id,
        "company_id": build_compat_company_id("linkedin", source_company_id),
        "name": company_name,
        "industry": source_industry_label,
        "location": canonical_job.location,
    }


def build_linkedin_job_data(
    canonical_job: CanonicalScrapedJob,
    company_id: Any,
) -> dict[str, Any]:
    """Build normalized LinkedIn Job upsert dict with prefixed ID, HK/SG country, and salary projection."""

    salary_range = _normalize_salary_range(canonical_job.salary_range)
    salary_min, salary_max, salary_currency = parse_salary_range(
        salary_range if isinstance(salary_range, str) else None
    )
    raw_data = (
        dict(canonical_job.raw_data)
        if isinstance(canonical_job.raw_data, Mapping)
        else {}
    )
    resolved_country = (
        resolve_default_country_code(
            country_code=raw_data.get("country_code") or raw_data.get("country"),
            source_site="linkedin",
        )
        or "HK"
    )
    raw_data.setdefault("source_industry_label", None)
    raw_data.setdefault("job_functions", [])
    raw_data.setdefault("workplace_type", None)
    raw_data["country_code"] = resolved_country

    projection = resolve_effective_salary_and_monthly(
        salary_label=salary_range if isinstance(salary_range, str) else None,
        salary_min=salary_min,
        salary_max=salary_max,
        salary_currency=salary_currency,
        country_code=resolved_country,
        source_site="linkedin",
    )
    posted_date = _parse_optional_datetime(canonical_job.posted_date)

    return {
        "job_id": build_compat_job_id("linkedin", canonical_job.source_job_id),
        "source_site": "linkedin",
        "source_job_id": canonical_job.source_job_id,
        "company_id": company_id,
        "title": canonical_job.title,
        "description": canonical_job.description,
        "salary_range": salary_range,
        "salary_min": salary_min,
        "salary_max": salary_max,
        "salary_currency": salary_currency,
        "salary_period": projection.salary_period,
        "effective_salary_currency": projection.effective_salary_currency,
        "currency_inferred": projection.currency_inferred,
        "normalized_monthly_salary_min": projection.normalized_monthly_salary_min,
        "normalized_monthly_salary_max": projection.normalized_monthly_salary_max,
        "country_code": resolved_country,
        "location": canonical_job.location,
        "posted_date": posted_date,
        "raw_data": raw_data,
    }


def build_generic_canonical_job(
    source_site: str,
    parsed_job: Mapping[str, Any],
    *,
    source_url: str | None = None,
    captured_at: datetime | None = None,
) -> CanonicalScrapedJob:
    """Build a CanonicalScrapedJob for any generic SourceConnector payload (ADR-0017)."""
    from app.job_intelligence.foundation import Provenance
    from app.job_intelligence.source_attributes.adapters import (
        GenericSourceEvidenceAdapter,
    )
    from app.sources.registry import get_source_spec
    from app.utils.job_urls import build_job_url

    normalized_source = normalize_source_site(source_site)
    spec = get_source_spec(normalized_source)

    raw_job_id = str(
        parsed_job.get("source_job_id")
        or parsed_job.get("job_id")
        or parsed_job.get("external_id")
        or ""
    ).strip()
    source_job_id = strip_source_prefix(raw_job_id, normalized_source)

    resolved_url = (
        str(
            source_url
            or parsed_job.get("source_url")
            or parsed_job.get("canonical_job_url")
            or parsed_job.get("job_url")
            or parsed_job.get("url")
            or ""
        ).strip()
        or build_job_url(normalized_source, source_job_id)
        or ""
    )

    country_code = (
        resolve_default_country_code(
            country_code=parsed_job.get("country_code") or parsed_job.get("country"),
            source_site=normalized_source,
        )
        or (spec.country_code if spec is not None else "HK")
    )

    company_name = str(parsed_job.get("company_name") or "").strip() or None
    if spec is not None and spec.is_agency and spec.canonical_agency_name:
        company_name = spec.canonical_agency_name

    classification_id = (
        str(parsed_job.get("source_classification_id") or "").strip() or None
    )
    if classification_id and not classification_id.startswith(f"{normalized_source}:"):
        classification_id = f"{normalized_source}:{classification_id}"
    classification_name = (
        str(parsed_job.get("source_classification_name") or "").strip() or None
    )

    raw_data = {
        **dict(parsed_job),
        "source_site": normalized_source,
        "source_job_id": source_job_id,
        "source_url": resolved_url,
        "canonical_job_url": resolved_url,
        "country_code": country_code,
    }
    if classification_id:
        raw_data["source_classification_id"] = classification_id
    if classification_name:
        raw_data["source_classification_name"] = classification_name
    if spec is not None and spec.is_agency and spec.canonical_agency_name:
        raw_data["company_name"] = spec.canonical_agency_name
        raw_data["source_company_id"] = "agency"
        # ADR-0012: agency sources never overwrite company.industry with client sector.
        raw_data.pop("source_industry_label", None)

    source_attribute_evidence = parsed_job.get("source_attribute_evidence")
    if source_attribute_evidence is None:
        provenance = Provenance(
            method="source_parser",
            source_site=normalized_source,
            mapping_id=f"{normalized_source}-generic-v1",
            evidence_refs=(
                {
                    "kind": f"{normalized_source}_job_posting",
                    "source_job_id": source_job_id,
                    "source_url": resolved_url,
                },
            ),
            captured_at=captured_at or utc_now(),
        )
        source_attribute_evidence = (
            GenericSourceEvidenceAdapter(normalized_source)
            .extract(raw_data, provenance=provenance)
            .to_payload()
        )

    description = (
        parsed_job.get("description")
        or parsed_job.get("description_html")
        or parsed_job.get("description_text")
        or None
    )
    return CanonicalScrapedJob(
        source_site=normalized_source,
        source_job_id=source_job_id,
        source_url=resolved_url,
        title=str(parsed_job.get("title") or "").strip(),
        description=str(description).strip() if description else None,
        company_name=company_name,
        location=str(parsed_job.get("location") or "").strip() or None,
        salary_range=_normalize_salary_range(parsed_job.get("salary_range")),
        employment_type=(
            str(parsed_job.get("employment_type") or "").strip() or None
        ),
        source_classification_id=classification_id,
        source_classification_name=classification_name,
        source_subclassification_id=None,
        source_subclassification_name=None,
        posted_date=(
            str(parsed_job.get("posted_date")).strip()
            if parsed_job.get("posted_date") is not None
            else None
        ),
        raw_data=raw_data,
        source_attribute_evidence=source_attribute_evidence,
    )


def build_generic_company_data(
    canonical_job: CanonicalScrapedJob,
) -> dict[str, Any]:
    """Build Source-scoped Company upsert dict enforcing ADR-0012 agency attribution."""
    from app.sources.registry import get_source_spec

    source_site = normalize_source_site(canonical_job.source_site)
    spec = get_source_spec(source_site)
    company_name = str(canonical_job.company_name or "").strip()

    source_company_id: str | None
    if spec is not None and spec.is_agency and spec.canonical_agency_name:
        company_name = spec.canonical_agency_name
        source_company_id = "agency"
        source_industry_label = None
    else:
        source_company_id = derive_source_company_id_from_raw_data(
            source_site,
            canonical_job.raw_data,
        )
        if not source_company_id:
            source_company_id = _derive_fallback_source_company_id(
                source_site=source_site,
                company_name=company_name or source_site,
            )
        source_industry_label = None
        if isinstance(canonical_job.raw_data, Mapping):
            raw_ind = canonical_job.raw_data.get("source_industry_label")
            if isinstance(raw_ind, str) and raw_ind.strip():
                source_industry_label = raw_ind.strip()

    return {
        "source_site": source_site,
        "source_company_id": source_company_id,
        "company_id": build_compat_company_id(source_site, source_company_id),
        "name": company_name or source_site,
        "industry": source_industry_label,
        "location": canonical_job.location,
    }
