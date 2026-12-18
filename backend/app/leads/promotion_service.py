"""Promote vetted Social Hiring Leads into Job Origin='social_post' (ADR-0009, ADR-0013)."""

from __future__ import annotations

import math
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any
from uuid import UUID

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.database import runtime_table_names
from app.job_intelligence.enrichment_evidence import SOCIAL_POST_ORIGIN
from app.job_intelligence.foundation.hashing import normalized_content_hash
from app.models.canonical_employer import CanonicalEmployer
from app.models.company import Company
from app.models.job import Job
from app.models.social_hiring import (
    SocialHiringLead,
    SocialHiringPost,
    SocialPostJobEvidence,
)
from app.models.source_job_attributes import EmploymentType, JobEmploymentType
from app.search.meilisearch_service import sync_job_id_best_effort
from app.services.canonical_employer_service import (
    normalize_employer_name,
    resolve_or_create_canonical_employer,
)
from app.utils.data_mapper import parse_salary_range
from app.utils.salary_currency import (
    SUPPORTED_SALARY_CURRENCIES,
    resolve_effective_salary_and_monthly,
)
from app.utils.time import utc_now

PROMOTABLE_OVERRIDE_FIELDS: tuple[str, ...] = (
    "title",
    "company_name",
    "matched_company_id",
    "matched_canonical_employer_id",
    "location",
    "country_code",
    "description",
    "salary_range",
    "salary_min",
    "salary_max",
    "salary_currency",
    "employment_type_codes",
    "experience_min_years",
    "experience_max_years",
    "application_cta",
)

_SG_LOCATION_RE = re.compile(r"\b(?:singapore|sg)\b", re.IGNORECASE)
_HK_LOCATION_RE = re.compile(
    r"\b(?:hong\s*kong|hk|kowloon|central|admiralty|quarry\s*bay|wan\s*chai|tsim\s*sha\s*tsui)\b",
    re.IGNORECASE,
)


class LeadPromotionError(RuntimeError):
    """Domain error raised when promoting or dismissing a Social Hiring Lead."""

    def __init__(self, code: str, message: str, *, status_code: int = 400):
        super().__init__(message)
        self.code = code
        self.message = message
        self.status_code = status_code

    def to_detail(self) -> dict[str, str]:
        return {"code": self.code, "message": self.message}


@dataclass(frozen=True)
class LeadPromotionResult:
    lead: SocialHiringLead
    job: Job
    evidence: SocialPostJobEvidence
    already_promoted: bool = False


def _infer_country_code(country_code: str | None, location: str | None) -> str:
    if isinstance(country_code, str):
        cleaned = country_code.strip().upper()
        if len(cleaned) == 2 and cleaned.isalpha():
            return cleaned
    if isinstance(location, str) and location.strip():
        if _SG_LOCATION_RE.search(location):
            return "SG"
        if _HK_LOCATION_RE.search(location):
            return "HK"
    return "HK"


def _strip_tz(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    if value.tzinfo is not None:
        return value.astimezone(timezone.utc).replace(tzinfo=None)
    return value


def _normalize_override_value(field_name: str, value: Any) -> Any:
    if value is None:
        if field_name == "title":
            raise LeadPromotionError(
                "TITLE_REQUIRED",
                "Job title cannot be empty",
                status_code=422,
            )
        return None
    if field_name == "country_code":
        cleaned = str(value).strip().upper()
        if not cleaned:
            return None
        if len(cleaned) != 2 or not cleaned.isalpha():
            raise LeadPromotionError(
                "INVALID_COUNTRY_CODE",
                "country_code must be a 2-letter ISO code",
                status_code=422,
            )
        return cleaned
    if field_name == "salary_currency":
        cleaned = str(value).strip().upper()
        if not cleaned:
            return None
        if cleaned not in SUPPORTED_SALARY_CURRENCIES:
            raise LeadPromotionError(
                "INVALID_SALARY_CURRENCY",
                f"Unsupported salary_currency: {cleaned}",
                status_code=422,
            )
        return cleaned
    if field_name == "employment_type_codes":
        if not isinstance(value, list):
            raise LeadPromotionError(
                "INVALID_EMPLOYMENT_TYPES",
                "employment_type_codes must be a list of governed codes",
                status_code=422,
            )
        normalized: list[str] = []
        for item in value:
            code = str(item or "").strip().lower()
            if code and code not in normalized:
                normalized.append(code)
        return normalized
    if field_name in {"matched_company_id", "matched_canonical_employer_id"}:
        if isinstance(value, UUID):
            return value
        raw = str(value).strip()
        if not raw:
            return None
        try:
            return UUID(raw)
        except ValueError as exc:
            raise LeadPromotionError(
                "INVALID_UUID",
                f"{field_name} must be a valid UUID",
                status_code=422,
            ) from exc
    if field_name in {
        "salary_min",
        "salary_max",
        "experience_min_years",
        "experience_max_years",
    }:
        if isinstance(value, bool) or (
            isinstance(value, float) and (not math.isfinite(value) or not value.is_integer())
        ):
            raise LeadPromotionError(
                "INVALID_INTEGER",
                f"{field_name} must be an integer",
                status_code=422,
            )
        try:
            parsed = int(value)
        except (TypeError, ValueError) as exc:
            raise LeadPromotionError(
                "INVALID_INTEGER",
                f"{field_name} must be an integer",
                status_code=422,
            ) from exc
        if parsed < 0:
            raise LeadPromotionError(
                "INVALID_NEGATIVE_VALUE",
                f"{field_name} must be non-negative",
                status_code=422,
            )
        return parsed
    if isinstance(value, str):
        cleaned = value.strip()
        if field_name == "title" and not cleaned:
            raise LeadPromotionError(
                "TITLE_REQUIRED",
                "Job title cannot be empty",
                status_code=422,
            )
        return cleaned or None
    return value


def _comparable_field_value(field_name: str, value: Any) -> Any:
    if value is None:
        return None
    if field_name == "employment_type_codes":
        return [str(v).strip().lower() for v in value if str(v).strip()]
    if field_name in {"matched_company_id", "matched_canonical_employer_id"}:
        return str(value)
    if isinstance(value, str):
        return value.strip() or None
    return value


class LeadPromotionService:
    """Promote Social Hiring Leads into Job Origin='social_post' or dismiss them."""

    def __init__(self, db: Session) -> None:
        self.db = db

    def promote(
        self,
        lead_id: UUID,
        *,
        overrides: dict[str, Any] | None = None,
        auto_promoted: bool = False,
    ) -> LeadPromotionResult:
        lead = (
            self.db.query(SocialHiringLead)
            .filter(SocialHiringLead.id == lead_id)
            .with_for_update()
            .one_or_none()
        )
        if lead is None:
            raise LeadPromotionError(
                "LEAD_NOT_FOUND",
                f"Social Hiring Lead {lead_id} was not found",
                status_code=404,
            )
        if lead.status == "dismissed":
            raise LeadPromotionError(
                "LEAD_ALREADY_DISMISSED",
                "Dismissed leads cannot be promoted",
                status_code=409,
            )
        if lead.status == "promoted" and lead.promoted_job_id is not None:
            existing_job = self.db.get(Job, lead.promoted_job_id)
            existing_evidence = self.db.get(SocialPostJobEvidence, lead.promoted_job_id)
            if existing_job is not None and existing_evidence is not None:
                return LeadPromotionResult(
                    lead=lead,
                    job=existing_job,
                    evidence=existing_evidence,
                    already_promoted=True,
                )

        post = self.db.get(SocialHiringPost, lead.post_id)
        if post is None:
            raise LeadPromotionError(
                "SOCIAL_POST_NOT_FOUND",
                "Parent Social Hiring Post was not found",
                status_code=404,
            )

        effective_overrides = None if auto_promoted else (overrides or None)
        if effective_overrides:
            # Validate FK overrides BEFORE mutating the attached ORM lead object so
            # SQLAlchemy autoflush never triggers an unhandled FK IntegrityError (500).
            if "matched_company_id" in effective_overrides:
                candidate_company_id = _normalize_override_value(
                    "matched_company_id", effective_overrides["matched_company_id"]
                )
                if candidate_company_id is not None:
                    with self.db.no_autoflush:
                        company_exists = (
                            self.db.query(Company.id)
                            .filter(
                                Company.id == candidate_company_id,
                                Company.is_deleted.is_(False),
                            )
                            .one_or_none()
                        )
                    if company_exists is None:
                        raise LeadPromotionError(
                            "MATCHED_COMPANY_NOT_FOUND",
                            f"Company {candidate_company_id} was not found",
                            status_code=422,
                        )
            if "matched_canonical_employer_id" in effective_overrides:
                candidate_employer_id = _normalize_override_value(
                    "matched_canonical_employer_id",
                    effective_overrides["matched_canonical_employer_id"],
                )
                if candidate_employer_id is not None:
                    with self.db.no_autoflush:
                        employer_exists = self.db.get(
                            CanonicalEmployer, candidate_employer_id
                        )
                    if employer_exists is None:
                        raise LeadPromotionError(
                            "MATCHED_CANONICAL_EMPLOYER_NOT_FOUND",
                            f"CanonicalEmployer {candidate_employer_id} was not found",
                            status_code=422,
                        )

        try:
            operator_edited_fields = self._apply_overrides(lead, effective_overrides)

            if not str(lead.title or "").strip():
                raise LeadPromotionError(
                    "TITLE_REQUIRED",
                    "Job title cannot be empty",
                    status_code=422,
                )

            if effective_overrides:
                has_company_id_override = "matched_company_id" in effective_overrides
                has_employer_id_override = (
                    "matched_canonical_employer_id" in effective_overrides
                )
                if (
                    "company_name" in effective_overrides
                    and not has_company_id_override
                    and not has_employer_id_override
                ):
                    lead.matched_company_id = None
                    lead.matched_canonical_employer_id = None
                elif has_company_id_override and not has_employer_id_override:
                    lead.matched_canonical_employer_id = None
                elif has_employer_id_override and not has_company_id_override:
                    lead.matched_company_id = None

                if (
                    "salary_range" in effective_overrides
                    and "salary_min" not in effective_overrides
                    and "salary_max" not in effective_overrides
                ):
                    parsed_min, parsed_max, parsed_currency = parse_salary_range(
                        lead.salary_range
                    )
                    lead.salary_min = parsed_min
                    lead.salary_max = parsed_max
                    if "salary_currency" not in effective_overrides:
                        lead.salary_currency = parsed_currency

            if (
                lead.salary_min is not None
                and lead.salary_max is not None
                and lead.salary_min > lead.salary_max
            ):
                raise LeadPromotionError(
                    "INVALID_SALARY_RANGE",
                    "salary_min must not exceed salary_max",
                    status_code=422,
                )
            if (
                lead.experience_min_years is not None
                and lead.experience_max_years is not None
                and lead.experience_min_years > lead.experience_max_years
            ):
                raise LeadPromotionError(
                    "INVALID_EXPERIENCE_RANGE",
                    "experience_min_years must not exceed experience_max_years",
                    status_code=422,
                )

            company = self._resolve_or_create_company(lead)
            lead.matched_company_id = company.id
            lead.matched_canonical_employer_id = company.canonical_employer_id

            country_code = _infer_country_code(lead.country_code, lead.location)
            lead.country_code = country_code

            valid_emp_codes = self._resolve_employment_type_codes(
                lead.employment_type_codes or [],
                strict="employment_type_codes" in (effective_overrides or {}),
            )
            lead.employment_type_codes = valid_emp_codes

            salary_projection = resolve_effective_salary_and_monthly(
                salary_label=lead.salary_range,
                salary_min=lead.salary_min,
                salary_max=lead.salary_max,
                salary_currency=lead.salary_currency,
                country_code=country_code,
                source_site=SOCIAL_POST_ORIGIN,
            )

            description = (lead.description or "").strip() or (post.raw_text or "").strip()
            posted_date = _strip_tz(post.published_at) or _strip_tz(post.discovered_at)
            raw_data = {
                "origin": SOCIAL_POST_ORIGIN,
                "post_url": post.post_url,
                "url": post.post_url,
                "activity_urn": post.activity_urn,
                "lead_id": str(lead.id),
                "post_id": str(post.id),
                "provider": post.provider,
                "country_code": country_code,
                "application_cta": lead.application_cta,
            }

            job = Job(
                job_id=f"{SOCIAL_POST_ORIGIN}:{lead.id}",
                source_site=SOCIAL_POST_ORIGIN,
                source_job_id=str(lead.id),
                company_id=company.id,
                title=lead.title,
                description=description,
                location=lead.location,
                country_code=country_code,
                salary_range=lead.salary_range,
                salary_min=lead.salary_min,
                salary_max=lead.salary_max,
                salary_currency=salary_projection.salary_currency,
                effective_salary_currency=salary_projection.effective_salary_currency,
                currency_inferred=salary_projection.currency_inferred,
                salary_period=salary_projection.salary_period,
                normalized_monthly_salary_min=salary_projection.normalized_monthly_salary_min,
                normalized_monthly_salary_max=salary_projection.normalized_monthly_salary_max,
                experience_min_years=lead.experience_min_years,
                experience_max_years=lead.experience_max_years,
                posted_date=posted_date,
                raw_data=raw_data,
            )
            self.db.add(job)
            self.db.flush()

            for code in valid_emp_codes:
                self.db.add(
                    JobEmploymentType(
                        job_id=job.id,
                        employment_type_code=code,
                        evidence_label_ids=[],
                        provenance={
                            "origin": SOCIAL_POST_ORIGIN,
                            "lead_id": str(lead.id),
                            "post_id": str(post.id),
                        },
                    )
                )

            evidence_hash = normalized_content_hash(
                {
                    "contract": "social-post-job-evidence-v1",
                    "activity_urn": post.activity_urn,
                    "post_url": post.post_url,
                    "lead_id": str(lead.id),
                    "company_id": str(company.id),
                    "title": job.title,
                    "description": job.description or "",
                    "location": job.location or "",
                    "country_code": country_code,
                    "salary_range": job.salary_range or "",
                    "salary_min": job.salary_min,
                    "salary_max": job.salary_max,
                    "salary_currency": job.salary_currency,
                    "employment_type_codes": valid_emp_codes,
                    "experience_min_years": job.experience_min_years,
                    "experience_max_years": job.experience_max_years,
                    "application_cta": lead.application_cta or "",
                    "operator_authored_fields": operator_edited_fields,
                }
            )

            now = utc_now()
            evidence = SocialPostJobEvidence(
                job_id=job.id,
                post_id=post.id,
                lead_id=lead.id,
                evidence_hash=evidence_hash,
                enriched_evidence_hash=None,
                operator_authored_fields=list(operator_edited_fields),
                author_name=post.author_name,
                author_headline=post.author_headline,
                author_profile_url=post.author_profile_url,
                post_url=post.post_url,
                application_cta=lead.application_cta,
                captured_at=now,
                updated_at=now,
            )
            self.db.add(evidence)

            lead.status = "promoted"
            lead.promoted_job_id = job.id
            lead.auto_promoted = bool(auto_promoted)
            lead.operator_edited_fields = list(operator_edited_fields)
            lead.reviewed_at = now
            lead.updated_at = now

            published_id = job.id
            self.db.commit()
        except Exception:
            self.db.rollback()
            raise

        if isinstance(published_id, (UUID, str)):
            sync_job_id_best_effort(self.db, published_id)
        self.db.refresh(lead)
        self.db.refresh(job)
        self.db.refresh(evidence)
        return LeadPromotionResult(
            lead=lead,
            job=job,
            evidence=evidence,
            already_promoted=False,
        )

    def dismiss(
        self,
        lead_id: UUID,
        *,
        reason: str | None = None,
    ) -> SocialHiringLead:
        lead = (
            self.db.query(SocialHiringLead)
            .filter(SocialHiringLead.id == lead_id)
            .with_for_update()
            .one_or_none()
        )
        if lead is None:
            raise LeadPromotionError(
                "LEAD_NOT_FOUND",
                f"Social Hiring Lead {lead_id} was not found",
                status_code=404,
            )
        if lead.status == "promoted":
            raise LeadPromotionError(
                "LEAD_ALREADY_PROMOTED",
                "Promoted leads cannot be dismissed",
                status_code=409,
            )
        now = utc_now()
        lead.status = "dismissed"
        lead.reviewed_at = now
        lead.updated_at = now
        if reason and reason.strip():
            payload = dict(lead.extracted_payload or {})
            payload["dismiss_reason"] = reason.strip()
            lead.extracted_payload = payload
        self.db.commit()
        self.db.refresh(lead)
        return lead

    def _apply_overrides(
        self,
        lead: SocialHiringLead,
        overrides: dict[str, Any] | None,
    ) -> list[str]:
        if not overrides:
            return []
        edited: list[str] = list(
            dict.fromkeys(str(f) for f in (lead.operator_edited_fields or []) if f)
        )
        for field_name, raw_value in overrides.items():
            if field_name not in PROMOTABLE_OVERRIDE_FIELDS:
                continue
            normalized = _normalize_override_value(field_name, raw_value)
            current = getattr(lead, field_name)
            if _comparable_field_value(field_name, normalized) != _comparable_field_value(
                field_name, current
            ):
                setattr(lead, field_name, normalized)
                if field_name not in edited:
                    edited.append(field_name)
        return sorted(edited)

    def _resolve_employment_type_codes(
        self,
        codes: list[str],
        *,
        strict: bool,
    ) -> list[str]:
        normalized = list(
            dict.fromkeys(str(c).strip().lower() for c in codes if str(c).strip())
        )
        if not normalized:
            return []
        if EmploymentType.__tablename__ not in runtime_table_names(self.db):
            return []
        known_codes = set(
            self.db.scalars(
                select(EmploymentType.code).where(EmploymentType.code.in_(normalized))
            ).all()
        )
        unknown = [code for code in normalized if code not in known_codes]
        if unknown and strict:
            raise LeadPromotionError(
                "INVALID_EMPLOYMENT_TYPES",
                f"Unknown employment_type_codes: {', '.join(unknown)}",
                status_code=422,
            )
        return [code for code in normalized if code in known_codes]

    def _resolve_or_create_company(self, lead: SocialHiringLead) -> Company:
        if lead.matched_company_id is not None:
            existing = (
                self.db.query(Company)
                .filter(
                    Company.id == lead.matched_company_id,
                    Company.is_deleted.is_(False),
                )
                .one_or_none()
            )
            if existing is not None:
                if existing.canonical_employer_id is None:
                    resolve_or_create_canonical_employer(self.db, existing)
                return existing

        if lead.matched_canonical_employer_id is not None:
            canonical = self.db.get(CanonicalEmployer, lead.matched_canonical_employer_id)
            if canonical is not None:
                linked = (
                    self.db.query(Company)
                    .filter(
                        Company.canonical_employer_id == canonical.id,
                        Company.is_deleted.is_(False),
                    )
                    .first()
                )
                if linked is not None:
                    return linked
                source_company_id = f"canonical:{canonical.id}"
                compat_id = f"{SOCIAL_POST_ORIGIN}:{source_company_id}"
                existing_canonical_compat = (
                    self.db.query(Company)
                    .filter(Company.company_id == compat_id)
                    .one_or_none()
                )
                if existing_canonical_compat is not None:
                    if not existing_canonical_compat.is_deleted:
                        if existing_canonical_compat.canonical_employer_id is None:
                            existing_canonical_compat.canonical_employer_id = canonical.id
                            self.db.flush()
                        return existing_canonical_compat
                    source_company_id = f"{source_company_id}:{lead.id}"
                    compat_id = f"{SOCIAL_POST_ORIGIN}:{source_company_id}"
                company = Company(
                    company_id=compat_id,
                    source_site=SOCIAL_POST_ORIGIN,
                    source_company_id=source_company_id,
                    name=canonical.canonical_name,
                    canonical_employer_id=canonical.id,
                )
                self.db.add(company)
                self.db.flush()
                return company

        company_name = (lead.company_name or "").strip()
        if company_name:
            by_name = (
                self.db.query(Company)
                .filter(
                    func.lower(Company.name) == company_name.lower(),
                    Company.is_deleted.is_(False),
                )
                .first()
            )
            if by_name is not None:
                if by_name.canonical_employer_id is None:
                    resolve_or_create_canonical_employer(self.db, by_name)
                return by_name

            normalized_key = normalize_employer_name(company_name)
            if normalized_key:
                canonical = (
                    self.db.query(CanonicalEmployer)
                    .filter(CanonicalEmployer.normalized_key == normalized_key)
                    .one_or_none()
                )
                if canonical is not None:
                    linked = (
                        self.db.query(Company)
                        .filter(
                            Company.canonical_employer_id == canonical.id,
                            Company.is_deleted.is_(False),
                        )
                        .first()
                    )
                    if linked is not None:
                        return linked

            slug = normalized_key or f"lead-{lead.id}"
            compat_id = f"{SOCIAL_POST_ORIGIN}:{slug}"
            existing_compat = (
                self.db.query(Company)
                .filter(Company.company_id == compat_id)
                .one_or_none()
            )
            if existing_compat is not None:
                if not existing_compat.is_deleted:
                    if existing_compat.canonical_employer_id is None:
                        resolve_or_create_canonical_employer(self.db, existing_compat)
                    return existing_compat
                slug = f"{slug}:{lead.id}"
                compat_id = f"{SOCIAL_POST_ORIGIN}:{slug}"
            company = Company(
                company_id=compat_id,
                source_site=SOCIAL_POST_ORIGIN,
                source_company_id=slug,
                name=company_name,
            )
            self.db.add(company)
            self.db.flush()
            resolve_or_create_canonical_employer(self.db, company)
            return company

        fallback_source_id = "unknown-employer"
        fallback_compat = f"{SOCIAL_POST_ORIGIN}:{fallback_source_id}"
        existing_fallback = (
            self.db.query(Company)
            .filter(Company.company_id == fallback_compat)
            .one_or_none()
        )
        if existing_fallback is not None:
            if not existing_fallback.is_deleted:
                return existing_fallback
            fallback_source_id = f"unknown-employer:{lead.id}"
            fallback_compat = f"{SOCIAL_POST_ORIGIN}:{fallback_source_id}"
        fallback = Company(
            company_id=fallback_compat,
            source_site=SOCIAL_POST_ORIGIN,
            source_company_id=fallback_source_id,
            name="Unknown Employer (Social Post)",
        )
        self.db.add(fallback)
        self.db.flush()
        return fallback


__all__ = [
    "PROMOTABLE_OVERRIDE_FIELDS",
    "LeadPromotionError",
    "LeadPromotionResult",
    "LeadPromotionService",
]
