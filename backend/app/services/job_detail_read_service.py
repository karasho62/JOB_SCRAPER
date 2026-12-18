from __future__ import annotations

import threading
from datetime import datetime
from uuid import UUID
import weakref
from typing import Any, cast

from sqlalchemy import JSON, and_, func, inspect as sa_inspect, literal, or_, select
from sqlalchemy.orm import Session, aliased, contains_eager, undefer

from app.utils.company_descriptions import effective_company_description
from app.database import runtime_table_names
from app.job_intelligence.read_state import resolve_job_intelligence_state
from app.job_intelligence.product_read_model import JobIntelligenceProductReadModel
from app.models.company import Company
from app.models.job import Job
from app.models.manual_job import ManualJobEvidence
from app.models.related_jobs_snapshot import JobRelatedJobsSnapshot
from app.models.social_hiring import SocialPostJobEvidence
from app.models.source_job_attributes import (
    EmploymentType,
    JobEmploymentType,
    JobSourceAttributeProjection,
)
from app.schemas.job import JobDetailSchema, JobSchema
from app.services.canonical_employer_service import (
    fold_suspected_cross_source_duplicates,
)
from app.search.source_classification_labels import (
    resolve_source_classification_label,
)
from app.utils.salary_currency import (
    SOURCE_DEFAULT_COUNTRY,
    resolve_effective_salary_and_monthly,
)


_JOB_DETAIL_SCALAR_FIELDS = (
    "original_job_url",
    "ai_enriched_at",
    "experience_min_years",
    "experience_max_years",
    "experience_level",
    "experience_summary",
    "experience_evidence",
    "expiry_date",
    "is_expired",
)


_ALTERNATE_SOURCES_CANDIDATE_LIMIT = 100
_TABLE_EXISTS_CACHE_LOCK = threading.Lock()
_TABLE_EXISTS_CACHE: weakref.WeakKeyDictionary[Any, dict[str, bool]] = (
    weakref.WeakKeyDictionary()
)


def reset_table_existence_cache() -> None:
    """Clear cached table-existence probes (used in tests)."""
    with _TABLE_EXISTS_CACHE_LOCK:
        _TABLE_EXISTS_CACHE.clear()


def _has_table_cached(db: Session, table_name: str) -> bool:
    raw_bind: Any
    try:
        raw_bind = db.get_bind()
    except Exception:  # noqa: BLE001
        raw_bind = getattr(db, "bind", None)
    engine: Any = getattr(raw_bind, "engine", raw_bind) if raw_bind is not None else None
    if getattr(getattr(engine, "dialect", None), "name", None) == "postgresql":
        return table_name in runtime_table_names(db)
    if engine is not None:
        try:
            with _TABLE_EXISTS_CACHE_LOCK:
                per_engine = _TABLE_EXISTS_CACHE.get(engine)
                if per_engine is not None and table_name in per_engine:
                    return per_engine[table_name]
        except TypeError:
            engine = None

    exists = bool(sa_inspect(db.connection()).has_table(table_name))
    if engine is not None:
        try:
            with _TABLE_EXISTS_CACHE_LOCK:
                per_engine = _TABLE_EXISTS_CACHE.setdefault(engine, {})
                per_engine[table_name] = exists
        except TypeError:
            pass
    return exists


def _alternate_source_rows(db: Session):
    """Return bounded, narrow cross-source candidates from the detail snapshot."""
    sibling = aliased(Job)
    owner = aliased(Company)
    same_employer = or_(
        owner.canonical_employer_id == Company.canonical_employer_id,
        and_(
            Company.canonical_employer_id.is_(None),
            owner.canonical_employer_id.is_(None),
            func.lower(func.trim(owner.name)) == func.lower(func.trim(Company.name)),
        ),
    )
    candidates = (
        select(
            sibling.id, sibling.job_id, sibling.source_site, sibling.title,
            sibling.country_code, sibling.posted_date, owner.name.label("company_name"),
        )
        .select_from(sibling)
        .join(owner, owner.id == sibling.company_id)
        .where(
            same_employer,
            owner.is_deleted.is_(False),
            sibling.is_deleted.is_(False),
            sibling.source_site != Job.source_site,
            sibling.country_code == Job.country_code,
        )
        .order_by(
            (sibling.title == Job.title).desc(),
            sibling.posted_date.desc().nullslast(), sibling.created_at.desc(), sibling.id,
        )
        .limit(_ALTERNATE_SOURCES_CANDIDATE_LIMIT)
        .correlate(Job, Company)
        .subquery()
    )
    if db.get_bind().dialect.name == "sqlite":
        fields = [value for col in candidates.c for value in (col.name, col)]
        aggregate = func.json_group_array(func.json_object(*fields), type_=JSON)
    else:
        aggregate = func.json_agg(candidates.table_valued(), type_=JSON)
    return select(aggregate).select_from(candidates).scalar_subquery()


def _find_alternate_sources_for_job(
    rows: list[dict] | None,
    *,
    job: Job,
    company: Company | None,
    source_site: str,
    country_code: str,
    canonical_employer_id,
) -> list[dict]:
    if not rows or not job.title or company is None:
        return []
    primary = {
        "id": job.id,
        "job_id": job.job_id,
        "source_site": source_site,
        "title": job.title,
        "country_code": country_code,
        "company_name": company.name,
        "canonical_employer_id": canonical_employer_id,
    }
    for row in rows:
        row["id"] = UUID(str(row["id"]))
        row["canonical_employer_id"] = canonical_employer_id
        if row["posted_date"]:
            row["posted_date"] = datetime.fromisoformat(row["posted_date"]).isoformat()
    primary_match = fold_suspected_cross_source_duplicates([primary, *rows])[0]
    return cast(list[dict[Any, Any]], primary_match["alternate_sources"])


def _build_detail_statement(
    db: Session,
    *,
    job_id: UUID,
    has_social: bool,
    has_canonical_employers: bool,
    active_only: bool,
):
    company_load = contains_eager(Job.company)
    if has_canonical_employers:
        company_load = company_load.joinedload(Company.canonical_employer)

    predicates = [Job.id == job_id]
    if active_only:
        predicates.append(Job.is_deleted.is_(False))

    statement = (
        select(
            Job,
            JobRelatedJobsSnapshot.source_evidence_hash,
            JobSourceAttributeProjection.evidence_hash,
            ManualJobEvidence.enriched_evidence_hash,
            ManualJobEvidence.evidence_hash,
            SocialPostJobEvidence if has_social else literal(None),
            _alternate_source_rows(db),
        )
        .select_from(Job)
        .outerjoin(Company, Company.id == Job.company_id)
        .outerjoin(JobRelatedJobsSnapshot, JobRelatedJobsSnapshot.source_job_id == Job.id)
        .outerjoin(JobSourceAttributeProjection, JobSourceAttributeProjection.job_id == Job.id)
        .outerjoin(ManualJobEvidence, ManualJobEvidence.job_id == Job.id)
        .where(*predicates)
        .options(company_load, undefer(Job.source_site), undefer(Job.source_job_id))
        .execution_options(populate_existing=True)
    )
    if has_social:
        statement = statement.outerjoin(SocialPostJobEvidence, SocialPostJobEvidence.job_id == Job.id)
    return statement


def _compose_current_job_detail_from_row(
    db: Session,
    row,
    *,
    has_canonical_employers: bool,
) -> JobDetailSchema:
    (
        job, saved_source_hash, attribute_hash, saved_manual_hash, manual_hash,
        social_post_evidence, alternate_rows,
    ) = row

    state = resolve_job_intelligence_state(
        job,
        saved_source_hash=saved_source_hash,
        attribute_hash=attribute_hash,
        saved_manual_hash=saved_manual_hash,
        manual_hash=manual_hash,
        saved_social_post_hash=(
            social_post_evidence.enriched_evidence_hash
            if social_post_evidence is not None
            else None
        ),
        social_post_hash=(
            social_post_evidence.evidence_hash
            if social_post_evidence is not None
            else None
        ),
    )
    is_manual = state.is_manual
    is_social_post = state.is_social_post

    hiring_contact_evidence = (
        {
            "author_name": social_post_evidence.author_name,
            "author_headline": social_post_evidence.author_headline,
            "author_profile_url": social_post_evidence.author_profile_url,
            "post_url": social_post_evidence.post_url,
            "application_cta": social_post_evidence.application_cta,
        }
        if social_post_evidence is not None
        else None
    )

    # Governed collections come from the product reader below. Validating the
    # ORM Job first would load those relationships only to discard their values.
    company = job.company
    canonical_employer = (
        getattr(company, "canonical_employer", None)
        if company is not None and has_canonical_employers
        else None
    )
    employer_kind = (
        getattr(canonical_employer, "employer_kind", None)
        if canonical_employer is not None
        else None
    )
    company_industry_code = (
        None
        if employer_kind == "agency"
        else (
            getattr(canonical_employer, "primary_industry_code", None)
            if canonical_employer is not None
            else None
        )
    )
    canonical_employer_id = (
        getattr(company, "canonical_employer_id", None)
        if company is not None
        else None
    )
    source_site = str(getattr(job, "source_site", None) or "jobsdb").strip().lower()
    country_code = (
        getattr(job, "country_code", None)
        or SOURCE_DEFAULT_COUNTRY.get(source_site, "HK")
    )
    persisted_period = getattr(job, "salary_period", None)
    persisted_eff_curr = getattr(job, "effective_salary_currency", None)
    persisted_inferred = getattr(job, "currency_inferred", None)
    persisted_norm_min = getattr(job, "normalized_monthly_salary_min", None)
    persisted_norm_max = getattr(job, "normalized_monthly_salary_max", None)
    salary_projection = resolve_effective_salary_and_monthly(
        salary_label=job.salary_range,
        salary_min=job.salary_min,
        salary_max=job.salary_max,
        salary_currency=job.salary_currency,
        salary_period=persisted_period,
        country_code=country_code,
        source_site=source_site,
    )
    effective_salary_currency = (
        persisted_eff_curr
        if persisted_eff_curr is not None
        else salary_projection.effective_salary_currency
    )
    currency_inferred = (
        bool(persisted_inferred)
        if persisted_eff_curr is not None and persisted_inferred is not None
        else salary_projection.currency_inferred
    )
    if persisted_norm_min is not None or persisted_norm_max is not None:
        normalized_monthly_salary_min = persisted_norm_min
        normalized_monthly_salary_max = persisted_norm_max
    else:
        normalized_monthly_salary_min = salary_projection.normalized_monthly_salary_min
        normalized_monthly_salary_max = salary_projection.normalized_monthly_salary_max
    salary_period = persisted_period or salary_projection.salary_period
    alternate_sources = _find_alternate_sources_for_job(
        alternate_rows,
        job=job,
        company=company,
        source_site=source_site,
        country_code=country_code,
        canonical_employer_id=canonical_employer_id,
    )

    derived_schema_fields = {
        "source_classification_paths",
        "employment_types",
        "canonical_employer_id",
        "employer_kind",
        "company_industry_code",
        "alternate_sources",
    }
    payload = {
        field: getattr(job, field, None)
        for field in JobSchema.model_fields
        if field not in derived_schema_fields
    }
    payload.update(
        {field: getattr(job, field, None) for field in _JOB_DETAIL_SCALAR_FIELDS}
    )
    payload.update(
        {
            "country_code": country_code,
            "salary_period": salary_period,
            "effective_salary_currency": effective_salary_currency,
            "currency_inferred": currency_inferred,
            "normalized_monthly_salary_min": normalized_monthly_salary_min,
            "normalized_monthly_salary_max": normalized_monthly_salary_max,
            "company_name": company.name if company is not None else None,
            "company_ai_description": effective_company_description(company),
            "company_website": (company.website if company is not None else None),
            "canonical_employer_id": canonical_employer_id,
            "employer_kind": employer_kind,
            "company_industry_code": company_industry_code,
            "alternate_sources": alternate_sources,
            "origin": (
                "manual_entry"
                if is_manual
                else ("social_post" if is_social_post else str(job.source_site))
            ),
            "manual_editable": is_manual,
            "hiring_contact_evidence": hiring_contact_evidence,
            "enrichment_eligibility": state.eligibility,
            "job_intelligence_freshness": state.freshness,
        }
    )
    governed_payload = (
        JobIntelligenceProductReadModel(db)
        .get_job_detail(job_id=job.id, company_id=job.company_id)
        .to_payload()
    )
    if is_manual or is_social_post:
        # Manual and social_post Employment Types are not backed by a Source
        # projection; load them directly so the unavailable Source payload does
        # not overwrite them with an empty list.
        governed_payload["employment_types"] = db.scalars(
            select(EmploymentType)
            .join(
                JobEmploymentType,
                JobEmploymentType.employment_type_code == EmploymentType.code,
            )
            .where(JobEmploymentType.job_id == job.id)
            .order_by(EmploymentType.sort_order)
        ).all()
    payload.update(governed_payload)
    for path in payload.get("source_classification_paths") or ():
        for node in path.get("nodes") or ():
            cls_id = str(node.get("source_classification_id") or "")
            if cls_id:
                node["label"] = resolve_source_classification_label(
                    cls_id,
                    node.get("label"),
                )
    return JobDetailSchema.model_validate(payload)


def compose_current_job_detail_by_id(
    db: Session,
    job_id: UUID,
) -> JobDetailSchema | None:
    """Read facts, saved input markers, and alternate sources in one active-job snapshot."""
    has_social = _has_table_cached(db, SocialPostJobEvidence.__tablename__)
    has_canonical_employers = _has_table_cached(db, "canonical_employers")
    statement = _build_detail_statement(
        db,
        job_id=job_id,
        has_social=has_social,
        has_canonical_employers=has_canonical_employers,
        active_only=True,
    )
    row = db.execute(statement).one_or_none()
    if row is None:
        return None
    return _compose_current_job_detail_from_row(
        db,
        row,
        has_canonical_employers=has_canonical_employers,
    )


def compose_current_job_detail(db: Session, job: Job) -> JobDetailSchema:
    """Read facts, saved input markers and alternate sources in one snapshot."""
    assert isinstance(job.id, UUID)
    has_social = _has_table_cached(db, SocialPostJobEvidence.__tablename__)
    has_canonical_employers = _has_table_cached(db, "canonical_employers")
    statement = _build_detail_statement(
        db,
        job_id=job.id,
        has_social=has_social,
        has_canonical_employers=has_canonical_employers,
        active_only=False,
    )
    row = db.execute(statement).one()
    return _compose_current_job_detail_from_row(
        db,
        row,
        has_canonical_employers=has_canonical_employers,
    )


__all__ = [
    "compose_current_job_detail",
    "compose_current_job_detail_by_id",
    "reset_table_existence_cache",
]
