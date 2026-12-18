from collections import defaultdict
from fastapi import APIRouter, Body, Depends, HTTPException, Query
from pydantic import BaseModel, ConfigDict, Field, model_validator
from sqlalchemy import and_, case, exists, func, or_
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session
from starlette.concurrency import run_in_threadpool
from uuid import UUID
from typing import Any, Literal, cast
import uuid
from app.api.query_limits import query_page_offset
from app.data.company_industries import (
    CompanyIndustrySeed,
    get_industry_code_with_descendants,
    get_industry_seed,
    get_industry_tree,
)
from app.database import get_db, runtime_table_names
from app.workflows.prefect_runtime import build_prefect_flow_run_url
from app.job_intelligence.product_read_model import JobIntelligenceProductReadModel
from app.models import CanonicalEmployer, Company, CompanyIndustry, Job
from app.models.company_enrichment_run import CompanyEnrichmentRunItem
from app.schemas import CompanyCreateSchema, CompanyProductSchema, CompanySchema
from app.schemas.company import (
    CompanyClassificationUpdateSchema,
    CompanyIndustryTreeResponse,
)
from app.services.canonical_employer_service import (
    _UNSET as _CANONICAL_UNSET,
    resolve_or_create_canonical_employer,
    update_employer_classification,
)
from app.services.company_enrichment_service import CompanyEnrichmentService
from app.services.company_queries import (
    company_profile_options,
    description_present,
    ranked_employers,
)
from app.services.company_enrichment_run_service import CompanyEnrichmentRunService
from app.services.source_sites import SOURCE_DEFAULT_COUNTRY_CODES
from app.utils.company_descriptions import (
    effective_company_description,
    has_company_description,
)
from app.utils.async_work import run_sync_step
from app.utils.sql_patterns import escape_like_literal
from app.services.ai_runtime_settings_service import (
    AIRuntimeSettingsService,
    ProfileRuntimeNotReadyError,
    ensure_profile_runtime_ready,
)

router = APIRouter(prefix="/companies", tags=["companies"])
_CURRENT_COMPANY_ID_UNSET = object()


def _build_company_canonical_payloads(
    db: Session,
    companies: list[Company],
) -> dict[UUID, dict[str, object]]:
    if not companies:
        return {}

    company_ids = [company.id for company in companies if company.id is not None]
    if not company_ids:
        return {}
    tables = runtime_table_names(db)
    has_ce = CanonicalEmployer.__tablename__ in tables
    has_ci = CompanyIndustry.__tablename__ in tables
    has_jobs = Job.__tablename__ in tables

    canonical_ids = {
        company.canonical_employer_id for company in companies
        if company.canonical_employer_id is not None
    }
    columns = (
        Company.id,
        Company.company_id,
        Company.name,
        Company.source_site,
        Company.location,
        Company.website,
        Company.canonical_employer_id,
    )
    # One aggregate for the page and all live siblings. Never join descriptions
    # to jobs here, as they would be transferred once per country.
    member_filter = (
        or_(Company.id.in_(company_ids), Company.canonical_employer_id.in_(canonical_ids))
        if canonical_ids
        else Company.id.in_(company_ids)
    )
    members_query: Any = db.query(*columns).filter(
        Company.is_deleted.is_(False),
        member_filter,
    )
    if has_jobs:
        members_query = (
            members_query.outerjoin(
                Job, and_(Job.company_id == Company.id, Job.is_deleted.is_(False))
            )
            .add_columns(Job.country_code, func.count(Job.id).label("job_count"))
            .group_by(*columns, Job.country_code)
        )

    sibling_rows_by_group: dict[UUID, dict[UUID, tuple[Any, ...]]] = defaultdict(dict)
    countries_by_company: dict[UUID, set[str]] = defaultdict(set)
    job_counts_by_company: dict[UUID, int] = defaultdict(int)
    for member in members_query:
        group_id = member.canonical_employer_id or member.id
        sibling_rows_by_group[group_id][member.id] = tuple(member[:6])
        if has_jobs:
            job_counts_by_company[member.id] += member.job_count
            if member.country_code:
                countries_by_company[member.id].add(member.country_code.upper())

    enriched: dict[UUID, dict[str, object]] = {}
    for company in companies:
        if company.id is None:
            continue
        company_id = cast(UUID, company.id)
        source_site = company.source_site
        ce_id = cast(UUID | None, company.canonical_employer_id)
        employer = (
            cast(CanonicalEmployer | None, company.canonical_employer)
            if has_ce and ce_id
            else None
        )
        sibling_rows = sibling_rows_by_group[ce_id or company_id].values()
        countries: set[str] = set()
        grouped_sources = sorted({str(row[3]) for row in sibling_rows if row[3]})
        total_jobs = 0
        linked_companies: list[dict[str, Any]] = []
        for (
            sib_id,
            sib_company_id,
            sib_name,
            sib_source,
            sib_location,
            sib_website,
        ) in sibling_rows:
            sib_countries = sorted(countries_by_company.get(sib_id, set()))
            total_jobs += job_counts_by_company[sib_id]
            countries.update(sib_countries)
            sib_country = (
                sib_countries[0]
                if sib_countries
                else (
                    SOURCE_DEFAULT_COUNTRY_CODES.get(str(sib_source))
                    if sib_source
                    else None
                )
            )
            if sib_country:
                countries.add(sib_country)
            linked_companies.append(
                {
                    "id": sib_id,
                    "company_id": sib_company_id,
                    "name": sib_name,
                    "source_site": sib_source,
                    "country_code": sib_country,
                    "location": sib_location,
                    "website": sib_website,
                    "job_count": job_counts_by_company.get(sib_id, 0),
                }
            )
        linked_companies.sort(
            key=lambda item: (
                -int(item["job_count"]),
                str(item["name"]).lower(),
                str(item["id"]),
            )
        )

        industry_code = employer.primary_industry_code if employer is not None else None
        industry: CompanyIndustry | CompanyIndustrySeed | None = (
            employer.primary_industry
            if has_ci and employer is not None
            else None
        )
        if industry is None and industry_code:
            industry = get_industry_seed(industry_code)
        description_owner: CanonicalEmployer | Company = (
            employer
            if employer is not None and has_company_description(employer.ai_description)
            else company
        )
        enriched[company_id] = {
            "ai_description": description_owner.ai_description,
            "ai_description_updated_at": description_owner.ai_description_updated_at,
            "source_site": source_site,
            "canonical_employer_id": employer.id if employer is not None else None,
            "canonical_employer_name": (
                employer.canonical_name if employer is not None else company.name
            ),
            "employer_kind": employer.employer_kind if employer is not None else "direct",
            "primary_industry_code": industry_code,
            "primary_industry_label": industry.name_en if industry else None,
            "primary_industry_label_zh_hk": industry.name_zh_hk if industry else None,
            "industry_override_by_operator": (
                bool(employer.industry_override_by_operator)
                if employer is not None
                else False
            ),
            "employer_kind_override_by_operator": (
                bool(employer.employer_kind_override_by_operator)
                if employer is not None
                else False
            ),
            "grouped_sources": grouped_sources,
            "countries": sorted(countries),
            "job_count": total_jobs,
            "linked_companies": linked_companies,
        }
    return enriched


def _company_product_response(
    db: Session,
    company: Company,
    *,
    product_payload: dict[str, object] | None = None,
    canonical_payload: dict[str, object] | None = None,
) -> CompanyProductSchema:
    payload = CompanySchema.model_validate(company).model_dump(mode="python")
    company_id = cast(UUID, company.id)
    payload.update(
        product_payload if product_payload is not None
        else JobIntelligenceProductReadModel(db).get_company_detail(company_id)
    )
    payload.update(
        canonical_payload
        if canonical_payload is not None
        else _build_company_canonical_payloads(db, [company]).get(company_id, {})
    )
    return CompanyProductSchema.model_validate(payload)


class CompanyPageResponse(BaseModel):
    """Shared pagination metadata for full and lookup Company projections."""

    total: int
    page: int
    page_size: int
    total_pages: int


class CompanyListResponse(CompanyPageResponse):
    """Default Company listing, including saved detail evidence."""

    items: list[CompanyProductSchema]


class CompanyLookupItem(BaseModel):
    """Persisted association identity and visible picker evidence."""

    id: UUID
    name: str
    location: str | None


class CompanyLookupListResponse(CompanyPageResponse):
    """Explicit lookup projection; detail fields are intentionally absent."""

    items: list[CompanyLookupItem]


class CompanyEnrichmentRunSchema(BaseModel):
    """Serialized company enrichment run response."""

    id: str
    status: str
    total_items: int
    pending_items: int
    completed_items: int
    failed_items: int
    mode: str
    requested_limit: int
    web_search_enabled: bool = False
    execution_mode: str = "interactive"
    provider_batch_id: str | None = None
    prefect_flow_run_id: str | None = None
    prefect_ui_url: str | None = None
    started_at: str | None = None
    completed_at: str | None = None
    current_company_id: str | None = None
    current_company_name: str | None = None
    error_message: str | None = None
    created_at: str | None = None


class CompanyEnrichmentRunEmptyResponse(BaseModel):
    """Response when no eligible companies remain for a new run."""

    status: Literal["empty"] = "empty"
    run: None = None


class CompanyEnrichmentRunItemSchema(BaseModel):
    """Serialized item row for a company enrichment run."""

    id: str
    run_id: str
    company_id: str
    canonical_employer_id: str | None = None
    position: int
    status: str
    error_message: str | None = None
    started_at: str | None = None
    completed_at: str | None = None


class CompanyEnrichmentRunItemsResponse(BaseModel):
    """Item list response for a company enrichment run."""

    items: list[CompanyEnrichmentRunItemSchema]


class CompanyEnrichmentResult(BaseModel):
    """Minimal response for company enrichment actions."""

    model_config = ConfigDict(from_attributes=True)

    company_id: UUID | str
    ai_description: str


class CompanyBatchEnrichmentRequest(BaseModel):
    """Request payload for batch company description enrichment."""

    company_ids: list[UUID] = Field(..., min_length=1, max_length=50)


class CompanyEnrichmentRunRequest(BaseModel):
    """Options for a persisted global Company Enrichment run."""

    model_config = ConfigDict(extra="forbid")

    web_search_enabled: bool = False
    mode: str = Field(default="generate_missing", pattern="^(generate_missing|regenerate_existing)$")
    requested_limit: int = Field(gt=0)
    regenerate_confirmed: bool = False
    execution_mode: Literal["interactive", "batch"] = "interactive"

    @model_validator(mode="after")
    def require_regenerate_confirmation(self):
        if self.mode == "regenerate_existing" and not self.regenerate_confirmed:
            raise ValueError("regenerate_confirmed must be true for Regenerate")
        return self


class CompanyBatchEnrichmentResponse(BaseModel):
    """Response payload for batch company enrichment."""

    processed_count: int
    companies: list[CompanyEnrichmentResult]


def _resolve_current_company_id(db: Session | None, run) -> str | None:
    if db is None:
        return None
    if str(getattr(run, "status", "") or "").lower() not in {"pending", "running"}:
        return None

    row = (
        db.query(CompanyEnrichmentRunItem.company_id)
        .filter(
            CompanyEnrichmentRunItem.run_id == run.id,
            CompanyEnrichmentRunItem.status == "running",
        )
        .order_by(
            CompanyEnrichmentRunItem.started_at.desc(),
            CompanyEnrichmentRunItem.position.desc(),
            CompanyEnrichmentRunItem.id.desc(),
        )
        .first()
    )
    return str(row[0]) if row and row[0] else None


def _serialize_run(
    run, db: Session | None = None, *, current_company_id=_CURRENT_COMPANY_ID_UNSET
) -> dict:
    identity_supplied = current_company_id is not _CURRENT_COMPANY_ID_UNSET
    if not identity_supplied:
        current_company_id = _resolve_current_company_id(db, run)
    current_company_name = run.current_company_name
    if str(getattr(run, "status", "") or "").lower() not in {"pending", "running"}:
        current_company_name = None
    elif (db is not None or identity_supplied) and current_company_id is None:
        current_company_name = None

    prefect_flow_run_id = getattr(run, "prefect_flow_run_id", None)
    return {
        "id": run.id,
        "status": run.status,
        "total_items": run.total_items,
        "pending_items": run.pending_items,
        "completed_items": run.completed_items,
        "failed_items": run.failed_items,
        "mode": getattr(run, "mode", "generate_missing"),
        "requested_limit": int(getattr(run, "requested_limit", run.total_items) or 0),
        "web_search_enabled": bool(getattr(run, "web_search_enabled", False)),
        "execution_mode": getattr(run, "execution_mode", "interactive") or "interactive",
        "provider_batch_id": getattr(run, "provider_batch_id", None),
        "prefect_flow_run_id": prefect_flow_run_id,
        "prefect_ui_url": build_prefect_flow_run_url(prefect_flow_run_id),
        "started_at": run.started_at.isoformat() if run.started_at else None,
        "completed_at": run.completed_at.isoformat() if run.completed_at else None,
        "current_company_id": current_company_id,
        "current_company_name": current_company_name,
        "error_message": run.error_message,
        "created_at": run.created_at.isoformat() if run.created_at else None,
    }


_BATCH_SUPPORTED_PROVIDERS = frozenset({"gemini", "anthropic", "claude", "mock"})


def _ensure_company_web_search_available(db: Session, enabled: bool) -> None:
    if not enabled:
        return
    metadata = AIRuntimeSettingsService(db).get_profile_runtime_metadata("companies")
    if not metadata.web_search_available:
        raise HTTPException(
            status_code=409,
            detail=metadata.web_search_reason
            or "Company Web Search is unavailable for this profile.",
        )


def _ensure_company_batch_mode_supported(
    db: Session,
    *,
    execution_mode: str,
    web_search_enabled: bool,
    effective_settings=None,
) -> None:
    if str(execution_mode or "").strip().lower() != "batch":
        return
    if web_search_enabled:
        raise HTTPException(
            status_code=409,
            detail=(
                "Batch execution mode does not support Company Web Search. "
                "Disable web search or switch to interactive mode."
            ),
        )
    provider = str(getattr(effective_settings, "llm_provider", "") or "").strip().lower()
    if not provider:
        try:
            provider = str(
                AIRuntimeSettingsService(db).get_effective_settings("companies").llm_provider
                or ""
            ).strip().lower()
        except Exception:  # noqa: BLE001
            provider = ""
    if provider not in _BATCH_SUPPORTED_PROVIDERS:
        raise HTTPException(
            status_code=409,
            detail=(
                f"Batch execution mode is unsupported for provider '{provider or 'unconfigured'}'. "
                "Supported batch providers: gemini, anthropic, claude, mock."
            ),
        )


@router.post(
    "/enrichment-runs",
    response_model=CompanyEnrichmentRunSchema | CompanyEnrichmentRunEmptyResponse,
)
def create_company_enrichment_run(
    request: CompanyEnrichmentRunRequest | None = Body(default=None),
    db: Session = Depends(get_db),
):
    """Create or resume a persisted company enrichment run via Prefect one-way."""
    try:
        effective_settings = ensure_profile_runtime_ready("companies")
    except ProfileRuntimeNotReadyError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc

    service = CompanyEnrichmentRunService(db)
    active_run = service.lock_active_slot_for_dispatch()
    if active_run is not None:
        return _serialize_run(active_run, db)

    if request is None:
        raise HTTPException(status_code=422, detail="Company Enrichment run options are required")
    web_search_enabled = bool(request.web_search_enabled)
    _ensure_company_web_search_available(db, web_search_enabled)
    _ensure_company_batch_mode_supported(
        db,
        execution_mode=request.execution_mode,
        web_search_enabled=web_search_enabled,
        effective_settings=effective_settings,
    )

    run = service.create_pending_run(
        mode=request.mode,
        requested_limit=request.requested_limit,
        web_search_enabled=web_search_enabled,
        execution_mode=request.execution_mode,
    )
    if run is None:
        return {"status": "empty", "run": None}

    run_id = str(run.id)
    db.commit()
    service.dispatch_run_to_prefect(run_id)
    db.refresh(run)
    return _serialize_run(run, db)


@router.post(
    "/enrichment-runs/{run_id}/retry-failed",
    response_model=CompanyEnrichmentRunSchema,
)
def retry_failed_company_enrichment_run(
    run_id: str,
    db: Session = Depends(get_db),
):
    service = CompanyEnrichmentRunService(db)
    active_run = service.lock_active_slot_for_dispatch()
    if active_run is not None:
        return _serialize_run(active_run, db)
    original = service.get_run(run_id)
    if original is None:
        raise HTTPException(status_code=404, detail="Run not found")
    try:
        effective_settings = ensure_profile_runtime_ready("companies")
    except ProfileRuntimeNotReadyError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    _ensure_company_web_search_available(db, bool(original.web_search_enabled))
    _ensure_company_batch_mode_supported(
        db,
        execution_mode=getattr(original, "execution_mode", "interactive") or "interactive",
        web_search_enabled=bool(original.web_search_enabled),
        effective_settings=effective_settings,
    )
    try:
        run = service.create_retry_run_from_failed_items(run_id)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    if run is None:
        raise HTTPException(status_code=404, detail="Run not found")
    db.commit()
    service.dispatch_run_to_prefect(str(run.id))
    db.refresh(run)
    return _serialize_run(run, db)


@router.get(
    "/enrichment-runs/current",
    response_model=CompanyEnrichmentRunSchema | None,
)
def get_current_company_enrichment_run(db: Session = Depends(get_db)):
    """Return the active company enrichment run or latest terminal run."""
    read = CompanyEnrichmentRunService(db).get_current_run_with_company_identity()
    if read is None:
        return None
    run, company_id = read
    return _serialize_run(run, current_company_id=str(company_id) if company_id is not None else None)


@router.get(
    "/enrichment-runs/{run_id}",
    response_model=CompanyEnrichmentRunSchema,
)
def get_company_enrichment_run(run_id: str, db: Session = Depends(get_db)):
    """Get a specific company enrichment run."""
    read = CompanyEnrichmentRunService(db).get_run_with_company_identity(run_id)
    if read is None:
        raise HTTPException(status_code=404, detail="Run not found")
    run, company_id = read
    return _serialize_run(run, current_company_id=str(company_id) if company_id is not None else None)


@router.get(
    "/enrichment-runs/{run_id}/items",
    response_model=CompanyEnrichmentRunItemsResponse,
)
def get_company_enrichment_run_items(
    run_id: str,
    company_ids: list[UUID] | None = Query(None, min_length=1, max_length=100),
    db: Session = Depends(get_db),
):
    """Get item rows for a company enrichment run."""
    service = CompanyEnrichmentRunService(db)
    items = service.list_run_items_or_none(run_id, company_ids=company_ids)
    if items is None:
        raise HTTPException(status_code=404, detail="Run not found")
    return {
        "items": [
            {
                "id": item.id,
                "run_id": item.run_id,
                "company_id": str(item.company_id),
                "canonical_employer_id": (
                    str(item.canonical_employer_id) if item.canonical_employer_id else None
                ),
                "position": item.position,
                "status": item.status,
                "error_message": item.error_message,
                "started_at": item.started_at.isoformat() if item.started_at else None,
                "completed_at": item.completed_at.isoformat() if item.completed_at else None,
                "created_at": item.created_at.isoformat() if item.created_at else None,
            }
            for item in items
        ]
    }


@router.get("/industries", response_model=CompanyIndustryTreeResponse)
def list_company_industries(db: Session = Depends(get_db)):
    """Return the full curated 2-level bilingual Company Industry Taxonomy tree."""
    return CompanyIndustryTreeResponse(industries=get_industry_tree(db))


@router.get("", response_model=CompanyListResponse | CompanyLookupListResponse)
def list_companies(
    q: str | None = Query(None),
    status: str | None = Query(default=None),
    employer_kind: Literal["direct", "agency"] | None = Query(None),
    industry_code: str | None = Query(None),
    country_code: str | None = Query(None),
    page: int = Query(1, ge=1),
    page_size: int = Query(25, ge=1, le=100),
    db: Session = Depends(get_db),
    projection: Literal["full", "lookup"] = Query("full"),
):
    """List all companies with pagination and Canonical Employer / Industry / Country filters."""
    current_offset = query_page_offset(page, page_size)
    effective_status = (
        status if status is not None else ("all" if projection == "lookup" else "pending")
    )
    if effective_status not in {"all", "pending", "ready"}:
        raise HTTPException(status_code=422, detail="Unsupported company status filter")
    has_employers = CanonicalEmployer.__tablename__ in runtime_table_names(db)
    matches: list[Any] = []
    if q:
        pattern = f"%{escape_like_literal(q)}%"
        name_match: Any = Company.name.ilike(pattern, escape="\\")
        if projection != "lookup" and has_employers:
            name_match = or_(name_match, CanonicalEmployer.canonical_name.ilike(pattern, escape="\\"))
        matches.append(name_match)
    if employer_kind == "direct" and has_employers:
        matches.append(or_(
            CanonicalEmployer.employer_kind == "direct",
            Company.canonical_employer_id.is_(None),
        ))
    elif employer_kind == "agency":
        matches.append(CanonicalEmployer.employer_kind == "agency" if has_employers else False)
    if industry_code and industry_code.strip():
        matching_codes = get_industry_code_with_descendants(
            industry_code.strip().lower()
        )
        matches.append(
            CanonicalEmployer.primary_industry_code.in_(matching_codes) if has_employers else False
        )
    if country_code and country_code.strip():
        normalized_country = country_code.strip().upper()
        default_sources = [
            src for src, country in SOURCE_DEFAULT_COUNTRY_CODES.items()
            if country == normalized_country
        ]
        has_matching_job = exists().where(
            Job.company_id == Company.id,
            Job.is_deleted.is_(False),
            Job.country_code == normalized_country,
        )
        if default_sources:
            has_any_job = exists().where(
                Job.company_id == Company.id, Job.is_deleted.is_(False)
            )
            matches.append(or_(
                has_matching_job,
                Company.source_site.in_(default_sources) & (~has_any_job),
            ))
        else:
            matches.append(has_matching_job)

    ordering: tuple[Any, ...] = (Company.created_at.desc(), Company.id.desc())
    if projection == "lookup":
        # A manual Job must retain the selected Source Company identity.
        lookup_query = db.query(Company.id, Company.name, Company.location)
        if has_employers:
            lookup_query = lookup_query.outerjoin(
                CanonicalEmployer, Company.canonical_employer_id == CanonicalEmployer.id
            )
        lookup_query = lookup_query.filter(Company.is_deleted.is_(False), *matches)
        pending = ~description_present(db)
        if effective_status == "all":
            ordering = (case((pending, 0), else_=1), *ordering)
        else:
            lookup_query = lookup_query.filter(pending if effective_status == "pending" else ~pending)
        lookup_rows = lookup_query.order_by(*ordering).offset(current_offset).limit(page_size).all()
        if len(lookup_rows) < page_size and (page == 1 or lookup_rows):
            total = current_offset + len(lookup_rows)
        else:
            total = lookup_query.count()
        total_pages = (total + page_size - 1) // page_size if total else 0
        return CompanyLookupListResponse(
            items=[
                CompanyLookupItem(
                    id=cast(UUID, row.id),
                    name=str(row.name or ""),
                    location=row.location,
                )
                for row in lookup_rows
            ],
            total=total,
            page=page,
            page_size=page_size,
            total_pages=total_pages,
        )

    groups = ranked_employers(db, matches=tuple(matches))
    full_query = (
        db.query(Company, func.count().over().label("total"))
        .join(groups, Company.id == groups.c.company_id)
        .options(*company_profile_options(db))
    )
    pending = groups.c.missing == 1
    if effective_status == "all":
        ordering = (case((pending, 0), else_=1), *ordering)
    else:
        full_query = full_query.filter(pending if effective_status == "pending" else ~pending)
    full_rows = full_query.order_by(*ordering).offset(current_offset).limit(page_size).all()
    companies = [row[0] for row in full_rows]
    if full_rows:
        total = int(full_rows[0].total)
    elif current_offset:
        count_query = db.query(func.count()).select_from(groups)
        if effective_status != "all":
            count_query = count_query.filter(
                pending if effective_status == "pending" else ~pending
            )
        total = int(count_query.scalar() or 0)
    else:
        total = 0
    total_pages = (total + page_size - 1) // page_size if total else 0

    page_metadata = {
        "total": total,
        "page": page,
        "page_size": page_size,
        "total_pages": total_pages,
    }
    product_payloads = JobIntelligenceProductReadModel(db).get_company_details(
        [cast(UUID, company.id) for company in companies]
    )
    canonical_payloads = _build_company_canonical_payloads(db, companies)
    return CompanyListResponse(
        items=[
            _company_product_response(
                db,
                company,
                product_payload=product_payloads[cast(UUID, company.id)],
                canonical_payload=canonical_payloads.get(cast(UUID, company.id), {}),
            )
            for company in companies
        ],
        **page_metadata,
    )


@router.get("/{company_id}", response_model=CompanyProductSchema)
def get_company(company_id: UUID, db: Session = Depends(get_db)):
    """Get a specific company by ID."""
    company = db.query(Company).options(*company_profile_options(db)).filter(
        Company.id == company_id, Company.is_deleted.is_(False)
    ).first()
    if not company:
        raise HTTPException(status_code=404, detail="Company not found")
    return _company_product_response(db, company)


@router.patch("/{company_id}/classification", response_model=CompanyProductSchema)
def update_company_classification(
    company_id: UUID,
    payload: CompanyClassificationUpdateSchema,
    db: Session = Depends(get_db),
):
    """Apply an immediate operator override for employer_kind and/or primary_industry_code."""
    fields_set = payload.model_fields_set
    if not (fields_set & {"employer_kind", "primary_industry_code"}):
        raise HTTPException(
            status_code=422,
            detail="At least one of employer_kind or primary_industry_code is required",
        )
    if "employer_kind" in fields_set and payload.employer_kind is None:
        raise HTTPException(
            status_code=422,
            detail="employer_kind must be 'direct' or 'agency'",
        )

    # Verify an active Company exists BEFORE mutating/committing canonical employer state.
    target_company = (
        db.query(Company.id)
        .filter(Company.id == company_id, Company.is_deleted.is_(False))
        .first()
    )
    if target_company is None:
        target_company = (
            db.query(Company.id)
            .filter(
                Company.canonical_employer_id == company_id,
                Company.is_deleted.is_(False),
            )
            .first()
        )
    if target_company is None:
        raise HTTPException(status_code=404, detail="Company not found")

    try:
        _employer, company = update_employer_classification(
            db,
            company_id_or_canonical_id=company_id,
            employer_kind=(
                payload.employer_kind
                if "employer_kind" in fields_set
                else _CANONICAL_UNSET
            ),
            primary_industry_code=(
                payload.primary_industry_code
                if "primary_industry_code" in fields_set
                else _CANONICAL_UNSET
            ),
            operator_override=True,
            trigger_search_sync=True,
        )
    except LookupError as exc:
        db.rollback()
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ValueError as exc:
        db.rollback()
        raise HTTPException(status_code=422, detail=str(exc)) from exc

    if company is None:
        raise HTTPException(status_code=404, detail="Company not found")
    return _company_product_response(db, company)


@router.post("", response_model=CompanySchema)
def create_company(company: CompanyCreateSchema, db: Session = Depends(get_db)):
    """Create a new company.

    The company_id field is optional; when omitted the server
    auto-generates one (manual:<uuid>).
    """
    company_id = company.company_id or f"manual:{uuid.uuid4()}"
    # Check if company already exists
    existing = db.query(Company).filter(
        Company.company_id == company_id
    ).first()
    if existing:
        raise HTTPException(status_code=400, detail="Company already exists")

    try:
        db_company = Company(
            company_id=company_id,
            source_site="manual",
            source_company_id=company_id,
            **company.model_dump(exclude={"company_id"}),
        )
        db.add(db_company)
        db.flush()
        resolve_or_create_canonical_employer(db, db_company, auto_commit=False)
        db.commit()
        db.refresh(db_company)
        return db_company
    except IntegrityError as exc:
        db.rollback()
        raise HTTPException(status_code=409, detail="Company already exists") from exc
    except Exception:
        db.rollback()
        raise


@router.post("/{company_id}/enrich-description", response_model=CompanyEnrichmentResult)
async def enrich_company_description(
    company_id: UUID,
    force: bool = Query(False),
    db: Session = Depends(get_db),
):
    """Generate a concise AI description for a company."""
    company = await run_sync_step(_prepare_direct_company, db, company_id)
    service = await run_in_threadpool(CompanyEnrichmentService)
    return await service.enrich_company_description(company, db, force=force)


@router.post("/enrich-descriptions", response_model=CompanyBatchEnrichmentResponse)
async def batch_enrich_company_descriptions(
    payload: CompanyBatchEnrichmentRequest = Body(...),
    db: Session = Depends(get_db),
):
    """Generate concise AI descriptions for multiple companies in a single request."""
    import inspect
    from app.search.meilisearch_service import BatchedMeilisearchSyncBuffer

    pending_companies = await run_sync_step(_prepare_batch_companies, db, payload.company_ids)
    service = await run_in_threadpool(CompanyEnrichmentService)
    try:
        sig = inspect.signature(service.enrich_company_descriptions)
        supports_buffer = "meilisearch_sync_buffer" in sig.parameters
    except (TypeError, ValueError):
        supports_buffer = False
    if supports_buffer and len(pending_companies) > 1:
        sync_buffer = BatchedMeilisearchSyncBuffer(batch_size=50)
        try:
            return await service.enrich_company_descriptions(
                pending_companies, db, meilisearch_sync_buffer=sync_buffer
            )
        finally:
            await run_sync_step(sync_buffer.flush)
    return await service.enrich_company_descriptions(pending_companies, db)


def _ensure_legacy_company_ready():
    try:
        ensure_profile_runtime_ready("companies")
    except ProfileRuntimeNotReadyError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


def _prepare_direct_company(db, company_id):
    _ensure_legacy_company_ready()
    company = db.query(Company).filter(
        Company.id == company_id, Company.is_deleted.is_(False),
    ).first()
    if not company:
        raise HTTPException(status_code=404, detail="Company not found")
    return company


def _prepare_batch_companies(db, requested_ids):
    _ensure_legacy_company_ready()
    companies = (
        db.query(Company)
        .options(*company_profile_options(db))
        .filter(
            Company.id.in_(requested_ids),
            Company.is_deleted.is_(False),
        )
        .all()
    )
    company_map = {company.id: company for company in companies}
    ordered_companies = [company_map[company_id] for company_id in requested_ids if company_id in company_map]

    if len(ordered_companies) != len(requested_ids):
        raise HTTPException(status_code=404, detail="One or more companies were not found")

    pending: dict[UUID, Company] = {}
    for company in ordered_companies:
        if not has_company_description(effective_company_description(company)):
            pending.setdefault(company.canonical_employer_id or company.id, company)
    return list(pending.values())
