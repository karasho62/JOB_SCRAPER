"""
AI Enrichment API Endpoints
"""

import asyncio
import logging
from typing import Any, Literal, Optional, TypedDict
from uuid import UUID

from fastapi import APIRouter, Body, Depends, HTTPException, Query
from sqlalchemy import func
from sqlalchemy.orm import Session, joinedload
from pydantic import BaseModel, ConfigDict, Field, model_validator
from app.api.query_limits import POSTGRESQL_MAX_LIMIT, query_page_offset
from app.database import SessionLocal, get_db
from app.models.enrichment_run import EnrichmentRun, EnrichmentRunItem
from app.workflows.prefect_runtime import build_prefect_flow_run_url
from app.models.job import Job
from app.models.source_job_attributes import (
    JobSourceClassificationPath,
    JobSourceClassificationPathNode,
)
from app.schemas.job_intelligence import PendingSelectionScopeSchema
from app.services import job_automation
from app.services.enrichment_run_service import (
    ActiveEnrichmentRunError,
    EnrichmentRunService,
    PendingJobFilters,
)
from app.services.ai_runtime_settings_service import (
    AIRuntimeSettingsService,
    ensure_profile_runtime_ready,
    ProfileRuntimeNotReadyError,
)
from app.services.job_detail_read_service import compose_current_job_detail
from app.services.ai_exclusion_summary import ExcludedDetail, derive_excluded_summary

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/api/ai", tags=["ai"])
ACTIVE_AI_RUN_STATUSES = {"pending", "running", "stopping"}
MAX_PENDING_RUN_LIMIT = 10000
BATCH_CAPABLE_LLM_PROVIDERS = frozenset({"gemini", "anthropic", "claude", "mock"})


class EnrichRequest(BaseModel):
    limit: int = Field(default=100, ge=1, le=MAX_PENDING_RUN_LIMIT)
    all_pending_acknowledged: bool = False
    execution_mode: Literal["interactive", "batch"] = "interactive"
    job_id: Optional[UUID] = None
    job_ids: Optional[list[UUID]] = None

    @model_validator(mode="after")
    def require_acknowledgement(self):
        combined: list[UUID] = []
        seen: set[UUID] = set()
        if self.job_id is not None:
            combined.append(self.job_id)
            seen.add(self.job_id)
        for candidate in self.job_ids or ():
            if candidate not in seen:
                seen.add(candidate)
                combined.append(candidate)
        self.job_ids = combined or None
        if not self.job_ids and not self.all_pending_acknowledged:
            raise ValueError("all_pending_acknowledged must be true")
        return self


class SingleJobEnrichRequest(BaseModel):
    execution_mode: Literal["interactive", "batch"] = "interactive"


PendingFiltersRequest = PendingSelectionScopeSchema


class PendingSelectionRequest(BaseModel):
    filters: PendingFiltersRequest = Field(default_factory=PendingFiltersRequest)
    limit: int = Field(default=100, ge=1, le=MAX_PENDING_RUN_LIMIT)
    all_pending_acknowledged: bool = False

    @model_validator(mode="after")
    def validate_scope(self):
        service_filters = self.filters.to_service_filters()
        if not service_filters.has_constraints and not self.all_pending_acknowledged:
            raise ValueError(
                "Select at least one filter or acknowledge running all pending jobs"
            )
        return self


class CreateRunRequest(BaseModel):
    filters: PendingFiltersRequest = Field(default_factory=PendingFiltersRequest)
    limit: int = Field(default=100, ge=1, le=MAX_PENDING_RUN_LIMIT)
    all_pending_acknowledged: bool = False
    execution_mode: Literal["interactive", "batch"] = "interactive"

    @model_validator(mode="after")
    def validate_scope(self):
        PendingSelectionRequest(
            filters=self.filters,
            limit=self.limit,
            all_pending_acknowledged=self.all_pending_acknowledged,
        )
        return self


class AIExcludedDetailCompactResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    source_classification_id: str | None = None
    source_classification_name: str | None = None
    count: int
    reason: str


class AIExcludedDetailWithJobsResponse(AIExcludedDetailCompactResponse):
    job_ids: list[str]


class AIPendingGateProgressResponse(BaseModel):
    emitted_items: int
    settled_items: int


class AIEnrichmentRunCompactResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: str
    source_type: str
    trigger_crawl_job_id: str | None = None
    status: str
    total_items: int
    pending_items: int
    completed_items: int
    failed_items: int
    cancelled_items: int = 0
    excluded_items: int = 0
    excluded_details: list[
        AIExcludedDetailWithJobsResponse | AIExcludedDetailCompactResponse
    ] = Field(default_factory=list)
    started_at: str | None = None
    completed_at: str | None = None
    created_at: str | None = None
    stop_requested_at: str | None = None
    current_job_title: str | None = None
    latest_started_job_title: str | None = None
    in_progress_items: int = 0
    last_failed_job_title: str | None = None
    pending_gate_reason: str | None = None
    pending_gate_progress: AIPendingGateProgressResponse | None = None
    pending_gate_crawl_job_status: str | None = None
    execution_mode: str = "interactive"
    provider_batch_id: str | None = None
    prefect_flow_run_id: str | None = None
    prefect_ui_url: str | None = None
    error_message: str | None = None


class AIEnrichmentRunWithJobIdsResponse(AIEnrichmentRunCompactResponse):
    job_ids: list[str]


AIEnrichmentRunPayload = AIEnrichmentRunWithJobIdsResponse | AIEnrichmentRunCompactResponse


class AIEnrichNoJobsResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    task_id: None = None
    run_id: None = None
    status: Literal["no_jobs"] = "no_jobs"


class AIEnrichQueuedResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    task_id: str
    run_id: str
    status: str
    run_status: str
    execution_mode: str
    prefect_flow_run_id: str | None = None
    prefect_ui_url: str | None = None
    total_items: int
    excluded_items: int


class AISingleJobEnrichNoJobsResponse(AIEnrichNoJobsResponse):
    job_id: str


class AISingleJobEnrichQueuedResponse(AIEnrichQueuedResponse):
    job_id: str


class AIEnrichmentRunStatusCompactResponse(AIEnrichmentRunCompactResponse):
    progress: int
    total: int


class AIEnrichmentRunStatusWithJobIdsResponse(AIEnrichmentRunWithJobIdsResponse):
    progress: int
    total: int


class AIOverviewResponse(BaseModel):
    total_jobs: int
    enriched_jobs: int
    eligible_enriched_jobs: int
    ai_eligible_jobs: int
    ineligible_jobs: int
    pending_jobs: int
    manual_pending_jobs: int
    needs_job_description: int
    running_runs: int
    active_runs: int
    failed_jobs: int
    failed_items: int
    last_completed_run: AIEnrichmentRunPayload | None = None


class AIPendingNodeResponse(BaseModel):
    id: str
    name: str
    source_position: int


class AIPendingClassificationPathResponse(BaseModel):
    nodes: list[AIPendingNodeResponse]


class AIPendingSubclassificationOptionResponse(BaseModel):
    id: str
    source_site: str
    name: str
    breadcrumb: str


class AIPendingClassificationResponse(BaseModel):
    id: str
    source_site: str
    name: str
    subclassifications: list[str]
    subclassification_options: list[AIPendingSubclassificationOptionResponse]


class AIPendingSourceOptionResponse(BaseModel):
    source_site: str
    classification_paths: list[AIPendingClassificationPathResponse]
    classifications: list[AIPendingClassificationResponse]


class AIPendingFilterOptionsResponse(BaseModel):
    sources: list[AIPendingSourceOptionResponse]


class AIPendingPreviewResponse(BaseModel):
    matching_pending_count: int
    selected_item_count: int
    effective_item_count: int
    excluded_item_count: int
    excluded_items: list[dict[str, Any]]
    filters: dict[str, Any]
    all_pending_acknowledgement_required: bool


class AICreateRunEmptyResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    status: Literal["empty"] = "empty"
    run: None = None


class AICreateRunCreatedCompactResponse(AIEnrichmentRunCompactResponse):
    execution_dispatched: bool
    execution_result: str


class AICreateRunCreatedWithJobIdsResponse(AIEnrichmentRunWithJobIdsResponse):
    execution_dispatched: bool
    execution_result: str


class AIEnrichmentRunsListResponse(BaseModel):
    runs: list[AIEnrichmentRunPayload]


class AIEnrichmentRunItemResponse(BaseModel):
    id: str
    run_id: str
    job_id: str
    position: int
    status: str
    started_at: str | None = None
    completed_at: str | None = None
    created_at: str | None = None
    error_message: str | None = None
    error_code: str | None = None
    attempt_count: int = 0


class AIEnrichmentRunItemsListResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    items: list[AIEnrichmentRunItemResponse]


class AIEnrichmentRunItemsPageResponse(AIEnrichmentRunItemsListResponse):
    total: int
    page: int
    page_size: int
    total_pages: int


class AIStatsResponse(BaseModel):
    total_jobs: int
    enriched_jobs: int
    eligible_enriched_jobs: int
    ai_eligible_jobs: int
    ineligible_jobs: int
    pending_jobs: int
    enrichment_rate: float


def _derive_last_failed_job_titles(
    db: Session, run_ids: list[str]
) -> dict[str, Optional[str]]:
    if not run_ids:
        return {}

    latest_failed_items = (
        db.query(
            EnrichmentRunItem.run_id.label("run_id"),
            Job.title.label("job_title"),
            func.row_number()
            .over(
                partition_by=EnrichmentRunItem.run_id,
                order_by=(
                    EnrichmentRunItem.completed_at.desc(),
                    EnrichmentRunItem.position.desc(),
                    EnrichmentRunItem.id.desc(),
                ),
            )
            .label("row_number"),
        )
        .join(Job, Job.id == EnrichmentRunItem.job_id)
        .filter(
            EnrichmentRunItem.run_id.in_(run_ids),
            EnrichmentRunItem.status == "failed",
        )
        .subquery()
    )
    rows = (
        db.query(
            latest_failed_items.c.run_id,
            latest_failed_items.c.job_title,
        )
        .filter(latest_failed_items.c.row_number == 1)
        .all()
    )
    return {str(run_id): job_title for run_id, job_title in rows}


def _derive_last_failed_job_title(db: Session, run_id: str) -> Optional[str]:
    return _derive_last_failed_job_titles(db, [run_id]).get(run_id)


def _derive_excluded_details(
    db: Session,
    run_ids: list[str],
    *,
    include_excluded_job_ids: bool = True,
) -> dict[str, list[ExcludedDetail]]:
    """Group excluded items by source category and preflight reason."""
    if not include_excluded_job_ids:
        return derive_excluded_summary(db, run_ids)
    if not run_ids:
        return {}

    grouped: dict[tuple[str, str | None, str | None, str], ExcludedDetail] = {}
    rows = (
        db.query(
            EnrichmentRunItem.run_id,
            EnrichmentRunItem.job_id,
            Job.source_classification_id,
            Job.source_classification_name,
            EnrichmentRunItem.error_message,
        )
        .join(Job, Job.id == EnrichmentRunItem.job_id)
        .filter(
            EnrichmentRunItem.run_id.in_(run_ids),
            EnrichmentRunItem.status == "excluded",
        )
        .order_by(
            EnrichmentRunItem.run_id.asc(),
            EnrichmentRunItem.position.asc(),
            EnrichmentRunItem.id.asc(),
        )
        .all()
    )
    if not rows:
        return {}
    root_rows = (
        db.query(
            JobSourceClassificationPath.job_id,
            JobSourceClassificationPathNode.source_classification_id,
            JobSourceClassificationPathNode.label,
        )
        .join(
            JobSourceClassificationPathNode,
            JobSourceClassificationPathNode.path_id == JobSourceClassificationPath.id,
        )
        .filter(
            JobSourceClassificationPath.job_id.in_(
                [job_id for _run_id, job_id, _source_id, _source_name, _error in rows]
            ),
            JobSourceClassificationPathNode.source_position == 0,
        )
        .order_by(
            JobSourceClassificationPath.job_id.asc(),
            JobSourceClassificationPath.source_order.asc(),
            JobSourceClassificationPath.id.asc(),
        )
        .all()
    )
    authoritative_categories: dict[str, tuple[str | None, str | None]] = {}
    for job_id, source_id, source_name in root_rows:
        authoritative_categories.setdefault(
            str(job_id),
            (
                str(source_id).strip() if source_id is not None else None,
                str(source_name).strip() if source_name is not None else None,
            ),
        )
    for run_id, job_id, source_id, source_name, error_message in rows:
        authoritative_id, authoritative_name = authoritative_categories.get(
            str(job_id),
            (None, None),
        )
        normalized_source_id = (
            authoritative_id
            or (str(source_id).strip() if source_id is not None else None)
            or None
        )
        normalized_source_name = (
            authoritative_name
            or (str(source_name).strip() if source_name is not None else None)
            or None
        )
        reason = str(error_message or "job_enrichment_not_supported")
        key = (str(run_id), normalized_source_id, normalized_source_name, reason)
        group = grouped.setdefault(
            key,
            {
                "source_classification_id": normalized_source_id,
                "source_classification_name": normalized_source_name,
                "count": 0,
                "reason": reason,
                "job_ids": [],
            },
        )
        group["count"] = int(group["count"]) + 1
        group["job_ids"].append(str(job_id))

    details: dict[str, list[ExcludedDetail]] = {}
    for (run_id, _source_id, _source_name, _reason), detail in grouped.items():
        details.setdefault(run_id, []).append(detail)
    return details


def _serialize_run(
    run: EnrichmentRun,
    db: Optional[Session] = None,
    *,
    include_job_ids: bool = True,
    last_failed_job_titles: Optional[dict[str, Optional[str]]] = None,
    pending_gate: Optional[dict[str, object]] = None,
    excluded_details: Optional[list[ExcludedDetail]] = None,
) -> dict:
    in_progress_items = (
        max(
            int(run.total_items or 0)
            - int(run.pending_items or 0)
            - int(run.completed_items or 0)
            - int(run.failed_items or 0)
            - int(getattr(run, "cancelled_items", 0) or 0)
            - int(getattr(run, "excluded_items", 0) or 0),
            0,
        )
        if str(run.status or "").lower() in ACTIVE_AI_RUN_STATUSES
        else 0
    )
    run_key = str(run.id or "")
    failed_items = int(run.failed_items or 0)
    resolved_failed_title = None
    if failed_items > 0:
        if last_failed_job_titles is not None:
            resolved_failed_title = last_failed_job_titles.get(run_key)
        elif db is not None and run_key:
            resolved_failed_title = _derive_last_failed_job_title(db, run_key)
    stop_requested_at = getattr(run, "stop_requested_at", None)
    payload = {
        "id": run.id,
        "source_type": run.source_type,
        "trigger_crawl_job_id": str(run.trigger_crawl_job_id)
        if getattr(run, "trigger_crawl_job_id", None)
        else None,
        "status": run.status,
        "total_items": run.total_items,
        "pending_items": run.pending_items,
        "completed_items": run.completed_items,
        "failed_items": run.failed_items,
        "cancelled_items": int(getattr(run, "cancelled_items", 0) or 0),
        "excluded_items": int(getattr(run, "excluded_items", 0) or 0),
        "excluded_details": excluded_details or [],
        "started_at": run.started_at.isoformat() if run.started_at else None,
        "completed_at": run.completed_at.isoformat() if run.completed_at else None,
        "created_at": run.created_at.isoformat() if run.created_at else None,
        "stop_requested_at": (
            stop_requested_at.isoformat() if stop_requested_at is not None else None
        ),
        "current_job_title": getattr(run, "current_job_title", None),
        "latest_started_job_title": getattr(run, "current_job_title", None),
        "in_progress_items": in_progress_items,
        "last_failed_job_title": resolved_failed_title,
        "pending_gate_reason": (pending_gate or {}).get("reason"),
        "pending_gate_progress": (
            {
                "emitted_items": pending_gate["emitted_items"],
                "settled_items": pending_gate["settled_items"],
            }
            if pending_gate
            and "emitted_items" in pending_gate
            and "settled_items" in pending_gate
            else None
        ),
        "pending_gate_crawl_job_status": (pending_gate or {}).get("crawl_job_status"),
        "execution_mode": getattr(run, "execution_mode", "interactive") or "interactive",
        "provider_batch_id": getattr(run, "provider_batch_id", None),
        "prefect_flow_run_id": getattr(run, "prefect_flow_run_id", None),
        "prefect_ui_url": build_prefect_flow_run_url(
            getattr(run, "prefect_flow_run_id", None)
        ),
        "error_message": run.error_message,
    }
    if include_job_ids:
        payload["job_ids"] = list(run.job_ids or [])
    return payload


def _serialize_runs(
    runs: list[EnrichmentRun],
    db: Optional[Session] = None,
    *,
    include_job_ids: bool = True,
    include_excluded_job_ids: bool = True,
) -> list[dict]:
    if not runs:
        return []
    failed_title_map: Optional[dict[str, Optional[str]]] = None
    excluded_details_map: dict[str, list[ExcludedDetail]] = {}
    pending_gate_map: dict[str, dict[str, object] | None] = {}
    if db is not None:
        failed_run_ids = [
            str(run.id)
            for run in runs
            if run.id is not None and int(getattr(run, "failed_items", 0) or 0) > 0
        ]
        failed_title_map = _derive_last_failed_job_titles(db, failed_run_ids)
        excluded_run_ids = [
            str(run.id)
            for run in runs
            if run.id is not None
            and not (
                type(getattr(run, "excluded_items", None)) is int
                and run.excluded_items == 0
            )
        ]
        if excluded_run_ids:
            excluded_details_map = _derive_excluded_details(
                db,
                excluded_run_ids,
                include_excluded_job_ids=include_excluded_job_ids,
            )
        pending_gate_map = EnrichmentRunService(db).describe_pending_gates(runs)
    return [
        _serialize_run(
            run,
            db,
            include_job_ids=include_job_ids,
            last_failed_job_titles=failed_title_map,
            pending_gate=pending_gate_map.get(str(run.id or "")),
            excluded_details=excluded_details_map.get(str(run.id or "")),
        )
        for run in runs
    ]


def _serialize_single_run(
    run: EnrichmentRun,
    db: Optional[Session] = None,
    *,
    include_job_ids: bool = True,
    include_excluded_job_ids: bool = True,
) -> dict:
    return _serialize_runs(
        [run],
        db,
        include_job_ids=include_job_ids,
        include_excluded_job_ids=include_excluded_job_ids,
    )[0]


def _serialize_item(item: EnrichmentRunItem) -> dict:
    return {
        "id": item.id,
        "run_id": item.run_id,
        "job_id": str(item.job_id),
        "position": item.position,
        "status": item.status,
        "started_at": item.started_at.isoformat() if item.started_at else None,
        "completed_at": item.completed_at.isoformat() if item.completed_at else None,
        "created_at": item.created_at.isoformat() if item.created_at else None,
        "error_message": item.error_message,
        "error_code": getattr(item, "error_code", None),
        "attempt_count": int(getattr(item, "attempt_count", 0) or 0),
    }


def _publish_run_request(
    db: Session,
    *,
    service: EnrichmentRunService,
    run_id: str,
    source_service: str = "ai-api",
) -> bool:
    # A worker may start as soon as Prefect accepts the request.
    db.commit()
    return service.request_run_execution(run_id, source_service=source_service)


def _run_execution_result(run: EnrichmentRun, requested: bool) -> str:
    if requested:
        return "queued"
    if int(run.total_items or 0) > 0 and int(
        getattr(run, "excluded_items", 0) or 0
    ) == int(run.total_items or 0):
        return "no_supported_items"
    return "not_dispatched"


async def _wait_for_terminal_run(run_id: str) -> EnrichmentRun:
    """Wait for internal synchronous workflows such as manual job creation."""
    while True:
        wait_db = SessionLocal()
        try:
            run = EnrichmentRunService(wait_db).get_run(run_id)
            if run is None:
                raise HTTPException(status_code=404, detail="Run not found")
            if str(run.status or "").lower() not in ACTIVE_AI_RUN_STATUSES:
                return run
        finally:
            wait_db.close()
        await asyncio.sleep(0.1)


def _load_job_snapshot(job_id: UUID) -> dict:
    """Load the enriched job projection for the internal manual-job workflow."""
    snapshot_db = SessionLocal()
    try:
        job = (
            snapshot_db.query(Job)
            .options(
                joinedload(Job.company),
            )
            .filter(Job.id == job_id, Job.is_deleted.is_(False))
            .first()
        )
        if job is None:
            raise HTTPException(status_code=404, detail="Job not found")
        return compose_current_job_detail(snapshot_db, job).model_dump(mode="json")
    finally:
        snapshot_db.close()


def _active_run_conflict(exc: ActiveEnrichmentRunError) -> HTTPException:
    return HTTPException(
        status_code=409,
        detail={"code": "active_run_exists", "run_id": exc.run_id},
    )


def _normalized_pending_payload(request: PendingSelectionRequest) -> dict:
    return request.filters.model_dump(mode="json")


def _validate_batch_execution_mode(
    execution_mode: str,
    effective: object,
    db: Session,
) -> None:
    if str(execution_mode or "").strip().lower() != "batch":
        return
    resolved_effective = effective
    if resolved_effective is None:
        resolved_effective = AIRuntimeSettingsService(db).get_effective_settings("jobs")
    provider = (
        str(getattr(resolved_effective, "llm_provider", None) or "").strip().lower()
    )
    if provider not in BATCH_CAPABLE_LLM_PROVIDERS:
        raise HTTPException(
            status_code=409,
            detail=(
                f"Provider '{provider or 'unconfigured'}' does not support "
                "Batch API execution; switch to Gemini, Anthropic, or Interactive mode."
            ),
        )


@router.post("/enrich", response_model=AIEnrichQueuedResponse | AIEnrichNoJobsResponse)
def start_enrichment(
    request: EnrichRequest,
    db: Session = Depends(get_db),
):
    """Start batch or targeted single/multi-job AI enrichment."""
    try:
        effective = ensure_profile_runtime_ready("jobs")
    except ProfileRuntimeNotReadyError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    _validate_batch_execution_mode(request.execution_mode, effective, db)

    service = EnrichmentRunService(db)
    filters = PendingJobFilters(
        job_ids=tuple(str(jid) for jid in (request.job_ids or ()))
    )
    effective_limit = len(request.job_ids) if request.job_ids else request.limit
    try:
        run = service.create_manual_pending_run(
            limit=effective_limit,
            filters=filters,
            execution_mode=request.execution_mode,
        )
    except ActiveEnrichmentRunError as exc:
        raise _active_run_conflict(exc) from exc
    if run is None:
        return {"task_id": None, "run_id": None, "status": "no_jobs"}

    requested = _publish_run_request(db, service=service, run_id=str(run.id))
    db.refresh(run)
    return {
        "task_id": run.id,
        "run_id": run.id,
        "status": _run_execution_result(run, requested),
        "run_status": run.status,
        "execution_mode": getattr(run, "execution_mode", "interactive") or "interactive",
        "prefect_flow_run_id": getattr(run, "prefect_flow_run_id", None),
        "prefect_ui_url": build_prefect_flow_run_url(
            getattr(run, "prefect_flow_run_id", None)
        ),
        "total_items": int(run.total_items or 0),
        "excluded_items": int(getattr(run, "excluded_items", 0) or 0),
    }


@router.post(
    "/jobs/{job_id}/enrich",
    response_model=AISingleJobEnrichQueuedResponse | AISingleJobEnrichNoJobsResponse,
)
def start_single_job_enrichment(
    job_id: UUID,
    request: SingleJobEnrichRequest | None = Body(default=None),
    db: Session = Depends(get_db),
):
    """Start AI enrichment targeting one specific job."""
    execution_mode = request.execution_mode if request is not None else "interactive"
    try:
        effective = ensure_profile_runtime_ready("jobs")
    except ProfileRuntimeNotReadyError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    _validate_batch_execution_mode(execution_mode, effective, db)

    exists = (
        db.query(Job.id)
        .filter(Job.id == job_id, Job.is_deleted.is_(False))
        .one_or_none()
    )
    if exists is None:
        raise HTTPException(status_code=404, detail="Job not found")

    service = EnrichmentRunService(db)
    try:
        run = service.create_manual_pending_run(
            limit=1,
            filters=PendingJobFilters(job_ids=(str(job_id),)),
            execution_mode=execution_mode,
        )
    except ActiveEnrichmentRunError as exc:
        raise _active_run_conflict(exc) from exc
    if run is None:
        return {
            "task_id": None,
            "run_id": None,
            "job_id": str(job_id),
            "status": "no_jobs",
        }

    requested = _publish_run_request(db, service=service, run_id=str(run.id))
    db.refresh(run)
    return {
        "task_id": run.id,
        "run_id": run.id,
        "job_id": str(job_id),
        "status": _run_execution_result(run, requested),
        "run_status": run.status,
        "execution_mode": getattr(run, "execution_mode", "interactive") or "interactive",
        "prefect_flow_run_id": getattr(run, "prefect_flow_run_id", None),
        "prefect_ui_url": build_prefect_flow_run_url(
            getattr(run, "prefect_flow_run_id", None)
        ),
        "total_items": int(run.total_items or 0),
        "excluded_items": int(getattr(run, "excluded_items", 0) or 0),
    }


@router.get(
    "/status/{task_id}",
    response_model=AIEnrichmentRunStatusWithJobIdsResponse | AIEnrichmentRunStatusCompactResponse,
)
def get_enrichment_status(task_id: str, db: Session = Depends(get_db)):
    """Get status of an enrichment task."""
    run = EnrichmentRunService(db).get_run(task_id)
    if run is None:
        raise HTTPException(status_code=404, detail="Task not found")
    payload = _serialize_single_run(run, db)
    payload["progress"] = (
        int(run.completed_items or 0)
        + int(run.failed_items or 0)
        + int(getattr(run, "cancelled_items", 0) or 0)
        + int(getattr(run, "excluded_items", 0) or 0)
    )
    payload["total"] = run.total_items
    return payload


@router.get("/overview", response_model=AIOverviewResponse)
def get_ai_overview(
    include_excluded_job_ids: bool = Query(True),
    db: Session = Depends(get_db),
):
    """Get AI enrichment overview and run summary."""
    overview = EnrichmentRunService(db).get_overview(include_job_ids=False)
    return {
        "total_jobs": overview["total_jobs"],
        "enriched_jobs": overview["enriched_jobs"],
        "eligible_enriched_jobs": overview["eligible_enriched_jobs"],
        "ai_eligible_jobs": overview["ai_eligible_jobs"],
        "ineligible_jobs": overview["ineligible_jobs"],
        "pending_jobs": overview["pending_jobs"],
        "manual_pending_jobs": overview["manual_pending_jobs"],
        "needs_job_description": overview["needs_job_description"],
        "running_runs": overview["running_runs"],
        "active_runs": overview["active_runs"],
        "failed_jobs": overview["failed_jobs"],
        "failed_items": overview["failed_items"],
        "last_completed_run": (
            _serialize_single_run(
                overview["last_completed_run"],
                db,
                include_job_ids=False,
                include_excluded_job_ids=include_excluded_job_ids,
            )
            if overview["last_completed_run"] is not None
            else None
        ),
    }


class _FilterOptionNode(TypedDict):
    id: str
    name: str
    source_position: int


class _FilterOptionPath(TypedDict):
    nodes: list[_FilterOptionNode]


class _FilterOptionSubclassification(TypedDict):
    id: str
    source_site: str
    name: str
    breadcrumb: str


class _FilterOptionClassification(TypedDict):
    id: str
    source_site: str
    name: str
    subclassifications: set[str]
    subclassification_options: dict[str, _FilterOptionSubclassification]


class _FilterOptionSourceState(TypedDict):
    classification_paths: dict[tuple[str, ...], _FilterOptionPath]
    classifications: dict[str, _FilterOptionClassification]


@router.get("/pending/filter-options", response_model=AIPendingFilterOptionsResponse)
def get_pending_filter_options(db: Session = Depends(get_db)):
    """Return the current pending candidate hierarchy for local cascading filters."""
    rows = EnrichmentRunService(db).get_pending_filter_options()
    hierarchy: dict[str, _FilterOptionSourceState] = {}
    for row in rows:
        source = str(row.get("source_site") or "").strip().lower()
        if not source:
            continue
        source_state = hierarchy.setdefault(
            source,
            {"classification_paths": {}, "classifications": {}},
        )
        nodes = row.get("nodes")
        if not isinstance(nodes, list) or not nodes:
            continue

        normalized_nodes: list[_FilterOptionNode] = [
            {
                "id": str(node.get("source_classification_id") or "").strip(),
                "name": str(node.get("label") or "").strip(),
                "source_position": int(node.get("source_position") or 0),
            }
            for node in nodes
            if isinstance(node, dict)
            and str(node.get("source_classification_id") or "").strip()
            and str(node.get("label") or "").strip()
        ]
        normalized_nodes.sort(key=lambda node: node["source_position"])
        if not normalized_nodes or normalized_nodes[0]["source_position"] != 0:
            continue

        path_key = tuple(node["id"] for node in normalized_nodes)
        source_state["classification_paths"].setdefault(
            path_key,
            {"nodes": normalized_nodes},
        )

        root = normalized_nodes[0]
        classifications = source_state["classifications"]
        classification = classifications.setdefault(
            root["id"],
            {
                "id": root["id"],
                "source_site": source,
                "name": root["name"],
                "subclassifications": set(),
                "subclassification_options": {},
            },
        )
        for index, child in enumerate(normalized_nodes[1:], start=1):
            breadcrumb = " / ".join(
                node["name"] for node in normalized_nodes[: index + 1]
            )
            classification["subclassifications"].add(child["name"])
            classification["subclassification_options"].setdefault(
                child["id"],
                {
                    "id": child["id"],
                    "source_site": source,
                    "name": child["name"],
                    "breadcrumb": breadcrumb,
                },
            )

    return {
        "sources": [
            {
                "source_site": source,
                "classification_paths": sorted(
                    source_state["classification_paths"].values(),
                    key=lambda path: tuple(node["id"] for node in path["nodes"]),
                ),
                "classifications": [
                    {
                        "id": classification["id"],
                        "source_site": classification["source_site"],
                        "name": classification["name"],
                        "subclassifications": sorted(
                            classification["subclassifications"]
                        ),
                        "subclassification_options": sorted(
                            classification["subclassification_options"].values(),
                            key=lambda option: (
                                option["name"].casefold(),
                                option["id"],
                            ),
                        ),
                    }
                    for classification in sorted(
                        source_state["classifications"].values(),
                        key=lambda item: (
                            item["name"].casefold(),
                            item["id"],
                        ),
                    )
                ],
            }
            for source, source_state in sorted(hierarchy.items())
        ]
    }


@router.post("/pending/preview", response_model=AIPendingPreviewResponse)
def preview_pending_enrichment(
    request: PendingSelectionRequest,
    db: Session = Depends(get_db),
):
    """Preview the current filtered pending selection without reserving jobs."""
    filters = request.filters.to_service_filters()
    preview = EnrichmentRunService(db).preview_pending_jobs(
        filters=filters,
        limit=request.limit,
    )
    return {
        **preview,
        "filters": _normalized_pending_payload(request),
        "all_pending_acknowledgement_required": not filters.has_constraints,
    }


@router.post(
    "/runs",
    response_model=(
        AICreateRunCreatedWithJobIdsResponse
        | AICreateRunCreatedCompactResponse
        | AICreateRunEmptyResponse
    ),
)
def create_enrichment_run(
    request: CreateRunRequest,
    db: Session = Depends(get_db),
):
    """Create a persisted enrichment run."""
    try:
        effective = ensure_profile_runtime_ready("jobs")
    except ProfileRuntimeNotReadyError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    _validate_batch_execution_mode(request.execution_mode, effective, db)

    service = EnrichmentRunService(db)

    try:
        run = service.create_manual_pending_run(
            limit=request.limit,
            filters=request.filters.to_service_filters(),
            execution_mode=request.execution_mode,
        )
    except ActiveEnrichmentRunError as exc:
        raise _active_run_conflict(exc) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    if run is None:
        return {"status": "empty", "run": None}

    requested = _publish_run_request(db, service=service, run_id=str(run.id))
    db.refresh(run)
    payload = _serialize_single_run(run, db)
    payload["execution_dispatched"] = requested
    payload["execution_result"] = _run_execution_result(run, requested)
    return payload


@router.get("/runs", response_model=AIEnrichmentRunsListResponse)
def list_enrichment_runs(
    status: Optional[str] = None,
    source_type: Optional[str] = None,
    limit: Optional[int] = Query(None, ge=0, le=POSTGRESQL_MAX_LIMIT),
    monitor: bool = False,
    include_job_ids: bool = Query(True),
    include_excluded_job_ids: bool = Query(True),
    db: Session = Depends(get_db),
):
    """List persisted enrichment runs."""
    if not monitor and limit == 0:
        return {"runs": []}
    service = EnrichmentRunService(db)
    if monitor:
        runs = service.list_runs_for_monitor(include_job_ids=False)
    else:
        runs = service.list_runs(
            status=status,
            source_type=source_type,
            limit=limit,
            include_job_ids=include_job_ids,
        )
    return {
        "runs": _serialize_runs(
            runs,
            db,
            include_job_ids=include_job_ids and not monitor,
            include_excluded_job_ids=include_excluded_job_ids,
        )
    }


@router.get("/runs/{run_id}", response_model=AIEnrichmentRunPayload)
def get_enrichment_run(
    run_id: str,
    include_job_ids: bool = Query(True),
    include_excluded_job_ids: bool = Query(True),
    db: Session = Depends(get_db),
):
    """Get a persisted enrichment run by ID."""
    run = EnrichmentRunService(db).get_run(run_id, include_job_ids=include_job_ids)
    if run is None:
        raise HTTPException(status_code=404, detail="Run not found")
    return _serialize_single_run(
        run,
        db,
        include_job_ids=include_job_ids,
        include_excluded_job_ids=include_excluded_job_ids,
    )


@router.get(
    "/runs/{run_id}/items",
    response_model=AIEnrichmentRunItemsPageResponse | AIEnrichmentRunItemsListResponse,
)
def get_enrichment_run_items(
    run_id: str,
    status: Optional[str] = None,
    page: Optional[int] = Query(None, ge=1),
    page_size: int = Query(50, ge=1, le=100),
    db: Session = Depends(get_db),
):
    """Get items for a persisted enrichment run."""
    if page is not None:
        query_page_offset(page, page_size)
    service = EnrichmentRunService(db)
    if page is not None:
        result = service.list_run_item_page_or_none(
            run_id, page=page, page_size=page_size, status=status
        )
        if result is None:
            raise HTTPException(status_code=404, detail="Run not found")
        return {**result, "items": [_serialize_item(item) for item in result["items"]]}
    items = service.list_run_items_or_none(run_id, status=status)
    if items is None:
        raise HTTPException(status_code=404, detail="Run not found")
    return {"items": [_serialize_item(item) for item in items]}


@router.post("/runs/{run_id}/retry-failed", response_model=AIEnrichmentRunPayload)
def retry_failed_enrichment_run(
    run_id: str,
    db: Session = Depends(get_db),
):
    """Create a retry run from the failed items of a previous run."""
    try:
        effective = ensure_profile_runtime_ready("jobs")
    except ProfileRuntimeNotReadyError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc

    service = EnrichmentRunService(db)
    original = service.get_run(run_id)
    if original is None:
        raise HTTPException(status_code=404, detail="Run not found")
    _validate_batch_execution_mode(
        getattr(original, "execution_mode", "interactive") or "interactive",
        effective,
        db,
    )
    try:
        run = service.create_retry_run_from_failed_items(run_id)
    except ActiveEnrichmentRunError as exc:
        raise _active_run_conflict(exc) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    if run is None:
        raise HTTPException(status_code=404, detail="Run not found")
    _publish_run_request(db, service=service, run_id=str(run.id))
    db.refresh(run)
    return _serialize_single_run(run, db)


@router.post("/runs/{run_id}/stop", response_model=AIEnrichmentRunPayload)
def stop_enrichment_run(run_id: str, db: Session = Depends(get_db)):
    """Request cooperative stop and return the updated run projection."""
    service = EnrichmentRunService(db)
    run = service.request_stop(run_id)
    if run is None:
        raise HTTPException(status_code=404, detail="Run not found")
    db.commit()
    db.refresh(run)
    return _serialize_single_run(run, db)


@router.get("/stats", response_model=AIStatsResponse)
def get_ai_stats(db: Session = Depends(get_db)):
    """Get AI enrichment statistics in the legacy shape."""
    queue_counts = EnrichmentRunService(db).get_job_queue_counts()
    total = queue_counts["total_jobs"]
    enriched = queue_counts["enriched_jobs"]
    ai_eligible_jobs = queue_counts["ai_eligible_jobs"]
    return {
        "total_jobs": total,
        "enriched_jobs": enriched,
        "eligible_enriched_jobs": queue_counts["eligible_enriched_jobs"],
        "ai_eligible_jobs": ai_eligible_jobs,
        "ineligible_jobs": queue_counts["ineligible_jobs"],
        "pending_jobs": queue_counts["pending_jobs"],
        "enrichment_rate": round(
            queue_counts["eligible_enriched_jobs"] / ai_eligible_jobs * 100, 1
        )
        if ai_eligible_jobs > 0
        else 0,
    }


@router.get("/automation", response_model=job_automation.AutomationStatus)
def get_job_automation(db: Session = Depends(get_db)) -> job_automation.AutomationStatus:
    return job_automation.status(db)


def _change_job_automation(
    db: Session, change: job_automation.AutomationSettings | Literal["pause", "resume"],
) -> job_automation.AutomationStatus:
    try:
        result = job_automation.configure(db, change)
        db.commit()
        return result
    except job_automation.AutomationConflict as exc:
        db.rollback()
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@router.put("/automation", response_model=job_automation.AutomationStatus)
def configure_job_automation(
    settings: job_automation.AutomationSettings, db: Session = Depends(get_db),
) -> job_automation.AutomationStatus:
    return _change_job_automation(db, settings)


@router.post("/automation/{action}", response_model=job_automation.AutomationStatus)
def pause_or_resume_job_automation(
    action: Literal["pause", "resume"], db: Session = Depends(get_db),
) -> job_automation.AutomationStatus:
    return _change_job_automation(db, action)
