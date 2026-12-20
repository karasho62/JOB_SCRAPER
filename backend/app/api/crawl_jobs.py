from __future__ import annotations

import logging
from datetime import timedelta
from typing import Any, Literal, NoReturn, Sequence
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, status
from pydantic import BaseModel, Field
from sqlalchemy.orm import Session

from app.config import settings
from app.api.query_limits import query_page_offset
from app.crawl_control.task_control_board_contracts import (
    CrawlTaskDetailProjectionV1,
    DismissFailedAttentionRequestV1,
    DismissFailedAttentionResponseV1,
)
from app.crawl_control.errors import CrawlControlError
from app.crawl_control.failed_run_attention import FailedRunAttentionService
from app.crawl_control.task_control_board_service import (
    build_crawl_task_detail_projection,
)
from app.database import get_db
from app.repositories.crawl_job_repository import CrawlJobRepository
from app.repositories.crawl_job_listing_repository import CrawlJobListingRepository
from app.scraper.manual_action import (
    SOURCE_BROWSER_PROFILE_DIR_NAMES,
    ResumeStrategy,
    derive_source_browser_profile_path,
    normalize_manual_action_payload,
)
from app.scraper.browser_profile_recovery import (
    PROFILE_SCOPE_FIXED,
    PROFILE_SCOPE_FRESH,
    fresh_profile_path,
    is_fixed_profile,
    is_task_owned_profile,
    reset_profile,
)
from app.schemas.crawl_job import (
    CrawlJobEventsResponse,
    CrawlJobSchema,
    CrawlTaskListResponse,
)
from app.services.crawl_request_validation import normalize_source_site
from app.services.crawl_job_dispatch_service import CrawlJobDispatchService
from app.services.crawl_snapshots.snapshot_presenter import (
    build_crawl_task_snapshot_with_control_run,
    list_snapshot_context_events_by_job,
    preload_category_lookup_cache,
    preload_crawl_job_dispatch_plans,
)
from app.services.crawl_task_snapshot_service import build_crawl_task_snapshot
from app.services.source_sites import is_supported_source_site
from app.utils.time import utc_now

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/crawl-jobs", tags=["crawl-jobs"])

crawl_job_repository = CrawlJobRepository()
crawl_job_listing_repository = CrawlJobListingRepository()
dispatch_service = CrawlJobDispatchService()
failed_run_attention_service = FailedRunAttentionService()


_RESETTABLE_BROWSER_PROFILE_SOURCES = frozenset(SOURCE_BROWSER_PROFILE_DIR_NAMES)


def _resolve_source_browser_defaults(
    source_site: str | None,
) -> tuple[str | None, str | None]:
    normalized = str(source_site or "").strip().lower()
    if normalized == "offertoday":
        return (
            settings.offertoday_headed_browser_channel,
            settings.offertoday_headed_browser_user_data_dir,
        )
    if normalized in SOURCE_BROWSER_PROFILE_DIR_NAMES:
        return (
            settings.jobsdb_headed_browser_channel,
            derive_source_browser_profile_path(
                normalized,
                settings.jobsdb_headed_browser_user_data_dir,
            ),
        )
    return None, None


class ResumeCrawlJobRequest(BaseModel):
    expected_event_sequence: int | None = Field(default=None, ge=1)
    strategy: ResumeStrategy | None = None


class ListingBatchSummaryV1(BaseModel):
    crawl_job_id: str
    source_site: str
    status: str
    category_ids: list[str | int] = Field(default_factory=list)
    queued_at: str | None = None
    completed_at: str | None = None
    listings_staged: int = Field(ge=0)
    detail_pending: int = Field(ge=0)
    detail_running: int = Field(ge=0)
    detail_completed: int = Field(ge=0)
    detail_failed: int = Field(ge=0)
    detail_manual_action_required: int = Field(ge=0)
    detail_terminal_unavailable: int = Field(ge=0)
    detail_identity_conflict: int = Field(ge=0)


class ListingBatchListResponseV1(BaseModel):
    batches: list[ListingBatchSummaryV1]


class BrowserProfileResetResponseV1(BaseModel):
    status: Literal["reset"] = "reset"
    crawl_job_id: str
    profile_scope: str
    liveness: str
    removed_lock_markers: list[str]
    recreated: bool


def _resolve_crawl_mode_filter(crawl_mode: str | None) -> str | None:
    if crawl_mode is None:
        return None
    normalized = str(crawl_mode).strip().lower()
    if not normalized:
        return None
    if normalized not in {"headed", "headless"}:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="Unsupported crawl_mode",
        )
    return normalized


def _resolve_time_range_start(time_range: str):
    normalized = str(time_range or "all").strip().lower()
    now = utc_now()
    if normalized == "all":
        return None
    if normalized == "24h":
        return now - timedelta(hours=24)
    if normalized == "7d":
        return now - timedelta(days=7)
    if normalized == "30d":
        return now - timedelta(days=30)
    raise HTTPException(
        status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
        detail="Unsupported time_range",
    )


def _raise_action_http_error(exc: Exception) -> NoReturn:
    if isinstance(exc, CrawlControlError):
        raise HTTPException(
            status_code=(
                status.HTTP_404_NOT_FOUND
                if exc.code == "CRAWL_TASK_NOT_FOUND"
                else status.HTTP_409_CONFLICT
            ),
            detail=exc.to_detail(),
        ) from exc
    if isinstance(exc, ValueError):
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)
        ) from exc
    if isinstance(exc, RuntimeError):
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT, detail=str(exc)
        ) from exc
    raise exc


@router.get("/listing-batches", response_model=ListingBatchListResponseV1)
def list_listing_batches(
    source_site: str | None = None,
    category_id: str | None = None,
    detail_status: str | None = None,
    limit: int = Query(default=20, ge=1, le=100),
    db: Session = Depends(get_db),
):
    effective_source_site = normalize_source_site(source_site) if source_site else None
    if effective_source_site is not None and not is_supported_source_site(
        effective_source_site
    ):
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Unsupported source_site",
        )
    return {
        "batches": crawl_job_listing_repository.list_listing_batches(
            db,
            source_site=effective_source_site,
            category_id=category_id,
            detail_status=detail_status,
            limit=limit,
        )
    }


@router.get("/tasks", response_model=CrawlTaskListResponse)
def list_crawl_tasks(
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=10, ge=1, le=100),
    status: str | None = None,
    source_site: str | None = None,
    crawl_mode: str | None = None,
    time_range: str = Query(default="all"),
    db: Session = Depends(get_db),
):
    query_page_offset(page, page_size)
    updated_since = _resolve_time_range_start(time_range)
    normalized_source_site = normalize_source_site(source_site) if source_site else None
    normalized_crawl_mode = _resolve_crawl_mode_filter(crawl_mode)
    rows, total = crawl_job_repository.list_crawl_task_page(
        db,
        page=page,
        page_size=page_size,
        status=status,
        source_site=normalized_source_site,
        crawl_mode=normalized_crawl_mode,
        updated_since=updated_since,
    )
    preload_crawl_job_dispatch_plans(db, rows)
    crawl_job_ids = [row.id for row in rows]
    latest_events_by_job = crawl_job_repository.list_latest_events_for_jobs(
        db,
        crawl_job_ids=crawl_job_ids,
    )
    events_by_job = list_snapshot_context_events_by_job(
        db,
        repository=crawl_job_repository,
        crawl_jobs=rows,
        latest_events_by_job=latest_events_by_job,
    )
    now = utc_now()
    category_lookup_cache: dict[str, dict[str, str]] = {}
    preload_category_lookup_cache(
        db,
        crawl_jobs=rows,
        latest_events_by_job=latest_events_by_job,
        category_lookup_cache=category_lookup_cache,
    )
    items = [
        build_crawl_task_snapshot(
            row,
            latest_event=latest_events_by_job.get(row.id),
            now=now,
            events=events_by_job.get(row.id, []),
            category_lookup_cache=category_lookup_cache,
        )
        for row in rows
    ]
    return CrawlTaskListResponse(
        items=items,
        total=total,
        page=page,
        page_size=page_size,
        status=status,
        source_site=normalized_source_site,
        crawl_mode=normalized_crawl_mode,
        time_range=str(time_range or "all").strip().lower() or "all",
        refreshed_at=now.isoformat(),
    )


@router.get(
    "/tasks/{crawl_job_id}",
    response_model=CrawlTaskDetailProjectionV1,
)
def get_crawl_task_detail(
    crawl_job_id: UUID,
    db: Session = Depends(get_db),
) -> CrawlTaskDetailProjectionV1:
    crawl_job = crawl_job_repository.get_crawl_job_by_id(
        db,
        crawl_job_id,
        include_runs=True,
    )
    if crawl_job is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail={
                "code": "CRAWL_TASK_NOT_FOUND",
                "message": "Crawl task not found",
                "context": {"crawl_job_id": str(crawl_job_id)},
            },
        )
    preload_crawl_job_dispatch_plans(db, [crawl_job])
    latest_events_by_job = crawl_job_repository.list_latest_events_for_jobs(
        db,
        crawl_job_ids=[crawl_job.id],
    )
    latest_event = latest_events_by_job.get(crawl_job.id)
    events = list_snapshot_context_events_by_job(
        db,
        repository=crawl_job_repository,
        crawl_jobs=[crawl_job],
        latest_events_by_job=latest_events_by_job,
    ).get(crawl_job.id, [])
    category_lookup_cache: dict[str, dict[str, str]] = {}
    preload_category_lookup_cache(
        db,
        crawl_jobs=[crawl_job],
        latest_events_by_job=latest_events_by_job,
        category_lookup_cache=category_lookup_cache,
    )
    normalized, control_run = build_crawl_task_snapshot_with_control_run(
        crawl_job,
        latest_event=latest_event,
        now=utc_now(),
        events=events,
        category_lookup_cache=category_lookup_cache,
        db=db,
    )
    return build_crawl_task_detail_projection(
        crawl_job,
        normalized=normalized,
        control_run=control_run,
    )


@router.get("/{crawl_job_id}", response_model=CrawlJobSchema)
def get_crawl_job(crawl_job_id: UUID, db: Session = Depends(get_db)):
    crawl_job = crawl_job_repository.get_crawl_job_by_id(db, crawl_job_id)
    if crawl_job is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail="Crawl job not found"
        )
    return crawl_job


@router.post("/{crawl_job_id}/resume", response_model=CrawlJobSchema)
def resume_crawl_job(
    crawl_job_id: UUID,
    request: ResumeCrawlJobRequest,
    db: Session = Depends(get_db),
):
    try:
        return dispatch_service.resume_crawl_job(
            db,
            crawl_job_id=crawl_job_id,
            requested_by="api",
            strategy=request.strategy,
            **({"expected_event_sequence": request.expected_event_sequence} if request.expected_event_sequence else {}),
        )
    except Exception as exc:
        _raise_action_http_error(exc)


@router.post(
    "/{crawl_job_id}/dismiss-failed-attention",
    response_model=DismissFailedAttentionResponseV1,
)
def dismiss_failed_attention(
    crawl_job_id: UUID,
    request: DismissFailedAttentionRequestV1,
    db: Session = Depends(get_db),
) -> DismissFailedAttentionResponseV1:
    try:
        return failed_run_attention_service.dismiss(
            db,
            crawl_job_id=crawl_job_id,
            expected_failure_event_sequence=request.expected_failure_event_sequence,
        )
    except Exception as exc:
        _raise_action_http_error(exc)


@router.post(
    "/{crawl_job_id}/reset-browser-profile",
    response_model=BrowserProfileResetResponseV1,
)
def reset_browser_profile(
    crawl_job_id: UUID,
    db: Session = Depends(get_db),
):
    crawl_job = crawl_job_repository.get_crawl_job_by_id(db, crawl_job_id)
    if crawl_job is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail={
                "code": "CRAWL_TASK_NOT_FOUND",
                "message": "Crawl task not found",
                "context": {"crawl_job_id": str(crawl_job_id)},
            },
        )
    if crawl_job.status != "manual_action_required":
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Crawl task must be manual_action_required before its browser profile can be reset",
        )

    latest_event = crawl_job_repository.get_latest_manual_action_event(db, crawl_job_id)
    if latest_event is None:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Crawl task has no manual-action profile to reset",
        )
    latest_payload = dict(latest_event.payload or {})
    normalized_source = normalize_source_site(crawl_job.source_site)
    default_browser_channel, default_browser_profile_path = (
        _resolve_source_browser_defaults(normalized_source)
    )
    manual_action = normalize_manual_action_payload(
        latest_payload.get("manual_action"),
        source_site=normalized_source or str(crawl_job.source_site or ""),
        request_payload=(
            latest_payload.get("request_payload") or crawl_job.request_payload or {}
        ),
        default_browser_channel=default_browser_channel,
        default_browser_profile_path=default_browser_profile_path,
    )
    stage = str(manual_action.get("stage") or "").strip().lower()
    if (
        normalized_source not in _RESETTABLE_BROWSER_PROFILE_SOURCES
        or stage not in {"browser_profile_in_use", "profile_lock"}
    ):
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="The latest manual action does not expose a resettable browser profile",
        )

    effective_browser_channel = (
        str(manual_action.get("browser_channel") or "").strip()
        or default_browser_channel
    )
    profile_path = str(manual_action.get("browser_profile_path") or "").strip()
    if not profile_path:
        profile_path = str(
            fresh_profile_path(
                str(crawl_job_id),
                configured_path=default_browser_profile_path,
                browser_channel=effective_browser_channel,
            )
        )

    configured_root = default_browser_profile_path
    if normalized_source != "offertoday" and settings.jobsdb_headed_browser_user_data_dir:
        matches_derived = is_task_owned_profile(
            profile_path,
            configured_path=default_browser_profile_path,
            browser_channel=effective_browser_channel,
        ) or is_fixed_profile(
            profile_path,
            configured_path=default_browser_profile_path,
            browser_channel=effective_browser_channel,
        )
        if not matches_derived and (
            is_task_owned_profile(
                profile_path,
                configured_path=settings.jobsdb_headed_browser_user_data_dir,
                browser_channel=effective_browser_channel,
            )
            or is_fixed_profile(
                profile_path,
                configured_path=settings.jobsdb_headed_browser_user_data_dir,
                browser_channel=effective_browser_channel,
            )
        ):
            configured_root = settings.jobsdb_headed_browser_user_data_dir

    profile_scope = str(manual_action.get("profile_scope") or "").strip()
    if profile_scope not in {PROFILE_SCOPE_FIXED, PROFILE_SCOPE_FRESH}:
        profile_scope = (
            PROFILE_SCOPE_FRESH
            if is_task_owned_profile(
                profile_path,
                configured_path=configured_root,
                browser_channel=effective_browser_channel,
            )
            else PROFILE_SCOPE_FIXED
        )

    reset_result = reset_profile(
        profile_path,
        profile_scope=profile_scope,
        browser_channel=effective_browser_channel,
        configured_path=configured_root,
    )
    if not reset_result.available:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={
                "code": "BROWSER_PROFILE_RESET_UNAVAILABLE",
                "message": "Browser profile reset is disabled until the worker confirms no active browser session remains.",
                "reason": reset_result.reason,
                "liveness": reset_result.liveness.state,
                "profile_scope": reset_result.profile_scope,
            },
        )

    crawl_job_repository.append_event(
        db,
        crawl_job_id=crawl_job_id,
        event_type="crawl.browser_profile_reset",
        payload={
            "crawl_job_id": str(crawl_job_id),
            "source_site": crawl_job.source_site,
            "profile_scope": reset_result.profile_scope,
            "liveness": reset_result.liveness.state,
            "removed_lock_markers": list(reset_result.removed_lock_markers),
            "recreated": reset_result.recreated,
            "profile_path": reset_result.profile_path,
        },
        emitted_by="api",
    )
    return {
        "status": "reset",
        "crawl_job_id": str(crawl_job_id),
        "profile_scope": reset_result.profile_scope,
        "liveness": reset_result.liveness.state,
        "removed_lock_markers": list(reset_result.removed_lock_markers),
        "recreated": reset_result.recreated,
    }


@router.post("/{crawl_job_id}/cancel", response_model=CrawlJobSchema)
def cancel_crawl_job(crawl_job_id: UUID, db: Session = Depends(get_db)):
    try:
        return dispatch_service.cancel_crawl_job(
            db,
            crawl_job_id=crawl_job_id,
            requested_by="api",
        )
    except Exception as exc:
        _raise_action_http_error(exc)


@router.get("/{crawl_job_id}/events", response_model=CrawlJobEventsResponse)
def list_crawl_job_events(
    crawl_job_id: UUID,
    limit: int = Query(default=100, ge=1, le=1000),
    db: Session = Depends(get_db),
    view: Literal["full", "summary"] = "full",
):
    """Read the ordered tail. The optional summary omits raw audit and page data."""
    total = crawl_job_repository.event_total_for_job(db, crawl_job_id)
    if total is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail="Crawl job not found"
        )

    events: Sequence[Any]
    if view == "summary":
        events = crawl_job_repository.list_event_summaries(db, crawl_job_id, limit=limit)
    else:
        events = crawl_job_repository.list_events(db, crawl_job_id, limit=limit, tail=True)
    return CrawlJobEventsResponse(events=events, total=total)
