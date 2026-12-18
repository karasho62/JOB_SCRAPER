"""
Progress API Routes - SSE endpoint for real-time scraping progress.
"""
import asyncio
from datetime import timedelta
import json
import logging
from typing import Any

from fastapi import APIRouter, Query, Request
from fastapi.responses import StreamingResponse
from pydantic import BaseModel

from app.request_monitoring import build_monitoring_log_event
from app.repositories.crawl_job_repository import CrawlJobRepository
from app.schemas.crawl_job import CrawlTaskListItemSchema
from app.services.crawl_task_snapshot_service import (
    build_crawl_task_snapshot as _shared_build_crawl_task_snapshot,
    collect_progress_payload,
)
from app.services.source_category_registry import get_source_category_registry
from app.utils.async_work import run_sync_step

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/scrape", tags=["progress"])
repository = CrawlJobRepository()
TERMINAL_CRAWL_JOB_STATUSES = {"completed", "failed", "cancelled"}
ACTIVE_CRAWL_JOB_STATUSES = {"queued", "running", "dispatching"}
ACTIONABLE_CRAWL_JOB_STATUSES = {"manual_action_required"}
RECENT_TERMINAL_WINDOW = timedelta(seconds=60)
BACKLOG_VISIBLE_WINDOW = timedelta(minutes=30)
ACTIVE_WORK_EVENT_TYPES = {"crawl.started"}
INACTIVE_WORK_EVENT_TYPES = {
    "crawl.manual_action_required",
    "crawl.completed",
    "crawl.failed",
    "crawl.cancelled",
}
TERMINAL_WORK_EVENT_TYPES = {"crawl.completed", "crawl.failed", "crawl.cancelled"}
ACTIVITY_INTERVAL_EVENT_TYPES = ACTIVE_WORK_EVENT_TYPES | INACTIVE_WORK_EVENT_TYPES
PROGRESS_CONTEXT_EVENT_TYPES = ACTIVITY_INTERVAL_EVENT_TYPES | {
    "listing_completed",
    "waf.challenge",
    "waf.challenge_cleared",
    "crawl.ip_blocked",
}


def _elapsed_seconds(reference_time, timestamp) -> int:
    if timestamp is None:
        return 0

    effective_reference = reference_time
    effective_timestamp = timestamp
    if effective_reference.tzinfo is not None and effective_timestamp.tzinfo is None:
        effective_timestamp = effective_timestamp.replace(tzinfo=effective_reference.tzinfo)
    elif effective_reference.tzinfo is None and effective_timestamp.tzinfo is not None:
        effective_reference = effective_reference.replace(tzinfo=effective_timestamp.tzinfo)

    try:
        return int((effective_reference - effective_timestamp).total_seconds())
    except TypeError:
        return 0


def _phase_elapsed_seconds(
    *,
    start_event: Any | None,
    end_event: Any | None,
    now,
    fallback_running: bool,
) -> int:
    """Elapsed seconds between two phase-boundary events.

    Falls back to ``now - start`` when the end event has not been emitted yet and
    ``fallback_running`` is true (the phase is still in progress).
    """
    if start_event is None:
        return 0
    start_at = getattr(start_event, "created_at", None)
    if start_at is None:
        return 0
    end_at = getattr(end_event, "created_at", None) if end_event is not None else None
    if end_at is not None:
        return max(0, _elapsed_seconds(end_at, start_at))
    if fallback_running:
        return max(0, _elapsed_seconds(now, start_at))
    return 0


def _latest_event_of_type(events: list[Any] | None, event_type: str) -> Any | None:
    for event in reversed(list(events or [])):
        if getattr(event, "event_type", None) == event_type:
            return event
    return None


def _latest_event_of_types(events: list[Any] | None, event_types: set[str]) -> Any | None:
    for event in reversed(list(events or [])):
        if getattr(event, "event_type", None) in event_types:
            return event
    return None


def _resolve_category_lookup(
    *,
    source_site: str,
    category_lookup_cache: dict[str, dict[str, str]] | None = None,
) -> dict[str, str] | None:
    cache_key = str(source_site)
    if category_lookup_cache is not None and cache_key in category_lookup_cache:
        return category_lookup_cache[cache_key]

    try:
        categories = get_source_category_registry().list_categories(source_site=source_site)
    except Exception as exc:
        logger.warning(
            "Failed to load category lookup for %s (%s)",
            source_site,
            type(exc).__name__,
        )
        return None

    lookup = {
        str(category.get("id")): str(category.get("name"))
        for category in categories
        if isinstance(category, dict) and category.get("id") and category.get("name")
    }
    if category_lookup_cache is not None:
        category_lookup_cache[cache_key] = lookup
    return lookup


def _resolve_category_label(
    *,
    source_site: str,
    category_ids: list[Any],
    category_lookup_cache: dict[str, dict[str, str]] | None = None,
) -> str | None:
    if not category_ids:
        return None

    lookup = _resolve_category_lookup(
        source_site=source_site,
        category_lookup_cache=category_lookup_cache,
    )
    if not lookup:
        return None

    resolved = [lookup.get(str(category_id), str(category_id)) for category_id in category_ids[:3]]
    if not resolved:
        return None
    if len(category_ids) > 3:
        return f"{', '.join(resolved)}, +{len(category_ids) - 3}"
    return ", ".join(resolved)


def _fallback_elapsed_seconds(crawl_job, *, now) -> int:
    if crawl_job.status == "running":
        return _elapsed_seconds(now, crawl_job.started_at or crawl_job.queued_at)

    if crawl_job.status in TERMINAL_CRAWL_JOB_STATUSES:
        return _elapsed_seconds(
            crawl_job.completed_at or crawl_job.updated_at or now,
            crawl_job.started_at or crawl_job.queued_at,
        )

    if crawl_job.status == "manual_action_required":
        return _elapsed_seconds(
            crawl_job.updated_at or now,
            crawl_job.started_at or crawl_job.queued_at,
        )

    return 0


def _calculate_active_elapsed_seconds(crawl_job, *, events: list[Any], now) -> int:
    total_seconds = 0
    active_started_at = None
    saw_active_interval = False

    for event in events:
        event_type = getattr(event, "event_type", None)
        created_at = getattr(event, "created_at", None)
        if created_at is None:
            continue

        if event_type in ACTIVE_WORK_EVENT_TYPES:
            active_started_at = created_at
            saw_active_interval = True
            continue

        if active_started_at is None:
            continue

        if event_type in INACTIVE_WORK_EVENT_TYPES:
            total_seconds += max(0, _elapsed_seconds(created_at, active_started_at))
            active_started_at = None

    if active_started_at is not None and crawl_job.status == "running":
        total_seconds += max(0, _elapsed_seconds(now, active_started_at))

    if saw_active_interval:
        return total_seconds

    return _fallback_elapsed_seconds(crawl_job, now=now)


def _build_progress_snapshot(
    crawl_job,
    latest_event,
    *,
    now,
    events: list[Any] | None = None,
    category_lookup_cache: dict[str, dict[str, str]] | None = None,
) -> dict[str, Any]:
    return _shared_build_crawl_task_snapshot(
        crawl_job,
        latest_event,
        now=now,
        events=events,
        category_lookup_cache=category_lookup_cache,
    )


def _to_int(value: Any) -> int:
    try:
        return int(value or 0)
    except (TypeError, ValueError):
        return 0


def _max_count(*values: Any) -> int:
    return max((_to_int(value) for value in values), default=0)


def _derive_progress_status(
    status: str,
    *,
    jobs_scraped: int,
    jobs_saved: int,
    ai_run_id: Any | None = None,
    ai_completed_items: int = 0,
    ai_failed_items: int = 0,
    ai_total_items: int = 0,
) -> str:
    if (
        status == "completed"
        and ai_run_id
        and ai_total_items > 0
        and (ai_completed_items + ai_failed_items) < ai_total_items
    ):
        return "ai_running"
    if (
        status == "completed"
        and ai_failed_items > 0
        and (ai_run_id or ai_completed_items > 0 or ai_total_items > 0)
    ):
        return "completed_with_ai_failures"
    return status


def _derive_operator_state(
    status: str,
    *,
    jobs_saved: int,
    jobs_settled: int,
    save_total: int,
    detail_pending: int,
    detail_running: int,
    detail_manual_action_required: int,
) -> str:
    if status in ACTIVE_CRAWL_JOB_STATUSES or status == "ai_running":
        return "live"
    if status in ACTIONABLE_CRAWL_JOB_STATUSES:
        return "manual_action_required"
    has_downstream_backlog = (
        (save_total > 0 and jobs_settled < save_total)
        or detail_pending > 0
        or detail_running > 0
        or detail_manual_action_required > 0
    )
    if status == "completed" and has_downstream_backlog:
        return "completed_with_downstream_backlog"
    if status in TERMINAL_CRAWL_JOB_STATUSES and has_downstream_backlog:
        return "stale_downstream_backlog"
    return status


def _derive_progress_phase(
    status: str,
    *,
    jobs_scraped: int,
    jobs_saved: int,
    jobs_settled: int,
    job_ids_collected: int,
    explicit_phase: Any,
    save_total: int,
) -> int:
    if status == "queued":
        return 0
    if status == "completed" and save_total > 0 and jobs_settled < save_total:
        return 4
    if explicit_phase is not None:
        return _to_int(explicit_phase)
    if status == "running":
        if jobs_scraped > 0:
            return 2
        return 1
    if status in {"failed", "cancelled"}:
        if save_total > 0 and jobs_settled < save_total:
            return 4
        if jobs_scraped > 0:
            return 2
        if job_ids_collected > 0:
            return 1
    if jobs_scraped > 0:
        return 4
    if job_ids_collected > 0:
        return 1
    return 0


def _derive_metric_scope(
    *,
    status: str,
    operator_state: str,
    phase: int,
    ai_run_id: Any,
    listings_staged: int,
    detail_pending: int,
    detail_running: int,
    detail_completed: int,
    detail_failed: int,
    detail_manual_action_required: int,
) -> str:
    if status == "manual_action_required":
        return "manual_action"

    backlog_counts_visible = any(
        count > 0
        for count in (
            listings_staged,
            detail_pending,
            detail_running,
            detail_completed,
            detail_failed,
            detail_manual_action_required,
        )
    )
    if operator_state in {"completed_with_downstream_backlog", "stale_downstream_backlog"} and backlog_counts_visible:
        return "backlog_pool"

    if phase == 1:
        return "listing_run"
    if phase == 2:
        return "detail_run"
    if phase == 5 or ai_run_id:
        return "ai_run"
    if phase == 4:
        return "ingest_run"

    return "crawl_job"


def _is_snapshot_active(snapshot: dict[str, Any]) -> bool:
    if snapshot["status"] in ACTIVE_CRAWL_JOB_STATUSES or snapshot["status"] == "ai_running":
        return True
    if snapshot["status"] in ACTIONABLE_CRAWL_JOB_STATUSES:
        return True
    return False


def _is_snapshot_backlog(snapshot: dict[str, Any]) -> bool:
    return snapshot.get("operator_state") in {
        "completed_with_downstream_backlog",
        "stale_downstream_backlog",
    }


def _is_snapshot_backlog_visible(snapshot: dict[str, Any], *, crawl_job, now) -> bool:
    if not _is_snapshot_backlog(snapshot):
        return False

    updated_at = getattr(crawl_job, "updated_at", None)
    if updated_at is None:
        return False

    return bool(now - updated_at <= BACKLOG_VISIBLE_WINDOW)


def _collect_progress_payload() -> dict[str, Any]:
    return collect_progress_payload(repository=repository)


def _build_progress_stream_summary(event_data: dict[str, Any]) -> dict[str, int | bool]:
    return {
        "active_count": len(event_data.get("active") or {}),
        "backlog_count": len(event_data.get("backlog") or {}),
        "all_count": len(event_data.get("all") or {}),
        "has_active": bool(event_data.get("has_active")),
        "has_backlog": bool(event_data.get("has_backlog")),
    }


def _log_progress_stream_event(
    event: str,
    *,
    request_id: str | None,
    client_stream_id: str | None,
    summary: dict[str, int | bool] | None = None,
    reason: str | None = None,
) -> None:
    fields: dict[str, object] = {
        "request_id": request_id,
        "client_stream_id": client_stream_id,
        "reason": reason,
    }
    if summary is not None:
        fields.update(summary)
    logger.info(build_monitoring_log_event(event, **fields))


async def _progress_event_generator(
    *,
    request_id: str | None,
    client_stream_id: str | None,
    max_idle: int = 30,
):
    idle_count = 0
    previous_summary: dict[str, int | bool] | None = None
    latest_summary: dict[str, int | bool] | None = None
    close_logged = False
    close_reason = "client_disconnect"
    _log_progress_stream_event(
        "PROGRESS_STREAM_OPEN",
        request_id=request_id,
        client_stream_id=client_stream_id,
    )

    try:
        while True:
            event_data = await run_sync_step(_collect_progress_payload)
            summary = _build_progress_stream_summary(event_data)
            latest_summary = summary
            if summary != previous_summary:
                _log_progress_stream_event(
                    "PROGRESS_STREAM_STATE",
                    request_id=request_id,
                    client_stream_id=client_stream_id,
                    summary=summary,
                )
                previous_summary = summary

            yield f"data: {json.dumps(event_data)}\n\n"

            has_visible_work = (
                event_data["has_active"]
                or event_data["has_backlog"]
                or bool(event_data.get("all"))
            )
            if not has_visible_work:
                idle_count += 1
                if idle_count == 1:
                    _log_progress_stream_event(
                        "PROGRESS_STREAM_IDLE",
                        request_id=request_id,
                        client_stream_id=client_stream_id,
                        summary=summary,
                    )
                if idle_count >= max_idle:
                    _log_progress_stream_event(
                        "PROGRESS_STREAM_CLOSE",
                        request_id=request_id,
                        client_stream_id=client_stream_id,
                        summary=summary,
                        reason="idle",
                    )
                    close_logged = True
                    yield f"data: {json.dumps({'closed': True, 'reason': 'idle'})}\n\n"
                    break
            else:
                idle_count = 0

            await asyncio.sleep(1)
    except Exception:
        close_reason = "error"
        raise
    finally:
        if not close_logged:
            _log_progress_stream_event(
                "PROGRESS_STREAM_CLOSE",
                request_id=request_id,
                client_stream_id=client_stream_id,
                summary=latest_summary,
                reason=close_reason,
            )


class ScrapeProgressResponseV1(BaseModel):
    active: dict[str, CrawlTaskListItemSchema]
    all: dict[str, CrawlTaskListItemSchema]
    backlog: dict[str, CrawlTaskListItemSchema]
    has_active: bool
    has_backlog: bool


@router.get(
    "/progress/stream",
    response_class=StreamingResponse,
    responses={
        200: {
            "description": "Server-Sent Events stream of scrape progress payloads",
            "content": {"text/event-stream": {"schema": {"type": "string"}}},
        }
    },
)
async def stream_progress(
    request: Request,
    client_stream_id: str | None = Query(default=None),
):
    """
    SSE endpoint for real-time scraping progress.
    Streams progress updates every second while scraping is active.
    Automatically closes when no active scrapes for 30 seconds.
    """
    request_id = getattr(request.state, "request_id", None)
    return StreamingResponse(
        _progress_event_generator(
            request_id=request_id,
            client_stream_id=client_stream_id,
        ),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",  # Disable nginx buffering
        }
    )


@router.get("/progress", response_model=ScrapeProgressResponseV1)
async def get_progress():
    """
    Get current scraping progress (non-streaming).
    Useful for initial state or polling fallback.
    """
    return await run_sync_step(_collect_progress_payload)
