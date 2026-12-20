from __future__ import annotations

from collections.abc import Callable, Sequence
from datetime import timedelta
import logging
import math
from typing import Any

from sqlalchemy.orm import Session
from sqlalchemy.orm.attributes import set_committed_value

from app.config import settings as default_settings
from app.crawl_control.failed_run_attention import (
    FAILED_ATTENTION_DISMISSED_EVENT_TYPE,
)
from app.crawl_modes import resolve_crawl_mode
from app.database import SessionLocal
from app.models.crawl_dispatch_plan import CrawlDispatchPlan
from app.repositories.crawl_job_repository import CrawlJobRepository
from app.schemas.scraper_pacing import DetailPacingConfig
from app.scraper.manual_action import (
    SOURCE_BROWSER_PROFILE_DIR_NAMES,
    derive_source_browser_profile_path,
    normalize_manual_action_payload,
)
from app.services.crawl_snapshots.snapshot_metrics import (
    ACTIONABLE_CRAWL_JOB_STATUSES,
    ACTIVE_CRAWL_JOB_STATUSES,
    BACKLOG_VISIBLE_WINDOW,
    DETAIL_PROGRESS_EVENT_TYPES,
    ISSUE_MESSAGE_EVENT_TYPES,
    PROGRESS_CONTEXT_EVENT_TYPES,
    RECENT_TERMINAL_WINDOW,
    TERMINAL_CRAWL_JOB_STATUSES,
    TERMINAL_WORK_EVENT_TYPES,
    _calculate_active_elapsed_seconds,
    _latest_event_of_type,
    _latest_event_of_types,
    _normalize_timestamp_pair,
    _optional_non_negative_int,
    _phase_elapsed_seconds,
    _project_recovery_attempt,
    _to_int,
    extract_snapshot_metrics,
)
from app.services.source_category_registry import get_source_category_registry
from app.utils.time import utc_now

logger = logging.getLogger(__name__)

BASE_PROGRESS_CONTEXT_EVENT_TYPES = (
    PROGRESS_CONTEXT_EVENT_TYPES - DETAIL_PROGRESS_EVENT_TYPES - {"crawl.page_processed"}
)

_EXPLICIT_CLASSIFICATION_TO_ISSUE_CLASS: dict[str, str] = {
    "auth_expired": "session_expired",
    "ip_blocked": "ip_blocked",
    "source_blocked": "source_blocked",
    "access_denied": "access_denied",
    "waf_challenge": "waf_challenge",
}


def preload_crawl_job_dispatch_plans(
    db: Session,
    crawl_jobs: Sequence[Any],
) -> None:
    """Batch-load CrawlDispatchPlan rows in 1 query to eliminate N+1 lazy loads."""
    orm_jobs = [job for job in crawl_jobs if hasattr(job, "_sa_instance_state")]
    if not orm_jobs:
        return
    plan_ids = list(
        dict.fromkeys(
            job.dispatch_plan_id
            for job in orm_jobs
            if getattr(job, "dispatch_plan_id", None) is not None
        )
    )
    plans_by_id: dict[Any, CrawlDispatchPlan] = {}
    if plan_ids:
        plans_by_id = {
            plan.id: plan
            for plan in db.query(CrawlDispatchPlan)
            .filter(CrawlDispatchPlan.id.in_(plan_ids))
            .all()
        }
    for job in orm_jobs:
        plan_id = getattr(job, "dispatch_plan_id", None)
        set_committed_value(
            job,
            "dispatch_plan",
            plans_by_id.get(plan_id) if plan_id is not None else None,
        )


def _resolve_request_payload(event_payload: dict[str, Any], crawl_job: Any) -> dict[str, Any]:
    raw_event_request_payload = event_payload.get("request_payload")
    if isinstance(raw_event_request_payload, dict) and raw_event_request_payload:
        return raw_event_request_payload
    raw_job_request_payload = getattr(crawl_job, "request_payload", None)
    return raw_job_request_payload if isinstance(raw_job_request_payload, dict) else {}


def _normalize_category_ids(value: Any) -> list[Any]:
    if isinstance(value, str):
        return [value] if value.strip() else []
    if isinstance(value, (list, tuple, set)):
        return list(value)
    return []


def _safe_non_negative_float(value: Any, default: float = 0.0) -> float:
    if value is None or isinstance(value, bool):
        return default
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return default
    if not math.isfinite(parsed) or parsed < 0:
        return default
    return parsed


def _safe_optional_non_negative_number(value: Any) -> int | float | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value if value >= 0 else None
    if isinstance(value, float):
        return value if math.isfinite(value) and value >= 0 else None
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return None
    return parsed if math.isfinite(parsed) and parsed >= 0 else None


def _first_non_negative_int(*values: Any) -> int | None:
    for candidate in values:
        parsed = _optional_non_negative_int(candidate)
        if parsed is not None:
            return parsed
    return None


def _within_time_window(reference_time: Any, timestamp: Any, window: timedelta) -> bool:
    try:
        pair = _normalize_timestamp_pair(reference_time, timestamp)
        if pair is None:
            return False
        effective_reference, effective_timestamp = pair
        return bool(effective_reference - effective_timestamp <= window)
    except (AttributeError, OverflowError, TypeError, ValueError):
        return False


def _loaded_phase(crawl_job: Any) -> str | None:
    """Use the frozen plan without triggering per-job lazy loads."""
    loaded = getattr(crawl_job, "__dict__", {})
    phase = getattr(loaded.get("dispatch_plan"), "crawl_phase", None)
    if isinstance(phase, str):
        return phase
    payload = loaded.get("request_payload")
    if isinstance(payload, dict):
        raw_phase = payload.get("crawl_phase")
        return raw_phase if isinstance(raw_phase, str) else None
    return None


def _saved_listing_summary(job: Any) -> dict[str, int] | None:
    metrics = job.metrics
    summary = metrics.get("listing_request_summary") if isinstance(metrics, dict) else None
    if not isinstance(summary, dict):
        return None
    keys = ("pages_succeeded", "pages_requested", "page_attempts")
    if not all(type(summary.get(key)) is int for key in keys):
        return None
    if not 0 <= summary["pages_succeeded"] <= summary["pages_requested"] <= summary["page_attempts"]:
        return None
    return summary


def _needs_detail_attempt_events(crawl_job: Any, latest_event: Any) -> bool:
    if str(getattr(crawl_job, "source_site", "") or "").strip().lower() != "offertoday":
        return False
    if _loaded_phase(crawl_job) == "listing":
        return False
    event_payload = (
        latest_event.payload
        if latest_event is not None and isinstance(getattr(latest_event, "payload", None), dict)
        else {}
    )
    metrics = (
        crawl_job.metrics
        if isinstance(getattr(crawl_job, "metrics", None), dict)
        else {}
    )
    if event_payload.get("detail_snapshot_cutoff_at") is not None:
        return False
    if metrics.get("detail_snapshot_cutoff_at") is not None:
        return False
    return True


def list_snapshot_context_events_by_job(
    db: Session,
    *,
    repository: CrawlJobRepository,
    crawl_jobs: Sequence[Any],
    latest_events_by_job: dict[Any, Any],
) -> dict[Any, list[Any]]:
    """Fetch snapshot context events while skipping noisy crawl.detail_attempt rows when unneeded."""
    crawl_job_ids = [job.id for job in crawl_jobs]
    if not crawl_job_ids:
        return {}
    # No raw page history is needed for the timer, recovery or issue state.
    # Current workers commit page counts with staging. Only older jobs need
    # a grouped fallback, including events that lack a page number.
    listing_jobs = [
        job for job in crawl_jobs
        if hasattr(job, "_sa_instance_state") and _loaded_phase(job) in (None, "listing")
    ]
    saved = {
        job.id: _saved_listing_summary(job) for job in listing_jobs
        if job.source_site == "offertoday"
    }
    missing = [
        job.id for job in listing_jobs if job.id in saved
        and (job.status in ACTIVE_CRAWL_JOB_STATUSES or saved[job.id] is None)
    ]
    counts = repository.listing_request_summaries(db, missing) if missing else {}
    fallback_ids = []
    for job in listing_jobs:
        metrics = job.metrics if isinstance(job.metrics, dict) else {}
        requested = metrics.get("listing_pages_requested")
        if (
            not (type(requested) is int and requested > 0)
            and not (counts.get(job.id) or saved.get(job.id))
            and job.id in latest_events_by_job
        ):
            fallback_ids.append(job.id)
    fallback = repository.processed_page_counts(db, fallback_ids) if fallback_ids else {}
    for job in listing_jobs:
        summary = counts.get(job.id) or saved.get(job.id)
        if job.id in fallback:
            summary = {"pages_requested": fallback[job.id]}
        set_committed_value(job, "listing_request_summary", summary)
    events_by_job = repository.list_events_by_job_ids(
        db,
        crawl_job_ids=crawl_job_ids,
        event_types=BASE_PROGRESS_CONTEXT_EVENT_TYPES,
    )
    detail_event_job_ids = [
        job.id
        for job in crawl_jobs
        if _needs_detail_attempt_events(job, latest_events_by_job.get(job.id))
    ]
    if detail_event_job_ids:
        detail_events_by_job = repository.list_events_by_job_ids(
            db,
            crawl_job_ids=detail_event_job_ids,
            event_types=DETAIL_PROGRESS_EVENT_TYPES,
        )
        for job_id, detail_events in detail_events_by_job.items():
            merged = list(events_by_job.get(job_id, ()))
            merged.extend(detail_events)
            merged.sort(key=lambda ev: _optional_non_negative_int(getattr(ev, "sequence_no", 0)) or 0)
            events_by_job[job_id] = merged
    return events_by_job


def preload_category_lookup_cache(
    db: Session,
    *,
    crawl_jobs: Sequence[Any],
    latest_events_by_job: dict[Any, Any],
    category_lookup_cache: dict[str, dict[str, str]],
) -> None:
    """Populate category label lookups using the active request Session (no nested SessionLocal)."""
    needed_sources: list[str] = []
    seen: set[str] = set()
    for job in crawl_jobs:
        source_site = str(getattr(job, "source_site", "") or "")
        if not source_site or source_site in seen or source_site in category_lookup_cache:
            continue
        latest_event = latest_events_by_job.get(job.id)
        event_payload = (
            latest_event.payload
            if latest_event is not None and isinstance(getattr(latest_event, "payload", None), dict)
            else {}
        )
        if event_payload.get("category_name"):
            continue
        request_payload = _resolve_request_payload(event_payload, job)
        category_ids = (
            _normalize_category_ids(event_payload.get("category_ids"))
            or _normalize_category_ids(request_payload.get("category_ids"))
        )
        if category_ids:
            seen.add(source_site)
            needed_sources.append(source_site)
    for source_site in needed_sources:
        _resolve_category_lookup(
            source_site=source_site,
            category_lookup_cache=category_lookup_cache,
            db=db,
        )


def _resolve_category_lookup(
    *,
    source_site: str,
    category_lookup_cache: dict[str, dict[str, str]] | None = None,
    db: Session | None = None,
) -> dict[str, str] | None:
    cache_key = str(source_site)
    if category_lookup_cache is not None and cache_key in category_lookup_cache:
        return category_lookup_cache[cache_key]

    try:
        registry = get_source_category_registry()
        try:
            categories = registry.list_categories(source_site=source_site, db=db)
        except TypeError:
            categories = registry.list_categories(source_site=source_site)
    except Exception as exc:  # noqa: BLE001
        logger.warning(
            "Failed to resolve category lookup for %s (%s)",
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
    db: Session | None = None,
) -> str | None:
    if not category_ids:
        return None

    lookup = _resolve_category_lookup(
        source_site=source_site,
        category_lookup_cache=category_lookup_cache,
        db=db,
    )
    if not lookup:
        return None

    resolved = [
        lookup.get(str(category_id), str(category_id))
        for category_id in category_ids[:3]
    ]
    if not resolved:
        return None
    if len(category_ids) > 3:
        return f"{', '.join(resolved)}, +{len(category_ids) - 3}"
    return ", ".join(resolved)


def _event_manual_action(latest_event) -> dict[str, Any]:
    event_payload = (
        latest_event.payload
        if latest_event and isinstance(latest_event.payload, dict)
        else {}
    )
    manual_action = event_payload.get("manual_action")
    if not isinstance(manual_action, dict):
        return {}
    return {str(key): value for key, value in manual_action.items()}


def _extract_issue_text(
    *,
    latest_event,
    crawl_job,
    manual_action: dict[str, Any] | None = None,
) -> str:
    event_payload = (
        latest_event.payload
        if latest_event and isinstance(latest_event.payload, dict)
        else {}
    )
    resolved_manual_action = manual_action or _event_manual_action(latest_event)
    candidates: tuple[Any, ...] = (
        resolved_manual_action.get("reason"),
        resolved_manual_action.get("message"),
        event_payload.get("error"),
        getattr(crawl_job, "error_message", None),
    )
    # Informational text stays in the audit trail; it is not task-fault evidence.
    if getattr(latest_event, "event_type", None) in ISSUE_MESSAGE_EVENT_TYPES:
        candidates += (event_payload.get("message"), event_payload.get("detail"))
    for candidate in candidates:
        if candidate is None:
            continue
        text = str(candidate).strip()
        if text:
            return text
    return ""


def _extract_issue_code(
    *,
    latest_event,
    crawl_job,
    manual_action: dict[str, Any] | None = None,
) -> str | None:
    event_payload = (
        latest_event.payload
        if latest_event and isinstance(latest_event.payload, dict)
        else {}
    )
    resolved_manual_action = manual_action or _event_manual_action(latest_event)
    candidates = (
        resolved_manual_action.get("code"),
        event_payload.get("code"),
        getattr(crawl_job, "error_code", None),
    )
    for candidate in candidates:
        if candidate is None:
            continue
        issue_code = str(candidate).strip()
        if issue_code:
            return issue_code
    return None


def _extract_issue_stage(
    latest_event,
    *,
    manual_action: dict[str, Any] | None = None,
) -> str | None:
    event_payload = (
        latest_event.payload
        if latest_event and isinstance(latest_event.payload, dict)
        else {}
    )
    resolved_manual_action = manual_action or _event_manual_action(latest_event)
    for candidate in (
        resolved_manual_action.get("stage"),
        event_payload.get("stage"),
    ):
        if candidate is None:
            continue
        issue_stage = str(candidate).strip()
        if issue_stage:
            return issue_stage
    return None


def _safe_resolve_crawl_mode(source_site: str | None, raw_mode: Any) -> str:
    if isinstance(raw_mode, str):
        try:
            return resolve_crawl_mode(source_site, raw_mode)
        except ValueError:
            pass
    return resolve_crawl_mode(source_site, None)


def _derive_issue_metadata(
    latest_event,
    *,
    crawl_job,
    manual_action: dict[str, Any] | None = None,
) -> dict[str, str | None]:
    resolved_manual_action = manual_action or _event_manual_action(latest_event)
    issue_text = _extract_issue_text(
        latest_event=latest_event,
        crawl_job=crawl_job,
        manual_action=resolved_manual_action,
    )
    issue_code = _extract_issue_code(
        latest_event=latest_event,
        crawl_job=crawl_job,
        manual_action=resolved_manual_action,
    )
    issue_stage = _extract_issue_stage(
        latest_event,
        manual_action=resolved_manual_action,
    )
    latest_event_type = str(getattr(latest_event, "event_type", "") or "")
    event_payload = (
        latest_event.payload
        if latest_event and isinstance(latest_event.payload, dict)
        else {}
    )
    normalized_issue_text = issue_text.lower()
    classification = str(
        resolved_manual_action.get("classification")
        or (
            event_payload.get("classification")
            if latest_event_type in ISSUE_MESSAGE_EVENT_TYPES
            else ""
        )
        or ""
    ).strip().lower()

    if classification in _EXPLICIT_CLASSIFICATION_TO_ISSUE_CLASS:
        issue_class = _EXPLICIT_CLASSIFICATION_TO_ISSUE_CLASS[classification]
    elif issue_code == "1002" or "login expired" in normalized_issue_text:
        issue_class = "session_expired"
    elif (
        issue_code == "-1000035"
        or latest_event_type == "crawl.ip_blocked"
        or "ip blocked" in normalized_issue_text
        or "ip block" in normalized_issue_text
    ):
        issue_class = "ip_blocked"
    elif issue_code == "2520":
        issue_class = "detail_unavailable"
    elif (
        latest_event_type == "waf.challenge"
        or "waf" in normalized_issue_text
        or "verify" in normalized_issue_text
        or "captcha" in normalized_issue_text
    ):
        issue_class = "waf_challenge"
    elif (
        crawl_job.status == "manual_action_required"
        or latest_event_type == "crawl.manual_action_required"
    ):
        issue_class = "manual_action_required"
    elif issue_text:
        issue_class = "infrastructure_failure"
    else:
        issue_class = None

    return {
        "issue_class": issue_class,
        "issue_code": issue_code,
        "issue_stage": issue_stage,
        "latest_issue_text": issue_text or None,
    }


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
    crawl_phase: str | None = None,
    jobs_saved: int,
    jobs_settled: int,
    save_total: int,
    detail_pending: int,
    detail_running: int,
    detail_manual_action_required: int,
    detail_remaining: int = 0,
) -> str:
    if status in ACTIVE_CRAWL_JOB_STATUSES or status == "ai_running":
        return "live"
    if status in ACTIONABLE_CRAWL_JOB_STATUSES:
        return "manual_action_required"
    if crawl_phase == "listing":
        return status
    has_downstream_backlog = (
        (save_total > 0 and jobs_settled < save_total)
        or detail_pending > 0
        or detail_running > 0
        or detail_manual_action_required > 0
        or detail_remaining > 0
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
    detail_remaining: int = 0,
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
            detail_remaining,
        )
    )
    if (
        operator_state
        in {"completed_with_downstream_backlog", "stale_downstream_backlog"}
        and backlog_counts_visible
    ):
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


def is_snapshot_active(snapshot: dict[str, Any]) -> bool:
    return (
        snapshot["status"] in ACTIVE_CRAWL_JOB_STATUSES
        or snapshot["status"] == "ai_running"
        or snapshot["status"] in ACTIONABLE_CRAWL_JOB_STATUSES
    )


def _is_snapshot_backlog(snapshot: dict[str, Any]) -> bool:
    return snapshot.get("operator_state") in {
        "completed_with_downstream_backlog",
        "stale_downstream_backlog",
    }


def is_snapshot_backlog_visible(snapshot: dict[str, Any], *, crawl_job, now) -> bool:
    if not _is_snapshot_backlog(snapshot):
        return False

    updated_at = getattr(crawl_job, "updated_at", None)
    return _within_time_window(now, updated_at, BACKLOG_VISIBLE_WINDOW)


def build_crawl_task_snapshot_with_control_run(
    crawl_job,
    latest_event,
    *,
    now,
    events: list[Any] | None = None,
    category_lookup_cache: dict[str, dict[str, str]] | None = None,
    settings_obj: Any = None,
    db: Session | None = None,
) -> tuple[dict[str, Any], Any]:
    active_settings = default_settings if settings_obj is None else settings_obj
    # The log tail includes operator acknowledgements even when progress is
    # derived from an earlier event. Capture its real cursor before filtering.
    latest_event_sequence = _optional_non_negative_int(getattr(latest_event, "sequence_no", 0)) or 0
    if getattr(latest_event, "event_type", None) == FAILED_ATTENTION_DISMISSED_EVENT_TYPE:
        latest_event = _latest_event_of_types(
            events,
            PROGRESS_CONTEXT_EVENT_TYPES,
        )
    event_payload = (
        latest_event.payload
        if latest_event and isinstance(latest_event.payload, dict)
        else {}
    )
    latest_event_type = getattr(latest_event, "event_type", None)
    listing_completed_event = (
        latest_event
        if latest_event_type == "listing_completed"
        else _latest_event_of_type(events, "listing_completed")
    )
    listing_completed_payload = (
        listing_completed_event.payload
        if listing_completed_event and isinstance(listing_completed_event.payload, dict)
        else {}
    )
    crawl_started_event = _latest_event_of_type(events, "crawl.started")
    terminal_event = _latest_event_of_types(events, TERMINAL_WORK_EVENT_TYPES)
    waf_state_event = (
        latest_event
        if latest_event_type in {"waf.challenge", "waf.challenge_cleared"}
        else _latest_event_of_types(
            events,
            {"waf.challenge", "waf.challenge_cleared"},
        )
    )
    listing_completed = listing_completed_event is not None
    waf_challenge = getattr(waf_state_event, "event_type", None) == "waf.challenge"
    waf_event_payload = (
        waf_state_event.payload
        if waf_challenge and waf_state_event and isinstance(waf_state_event.payload, dict)
        else {}
    )
    ip_blocked_state_event = (
        latest_event
        if latest_event_type == "crawl.ip_blocked"
        else _latest_event_of_type(events, "crawl.ip_blocked")
    )
    ip_blocked_event_present = ip_blocked_state_event is not None
    ip_blocked_event_payload = (
        ip_blocked_state_event.payload
        if ip_blocked_event_present
        and ip_blocked_state_event
        and isinstance(ip_blocked_state_event.payload, dict)
        else {}
    )
    request_payload = _resolve_request_payload(event_payload, crawl_job)
    requested_crawl_phase = str(request_payload.get("crawl_phase") or "").strip().lower()
    raw_detail_pacing = (
        request_payload.get("detail_pacing")
        if requested_crawl_phase == "detail"
        else None
    )
    try:
        detail_pacing = (
            DetailPacingConfig.model_validate(raw_detail_pacing).model_dump()
            if isinstance(raw_detail_pacing, dict)
            else None
        )
    except ValueError:
        detail_pacing = None

    raw_detail_concurrency = (
        request_payload.get("detail_concurrency")
        if requested_crawl_phase == "detail"
        else None
    )
    detail_concurrency: int | None = None
    if raw_detail_concurrency is not None and not isinstance(raw_detail_concurrency, bool):
        try:
            detail_concurrency = max(1, min(int(raw_detail_concurrency), 10))
        except (TypeError, ValueError, OverflowError):
            detail_concurrency = None

    manual_action_event = None
    if crawl_job.status == "manual_action_required":
        manual_action_event = (
            latest_event
            if latest_event_type == "crawl.manual_action_required"
            else _latest_event_of_type(events, "crawl.manual_action_required")
        )
    manual_action_event_payload = (
        manual_action_event.payload
        if manual_action_event and isinstance(manual_action_event.payload, dict)
        else {}
    )
    raw_manual_action_req_payload = manual_action_event_payload.get("request_payload")
    manual_action_request_payload = (
        raw_manual_action_req_payload
        if isinstance(raw_manual_action_req_payload, dict) and raw_manual_action_req_payload
        else request_payload
    )
    raw_manual_action = _event_manual_action(manual_action_event)
    normalized_source = str(crawl_job.source_site or "").strip().lower()
    if normalized_source == "offertoday":
        default_browser_channel = active_settings.offertoday_headed_browser_channel
        default_browser_profile_path = (
            active_settings.offertoday_headed_browser_user_data_dir
        )
    elif normalized_source in SOURCE_BROWSER_PROFILE_DIR_NAMES:
        default_browser_channel = active_settings.jobsdb_headed_browser_channel
        default_browser_profile_path = derive_source_browser_profile_path(
            normalized_source,
            active_settings.jobsdb_headed_browser_user_data_dir,
        )
    else:
        default_browser_channel = None
        default_browser_profile_path = None
    manual_action = (
        normalize_manual_action_payload(
            raw_manual_action,
            source_site=crawl_job.source_site,
            request_payload=manual_action_request_payload,
            default_browser_channel=default_browser_channel,
            default_browser_profile_path=default_browser_profile_path,
        )
        if raw_manual_action
        else None
    )

    if manual_action and db is not None and manual_action.get("source_hold_owner"):
        from app.models.unattended import DeferredSchedule
        from app.services.source_verification import current_hold
        from sqlalchemy import func, select

        hold = current_hold(db, normalized_source)
        if hold:
            manual_action["source_hold_owner"] = str(hold.owner_job_id)
            manual_action["source_wait"] = hold.owner_job_id != crawl_job.id
            if not manual_action["source_wait"]:
                manual_action["deferred_schedules"] = db.scalar(select(func.count()).where(
                    DeferredSchedule.source_site == normalized_source, DeferredSchedule.consumed_at.is_(None),
                )) or 0

    category_ids = (
        _normalize_category_ids(event_payload.get("category_ids"))
        or _normalize_category_ids(request_payload.get("category_ids"))
    )
    category_label = event_payload.get("category_name")
    if not category_label:
        category_label = _resolve_category_label(
            source_site=crawl_job.source_site,
            category_ids=category_ids,
            category_lookup_cache=category_lookup_cache,
            db=db,
        )
    if not category_label:
        if category_ids:
            category_label = ", ".join(str(category_id) for category_id in category_ids[:3])
            if len(category_ids) > 3:
                category_label = f"{category_label}, +{len(category_ids) - 3}"
        else:
            category_label = f"{crawl_job.source_site} crawl"

    m = extract_snapshot_metrics(
        crawl_job=crawl_job,
        event_payload=event_payload,
        listing_completed_payload=listing_completed_payload,
        request_payload=request_payload,
        events=events,
    )
    metrics = m["metrics"]

    status = _derive_progress_status(
        crawl_job.status,
        jobs_scraped=m["jobs_scraped"],
        jobs_saved=m["jobs_saved"],
        ai_run_id=m["ai_run_id"],
        ai_completed_items=m["ai_completed_items"],
        ai_failed_items=m["ai_failed_items"],
        ai_total_items=m["ai_total_items"],
    )
    phase = _derive_progress_phase(
        crawl_job.status,
        jobs_scraped=m["jobs_scraped"],
        jobs_saved=m["jobs_saved"],
        jobs_settled=m["jobs_settled"],
        job_ids_collected=m["job_ids_collected"],
        explicit_phase=event_payload.get("phase"),
        save_total=m["save_total"],
    )
    operator_state = _derive_operator_state(
        status,
        crawl_phase=requested_crawl_phase or None,
        jobs_saved=m["jobs_saved"],
        jobs_settled=m["jobs_settled"],
        save_total=m["save_total"],
        detail_pending=m["detail_pending"],
        detail_running=m["detail_running"],
        detail_manual_action_required=m["detail_manual_action_required"],
        detail_remaining=m["detail_remaining_count"],
    )
    metric_scope = _derive_metric_scope(
        status=status,
        operator_state=operator_state,
        phase=phase,
        ai_run_id=m["ai_run_id"],
        listings_staged=m["listings_staged"],
        detail_pending=m["detail_pending"],
        detail_running=m["detail_running"],
        detail_completed=m["detail_completed"],
        detail_failed=m["detail_failed"],
        detail_manual_action_required=m["detail_manual_action_required"],
        detail_remaining=m["detail_remaining_count"],
    )

    is_running = crawl_job.status == "running"
    listing_elapsed_seconds = _phase_elapsed_seconds(
        start_event=crawl_started_event,
        end_event=listing_completed_event,
        now=now,
        fallback_running=is_running,
    )
    detail_elapsed_seconds = _phase_elapsed_seconds(
        start_event=listing_completed_event,
        end_event=terminal_event,
        now=now,
        fallback_running=is_running,
    )
    issue_metadata = _derive_issue_metadata(
        latest_event,
        crawl_job=crawl_job,
        manual_action=manual_action,
    )
    ip_blocked = ip_blocked_event_present or issue_metadata["issue_class"] == "ip_blocked"

    snapshot = {
        "crawl_job_id": str(crawl_job.id),
        "persisted_status": crawl_job.status,
        "latest_event_sequence": latest_event_sequence,
        "status": status,
        "operator_state": operator_state,
        "metric_scope": metric_scope,
        "phase": phase,
        "category_name": category_label,
        "category_ids": category_ids,
        "source_site": crawl_job.source_site,
        "crawl_mode": _safe_resolve_crawl_mode(
            crawl_job.source_site, request_payload.get("crawl_mode")
        ),
        "trigger_type": crawl_job.trigger_type,
        "schedule_id": str(crawl_job.schedule_id) if crawl_job.schedule_id else None,
        "request_payload": request_payload,
        "detail_pacing": detail_pacing,
        "detail_concurrency": detail_concurrency,
        "queued_at": crawl_job.queued_at.isoformat() if crawl_job.queued_at else None,
        "started_at": crawl_job.started_at.isoformat() if crawl_job.started_at else None,
        "completed_at": (
            crawl_job.completed_at.isoformat() if crawl_job.completed_at else None
        ),
        "updated_at": crawl_job.updated_at.isoformat() if crawl_job.updated_at else None,
        "elapsed_seconds": _calculate_active_elapsed_seconds(
            crawl_job,
            events=list(events or []),
            now=now,
        ),
        "listing_elapsed_seconds": listing_elapsed_seconds,
        "detail_elapsed_seconds": detail_elapsed_seconds,
        "search_family": m["search_family"],
        "search_families": m["search_families"],
        "phase_rate": _safe_non_negative_float(event_payload.get("phase_rate")),
        "eta_seconds": _safe_optional_non_negative_number(event_payload.get("eta_seconds")),
        "current_job_title": event_payload.get("current_job_title"),
        "detail_job_index": m["detail_job_index"],
        "detail_job_total": m["detail_job_total"],
        "current_page": _first_non_negative_int(
            event_payload.get("current_page"),
            metrics.get("current_page"),
        ),
        "total_pages": _first_non_negative_int(
            event_payload.get("total_pages"),
            metrics.get("total_pages"),
        ),
        "job_ids_collected": m["job_ids_collected"],
        "raw_job_ids_collected": m["raw_job_ids_collected"],
        "jobs_scraped": m["jobs_scraped"],
        "total_jobs": m["total_jobs"],
        "jobs_saved": m["jobs_saved"],
        "save_total": m["save_total"],
        "jobs_ingested": m["jobs_saved"],
        "ingest_items_settled": m["jobs_settled"],
        "ingest_items_failed": m["ingest_items_failed"],
        "ingest_dead_lettered": m["ingest_dead_lettered"],
        "detail_selected_rows": m["detail_selected_rows"],
        "detail_skipped_existing_rows": m["detail_skipped_existing_rows"],
        "detail_target_rows": m["detail_target_rows"],
        "detail_scope": m["detail_scope"],
        "detail_segment_index": m["detail_segment_index"],
        "detail_segments_completed": m["detail_segments_completed"],
        "detail_segment_target_rows": m["detail_segment_target_rows"],
        "detail_backlog_pending": m["detail_backlog_pending"],
        "detail_backlog_failed": m["detail_backlog_failed"],
        "detail_backlog_manual_action_required": m["detail_backlog_manual_action_required"],
        "detail_backlog_remaining": m["detail_backlog_remaining"],
        "detail_run_cap": m["detail_run_cap"],
        "detail_snapshot_cutoff_at": m["detail_snapshot_cutoff_at"],
        "detail_snapshot_target_count": m["detail_snapshot_target_count"],
        "detail_snapshot_fetched_count": m["detail_snapshot_fetched_count"],
        "detail_snapshot_failed_count": m["detail_snapshot_failed_count"],
        "detail_snapshot_unavailable_count": m["detail_snapshot_unavailable_count"],
        "detail_snapshot_manual_action_count": m["detail_snapshot_manual_action_count"],
        "detail_snapshot_remaining_count": m["detail_snapshot_remaining_count"],
        "detail_live_future_eligible_count": m["detail_live_future_eligible_count"],
        "detail_continuation_state": m["detail_continuation_state"],
        "detail_run_completed": m["detail_run_completed"],
        "detail_run_failed": m["detail_run_failed"],
        "detail_run_manual_action_required": m["detail_run_manual_action_required"],
        "detail_run_terminal_unavailable": m["detail_run_terminal_unavailable"],
        "detail_reconciled_rows": m["detail_reconciled_rows"],
        "detail_fetched": m["detail_fetched"],
        "detail_failed_count": m["detail_failed_count"],
        "detail_target_count": m["detail_target_count"],
        "detail_fetched_count": m["detail_fetched_count"],
        "detail_saved_count": m["detail_saved_count"],
        "detail_unavailable_count": m["detail_unavailable_count"],
        "detail_manual_action_count": m["detail_manual_action_count"],
        "detail_remaining_count": m["detail_remaining_count"],
        **m["detail_distinct_projection"],
        "listings_staged": m["listings_staged"],
        "listing_pages_requested": m["listing_pages_requested"],
        "jobs_skipped_existing": m["jobs_skipped_existing"],
        "detail_pending": m["detail_pending"],
        "detail_running": m["detail_running"],
        "detail_completed": m["detail_completed"],
        "detail_failed": m["detail_failed"],
        "detail_manual_action_required": m["detail_manual_action_required"],
        "detail_terminal_unavailable": m["detail_terminal_unavailable"],
        "jobs_classified": _first_non_negative_int(
            event_payload.get("jobs_classified"),
            metrics.get("jobs_classified"),
        )
        or 0,
        "new_jobs_added": _first_non_negative_int(
            event_payload.get("new_jobs_added"),
            metrics.get("new_jobs_added"),
            metrics.get("new_jobs_count"),
        )
        or 0,
        "classification_total": _first_non_negative_int(
            event_payload.get("classification_total"),
            metrics.get("classification_total"),
        )
        or 0,
        "ai_run_id": m["ai_run_id"],
        "ai_completed_items": m["ai_completed_items"],
        "ai_failed_items": m["ai_failed_items"],
        "ai_total_items": m["ai_total_items"],
        "manual_action": manual_action,
        "recovery_attempt": _project_recovery_attempt(events),
        "manual_action_resolution": event_payload.get("manual_action_resolution"),
        **issue_metadata,
        "listing_completed": listing_completed,
        "listing_partial": m["listing_partial"],
        "listing_condition_count": m["listing_condition_count"],
        "listing_natural_condition_count": m["listing_natural_condition_count"],
        "listing_capped_condition_count": m["listing_capped_condition_count"],
        "listing_capped_classification_ids": m["listing_capped_classification_ids"],
        "waf_challenge": waf_challenge,
        "waf_challenge_message": waf_event_payload.get("message") if waf_challenge else None,
        "waf_challenge_url": (
            waf_event_payload.get("challenge_url") if waf_challenge else None
        ),
        "ip_blocked": ip_blocked,
        "ip_blocked_message": (
            ip_blocked_event_payload.get("message")
            or issue_metadata["latest_issue_text"]
            if ip_blocked
            else None
        ),
        "error": crawl_job.error_message or event_payload.get("error"),
    }
    from app.crawl_control.task_control_board_service import (
        build_crawl_control_run_projection,
    )

    control_run = build_crawl_control_run_projection(
        crawl_job,
        normalized=snapshot,
    )
    authority = control_run.authority
    snapshot.update(
        {
            "crawl_phase": control_run.crawl_phase,
            "dispatch_plan_id": (
                str(authority.dispatch_plan_id)
                if authority.dispatch_plan_id is not None
                else None
            ),
            "dispatch_plan_fingerprint": authority.dispatch_plan_fingerprint,
            "automation_id": (
                str(authority.automation_id)
                if authority.automation_id is not None
                else None
            ),
            "authored_scope": (
                authority.authored_scope.model_dump(mode="json")
                if authority.authored_scope is not None
                else None
            ),
            "resolved_scope": (
                authority.resolved_scope.model_dump(mode="json")
                if authority.resolved_scope is not None
                else None
            ),
            "readiness": (
                authority.readiness.model_dump(mode="json")
                if authority.readiness is not None
                else None
            ),
            "authority": authority.model_dump(mode="json"),
            "listing_workload": (
                control_run.listing_workload.model_dump(mode="json")
                if control_run.listing_workload is not None
                else None
            ),
            "detail_snapshot": (
                control_run.detail_snapshot.model_dump(mode="json")
                if control_run.detail_snapshot is not None
                else None
            ),
            "recovery_attempt": (
                control_run.recovery_attempt.model_dump(mode="json")
                if control_run.recovery_attempt is not None
                else None
            ),
        }
    )
    return snapshot, control_run


def build_crawl_task_snapshot(
    crawl_job,
    latest_event,
    *,
    now,
    events: list[Any] | None = None,
    category_lookup_cache: dict[str, dict[str, str]] | None = None,
    settings_obj: Any = None,
    db: Session | None = None,
) -> dict[str, Any]:
    snapshot, _control_run = build_crawl_task_snapshot_with_control_run(
        crawl_job,
        latest_event,
        now=now,
        events=events,
        category_lookup_cache=category_lookup_cache,
        settings_obj=settings_obj,
        db=db,
    )
    return snapshot


def collect_progress_payload(
    *,
    repository: CrawlJobRepository | None = None,
    snapshot_builder: Callable[..., dict[str, Any]] | None = None,
) -> dict[str, Any]:
    repo = repository or CrawlJobRepository()
    build_snapshot = snapshot_builder or build_crawl_task_snapshot
    now = utc_now()
    all_progress: dict[str, dict[str, Any]] = {}
    active_progress: dict[str, dict[str, Any]] = {}
    backlog_progress: dict[str, dict[str, Any]] = {}
    category_lookup_cache: dict[str, dict[str, str]] = {}

    db = SessionLocal()
    try:
        crawl_jobs_by_id: dict[str, Any] = {}
        for crawl_job in repo.list_crawl_jobs_by_statuses(
            db,
            statuses=ACTIVE_CRAWL_JOB_STATUSES | ACTIONABLE_CRAWL_JOB_STATUSES,
            limit=50,
        ):
            crawl_jobs_by_id[str(crawl_job.id)] = crawl_job
        for crawl_job in repo.list_recent_crawl_jobs(
            db,
            limit=50,
            updated_since=now - BACKLOG_VISIBLE_WINDOW,
            statuses=TERMINAL_CRAWL_JOB_STATUSES,
        ):
            crawl_jobs_by_id[str(crawl_job.id)] = crawl_job

        crawl_jobs = list(crawl_jobs_by_id.values())
        preload_crawl_job_dispatch_plans(db, crawl_jobs)
        crawl_job_ids = [crawl_job.id for crawl_job in crawl_jobs]
        latest_events_by_job = repo.list_latest_events_for_jobs(
            db,
            crawl_job_ids=crawl_job_ids,
        )
        activity_events_by_job = list_snapshot_context_events_by_job(
            db,
            repository=repo,
            crawl_jobs=crawl_jobs,
            latest_events_by_job=latest_events_by_job,
        )
        preload_category_lookup_cache(
            db,
            crawl_jobs=crawl_jobs,
            latest_events_by_job=latest_events_by_job,
            category_lookup_cache=category_lookup_cache,
        )

        for crawl_job in crawl_jobs:
            latest_event = latest_events_by_job.get(crawl_job.id)
            events = activity_events_by_job.get(crawl_job.id, [])
            snapshot = build_snapshot(
                crawl_job,
                latest_event,
                now=now,
                events=events,
                category_lookup_cache=category_lookup_cache,
            )
            key = str(crawl_job.id)
            snapshot_is_active = is_snapshot_active(snapshot)
            snapshot_is_backlog = is_snapshot_backlog_visible(
                snapshot, crawl_job=crawl_job, now=now
            )
            is_recent_terminal = (
                crawl_job.status in TERMINAL_CRAWL_JOB_STATUSES
                and _within_time_window(now, crawl_job.updated_at, RECENT_TERMINAL_WINDOW)
            )
            if snapshot_is_active or is_recent_terminal or snapshot_is_backlog:
                all_progress[key] = snapshot
            if snapshot_is_active:
                active_progress[key] = snapshot
            if snapshot_is_backlog:
                backlog_progress[key] = snapshot
    finally:
        db.close()

    return {
        "active": active_progress,
        "all": all_progress,
        "backlog": backlog_progress,
        "has_active": len(active_progress) > 0,
        "has_backlog": len(backlog_progress) > 0,
    }
