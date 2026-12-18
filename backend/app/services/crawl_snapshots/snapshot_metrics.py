from __future__ import annotations

from datetime import timedelta
import math
from typing import Any

TERMINAL_CRAWL_JOB_STATUSES = {"completed", "failed", "cancelled"}
ACTIVE_CRAWL_JOB_STATUSES = {"queued", "running", "dispatching", "cancelling"}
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
DETAIL_PROGRESS_EVENT_TYPES = {
    "crawl.detail_attempt",
    "crawl.detail_cohort_frozen",
    "crawl.detail_reconciled",
}
PROGRESS_CONTEXT_EVENT_TYPES = (
    ACTIVITY_INTERVAL_EVENT_TYPES
    | {
        "crawl.page_processed",
        "listing_completed",
        "waf.challenge",
        "waf.challenge_cleared",
        "crawl.ip_blocked",
        "crawl.cancel_requested",
        "crawl.resume_requested",
    }
    | DETAIL_PROGRESS_EVENT_TYPES
)
ISSUE_MESSAGE_EVENT_TYPES = {
    "crawl.failed",
    "crawl.manual_action_required",
    "crawl.ip_blocked",
    "waf.challenge",
}
RECOVERY_OUTCOME_EVENT_TYPES = {
    "crawl.completed": "completed",
    "crawl.failed": "failed",
    "crawl.cancelled": "cancelled",
    "crawl.manual_action_required": "manual_action_required",
}


def _normalize_timestamp_pair(reference_time: Any, timestamp: Any) -> tuple[Any, Any] | None:
    if reference_time is None or timestamp is None:
        return None
    effective_reference = reference_time
    effective_timestamp = timestamp
    if effective_reference.tzinfo is not None and effective_timestamp.tzinfo is None:
        effective_timestamp = effective_timestamp.replace(tzinfo=effective_reference.tzinfo)
    elif effective_reference.tzinfo is None and effective_timestamp.tzinfo is not None:
        effective_reference = effective_reference.replace(tzinfo=effective_timestamp.tzinfo)
    return effective_reference, effective_timestamp


def _elapsed_seconds(reference_time: Any, timestamp: Any) -> int:
    try:
        pair = _normalize_timestamp_pair(reference_time, timestamp)
        if pair is None:
            return 0
        effective_reference, effective_timestamp = pair
        return int((effective_reference - effective_timestamp).total_seconds())
    except (AttributeError, OverflowError, TypeError, ValueError):
        return 0


def _phase_elapsed_seconds(
    *,
    start_event: Any | None,
    end_event: Any | None,
    now,
    fallback_running: bool,
) -> int:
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


def _optional_text(value: Any) -> str | None:
    normalized = str(value or "").strip()
    return normalized or None


def _string_values(*values: Any) -> tuple[str, ...]:
    """Normalize a bounded, ordered list of string IDs from event payloads."""

    result: list[str] = []
    seen: set[str] = set()
    for value in values:
        candidates: list[Any] | tuple[Any, ...]
        if isinstance(value, set):
            candidates = sorted(value, key=lambda item: str(item))
        else:
            candidates = value if isinstance(value, (list, tuple)) else ()
        for candidate in candidates:
            normalized = str(candidate or "").strip()
            if normalized and normalized not in seen:
                result.append(normalized)
                seen.add(normalized)
    return tuple(result)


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


def _to_int(value: Any) -> int:
    if value is None or isinstance(value, bool):
        return 0
    if isinstance(value, float) and not math.isfinite(value):
        return 0
    try:
        return int(value)
    except (TypeError, ValueError, OverflowError):
        return 0


def _max_count(*values: Any) -> int:
    return max((_to_int(value) for value in values), default=0)


def _normalize_source_job_id(value: Any) -> str | None:
    normalized = str(value or "").strip()
    return normalized or None


def _normalize_source_job_ids(value: Any) -> set[str]:
    if not isinstance(value, (list, tuple, set)):
        return set()
    return {
        normalized
        for item in value
        if (normalized := _normalize_source_job_id(item)) is not None
    }


def _project_recovery_attempt(
    events: list[Any] | None,
) -> dict[str, Any] | None:
    ordered_events = list(events or [])
    latest_resume_index = None
    for index in range(len(ordered_events) - 1, -1, -1):
        if getattr(ordered_events[index], "event_type", None) == "crawl.resume_requested":
            latest_resume_index = index
            break
    if latest_resume_index is None:
        return None

    resume_event = ordered_events[latest_resume_index]
    resume_payload = (
        resume_event.payload
        if isinstance(getattr(resume_event, "payload", None), dict)
        else {}
    )
    manual_action = resume_payload.get("manual_action")
    if not isinstance(manual_action, dict):
        manual_action = {}
    strategy = _optional_text(resume_payload.get("strategy"))
    if strategy not in {"fresh_profile", "reuse_open_browser"}:
        strategy = None

    outcome_event = None
    for event in ordered_events[latest_resume_index + 1 :]:
        if getattr(event, "event_type", None) in RECOVERY_OUTCOME_EVENT_TYPES:
            outcome_event = event
            break

    projection = {
        "request_event_sequence": int(resume_event.sequence_no),
        "requested_at": resume_event.created_at,
        "requested_by": (
            _optional_text(resume_payload.get("requested_by"))
            or _optional_text(getattr(resume_event, "emitted_by", None))
        ),
        "strategy": strategy,
        "trigger_classification": _optional_text(manual_action.get("classification")),
        "outcome": "pending",
        "outcome_event_sequence": None,
        "outcome_at": None,
        "outcome_classification": None,
        "outcome_error": None,
    }
    if outcome_event is None:
        return projection

    outcome_payload = (
        outcome_event.payload
        if isinstance(getattr(outcome_event, "payload", None), dict)
        else {}
    )
    outcome_manual_action = outcome_payload.get("manual_action")
    if not isinstance(outcome_manual_action, dict):
        outcome_manual_action = {}
    projection.update(
        {
            "outcome": RECOVERY_OUTCOME_EVENT_TYPES[outcome_event.event_type],
            "outcome_event_sequence": int(outcome_event.sequence_no),
            "outcome_at": outcome_event.created_at,
            "outcome_classification": _optional_text(
                outcome_manual_action.get("classification")
            ),
            "outcome_error": _optional_text(outcome_payload.get("error")),
        }
    )
    return projection


def _project_distinct_detail_progress(
    events: list[Any] | None,
) -> dict[str, int] | None:
    saw_frozen_cohort = False
    target_total = 0
    target_ids: set[str] | None = None
    succeeded_ids: set[str] = set()
    terminal_ids: set[str] = set()
    failed_ids: set[str] = set()
    reconciled_ids: set[str] = set()
    settled_failure_classifications = {
        "id_mismatch",
        "invalid_payload",
        "persist_failure",
        "transient_transport",
    }

    for event in events or []:
        event_type = getattr(event, "event_type", None)
        payload = getattr(event, "payload", None)
        if not isinstance(payload, dict):
            continue

        if event_type == "crawl.detail_cohort_frozen":
            saw_frozen_cohort = True
            cohort_ids = _normalize_source_job_ids(
                payload.get("fetch_cohort_source_job_ids")
            )
            declared_total = _to_int(payload.get("fetch_cohort_distinct"))
            cohort_total = max(len(cohort_ids), declared_total)
            if cohort_total > target_total:
                target_total = cohort_total
                target_ids = (
                    cohort_ids
                    if cohort_ids and len(cohort_ids) == cohort_total
                    else None
                )
            reconciled_ids.update(
                _normalize_source_job_ids(payload.get("reconciled_source_job_ids"))
            )
            continue

        if event_type == "crawl.detail_reconciled":
            reconciled_source_job_id = _normalize_source_job_id(
                payload.get("source_job_id")
            )
            if reconciled_source_job_id is not None:
                reconciled_ids.add(reconciled_source_job_id)
            records = payload.get("records")
            if isinstance(records, list):
                reconciled_ids.update(
                    normalized
                    for record in records
                    if isinstance(record, dict)
                    if (
                        normalized := _normalize_source_job_id(
                            record.get("source_job_id")
                        )
                    )
                    is not None
                )
            continue

        if event_type != "crawl.detail_attempt":
            continue

        source_job_id = _normalize_source_job_id(payload.get("source_job_id"))
        classification = str(payload.get("classification") or "").strip().lower()
        if source_job_id is None or not classification:
            continue
        if classification == "success":
            succeeded_ids.add(source_job_id)
        elif classification == "terminal_unavailable":
            terminal_ids.add(source_job_id)
        elif classification in settled_failure_classifications and not bool(
            payload.get("will_retry")
        ):
            failed_ids.add(source_job_id)

    if not saw_frozen_cohort:
        return None

    if target_ids is not None:
        succeeded_ids.intersection_update(target_ids)
        terminal_ids.intersection_update(target_ids)
        failed_ids.intersection_update(target_ids)

    terminal_ids.difference_update(succeeded_ids)
    failed_ids.difference_update(succeeded_ids | terminal_ids)
    settled_total = len(succeeded_ids | terminal_ids | failed_ids)

    return {
        "detail_distinct_target_total": target_total,
        "detail_distinct_succeeded": len(succeeded_ids),
        "detail_distinct_terminal_unavailable": len(terminal_ids),
        "detail_distinct_failed": len(failed_ids),
        "detail_distinct_reconciled": len(reconciled_ids),
        "detail_distinct_remaining": max(target_total - settled_total, 0),
    }


def _optional_non_negative_int(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value if value >= 0 else None
    if isinstance(value, float):
        if not math.isfinite(value) or value < 0:
            return None
        return int(value)
    try:
        parsed_float = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(parsed_float) or parsed_float < 0:
        return None
    return int(parsed_float)


def _normalize_search_families(value: Any) -> list[str]:
    if isinstance(value, str):
        return [value]
    if isinstance(value, (list, tuple, set)):
        return list(value)
    return []


def extract_snapshot_metrics(
    *,
    crawl_job,
    event_payload: dict[str, Any],
    listing_completed_payload: dict[str, Any],
    request_payload: dict[str, Any],
    events: list[Any] | None,
) -> dict[str, Any]:
    """Compute normalized listing, detail, AI, and backlog metric fields for a crawl job."""

    metrics = crawl_job.metrics if isinstance(crawl_job.metrics, dict) else {}
    normalized_source_site = str(crawl_job.source_site or "").strip().lower()
    raw_job_ids_values = (
        event_payload.get("raw_job_ids_collected"),
        metrics.get("raw_job_ids_collected"),
    )
    raw_job_ids_collected = (
        _max_count(*raw_job_ids_values)
        if any(value is not None for value in raw_job_ids_values)
        else None
    )
    job_ids_collected = _max_count(
        event_payload.get("job_ids_collected"),
        metrics.get("job_ids_collected", 0),
        metrics.get("listings_staged", 0),
    )
    search_family = event_payload.get("search_family") or metrics.get("search_family")
    raw_search_families = (
        event_payload.get("search_families") or metrics.get("search_families") or []
    )
    search_families = _normalize_search_families(raw_search_families)
    jobs_scraped = _to_int(
        event_payload.get(
            "jobs_scraped",
            metrics.get("items_emitted", metrics.get("jobs_saved", 0)),
        )
    )
    jobs_saved_fallback = (
        metrics.get("jobs_saved", metrics.get("ingest_items_seen", 0))
        if normalized_source_site == "offertoday"
        else metrics.get("ingest_items_seen", metrics.get("jobs_saved", 0))
    )
    if metrics.get("detail_snapshot_cutoff_at") and any(
        key in metrics for key in ("ingest_jobs_created", "ingest_jobs_updated", "ingest_jobs_skipped")
    ):
        # A settled item may have been an existing job. Until the completion
        # event arrives, count only writes committed by this detail run.
        jobs_saved_fallback = _to_int(metrics.get("ingest_jobs_created")) + _to_int(
            metrics.get("ingest_jobs_updated")
        )
    jobs_saved = _to_int(event_payload.get("jobs_saved", jobs_saved_fallback))
    ingest_items_failed = _to_int(
        event_payload.get("ingest_items_failed", metrics.get("ingest_items_failed", 0))
    )
    ingest_dead_lettered = _to_int(
        event_payload.get(
            "ingest_dead_lettered", metrics.get("ingest_dead_lettered", 0)
        )
    )
    jobs_settled = _to_int(
        event_payload.get(
            "ingest_items_settled",
            metrics.get(
                "ingest_items_settled",
                jobs_saved + max(ingest_items_failed, ingest_dead_lettered),
            ),
        )
    )
    save_total = _to_int(
        event_payload.get(
            "save_total",
            metrics.get("save_total", metrics.get("items_emitted", 0)),
        )
    )
    total_jobs = _to_int(
        event_payload.get("total_jobs", max(job_ids_collected, jobs_scraped))
    )
    listings_staged = _max_count(
        event_payload.get("listings_staged"),
        listing_completed_payload.get("listings_staged"),
        metrics.get("listings_staged", 0),
    )
    if normalized_source_site == "offertoday":
        listings_staged = max(listings_staged, _to_int(event_payload.get("listings")))
    else:
        listings_staged = max(listings_staged, job_ids_collected)
    listing_partial = any(
        bool(payload.get("listing_partial"))
        for payload in (event_payload, listing_completed_payload, metrics)
    )
    listing_condition_count = _max_count(
        event_payload.get("listing_condition_count"),
        listing_completed_payload.get("listing_condition_count"),
        metrics.get("listing_condition_count", 0),
    )
    listing_natural_condition_count = _max_count(
        event_payload.get("listing_natural_condition_count"),
        listing_completed_payload.get("listing_natural_condition_count"),
        metrics.get("listing_natural_condition_count", 0),
    )
    listing_capped_condition_count = _max_count(
        event_payload.get("listing_capped_condition_count"),
        listing_completed_payload.get("listing_capped_condition_count"),
        metrics.get("listing_capped_condition_count", 0),
    )
    listing_capped_classification_ids = _string_values(
        event_payload.get("listing_capped_classification_ids"),
        listing_completed_payload.get("listing_capped_classification_ids"),
        metrics.get("listing_capped_classification_ids"),
    )
    jobs_skipped_existing = _max_count(
        event_payload.get("jobs_skipped_existing"),
        metrics.get("jobs_skipped_existing", 0),
    )
    detail_selected_rows = _to_int(
        event_payload.get("detail_selected_rows", metrics.get("detail_selected_rows", 0))
    )
    detail_skipped_existing_rows = _to_int(
        event_payload.get(
            "detail_skipped_existing_rows",
            metrics.get("detail_skipped_existing_rows", 0),
        )
    )
    detail_target_rows = _to_int(
        event_payload.get("detail_target_rows", metrics.get("detail_target_rows", total_jobs))
    )
    detail_scope = (
        event_payload.get("detail_scope")
        or metrics.get("detail_scope")
        or request_payload.get("detail_scope")
    )
    detail_segment_index = _to_int(
        event_payload.get(
            "detail_segment_index",
            event_payload.get("segment_index", metrics.get("detail_segment_index", 0)),
        )
    )
    detail_segments_completed = _to_int(
        event_payload.get(
            "detail_segments_completed",
            metrics.get("detail_segments_completed", 0),
        )
    )
    detail_segment_target_rows = _to_int(
        event_payload.get(
            "detail_segment_target_rows",
            event_payload.get(
                "segment_target_rows",
                metrics.get("detail_segment_target_rows", 0),
            ),
        )
    )
    detail_backlog_pending = _to_int(
        event_payload.get(
            "detail_backlog_pending",
            metrics.get("detail_backlog_pending", 0),
        )
    )
    detail_backlog_failed = _to_int(
        event_payload.get(
            "detail_backlog_failed",
            metrics.get("detail_backlog_failed", 0),
        )
    )
    detail_backlog_manual_action_required = _to_int(
        event_payload.get(
            "detail_backlog_manual_action_required",
            metrics.get("detail_backlog_manual_action_required", 0),
        )
    )
    detail_backlog_remaining = _to_int(
        event_payload.get(
            "detail_backlog_remaining",
            metrics.get("detail_backlog_remaining", 0),
        )
    )
    detail_snapshot_cutoff_at = event_payload.get(
        "detail_snapshot_cutoff_at",
        metrics.get("detail_snapshot_cutoff_at"),
    )
    detail_snapshot_target_count = _to_int(
        event_payload.get(
            "detail_snapshot_target_count",
            metrics.get("detail_snapshot_target_count", 0),
        )
    )
    detail_snapshot_fetched_count = _to_int(
        event_payload.get(
            "detail_snapshot_fetched_count",
            metrics.get("detail_snapshot_fetched_count", 0),
        )
    )
    detail_snapshot_failed_count = _to_int(
        event_payload.get(
            "detail_snapshot_failed_count",
            metrics.get("detail_snapshot_failed_count", 0),
        )
    )
    detail_snapshot_unavailable_count = _to_int(
        event_payload.get(
            "detail_snapshot_unavailable_count",
            metrics.get("detail_snapshot_unavailable_count", 0),
        )
    )
    detail_snapshot_manual_action_count = _to_int(
        event_payload.get(
            "detail_snapshot_manual_action_count",
            metrics.get("detail_snapshot_manual_action_count", 0),
        )
    )
    detail_snapshot_remaining_count = _to_int(
        event_payload.get(
            "detail_snapshot_remaining_count",
            metrics.get("detail_snapshot_remaining_count", 0),
        )
    )
    detail_live_future_eligible_count = _to_int(
        event_payload.get(
            "detail_live_future_eligible_count",
            metrics.get("detail_live_future_eligible_count", 0),
        )
    )
    detail_run_cap = _to_int(
        event_payload.get(
            "detail_run_cap",
            metrics.get("detail_run_cap", 0),
        )
    )
    detail_continuation_state = (
        event_payload.get("detail_continuation_state")
        or event_payload.get("continuation_state")
        or metrics.get("detail_continuation_state")
    )
    detail_pending = _to_int(
        event_payload.get("detail_pending", metrics.get("detail_pending", 0))
    )
    detail_running = _to_int(
        event_payload.get("detail_running", metrics.get("detail_running", 0))
    )
    detail_completed = _to_int(
        event_payload.get("detail_completed", metrics.get("detail_completed", 0))
    )
    detail_failed = _to_int(
        event_payload.get("detail_failed", metrics.get("detail_failed", 0))
    )
    detail_manual_action_required = _to_int(
        event_payload.get(
            "detail_manual_action_required",
            metrics.get("detail_manual_action_required", 0),
        )
    )
    detail_terminal_unavailable = _to_int(
        event_payload.get(
            "detail_terminal_unavailable",
            metrics.get("detail_terminal_unavailable", 0),
        )
    )
    detail_run_completed = _to_int(
        event_payload.get("detail_run_completed", metrics.get("detail_run_completed", 0))
    )
    detail_run_failed = _to_int(
        event_payload.get("detail_run_failed", metrics.get("detail_run_failed", 0))
    )
    detail_run_manual_action_required = _to_int(
        event_payload.get(
            "detail_run_manual_action_required",
            metrics.get("detail_run_manual_action_required", 0),
        )
    )
    detail_run_terminal_unavailable = _to_int(
        event_payload.get(
            "detail_run_terminal_unavailable",
            metrics.get("detail_run_terminal_unavailable", 0),
        )
    )
    detail_reconciled_rows = _to_int(
        event_payload.get(
            "detail_reconciled_rows",
            metrics.get("detail_reconciled_rows", 0),
        )
    )
    detail_distinct_progress = (
        _project_distinct_detail_progress(events)
        if normalized_source_site == "offertoday"
        else None
    )
    if detail_snapshot_cutoff_at is not None:
        detail_target_count = detail_snapshot_target_count
        detail_fetched_count = detail_snapshot_fetched_count
        detail_failed_count = detail_snapshot_failed_count
        detail_unavailable_count = detail_snapshot_unavailable_count
        detail_remaining_count = detail_snapshot_remaining_count
    elif detail_distinct_progress is not None:
        detail_target_count = _to_int(
            detail_distinct_progress["detail_distinct_target_total"]
        )
        detail_fetched_count = _to_int(
            detail_distinct_progress["detail_distinct_succeeded"]
        )
        detail_failed_count = _to_int(
            detail_distinct_progress["detail_distinct_failed"]
        )
        detail_unavailable_count = _to_int(
            detail_distinct_progress["detail_distinct_terminal_unavailable"]
        )
        detail_remaining_count = _to_int(
            detail_distinct_progress["detail_distinct_remaining"]
        )
    else:
        detail_target_count = detail_target_rows
        detail_fetched_count = _max_count(
            detail_run_completed,
            max(detail_completed - detail_reconciled_rows, 0),
        )
        detail_failed_count = _max_count(
            detail_failed,
            detail_run_failed,
            ingest_items_failed,
        )
        detail_unavailable_count = _max_count(
            detail_terminal_unavailable,
            detail_run_terminal_unavailable,
        )
        detail_remaining_count = max(
            detail_target_count
            - detail_fetched_count
            - detail_failed_count
            - detail_unavailable_count,
            0,
        )
    detail_manual_action_count = (
        detail_snapshot_manual_action_count
        if detail_snapshot_cutoff_at is not None
        else _max_count(
            detail_manual_action_required,
            detail_run_manual_action_required,
        )
    )
    has_explicit_jobs_saved = (
        "jobs_saved" in metrics and metrics.get("jobs_saved") is not None
    )
    detail_saved_count = (
        jobs_saved
        if detail_snapshot_cutoff_at is not None and has_explicit_jobs_saved
        else (
            _max_count(jobs_saved, detail_run_completed, detail_snapshot_fetched_count)
            if normalized_source_site in {"ctgoodjobs", "jobsdb", "jobstreet_sg"}
            else jobs_saved
        )
    )
    detail_fetched = detail_fetched_count
    ai_run_id = event_payload.get("ai_run_id") or metrics.get("ai_run_id")
    ai_completed_items = _to_int(
        event_payload.get("ai_completed_items", metrics.get("ai_completed_items", 0))
    )
    ai_failed_items = _to_int(
        event_payload.get("ai_failed_items", metrics.get("ai_failed_items", 0))
    )
    ai_total_items = _to_int(
        event_payload.get("ai_total_items", metrics.get("ai_total_items", 0))
    )

    raw_detail_job_index = event_payload.get("detail_job_index")
    if raw_detail_job_index is None:
        raw_detail_job_index = event_payload.get("detail_index")
    detail_job_index = _optional_non_negative_int(raw_detail_job_index)

    raw_detail_job_total = event_payload.get("detail_job_total")
    if raw_detail_job_total is None:
        raw_detail_job_total = event_payload.get("detail_total")
    if raw_detail_job_total is None:
        raw_detail_job_total = detail_target_rows or None
    detail_job_total = _optional_non_negative_int(raw_detail_job_total)

    if detail_distinct_progress is not None:
        detail_distinct_projection: dict[str, Any] = dict(detail_distinct_progress)
    else:
        detail_distinct_projection = {
            "detail_distinct_target_total": None,
            "detail_distinct_succeeded": None,
            "detail_distinct_terminal_unavailable": None,
            "detail_distinct_failed": None,
            "detail_distinct_reconciled": None,
            "detail_distinct_remaining": None,
        }

    page_event_keys: set[tuple[Any, Any]] = set()
    page_event_fallback_count = 0
    for ev in events or ():
        if getattr(ev, "event_type", None) != "crawl.page_processed":
            continue
        ev_payload = ev.payload if isinstance(getattr(ev, "payload", None), dict) else {}
        ev_page = ev_payload.get("current_page")
        ev_category = ev_payload.get("category_id")
        if ev_page is not None:
            key = (ev_category, ev_page)
            try:
                hash(key)
            except TypeError:
                page_event_fallback_count += 1
            else:
                page_event_keys.add(key)
        else:
            page_event_fallback_count += 1
    raw_request_summary = getattr(crawl_job, "listing_request_summary", None)
    request_summary = raw_request_summary if isinstance(raw_request_summary, dict) else {}
    listing_pages_requested = _max_count(
        request_summary.get("pages_requested"),
        len(page_event_keys) + page_event_fallback_count,
        event_payload.get("pages_processed"),
        listing_completed_payload.get("pages_processed"),
        metrics.get("listing_pages_requested", 0),
        metrics.get("pages_requested", 0),
        metrics.get("pages_processed", 0),
    )

    return {
        "metrics": metrics,
        "listing_pages_requested": listing_pages_requested,
        "raw_job_ids_collected": raw_job_ids_collected,
        "job_ids_collected": job_ids_collected,
        "search_family": search_family,
        "search_families": search_families,
        "jobs_scraped": jobs_scraped,
        "jobs_saved": jobs_saved,
        "ingest_items_failed": ingest_items_failed,
        "ingest_dead_lettered": ingest_dead_lettered,
        "jobs_settled": jobs_settled,
        "save_total": save_total,
        "total_jobs": total_jobs,
        "listings_staged": listings_staged,
        "listing_partial": listing_partial,
        "listing_condition_count": listing_condition_count,
        "listing_natural_condition_count": listing_natural_condition_count,
        "listing_capped_condition_count": listing_capped_condition_count,
        "listing_capped_classification_ids": listing_capped_classification_ids,
        "jobs_skipped_existing": jobs_skipped_existing,
        "detail_selected_rows": detail_selected_rows,
        "detail_skipped_existing_rows": detail_skipped_existing_rows,
        "detail_target_rows": detail_target_rows,
        "detail_scope": detail_scope,
        "detail_segment_index": detail_segment_index,
        "detail_segments_completed": detail_segments_completed,
        "detail_segment_target_rows": detail_segment_target_rows,
        "detail_backlog_pending": detail_backlog_pending,
        "detail_backlog_failed": detail_backlog_failed,
        "detail_backlog_manual_action_required": detail_backlog_manual_action_required,
        "detail_backlog_remaining": detail_backlog_remaining,
        "detail_snapshot_cutoff_at": detail_snapshot_cutoff_at,
        "detail_snapshot_target_count": detail_snapshot_target_count,
        "detail_snapshot_fetched_count": detail_snapshot_fetched_count,
        "detail_snapshot_failed_count": detail_snapshot_failed_count,
        "detail_snapshot_unavailable_count": detail_snapshot_unavailable_count,
        "detail_snapshot_manual_action_count": detail_snapshot_manual_action_count,
        "detail_snapshot_remaining_count": detail_snapshot_remaining_count,
        "detail_live_future_eligible_count": detail_live_future_eligible_count,
        "detail_run_cap": detail_run_cap,
        "detail_continuation_state": detail_continuation_state,
        "detail_pending": detail_pending,
        "detail_running": detail_running,
        "detail_completed": detail_completed,
        "detail_failed": detail_failed,
        "detail_manual_action_required": detail_manual_action_required,
        "detail_terminal_unavailable": detail_terminal_unavailable,
        "detail_run_completed": detail_run_completed,
        "detail_run_failed": detail_run_failed,
        "detail_run_manual_action_required": detail_run_manual_action_required,
        "detail_run_terminal_unavailable": detail_run_terminal_unavailable,
        "detail_reconciled_rows": detail_reconciled_rows,
        "detail_target_count": detail_target_count,
        "detail_fetched_count": detail_fetched_count,
        "detail_failed_count": detail_failed_count,
        "detail_unavailable_count": detail_unavailable_count,
        "detail_remaining_count": detail_remaining_count,
        "detail_manual_action_count": detail_manual_action_count,
        "detail_saved_count": detail_saved_count,
        "detail_fetched": detail_fetched,
        "detail_distinct_projection": detail_distinct_projection,
        "ai_run_id": ai_run_id,
        "ai_completed_items": ai_completed_items,
        "ai_failed_items": ai_failed_items,
        "ai_total_items": ai_total_items,
        "detail_job_index": detail_job_index,
        "detail_job_total": detail_job_total,
    }
