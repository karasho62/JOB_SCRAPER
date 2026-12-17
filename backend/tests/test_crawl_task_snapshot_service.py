from __future__ import annotations

from datetime import UTC, datetime
from types import SimpleNamespace
from uuid import UUID

import pytest

from app.crawl_control.contracts import (
    AuthoredCrawlScopeV1,
    QueryTargetSnapshotV1,
    ResolvedRunScopeV1,
    SelectedClassificationSnapshotV1,
)
from app.crawl_control.task_control_board_contracts import (
    ListingRecoveryProjectionV1,
)
from app.crawl_control.task_control_board_service import (
    build_crawl_task_detail_projection,
)
from app.schemas.crawl_job import CrawlTaskListItemSchema
from app.services.crawl_task_snapshot_service import build_crawl_task_snapshot
from app.source_classifications.domain import payload_fingerprint

NOW = datetime(2026, 7, 15, 12, 0, tzinfo=UTC)
CRAWL_JOB_ID = UUID("00000000-0000-0000-0000-000000000001")
DISPATCH_PLAN_ID = UUID("00000000-0000-0000-0000-000000000002")


def _dispatch_plan(*, source_site, request_payload, metrics):
    phase = request_payload.get("crawl_phase", "listing")
    raw_ids = request_payload.get("category_ids") or [1]
    classification_ids = tuple(f"{source_site}:{raw_id}" for raw_id in raw_ids)
    authored_scope = AuthoredCrawlScopeV1(
        source_site=source_site,
        mode="selected" if request_payload.get("category_ids") else "all",
        classification_ids=(
            classification_ids if request_payload.get("category_ids") else ()
        ),
    )
    selected = tuple(
        SelectedClassificationSnapshotV1(
            node_key=classification_id,
            classification_id=classification_id,
            native_label=classification_id,
            native_path=(classification_id,),
            query_semantics_hash="a" * 64,
        )
        for classification_id in classification_ids
    )
    targets = []
    for index, classification_id in enumerate(classification_ids, start=1):
        if source_site == "jobsdb":
            adapter = "jobsdb.classification"
            parameters = {"native_id": index}
        elif source_site == "ctgoodjobs":
            adapter = "ctgoodjobs.category"
            parameters = {
                "native_id": f"cat{index}",
                "url_path": f"/jobs/jobs-in-cat{index}",
                "crawl_mode": "headed",
            }
        else:
            adapter = "offertoday.category"
            parameters = {
                "category_code": index,
                "endpoint": "browse",
                "keyword": "",
                "rcd_type": 7,
            }
        targets.append(
            QueryTargetSnapshotV1(
                adapter=adapter,
                classification_id=classification_id,
                parameters=parameters,
                query_target_fingerprint=payload_fingerprint(
                    {
                        "adapter": adapter,
                        "classification_id": classification_id,
                        **parameters,
                    }
                ),
            )
        )
    expansion_hash = payload_fingerprint(
        [
            {
                "node_key": item.node_key,
                "classification_id": item.classification_id,
                "query_semantics_hash": item.query_semantics_hash,
            }
            for item in selected
        ]
    )
    resolved_scope = ResolvedRunScopeV1(
        source_site=source_site,
        authored_scope=authored_scope,
        selected_classifications=selected,
        classification_expansion_hash=expansion_hash,
        query_targets=tuple(targets),
        query_target_count=len(targets),
    )
    crawl_mode = request_payload.get("crawl_mode") or (
        "headed" if source_site == "ctgoodjobs" else "headless"
    )
    listing_settings = None
    detail_settings = None
    detail_target_count = 0
    if phase == "listing":
        page_depth = int(request_payload.get("max_pages") or 1)
        listing_settings = {
            "crawl_mode": crawl_mode,
            "page_depth": page_depth,
            "run_page_cap": len(targets) * page_depth,
        }
    else:
        detail_target_count = max(
            int(metrics.get("detail_snapshot_target_count") or 0),
            int(metrics.get("detail_target_rows") or 0),
            int(metrics.get("segment_target_rows") or 0),
        )
        detail_run_cap = int(
            request_payload.get("detail_limit")
            or metrics.get("detail_run_cap")
            or max(detail_target_count, 1)
        )
        detail_settings = {
            "crawl_mode": crawl_mode,
            "backlog_scope": {"kind": "source_backlog"},
            "limit": {
                "kind": "stop_after",
                "detail_run_cap": detail_run_cap,
            },
        }
    return SimpleNamespace(
        id=DISPATCH_PLAN_ID,
        source_site=source_site,
        crawl_phase=phase,
        trigger_kind="one_off",
        automation_id_snapshot=None,
        authored_scope=authored_scope,
        resolved_scope=resolved_scope,
        listing_settings=listing_settings,
        detail_settings=detail_settings,
        readiness={
            "status": "ready",
            "checked_at": NOW,
            "blocking_errors": [],
            "capabilities": {},
        },
        plan_fingerprint="b" * 64,
        state="consumed",
        detail_target_count=detail_target_count,
    )


def _crawl_job(
    *,
    metrics=None,
    request_payload=None,
    source_site="jobsdb",
    status="completed",
):
    request_payload = request_payload or {}
    metrics = metrics or {}
    dispatch_plan = _dispatch_plan(
        source_site=source_site,
        request_payload=request_payload,
        metrics=metrics,
    )
    return SimpleNamespace(
        id=CRAWL_JOB_ID,
        status=status,
        source_site=source_site,
        trigger_type="manual",
        schedule_id=None,
        request_payload=request_payload,
        metrics=metrics,
        dispatch_plan=dispatch_plan,
        dispatch_plan_id=dispatch_plan.id,
        dispatch_plan_fingerprint=dispatch_plan.plan_fingerprint,
        queued_at=NOW,
        started_at=NOW,
        completed_at=NOW,
        updated_at=NOW,
        error_message=None,
    )


def _event(payload, event_type="listing_completed"):
    return SimpleNamespace(
        event_type=event_type,
        payload=dict(payload),
        created_at=NOW,
    )


def test_snapshot_without_an_event_collection_uses_saved_page_counts() -> None:
    job = _crawl_job(metrics={"listing_pages_requested": 9})
    snapshot = build_crawl_task_snapshot(job, latest_event=None, now=NOW)
    assert snapshot["latest_event_sequence"] == 0
    assert snapshot["listing_pages_requested"] == 9


@pytest.mark.parametrize("source_site", ["jobsdb", "ctgoodjobs", "offertoday"])
@pytest.mark.parametrize(
    ("status", "event_type", "payload"),
    [
        ("completed", "crawl.completed", {"message": "Read fixture event 6"}),
        ("completed", "crawl.completed", {"detail": "All planned pages collected"}),
        ("running", "crawl.log", {"message": "Fetching the next detail"}),
        (
            "running",
            "waf.challenge_cleared",
            {"message": "WAF verification completed in the browser window."},
        ),
        ("cancelling", "crawl.cancel_requested", {"message": "Cancellation accepted"}),
    ],
)
def test_informational_event_does_not_invent_an_issue(source_site, status, event_type, payload):
    job = _crawl_job(source_site=source_site, status=status)
    event = _event(payload, event_type=event_type)
    snapshot = build_crawl_task_snapshot(job, event, now=NOW, events=[event])

    assert snapshot["issue_class"] is None
    assert snapshot["latest_issue_text"] is None
    assert snapshot["error"] is None
    assert build_crawl_task_detail_projection(job, normalized=snapshot).issue is None
    assert event.payload == payload


@pytest.mark.parametrize("status", ["completed", "failed", "cancelled", "running"])
def test_informational_event_does_not_replace_a_retained_issue(status):
    job = _crawl_job(status=status)
    job.error_message = "Retained detail write failure"
    event = _event({"message": "Normal progress notice", "detail": "Progress details"}, "crawl.log")
    snapshot = build_crawl_task_snapshot(job, event, now=NOW, events=[event])

    assert snapshot["issue_class"] == "infrastructure_failure"
    assert snapshot["latest_issue_text"] == job.error_message
    assert snapshot["error"] == job.error_message
    assert build_crawl_task_detail_projection(job, normalized=snapshot).issue.summary == job.error_message


def test_explicit_issue_error_precedes_saved_error_and_informational_message():
    job = _crawl_job()
    job.error_message = "Earlier detail failure"
    event = _event({"error": "Current detail failure", "message": "Normal completion notice"}, "crawl.completed")
    snapshot = build_crawl_task_snapshot(job, event, now=NOW, events=[event])

    assert snapshot["issue_class"] == "infrastructure_failure"
    assert snapshot["latest_issue_text"] == "Current detail failure"
    assert build_crawl_task_detail_projection(job, normalized=snapshot).issue.summary == "Current detail failure"


@pytest.mark.parametrize("source_site", ["jobsdb", "ctgoodjobs", "offertoday"])
@pytest.mark.parametrize(
    ("payload", "saved_code", "expected_code"),
    [
        ({"api_code": 0}, None, None),
        ({"api_code": 0}, "LOCAL_IO", "LOCAL_IO"),
        ({"code": 0}, "LOCAL_IO", "0"),
        ({"api_code": 4321, "code": 4321}, None, "4321"),
    ],
)
def test_issue_code_preserves_explicit_and_saved_diagnostics_not_source_response(
    source_site, payload, saved_code, expected_code,
):
    job = _crawl_job(source_site=source_site, status="failed")
    job.error_message = "Retained executor failure"
    job.error_code = saved_code
    event = _event({**payload, "error": job.error_message}, "crawl.failed")
    before = dict(event.payload)
    snapshot = build_crawl_task_snapshot(job, event, now=NOW, events=[event])
    issue = build_crawl_task_detail_projection(job, normalized=snapshot).issue

    assert issue.code == expected_code
    assert issue.summary == job.error_message
    assert event.payload == before


@pytest.mark.parametrize(
    ("event_type", "payload", "issue_class", "text"),
    [
        ("crawl.failed", {"message": "Executor stopped unexpectedly"}, "infrastructure_failure", "Executor stopped unexpectedly"),
        ("crawl.failed", {"detail": "Executor failed before startup"}, "infrastructure_failure", "Executor failed before startup"),
        ("waf.challenge", {"message": "Verification is required"}, "waf_challenge", "Verification is required"),
        ("crawl.ip_blocked", {"message": "IP blocked by source"}, "ip_blocked", "IP blocked by source"),
    ],
)
def test_issue_event_retains_its_message_fallback(event_type, payload, issue_class, text):
    job = _crawl_job(status="failed" if event_type == "crawl.failed" else "running")
    event = _event(payload, event_type)
    snapshot = build_crawl_task_snapshot(job, event, now=NOW, events=[event])

    assert snapshot["issue_class"] == issue_class
    assert snapshot["latest_issue_text"] == text
    assert build_crawl_task_detail_projection(job, normalized=snapshot).issue.summary == text


def test_removed_dispatch_plan_tombstone_keeps_terminal_task_projectable() -> None:
    removed_plan_id = UUID("0c4418c9-2327-4c75-8268-f71f62369cd2")
    crawl_job = _crawl_job(
        status="cancelled",
        request_payload={
            "source_site": "jobsdb",
            "crawl_phase": "detail",
            "crawl_mode": "headless",
            "detail_scope": "crawl_scope",
            "detail_limit": 3803,
            "removed_dispatch_plan": {
                "reason": "historical_listing_deduplication",
                "plan_id": str(removed_plan_id),
                "plan_fingerprint": "c" * 64,
            },
        },
        metrics={
            "detail_snapshot_target_count": 3803,
            "detail_snapshot_fetched_count": 87,
            "detail_snapshot_remaining_count": 3716,
            "detail_run_cap": 5000,
        },
    )
    crawl_job.dispatch_plan = None
    crawl_job.dispatch_plan_id = None
    crawl_job.dispatch_plan_fingerprint = None

    snapshot = build_crawl_task_snapshot(
        crawl_job,
        latest_event=None,
        now=NOW,
        events=[],
    )

    assert snapshot["status"] == "cancelled"
    assert snapshot["dispatch_plan_id"] == str(removed_plan_id)
    assert snapshot["detail_snapshot_target_count"] == 3803
    assert snapshot["detail_snapshot_remaining_count"] == 3716
    detail = build_crawl_task_detail_projection(crawl_job, normalized=snapshot)
    list_item = CrawlTaskListItemSchema.model_validate(snapshot)
    assert list_item.authority.authority_kind == "removed_dispatch_plan"
    assert detail.run.authority.model_dump(mode="json") == {
        "authority_kind": "removed_dispatch_plan",
        "dispatch_plan_id": str(removed_plan_id),
        "dispatch_plan_fingerprint": "c" * 64,
        "plan_state": "removed",
        "automation_id": None,
        "authored_scope": None,
        "resolved_scope": None,
        "readiness": None,
        "removal_reason": "historical_listing_deduplication",
    }


def test_snapshot_preserves_raw_ids_as_optional_and_uses_larger_counter() -> None:
    event = _event(
        {
            "phase": 1,
            "raw_job_ids_collected": 3,
            "job_ids_collected": 2,
            "listings_staged": 2,
        }
    )
    snapshot = build_crawl_task_snapshot(
        _crawl_job(metrics={"raw_job_ids_collected": 5}),
        event,
        now=NOW,
        events=[event],
    )

    assert snapshot["raw_job_ids_collected"] == 5


def test_snapshot_preserves_page_depth_partial_listing_targets_for_recovery() -> None:
    capped_ids = ["offertoday:100001", "offertoday:100002"]
    event = _event(
        {
            "phase": 1,
            "listing_partial": True,
            "listing_condition_count": 23,
            "listing_capped_condition_count": 5,
            "listing_capped_classification_ids": capped_ids,
            "pages_processed": 408,
        }
    )
    crawl_job = _crawl_job(
        source_site="offertoday",
        request_payload={
            "crawl_phase": "listing",
            "category_ids": list(range(23)),
            "max_pages": 40,
        },
        metrics={
            "pages_processed": 408,
            "listing_partial": True,
            "listing_condition_count": 23,
            "listing_capped_condition_count": 5,
            "listing_capped_classification_ids": capped_ids,
        },
    )
    snapshot = build_crawl_task_snapshot(
        crawl_job,
        event,
        now=NOW,
        events=[event],
    )

    assert snapshot["listing_partial"] is True
    assert snapshot["listing_condition_count"] == 23
    assert snapshot["listing_capped_condition_count"] == 5
    assert snapshot["listing_capped_classification_ids"] == tuple(capped_ids)

    detail = build_crawl_task_detail_projection(crawl_job, normalized=snapshot)
    assert detail.listing_recovery is not None
    assert detail.listing_recovery.listing_partial is True
    assert detail.listing_recovery.capped_query_target_count == 5
    assert detail.listing_recovery.capped_classification_ids == tuple(capped_ids)
    assert detail.listing_recovery.continuation_supported is True

    malformed_event = _event(
        {
            "phase": 1,
            "listing_partial": True,
            "listing_condition_count": 23,
            "listing_capped_condition_count": 1,
            "listing_capped_classification_ids": ["100001"],
            "pages_processed": 408,
        }
    )
    malformed_job = _crawl_job(
        source_site="offertoday",
        request_payload=crawl_job.request_payload,
        metrics={
            **crawl_job.metrics,
            "listing_capped_condition_count": 1,
            "listing_capped_classification_ids": ["100001"],
        },
    )
    malformed_snapshot = build_crawl_task_snapshot(
        malformed_job,
        malformed_event,
        now=NOW,
        events=[malformed_event],
    )
    malformed_detail = build_crawl_task_detail_projection(
        malformed_job,
        normalized=malformed_snapshot,
    )
    assert malformed_detail.listing_recovery is not None
    assert malformed_detail.listing_recovery.continuation_supported is False

    cancelled = _crawl_job(
        source_site="offertoday",
        status="cancelled",
        request_payload=crawl_job.request_payload,
        metrics=crawl_job.metrics,
    )
    cancelled_snapshot = build_crawl_task_snapshot(
        cancelled,
        event,
        now=NOW,
        events=[event],
    )
    assert (
        build_crawl_task_detail_projection(
            cancelled,
            normalized=cancelled_snapshot,
        ).listing_recovery
        is None
    )


def test_listing_recovery_contract_rejects_invalid_capped_shape() -> None:
    with pytest.raises(ValueError, match="Capped Query Target count"):
        ListingRecoveryProjectionV1(
            listing_partial=True,
            query_target_count=2,
            capped_query_target_count=3,
            page_depth=40,
            pages_requested=10,
            capped_classification_ids=("offertoday:100001",),
            continuation_supported=True,
        )

    with pytest.raises(ValueError, match="non-empty"):
        ListingRecoveryProjectionV1(
            listing_partial=True,
            query_target_count=2,
            capped_query_target_count=1,
            page_depth=40,
            pages_requested=10,
            capped_classification_ids=("",),
            continuation_supported=False,
        )


def test_snapshot_omits_raw_ids_value_when_field_is_absent() -> None:
    event = _event({"phase": 1, "job_ids_collected": 2, "listings_staged": 2})

    snapshot = build_crawl_task_snapshot(
        _crawl_job(),
        event,
        now=NOW,
        events=[event],
    )

    assert snapshot["raw_job_ids_collected"] is None


def test_snapshot_exposes_normalized_detail_metrics() -> None:
    event = _event(
        {
            "phase": 2,
            "detail_target_rows": 4,
            "detail_completed": 3,
            "detail_reconciled_rows": 1,
            "detail_failed": 2,
            "jobs_saved": 2,
        },
        event_type="crawl.detail_reconciled",
    )

    snapshot = build_crawl_task_snapshot(
        _crawl_job(request_payload={"crawl_phase": "detail"}),
        event,
        now=NOW,
        events=[event],
    )

    assert snapshot["detail_target_rows"] == 4
    assert snapshot["detail_reconciled_rows"] == 1
    assert snapshot["detail_fetched"] == 2
    assert snapshot["detail_failed_count"] == 2


def test_snapshot_exposes_common_detail_run_metrics_and_conserves_remaining() -> None:
    event = _event({"phase": 2}, event_type="crawl.detail_progress")
    snapshot = build_crawl_task_snapshot(
        _crawl_job(
            source_site="ctgoodjobs",
            status="running",
            request_payload={"crawl_phase": "detail"},
            metrics={
                "detail_target_rows": 10,
                "detail_run_completed": 3,
                "detail_run_failed": 2,
                "detail_run_terminal_unavailable": 1,
                "detail_run_manual_action_required": 1,
            },
        ),
        event,
        now=NOW,
        events=[event],
    )

    assert snapshot["detail_target_count"] == 10
    assert snapshot["detail_fetched_count"] == 3
    assert snapshot["detail_saved_count"] == 3
    assert snapshot["detail_failed_count"] == 2
    assert snapshot["detail_unavailable_count"] == 1
    assert snapshot["detail_manual_action_count"] == 1
    assert snapshot["detail_remaining_count"] == 4


def test_snapshot_common_detail_metrics_are_numeric_zeros() -> None:
    event = _event({"phase": 2}, event_type="crawl.detail_progress")
    snapshot = build_crawl_task_snapshot(
        _crawl_job(
            source_site="jobsdb",
            status="running",
            request_payload={"crawl_phase": "detail"},
        ),
        event,
        now=NOW,
        events=[event],
    )

    assert snapshot["detail_target_count"] == 0
    assert snapshot["detail_fetched_count"] == 0
    assert snapshot["detail_saved_count"] == 0
    assert snapshot["detail_failed_count"] == 0
    assert snapshot["detail_unavailable_count"] == 0
    assert snapshot["detail_manual_action_count"] == 0
    assert snapshot["detail_remaining_count"] == 0


def test_completed_listing_ignores_independently_owned_detail_row_states() -> None:
    completed = _event({"phase": 1}, event_type="crawl.completed")
    snapshot = build_crawl_task_snapshot(
        _crawl_job(
            source_site="ctgoodjobs",
            status="completed",
            request_payload={"crawl_phase": "listing"},
            metrics={
                "listings_staged": 3017,
                "detail_running": 2986,
                "detail_failed": 31,
            },
        ),
        completed,
        now=NOW,
        events=[completed],
    )

    assert snapshot["operator_state"] == "completed"
    assert snapshot["metric_scope"] == "listing_run"


def test_completed_detail_run_with_frozen_remaining_work_is_backlog() -> None:
    snapshot = build_crawl_task_snapshot(
        _crawl_job(
            request_payload={"crawl_phase": "detail"},
            metrics={
                "detail_snapshot_cutoff_at": NOW.isoformat(),
                "detail_snapshot_target_count": 100,
                "detail_snapshot_fetched_count": 7,
                "detail_snapshot_remaining_count": 93,
                "detail_run_completed": 7,
            },
        ),
        _event({"phase": 2}, event_type="crawl.completed"),
        now=NOW,
        events=[],
    )

    assert snapshot["operator_state"] == "completed_with_downstream_backlog"
    assert snapshot["metric_scope"] == "backlog_pool"


def test_frozen_snapshot_remaining_is_separate_from_live_future_backlog() -> None:
    event = _event(
        {
            "phase": 2,
            "detail_backlog_remaining": 999,
        },
        event_type="crawl.detail_progress",
    )
    snapshot = build_crawl_task_snapshot(
        _crawl_job(
            source_site="jobsdb",
            status="running",
            request_payload={"crawl_phase": "detail"},
            metrics={
                "detail_run_cap": 10,
                "detail_snapshot_cutoff_at": NOW.isoformat(),
                "detail_snapshot_target_count": 10,
                "detail_snapshot_fetched_count": 3,
                "detail_snapshot_failed_count": 2,
                "detail_snapshot_unavailable_count": 1,
                "detail_snapshot_manual_action_count": 1,
                "detail_snapshot_remaining_count": 4,
                "detail_live_future_eligible_count": 27,
                "jobs_saved": 3,
            },
        ),
        event,
        now=NOW,
        events=[event],
    )

    assert snapshot["detail_run_cap"] == 10
    assert snapshot["detail_target_count"] == 10
    assert snapshot["detail_fetched_count"] == 3
    assert snapshot["detail_failed_count"] == 2
    assert snapshot["detail_unavailable_count"] == 1
    assert snapshot["detail_manual_action_count"] == 1
    assert snapshot["detail_remaining_count"] == 4
    assert snapshot["detail_snapshot_remaining_count"] == 4
    assert snapshot["detail_live_future_eligible_count"] == 27
    assert snapshot["detail_backlog_remaining"] == 999


def test_snapshot_projects_cancelling_as_live_operator_state() -> None:
    cancel_requested = _event(
        {"status": "cancelling"},
        event_type="crawl.cancel_requested",
    )
    snapshot = build_crawl_task_snapshot(
        _crawl_job(status="cancelling"),
        cancel_requested,
        now=NOW,
        events=[cancel_requested],
    )

    assert snapshot["persisted_status"] == "cancelling"
    assert snapshot["status"] == "cancelling"
    assert snapshot["operator_state"] == "live"


def test_offertoday_common_metrics_prefer_distinct_frozen_cohort() -> None:
    cohort = _event(
        {
            "fetch_cohort_source_job_ids": ["job-1", "job-2", "job-3", "job-4"],
            "fetch_cohort_distinct": 4,
        },
        event_type="crawl.detail_cohort_frozen",
    )
    success = _event(
        {"source_job_id": "job-1", "classification": "success"},
        event_type="crawl.detail_attempt",
    )
    unavailable = _event(
        {"source_job_id": "job-2", "classification": "terminal_unavailable"},
        event_type="crawl.detail_attempt",
    )
    failure = _event(
        {
            "source_job_id": "job-3",
            "classification": "invalid_payload",
            "will_retry": False,
        },
        event_type="crawl.detail_attempt",
    )
    snapshot = build_crawl_task_snapshot(
        _crawl_job(
            source_site="offertoday",
            status="manual_action_required",
            request_payload={"crawl_phase": "detail"},
            metrics={"jobs_saved": 1, "detail_run_manual_action_required": 1},
        ),
        failure,
        now=NOW,
        events=[cohort, success, unavailable, failure],
    )

    assert snapshot["detail_target_count"] == 4
    assert snapshot["detail_fetched_count"] == 1
    assert snapshot["detail_saved_count"] == 1
    assert snapshot["detail_failed_count"] == 1
    assert snapshot["detail_unavailable_count"] == 1
    assert snapshot["detail_manual_action_count"] == 1
    assert snapshot["detail_remaining_count"] == 1


def test_snapshot_projects_detail_segment_and_backlog_metrics() -> None:
    event = _event(
        {
            "phase": 2,
            "detail_scope": "global",
            "segment_index": 2,
            "segment_target_rows": 5000,
            "continuation_state": "continuing",
            "detail_backlog_remaining": 7431,
        },
        event_type="crawl.detail_segment",
    )
    crawl_job = _crawl_job(
        source_site="offertoday",
        request_payload={"crawl_phase": "detail", "detail_scope": "global"},
        metrics={
            "detail_segments_completed": 2,
            "detail_backlog_pending": 7400,
            "detail_backlog_failed": 20,
            "detail_backlog_manual_action_required": 11,
        },
    )

    snapshot = build_crawl_task_snapshot(
        crawl_job,
        event,
        now=NOW,
        events=[event],
    )

    assert snapshot["detail_scope"] == "global"
    assert snapshot["detail_segment_index"] == 2
    assert snapshot["detail_segments_completed"] == 2
    assert snapshot["detail_segment_target_rows"] == 5000
    assert snapshot["detail_backlog_pending"] == 7400
    assert snapshot["detail_backlog_failed"] == 20
    assert snapshot["detail_backlog_manual_action_required"] == 11
    assert snapshot["detail_backlog_remaining"] == 7431
    assert snapshot["detail_continuation_state"] == "continuing"


def test_snapshot_preserves_resumable_manual_action_after_later_progress_event() -> (
    None
):
    manual_action_event = _event(
        {
            "request_payload": {
                "crawl_phase": "detail",
                "crawl_mode": "headless",
            },
            "manual_action": {
                "action_type": "session_recovery",
                "source_site": "offertoday",
                "stage": "detail",
                "classification": "ip_blocked",
                "blocked_url": "https://www.offertoday.com/hk/search",
                "message": "Rotate the network before resuming",
                "resume_supported": True,
                "reuse_open_browser_supported": True,
                "browser_channel": "msedge",
                "browser_profile_path": "C:/profiles/offertoday",
                "preferred_resume_strategy": "reuse_open_browser",
            },
        },
        event_type="crawl.manual_action_required",
    )
    later_progress_event = _event(
        {
            "continuation_state": "manual_action_required",
            "detail_backlog_remaining": 5919,
            "message": "Normal segment progress",
        },
        event_type="crawl.detail_segment",
    )

    snapshot = build_crawl_task_snapshot(
        _crawl_job(
            source_site="offertoday",
            status="manual_action_required",
            request_payload={"crawl_phase": "detail", "crawl_mode": "headless"},
        ),
        later_progress_event,
        now=NOW,
        events=[manual_action_event, later_progress_event],
    )

    manual_action = snapshot["manual_action"]
    assert manual_action["action_type"] == "session_recovery"
    assert manual_action["source_site"] == "offertoday"
    assert manual_action["stage"] == "detail"
    assert manual_action["classification"] == "ip_blocked"
    assert manual_action["resume_supported"] is True
    assert manual_action["reuse_open_browser_supported"] is True
    assert manual_action["browser_channel"] == "msedge"
    assert manual_action["browser_profile_path"] == "C:/profiles/offertoday"
    assert manual_action["preferred_resume_strategy"] == "reuse_open_browser"
    assert manual_action["resume_context"]["crawl_phase"] == "detail"
    assert manual_action["resume_context"]["crawl_mode"] == "headless"
    assert snapshot["issue_class"] == "ip_blocked"
    assert snapshot["latest_issue_text"] == "Rotate the network before resuming"


def test_snapshot_does_not_expose_stale_manual_action_after_completion() -> None:
    manual_action_event = _event(
        {
            "manual_action": {
                "action_type": "session_recovery",
                "classification": "ip_blocked",
                "resume_supported": True,
            }
        },
        event_type="crawl.manual_action_required",
    )
    completed_event = _event({}, event_type="crawl.completed")

    snapshot = build_crawl_task_snapshot(
        _crawl_job(status="completed"),
        completed_event,
        now=NOW,
        events=[manual_action_event, completed_event],
    )

    assert snapshot["manual_action"] is None
    assert snapshot["issue_class"] is None
    assert snapshot["latest_issue_text"] is None


def test_snapshot_does_not_inject_jobsdb_browser_defaults_for_offertoday(
    monkeypatch,
) -> None:
    monkeypatch.setattr(
        "app.services.crawl_task_snapshot_service.settings.jobsdb_headed_browser_channel",
        "jobsdb-browser",
    )
    monkeypatch.setattr(
        "app.services.crawl_task_snapshot_service.settings.jobsdb_headed_browser_user_data_dir",
        "C:/profiles/jobsdb",
    )
    monkeypatch.setattr(
        "app.services.crawl_task_snapshot_service.settings.offertoday_headed_browser_channel",
        "offertoday-browser",
    )
    monkeypatch.setattr(
        "app.services.crawl_task_snapshot_service.settings.offertoday_headed_browser_user_data_dir",
        "C:/profiles/offertoday",
    )
    manual_action_event = _event(
        {
            "manual_action": {
                "action_type": "session_recovery",
                "source_site": "offertoday",
                "classification": "ip_blocked",
                "resume_supported": True,
            }
        },
        event_type="crawl.manual_action_required",
    )

    snapshot = build_crawl_task_snapshot(
        _crawl_job(source_site="offertoday", status="manual_action_required"),
        manual_action_event,
        now=NOW,
        events=[manual_action_event],
    )

    manual_action = snapshot["manual_action"]
    assert manual_action["browser_channel"] == "offertoday-browser"
    assert manual_action["browser_profile_path"] == "C:/profiles/offertoday"
    assert manual_action["reuse_open_browser_supported"] is True


def test_snapshot_projects_recorded_detail_pacing_and_missing_value() -> None:
    pacing = {
        "interval_min_seconds": 1.0,
        "interval_max_seconds": 3.0,
        "burst_size": 20,
        "burst_pause_seconds": 30.0,
    }
    recorded = build_crawl_task_snapshot(
        _crawl_job(request_payload={"crawl_phase": "detail", "detail_pacing": pacing}),
        None,
        now=NOW,
        events=[],
    )
    without_pacing = build_crawl_task_snapshot(
        _crawl_job(request_payload={"crawl_phase": "detail"}),
        None,
        now=NOW,
        events=[],
    )

    assert recorded["detail_pacing"] == pacing
    assert without_pacing["detail_pacing"] is None
    assert "detail_attempt_count" not in recorded

    malformed = build_crawl_task_snapshot(
        _crawl_job(
            request_payload={
                "crawl_phase": "detail",
                "detail_pacing": {"interval_min_seconds": -1},
            }
        ),
        None,
        now=NOW,
        events=[],
    )
    assert malformed["detail_pacing"] is None

    listing = build_crawl_task_snapshot(
        _crawl_job(request_payload={"crawl_phase": "listing", "detail_pacing": pacing}),
        None,
        now=NOW,
        events=[],
    )
    assert listing["detail_pacing"] is None


@pytest.mark.parametrize(
    ("classification", "expected_issue_class", "expected_ip_blocked"),
    [
        ("source_blocked", "source_blocked", False),
        ("access_denied", "access_denied", False),
        ("auth_expired", "session_expired", False),
        ("waf_challenge", "waf_challenge", False),
        ("ip_blocked", "ip_blocked", True),
    ],
)
def test_snapshot_explicit_classification_precedes_substring_fallbacks(
    classification: str,
    expected_issue_class: str,
    expected_ip_blocked: bool,
) -> None:
    manual_action_event = _event(
        {
            "manual_action": {
                "action_type": "session_recovery",
                "source_site": "jobsdb",
                "stage": "detail_page",
                "classification": classification,
                "blocked_url": "https://hk.jobsdb.com/job/123",
                # Deliberately contains substrings that would hijack naive fallbacks
                "message": "Possible IP block or verify captcha prompt on source page",
                "resume_supported": True,
            }
        },
        event_type="crawl.manual_action_required",
    )

    snapshot = build_crawl_task_snapshot(
        _crawl_job(source_site="jobsdb", status="manual_action_required"),
        manual_action_event,
        now=NOW,
        events=[manual_action_event],
    )

    assert snapshot["issue_class"] == expected_issue_class
    assert snapshot["ip_blocked"] is expected_ip_blocked
    if not expected_ip_blocked:
        assert snapshot["ip_blocked_message"] is None

