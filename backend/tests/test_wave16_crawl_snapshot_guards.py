from __future__ import annotations

import json
import math
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID

import pytest

from app.crawl_control.contracts import (
    AuthoredCrawlScopeV1,
    QueryTargetSnapshotV1,
    ResolvedRunScopeV1,
    SelectedClassificationSnapshotV1,
)
from app.schemas.crawl_job import CrawlTaskListItemSchema
from app.services.crawl_snapshots.snapshot_metrics import (
    _elapsed_seconds,
    extract_snapshot_metrics,
)
from app.services.crawl_snapshots.snapshot_presenter import (
    build_crawl_task_snapshot,
    is_snapshot_backlog_visible,
    preload_category_lookup_cache,
)
from app.source_classifications.domain import payload_fingerprint

NOW = datetime(2026, 7, 15, 12, 0, tzinfo=UTC)
CRAWL_JOB_ID = UUID("00000000-0000-0000-0000-000000000016")
DISPATCH_PLAN_ID = UUID("00000000-0000-0000-0000-000000000017")


def _make_dispatch_plan(
    *,
    source_site: str = "jobsdb",
    crawl_phase: str = "listing",
) -> SimpleNamespace:
    classification_id = f"{source_site}:1"
    authored_scope = AuthoredCrawlScopeV1(
        source_site=source_site,
        mode="all",
        classification_ids=(),
    )
    selected = SelectedClassificationSnapshotV1(
        node_key=classification_id,
        classification_id=classification_id,
        native_label=classification_id,
        native_path=(classification_id,),
        query_semantics_hash="a" * 64,
    )
    parameters = {"native_id": 1}
    target = QueryTargetSnapshotV1(
        adapter="jobsdb.classification",
        classification_id=classification_id,
        parameters=parameters,
        query_target_fingerprint=payload_fingerprint(
            {"adapter": "jobsdb.classification", "classification_id": classification_id, **parameters}
        ),
    )
    resolved_scope = ResolvedRunScopeV1(
        source_site=source_site,
        authored_scope=authored_scope,
        selected_classifications=(selected,),
        classification_expansion_hash=payload_fingerprint(
            [{"node_key": selected.node_key, "classification_id": selected.classification_id, "query_semantics_hash": selected.query_semantics_hash}]
        ),
        query_targets=(target,),
        query_target_count=1,
    )
    listing_settings = (
        {"crawl_mode": "headless", "page_depth": 1, "run_page_cap": 1}
        if crawl_phase == "listing"
        else None
    )
    detail_settings = (
        {
            "crawl_mode": "headless",
            "backlog_scope": {"kind": "source_backlog"},
            "limit": {"kind": "stop_after", "detail_run_cap": 1},
        }
        if crawl_phase == "detail"
        else None
    )
    return SimpleNamespace(
        id=DISPATCH_PLAN_ID,
        source_site=source_site,
        crawl_phase=crawl_phase,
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
        detail_target_count=1 if crawl_phase == "detail" else 0,
    )


def _make_job(
    *,
    metrics: dict[str, Any] | None = None,
    request_payload: Any = None,
    source_site: str = "jobsdb",
    status: str = "running",
    updated_at: Any = NOW,
    listing_request_summary: Any = None,
    crawl_phase: str = "listing",
) -> SimpleNamespace:
    dispatch_plan = _make_dispatch_plan(source_site=source_site, crawl_phase=crawl_phase)
    return SimpleNamespace(
        id=CRAWL_JOB_ID,
        status=status,
        source_site=source_site,
        trigger_type="manual",
        schedule_id=None,
        request_payload={} if request_payload is None else request_payload,
        metrics={} if metrics is None else metrics,
        dispatch_plan=dispatch_plan,
        dispatch_plan_id=dispatch_plan.id,
        dispatch_plan_fingerprint=dispatch_plan.plan_fingerprint,
        queued_at=NOW,
        started_at=NOW,
        completed_at=None if status == "running" else NOW,
        updated_at=updated_at,
        error_message=None,
        error_code=None,
        listing_request_summary=listing_request_summary,
    )


def _make_event(
    payload: Any,
    *,
    event_type: str = "crawl.progress",
    sequence_no: Any = 1,
) -> SimpleNamespace:
    return SimpleNamespace(
        event_type=event_type,
        payload=payload,
        sequence_no=sequence_no,
        created_at=NOW,
    )


@pytest.mark.parametrize(
    ("raw_rate", "expected"),
    [
        ("bad", 0.0),
        ({}, 0.0),
        (["x"], 0.0),
        (True, 0.0),
        (False, 0.0),
        (float("nan"), 0.0),
        (float("inf"), 0.0),
        (float("-inf"), 0.0),
        ("nan", 0.0),
        ("inf", 0.0),
        (-3.5, 0.0),
        ("12.5", 12.5),
        (4, 4.0),
    ],
)
def test_phase_rate_guards_against_bool_non_finite_and_invalid_values(
    raw_rate: Any,
    expected: float,
) -> None:
    job = _make_job()
    event = _make_event({"phase_rate": raw_rate})

    snapshot = build_crawl_task_snapshot(
        job,
        event,
        now=NOW,
        category_lookup_cache={"jobsdb": {}},
    )

    assert snapshot["phase_rate"] == expected
    assert math.isfinite(snapshot["phase_rate"])
    json.dumps(snapshot, allow_nan=False)


@pytest.mark.parametrize(
    ("raw_concurrency", "expected"),
    [
        (True, None),
        (False, None),
        ("bad", None),
        (float("nan"), None),
        (0, 1),
        (15, 10),
        ("4", 4),
    ],
)
def test_detail_concurrency_rejects_bool_and_non_numeric_values(
    raw_concurrency: Any,
    expected: int | None,
) -> None:
    job = _make_job(
        crawl_phase="detail",
        request_payload={
            "crawl_phase": "detail",
            "detail_concurrency": raw_concurrency,
        },
    )

    snapshot = build_crawl_task_snapshot(
        job,
        None,
        now=NOW,
        category_lookup_cache={"jobsdb": {}},
    )

    assert snapshot["detail_concurrency"] == expected


def test_eta_and_page_fields_reject_non_finite_bool_and_garbage_for_strict_json() -> None:
    job = _make_job(
        metrics={"current_page": 3, "total_pages": 10},
    )
    event = _make_event(
        {
            "eta_seconds": float("nan"),
            "current_page": float("inf"),
            "total_pages": True,
            "detail_job_index": float("nan"),
            "detail_job_total": True,
            "jobs_classified": float("nan"),
            "new_jobs_added": "bad",
            "classification_total": float("inf"),
        },
        sequence_no=True,
    )

    snapshot = build_crawl_task_snapshot(
        job,
        event,
        now=NOW,
        category_lookup_cache={"jobsdb": {}},
    )

    assert snapshot["eta_seconds"] is None
    assert snapshot["current_page"] == 3
    assert snapshot["total_pages"] == 10
    assert snapshot["detail_job_index"] is None
    assert snapshot["detail_job_total"] is None
    assert snapshot["jobs_classified"] == 0
    assert snapshot["new_jobs_added"] == 0
    assert snapshot["classification_total"] == 0
    assert snapshot["latest_event_sequence"] == 0
    json.dumps(snapshot, allow_nan=False)
    CrawlTaskListItemSchema.model_validate(snapshot)


def test_non_dict_request_payload_and_scalar_category_ids_do_not_crash() -> None:
    job = _make_job(request_payload="corrupted")
    event = _make_event(
        {
            "request_payload": ["not", "a", "dict"],
            "category_ids": 42,
        }
    )

    snapshot = build_crawl_task_snapshot(
        job,
        event,
        now=NOW,
        category_lookup_cache={"jobsdb": {}},
    )

    assert snapshot["request_payload"] == {}
    assert snapshot["category_ids"] == []
    CrawlTaskListItemSchema.model_validate(snapshot)


def test_string_category_id_is_not_split_into_characters() -> None:
    job = _make_job(request_payload={"category_ids": "123"})

    snapshot = build_crawl_task_snapshot(
        job,
        None,
        now=NOW,
        category_lookup_cache={"jobsdb": {}},
    )

    assert snapshot["category_ids"] == ["123"]


def test_preload_category_lookup_cache_handles_non_dict_request_payload() -> None:
    job = _make_job(request_payload=["not-a-dict"])
    event = _make_event({"request_payload": "corrupted"})
    cache: dict[str, dict[str, str]] = {}

    preload_category_lookup_cache(
        db=cast(Any, None),
        crawl_jobs=[job],
        latest_events_by_job={job.id: event},
        category_lookup_cache=cache,
    )
    assert cache == {}


@pytest.mark.parametrize(
    ("raw_families", "expected"),
    [
        (42, []),
        (True, []),
        ({"a": 1}, []),
        ("backend", ["backend"]),
        (["backend", "data"], ["backend", "data"]),
    ],
)
def test_extract_snapshot_metrics_guards_search_families(
    raw_families: Any,
    expected: list[str],
) -> None:
    job = _make_job()

    metrics = extract_snapshot_metrics(
        crawl_job=job,
        event_payload={"search_families": raw_families},
        listing_completed_payload={},
        request_payload={},
        events=[],
    )

    assert metrics["search_families"] == expected


def test_extract_snapshot_metrics_handles_unhashable_page_keys_and_non_dict_summary() -> None:
    job = _make_job(listing_request_summary=["bad-summary"])
    events = [
        _make_event(
            {"category_id": {"nested": 1}, "current_page": [1, 2]},
            event_type="crawl.page_processed",
        ),
        _make_event(
            {"category_id": "it", "current_page": 1},
            event_type="crawl.page_processed",
        ),
    ]

    metrics = extract_snapshot_metrics(
        crawl_job=job,
        event_payload={},
        listing_completed_payload={},
        request_payload={},
        events=events,
    )

    assert metrics["listing_pages_requested"] == 2


def test_elapsed_seconds_and_backlog_visibility_guard_malformed_and_naive_timestamps() -> None:
    assert _elapsed_seconds("not-a-datetime", NOW) == 0
    assert _elapsed_seconds(NOW, "not-a-datetime") == 0

    naive_recent = datetime(2026, 7, 15, 11, 55)
    job = _make_job(status="completed", updated_at=naive_recent)
    assert is_snapshot_backlog_visible(
        {"operator_state": "completed_with_downstream_backlog"},
        crawl_job=job,
        now=NOW,
    ) is True
