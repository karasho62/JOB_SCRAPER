from __future__ import annotations

from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any, Iterator, cast
from uuid import UUID, uuid4

import pytest

from app.crawl_control.contracts import (
    MultiSourceLaunchDispatchItemV1,
    MultiSourceLaunchDispatchRequestV1,
)
from app.crawl_control.errors import (
    CrawlControlError,
    DetailRunConflictError,
    DispatchPlanReviewRequiredError,
)
from app.services import crawl_task_snapshot_service as snapshot_mod
from app.services import source_classification_registry as registry_mod
from app.services.crawl_job_dispatch_service import (
    ActiveManualDetailCrawlConflict,
    CrawlJobDispatchService,
    _CrawlSubmission,
)
from app.services.crawl_request_validation import (
    normalize_source_site,
    validate_active_category_ids,
    validate_category_ids_for_source_site,
    validate_crawl_request,
)
from app.services.crawl_snapshots import snapshot_presenter
from app.workflows.prefect_runtime import PrefectTriggerResult
from tests.test_crawl_task_snapshot_service import _crawl_job, _event

NOW = datetime(2026, 12, 19, 3, 20, 0, tzinfo=UTC)


class _DummyDb:
    def __init__(self) -> None:
        self.rollbacks = 0
        self.commits = 0
        self.refreshes: list[Any] = []
        self.closed = False

    @contextmanager
    def begin(self) -> Iterator[None]:
        yield

    def rollback(self) -> None:
        self.rollbacks += 1

    def commit(self) -> None:
        self.commits += 1

    def refresh(self, obj: Any) -> None:
        self.refreshes.append(obj)

    def close(self) -> None:
        self.closed = True


class _FakeExecutionRepo:
    def __init__(self, live_ids: set[UUID] | None = None) -> None:
        self.live_ids = live_ids or set()
        self.stop_requests: list[Any] = []

    def live_worker_jobs(
        self, _db: Any, job_ids: list[UUID], *, include_all_executions: bool = True
    ) -> set[UUID]:
        assert include_all_executions is True
        return {jid for jid in job_ids if jid in self.live_ids}

    def get_latest_active_for_job(
        self, _db: Any, _crawl_job_id: UUID, *, for_update: bool = True
    ) -> Any:
        assert for_update is True
        return None

    def request_stop(self, execution: Any) -> None:
        self.stop_requests.append(execution)


class _FakeCancellationService:
    def __init__(self) -> None:
        self.released_calls: list[dict[str, Any]] = []

    def release_running_detail_rows(self, _db: Any, **kwargs: Any) -> list[str]:
        self.released_calls.append(kwargs)
        return ["row-1", "row-2"]


def test_crawl_request_validation_boundaries(monkeypatch: pytest.MonkeyPatch) -> None:
    assert normalize_source_site(None) == "jobsdb"
    assert normalize_source_site("   ") == "jobsdb"
    assert normalize_source_site("  CTGoodJobs ") == "ctgoodjobs"

    # bool is a subclass of int in Python and must be rejected everywhere numeric IDs are expected.
    with pytest.raises(ValueError, match="JobsDB category_ids must be integers"):
        validate_category_ids_for_source_site("jobsdb", [True])
    with pytest.raises(ValueError, match="JobsDB category_ids must be integers"):
        validate_category_ids_for_source_site("jobsdb", ["101"])
    validate_category_ids_for_source_site("jobsdb", [101, 202])

    with pytest.raises(ValueError, match="CTGoodJobs category_ids must be provided"):
        validate_category_ids_for_source_site("ctgoodjobs", [])
    with pytest.raises(ValueError, match="ctgoodjobs: prefix"):
        validate_category_ids_for_source_site("ctgoodjobs", ["jobsdb:1"])
    validate_category_ids_for_source_site("ctgoodjobs", ["ctgoodjobs:it"])

    with pytest.raises(ValueError, match="OfferToday category_ids must be integers"):
        validate_category_ids_for_source_site("offertoday", [False])
    with pytest.raises(ValueError, match="OfferToday category_ids must be integers"):
        validate_category_ids_for_source_site("offertoday", ["101"])
    validate_category_ids_for_source_site("offertoday", None)
    validate_category_ids_for_source_site("offertoday", [10, 20])

    # validate_crawl_request phase contracts and require_listing_categories flag.
    with pytest.raises(ValueError, match="listing runs require category_ids"):
        validate_crawl_request(
            source_site="jobsdb",
            crawl_phase="listing",
            crawl_mode=None,
            category_ids=[],
            source_listing_crawl_job_id=None,
        )
    offertoday_listing = validate_crawl_request(
        source_site="offertoday",
        crawl_phase="listing",
        crawl_mode=None,
        category_ids=[],
        source_listing_crawl_job_id=None,
    )
    assert offertoday_listing.source_site == "offertoday"
    assert offertoday_listing.category_ids is None

    with pytest.raises(ValueError, match="CTGoodJobs category_ids must be provided"):
        validate_crawl_request(
            source_site="ctgoodjobs",
            crawl_phase="listing",
            crawl_mode="headed",
            category_ids=None,
            source_listing_crawl_job_id=None,
            require_listing_categories=False,
        )

    with pytest.raises(ValueError, match="detail runs require source_listing_crawl_job_id or category_ids"):
        validate_crawl_request(
            source_site="jobsdb",
            crawl_phase="detail",
            crawl_mode=None,
            category_ids=None,
            source_listing_crawl_job_id=None,
        )
    detail_req = validate_crawl_request(
        source_site="jobsdb",
        crawl_phase="detail",
        crawl_mode=None,
        category_ids=None,
        source_listing_crawl_job_id=uuid4(),
    )
    assert detail_req.crawl_phase == "detail"

    # validate_active_category_ids checks normalized registry prefix membership.
    class _RegistryStub:
        def __init__(self, _db: Any) -> None:
            pass

        def list_top_level(self, _source: str) -> list[Any]:
            return [SimpleNamespace(classification_id="jobsdb:101")]

    monkeypatch.setattr(registry_mod, "SourceClassificationRegistry", _RegistryStub)
    validate_active_category_ids(SimpleNamespace(), "jobsdb", [101])
    with pytest.raises(ValueError, match="active top-level classifications"):
        validate_active_category_ids(SimpleNamespace(), "jobsdb", [999])


def test_dispatch_service_schedule_submission_and_cancel_error_edges(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _RepoStub:
        def __init__(self) -> None:
            self.jobs: dict[UUID, Any] = {}
            self.events: list[tuple[UUID, str, dict[str, Any]]] = []
            self.runtime_events: list[dict[str, Any]] = []

        def get_crawl_job_by_id_for_update(self, _db: Any, job_id: UUID) -> Any:
            return self.jobs.get(job_id)

        def record_runtime_event(self, _db: Any, **kwargs: Any) -> None:
            self.runtime_events.append(kwargs)

        def append_event(self, _db: Any, *, crawl_job_id: UUID, event_type: str, payload: dict[str, Any], **_kw: Any) -> None:
            self.events.append((crawl_job_id, event_type, payload))

    repo = _RepoStub()
    exec_repo = _FakeExecutionRepo()
    cancel_svc = _FakeCancellationService()

    class _OrchestratorStub:
        def trigger_crawl_flow(self, *_args: Any, **_kwargs: Any) -> PrefectTriggerResult:
            raise RuntimeError("prefect socket timeout")

    db = _DummyDb()
    service = CrawlJobDispatchService(
        crawl_job_repository=cast(Any, repo),
        prefect_orchestrator=cast(Any, _OrchestratorStub()),
        cancellation_service=cast(Any, cancel_svc),
        dispatch_plan_service_factory=lambda _db: cast(
            Any, SimpleNamespace(prepare_run=lambda *_a, **_kw: (_ for _ in ()).throw(ValueError("bad plan")))
        ),
    )
    service.execution_repository = cast(Any, exec_repo)
    monkeypatch.setattr(service, "reconcile_orphaned_active_jobs", lambda _db: 0)
    monkeypatch.setattr(service, "_reconcile_terminal_cancelling_jobs_only", lambda _db: 0)

    # Schedule missing scope_contract or wrong trigger_type must raise DispatchPlanReviewRequiredError.
    sched_id = uuid4()
    with pytest.raises(DispatchPlanReviewRequiredError):
        service.dispatch_schedule_crawl_job(
            cast(Any, db),
            schedule=cast(Any, SimpleNamespace(id=sched_id, scope_contract=None)),
        )
    with pytest.raises(DispatchPlanReviewRequiredError):
        service.dispatch_schedule_crawl_job(
            cast(Any, db),
            schedule=cast(Any, SimpleNamespace(id=sched_id, scope_contract={"mode": "all"})),
            trigger_type="manual",
        )
    with pytest.raises(ValueError, match="bad plan"):
        service.dispatch_schedule_crawl_job(
            cast(Any, db),
            schedule=cast(Any, SimpleNamespace(id=sched_id, scope_contract={"mode": "all"})),
        )
    assert db.rollbacks == 1

    # _submit_crawl isolates trigger transport exceptions into reason="dispatch_error".
    job_id = uuid4()
    plan_id = uuid4()
    submission = _CrawlSubmission(
        job_id=job_id,
        plan_id=plan_id,
        source_site="jobsdb",
        crawl_phase="detail",
        crawl_mode="headless",
    )
    receipt = service._submit_crawl(submission)
    assert receipt == PrefectTriggerResult(triggered=False, reason="dispatch_error")

    # _record_submission rejects missing / mismatched-plan jobs.
    with pytest.raises(ValueError, match="no longer belongs to the submitted plan"):
        service._record_submission(cast(Any, db), submission, receipt)

    repo.jobs[job_id] = SimpleNamespace(
        id=job_id,
        dispatch_plan_id=uuid4(),
        prefect_flow_run_id=None,
        resume_context=None,
        status="queued",
        started_at=None,
        completed_at=None,
    )
    with pytest.raises(ValueError, match="no longer belongs to the submitted plan"):
        service._record_submission(cast(Any, db), submission, receipt)

    # prefect_disabled returns dispatched without DB lookup.
    assert service._record_submission(
        cast(Any, db),
        submission,
        PrefectTriggerResult(triggered=False, reason="prefect_disabled"),
    ) == ("dispatched", None)

    # submission_attempted=False with no live worker fails the job and releases running detail rows.
    repo.jobs[job_id].dispatch_plan_id = plan_id
    failed_status, failed_msg = service._record_submission(
        cast(Any, db),
        submission,
        PrefectTriggerResult(triggered=False, reason="deployment_not_found", submission_attempted=False),
    )
    assert failed_status == "failed"
    assert failed_msg is not None and "Prefect deployment lookup failed" in failed_msg
    assert len(cancel_svc.released_calls) == 1
    assert repo.runtime_events[-1]["status"] == "failed"

    # Ambiguous unconfirmed result records crawl.dispatch_unconfirmed.
    unconfirmed_status, unconfirmed_msg = service._record_submission(
        cast(Any, db),
        submission,
        PrefectTriggerResult(triggered=False, reason="dispatch_error", submission_attempted=True),
    )
    assert unconfirmed_status == "unconfirmed"
    assert unconfirmed_msg is not None and "did not confirm submission" in unconfirmed_msg
    assert repo.events[-1][1] == "crawl.dispatch_unconfirmed"

    # cancel_crawl_job edges: missing job, idempotent cancelled, and terminal status error.
    with pytest.raises(ValueError, match="Crawl job not found"):
        service.cancel_crawl_job(cast(Any, db), crawl_job_id=uuid4())

    cancelled_job = SimpleNamespace(id=job_id, status="cancelled", trigger_type="manual", schedule_id=None)
    repo.jobs[job_id] = cancelled_job
    assert service.cancel_crawl_job(cast(Any, db), crawl_job_id=job_id) is cancelled_job

    repo.jobs[job_id] = SimpleNamespace(id=job_id, status="completed", trigger_type="manual", schedule_id=None)
    with pytest.raises(RuntimeError, match="cannot be cancelled from status 'completed'"):
        service.cancel_crawl_job(cast(Any, db), crawl_job_id=job_id)


def test_dispatch_preview_classification_and_multi_source_isolation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Verify precedence of _classify_blocked_preview_row across blocking error combinations.
    assert CrawlJobDispatchService._classify_blocked_preview_row(
        crawl_phase="detail",
        selected_target_count=0,
        blocking_errors=[
            SimpleNamespace(code="DETAIL_BACKLOG_EMPTY", message="empty"),
            SimpleNamespace(code="DETAIL_RUN_CONFLICT", message="conflict"),
        ],
    ) == ("skipped_conflict", "conflict")
    assert CrawlJobDispatchService._classify_blocked_preview_row(
        crawl_phase="detail",
        selected_target_count=5,
        blocking_errors=[SimpleNamespace(code="DETAIL_BACKLOG_EMPTY", message="empty backlog")],
    ) == ("skipped_empty", "empty backlog")
    assert CrawlJobDispatchService._classify_blocked_preview_row(
        crawl_phase="detail",
        selected_target_count=0,
        blocking_errors=[],
    ) == ("skipped_empty", "No eligible detail targets were found at review cutoff")
    assert CrawlJobDispatchService._classify_blocked_preview_row(
        crawl_phase="listing",
        selected_target_count=0,
        blocking_errors=[SimpleNamespace(code="RUNTIME_CAPABILITY_MISSING", message="missing browser")],
    ) == ("skipped_error", "missing browser")
    assert CrawlJobDispatchService._classify_blocked_preview_row(
        crawl_phase="listing",
        selected_target_count=1,
        blocking_errors=[],
    ) == ("skipped_error", "Dispatch Plan is not runtime-ready")

    # Multi-source batch isolates conflict, CrawlControlError, unexpected commit error, and receipt save failure.
    p_ok = uuid4()
    p_conflict = uuid4()
    p_ctrl = uuid4()
    p_boom = uuid4()
    p_receipt_err = uuid4()
    job_ok = uuid4()
    job_receipt_err = uuid4()

    service = CrawlJobDispatchService()
    monkeypatch.setattr(service, "reconcile_orphaned_active_jobs", lambda _db: 0)
    monkeypatch.setattr(service, "_reconcile_terminal_cancelling_jobs_only", lambda _db: 0)

    def _fake_commit(_db: Any, *, plan_id: UUID, expected_source_site: str, **_kw: Any) -> tuple[Any, _CrawlSubmission]:
        if plan_id == p_conflict:
            raise ActiveManualDetailCrawlConflict("detail conflict")
        if plan_id == p_ctrl:
            raise CrawlControlError("PLAN_EXPIRED", "Plan expired")
        if plan_id == p_boom:
            raise ZeroDivisionError("unexpected bug")
        jid = job_ok if plan_id == p_ok else job_receipt_err
        sub = _CrawlSubmission(
            job_id=jid,
            plan_id=plan_id,
            source_site=cast(Any, expected_source_site),
            crawl_phase="listing",
            crawl_mode="headless",
        )
        return SimpleNamespace(crawl_job=SimpleNamespace(id=jid)), sub

    def _fake_submit(sub: _CrawlSubmission) -> PrefectTriggerResult:
        return PrefectTriggerResult(triggered=True, flow_run_id=f"flow-{sub.job_id}")

    def _fake_record(_db: Any, sub: _CrawlSubmission, _receipt: PrefectTriggerResult) -> tuple[str, str | None]:
        if sub.job_id == job_receipt_err:
            raise OSError("db connection dropped")
        return "dispatched", None

    monkeypatch.setattr(service, "_commit_prepared_plan", _fake_commit)
    monkeypatch.setattr(service, "_submit_crawl", _fake_submit)
    monkeypatch.setattr(service, "_record_submission", _fake_record)

    db = _DummyDb()
    req = MultiSourceLaunchDispatchRequestV1(
        items=[
            MultiSourceLaunchDispatchItemV1(
                source_site="jobsdb",
                plan_id=p_ok,
                confirmation_token="tok-1",
                expected_plan_fingerprint="f" * 64,
            ),
            MultiSourceLaunchDispatchItemV1(
                source_site="offertoday",
                plan_id=p_conflict,
                confirmation_token="tok-2",
                expected_plan_fingerprint="e" * 64,
            ),
            MultiSourceLaunchDispatchItemV1(
                source_site="ctgoodjobs",
                plan_id=p_ctrl,
                confirmation_token="tok-3",
                expected_plan_fingerprint="d" * 64,
            ),
            MultiSourceLaunchDispatchItemV1(
                source_site="jobsdb",
                plan_id=p_boom,
                confirmation_token="tok-4",
                expected_plan_fingerprint="c" * 64,
            ),
            MultiSourceLaunchDispatchItemV1(
                source_site="offertoday",
                plan_id=p_receipt_err,
                confirmation_token="tok-5",
                expected_plan_fingerprint="b" * 64,
            ),
        ]
    )
    resp = service.dispatch_multi_source_launch(cast(Any, db), req)
    assert resp.dispatched_count == 1
    assert resp.skipped_count == 1
    assert resp.failed_count == 2
    assert resp.unconfirmed_count == 1
    assert db.rollbacks == 4
    assert [r.status for r in resp.results] == [
        "dispatched",
        "skipped_conflict",
        "failed",
        "failed",
        "unconfirmed",
    ]
    assert resp.results[3].reason == "Unexpected error while dispatching plan"
    assert resp.results[4].reason == "Could not save the Prefect response. Check this run."
    assert DetailRunConflictError(source_site="jobsdb", crawl_job_id=job_ok).code == "DETAIL_RUN_CONFLICT"


def test_snapshot_presenter_invalid_payloads_and_collect_progress_partition(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Invalid detail_pacing, non-numeric / out-of-range detail_concurrency, and bogus crawl_mode degrade safely.
    bad_job = _crawl_job(
        source_site="jobsdb",
        status="manual_action_required",
        request_payload={
            "crawl_phase": "detail",
            "crawl_mode": "invalid_mode_xyz",
            "detail_pacing": {"interval_min_seconds": -50},
            "detail_concurrency": "not-an-int",
        },
    )
    bad_job.dispatch_plan.detail_settings["crawl_mode"] = "headless"
    snap_bad = snapshot_mod.build_crawl_task_snapshot(
        bad_job,
        _event(
            {"error": "unexpected gate", "code": "1002"},
            event_type="crawl.manual_action_required",
        ),
        now=NOW,
    )
    assert snap_bad["detail_pacing"] is None
    assert snap_bad["detail_concurrency"] is None
    assert snap_bad["crawl_mode"] in {"headless", "headed"}
    assert snap_bad["issue_class"] == "session_expired"

    clamped_job = _crawl_job(
        source_site="jobsdb",
        status="running",
        request_payload={
            "crawl_phase": "detail",
            "detail_concurrency": 999,
        },
    )
    snap_clamped = snapshot_mod.build_crawl_task_snapshot(
        clamped_job,
        _event({"code": "2520"}, event_type="crawl.failed"),
        now=NOW,
    )
    assert snap_clamped["detail_concurrency"] == 10
    assert snap_clamped["issue_class"] == "detail_unavailable"

    # collect_progress_payload partitions active/backlog/recent terminal and always closes DB on error.
    dummy_db = _DummyDb()
    active_job = SimpleNamespace(id=uuid4(), status="running", updated_at=NOW)
    backlog_job = SimpleNamespace(
        id=uuid4(), status="completed", updated_at=NOW - timedelta(minutes=5)
    )
    stale_terminal = SimpleNamespace(
        id=uuid4(), status="completed", updated_at=NOW - timedelta(minutes=2)
    )
    recent_terminal = SimpleNamespace(
        id=uuid4(), status="completed", updated_at=NOW - timedelta(seconds=30)
    )

    class _RepoStub:
        def list_crawl_jobs_by_statuses(self, _db: Any, **_kw: Any) -> list[Any]:
            return [active_job]

        def list_recent_crawl_jobs(self, _db: Any, **_kw: Any) -> list[Any]:
            return [backlog_job, recent_terminal, stale_terminal]

        def list_latest_events_for_jobs(self, _db: Any, **_kw: Any) -> dict[Any, Any]:
            return {}

    monkeypatch.setattr(snapshot_presenter, "SessionLocal", lambda: dummy_db)
    monkeypatch.setattr(snapshot_presenter, "utc_now", lambda: NOW)
    monkeypatch.setattr(snapshot_presenter, "preload_crawl_job_dispatch_plans", lambda *_a, **_kw: None)
    monkeypatch.setattr(snapshot_presenter, "list_snapshot_context_events_by_job", lambda *_a, **_kw: {})
    monkeypatch.setattr(snapshot_presenter, "preload_category_lookup_cache", lambda *_a, **_kw: None)

    def _fake_snapshot(job: Any, *_a: Any, **_kw: Any) -> dict[str, Any]:
        if job.id == active_job.id:
            return {"status": "running", "operator_state": "running", "is_backlog": False}
        if job.id == backlog_job.id:
            return {
                "status": "completed",
                "operator_state": "completed_with_downstream_backlog",
            }
        return {"status": "completed", "operator_state": "completed", "is_backlog": False}

    monkeypatch.setattr(snapshot_mod, "build_crawl_task_snapshot", _fake_snapshot)
    progress = snapshot_mod.collect_progress_payload(repository=cast(Any, _RepoStub()))
    assert dummy_db.closed is True
    assert progress["has_active"] is True
    assert progress["has_backlog"] is True
    assert str(active_job.id) in progress["active"]
    assert str(backlog_job.id) in progress["backlog"]
    assert str(backlog_job.id) in progress["all"]
    assert str(recent_terminal.id) in progress["all"]
    assert str(stale_terminal.id) not in progress["all"]

    # Session still closes when snapshot building raises.
    dummy_db_err = _DummyDb()
    monkeypatch.setattr(snapshot_presenter, "SessionLocal", lambda: dummy_db_err)
    monkeypatch.setattr(
        snapshot_mod,
        "build_crawl_task_snapshot",
        lambda *_a, **_kw: (_ for _ in ()).throw(RuntimeError("snapshot crash")),
    )
    with pytest.raises(RuntimeError, match="snapshot crash"):
        snapshot_mod.collect_progress_payload(repository=cast(Any, _RepoStub()))
    assert dummy_db_err.closed is True
