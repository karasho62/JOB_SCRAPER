"""The control plane must confirm worker shutdown before recycling a crawl."""

from datetime import timedelta
import json
from types import SimpleNamespace
from uuid import uuid4

import httpx
import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import QueuePool

from app.crawl_control.contracts import MultiSourceLaunchDispatchRequestV1
from app.database import Base
from app.models.browser_worker_slot_lease import BrowserWorkerSlotLease
from app.models.crawl_job import CrawlJob, CrawlJobEvent
from app.models.crawl_job_execution import CrawlJobExecution
from app.models.crawl_job_listing import CrawlJobListing
from app.models.crawl_run import CrawlRun
from app.services.crawl_job_dispatch_service import CrawlJobDispatchService
from app.utils.time import utc_now, utc_now_naive
from app.workflows.prefect_runtime import PrefectOrchestrator


@pytest.fixture
def control(monkeypatch):
    engine = create_engine("sqlite://", poolclass=QueuePool, pool_size=1, max_overflow=0, pool_timeout=0.2)
    Base.metadata.create_all(engine, tables=[model.__table__ for model in (
        CrawlJob, CrawlJobExecution, CrawlJobListing, CrawlJobEvent, CrawlRun, BrowserWorkerSlotLease,
    )])
    factory = sessionmaker(engine, expire_on_commit=False, autoflush=False)
    released, calls, checkouts = [], [], []

    def release(key):
        checkouts.append(engine.pool.checkedout())
        released.append(key)

    monkeypatch.setattr(
        "app.scraper.browser_worker_budget.get_browser_worker_budget_coordinator",
        lambda: SimpleNamespace(release_all_for_crawl_job_sync=release),
    )
    state = SimpleNamespace(factory=factory, released=released, calls=calls, checkouts=checkouts)

    def handle(request):
        checkouts.append(engine.pool.checkedout())
        calls.append(request)
        return state.reply(request)

    with httpx.Client(transport=httpx.MockTransport(handle)) as client:
        state.service = CrawlJobDispatchService(prefect_orchestrator=PrefectOrchestrator(
            enabled=True, api_url="http://local.test/api", http_client=client,
        ))
        yield state
    engine.dispose()
    assert all(count == 0 for count in checkouts), "Prefect and slot cleanup must not pin a SQL connection"


def _job(control, status="running", flow_id="flow-1"):
    key = uuid4()
    stale = utc_now() - timedelta(minutes=5)
    with control.factory.begin() as db:
        db.add(CrawlJob(
            id=key, source_site="jobsdb", trigger_type="manual", status=status,
            request_payload={"crawl_phase": "listing"}, prefect_flow_run_id=flow_id,
            created_at=stale, updated_at=stale,
        ))
    return key


def _live_worker(control, key, kind):
    with control.factory.begin() as db:
        if kind == "heartbeat":
            db.add(CrawlJobExecution(
                id=uuid4(), crawl_job_id=key, generation=uuid4(), launcher_instance_id="live",
                status="running", heartbeat_at=utc_now(),
            ))
        else:
            db.add(BrowserWorkerSlotLease(
                lease_id=str(uuid4()), source_site="jobsdb", crawl_job_id=str(key), status=kind,
                expires_at=utc_now_naive() + timedelta(seconds=45),
            ))


def _accepted(state):
    return httpx.Response(200, json={"status": "ACCEPT", "state": {"type": state}})


@pytest.mark.parametrize("response", ["unreachable", "reject", "cancelling"])
def test_cancel_waits_for_confirmation_and_retries_without_duplicate_events(control, response):
    key = _job(control)

    def reply(request):
        with control.factory() as db:
            assert db.get(CrawlJob, key).status == "cancelling"
        if response == "unreachable":
            raise httpx.ReadTimeout("offline")
        if request.method == "GET":
            return httpx.Response(200, json={"state_type": "RUNNING"})
        if response == "reject":
            return httpx.Response(200, json={"status": "REJECT"})
        return _accepted("CANCELLING")

    control.reply = reply
    with control.factory() as db:
        result = control.service.cancel_crawl_job(db, crawl_job_id=key)
        assert result.status == "cancelling"
        assert control.released == []
        control.reply = lambda req: _accepted("CANCELLED")
        assert control.service.cancel_crawl_job(db, crawl_job_id=key).status == "cancelled"
        assert control.released == [str(key)]
        events = db.query(CrawlJobEvent).order_by(CrawlJobEvent.sequence_no)
        assert [row.event_type for row in events] == ["crawl.cancel_requested", "crawl.cancelled"]


def test_late_prefect_cancellation_cannot_acknowledge_a_replaced_flow(control):
    key = _job(control)

    def reply(request):
        with control.factory.begin() as db:
            db.get(CrawlJob, key).prefect_flow_run_id = "new-owner"
        return _accepted("CANCELLED")

    control.reply = reply
    with control.factory() as db:
        row = control.service.cancel_crawl_job(db, crawl_job_id=key)
        assert row.status == "cancelling" and row.prefect_flow_run_id == "new-owner"
        assert not control.released


@pytest.mark.parametrize("kind", ["heartbeat", "active", "queued"])
def test_terminal_prefect_response_cannot_release_a_live_worker(control, kind):
    key = _job(control)
    _live_worker(control, key, kind)
    control.reply = lambda req: _accepted("CANCELLED")
    with control.factory() as db:
        assert control.service.cancel_crawl_job(db, crawl_job_id=key).status == "cancelling"
        assert not control.released


def _running():
    return httpx.Response(200, json={
        "state_type": "RUNNING", "work_pool_name": "crawler", "start_time": "2026-09-01T12:00:00Z",
    })


def test_multi_source_launch_inspects_old_flows_once_per_request(control, monkeypatch):
    _job(control)
    _job(control, "cancelling", "flow-2")
    control.reply = lambda req: httpx.Response(200, json={"state_type": "PAUSED"})
    request = MultiSourceLaunchDispatchRequestV1(items=[
        {"source_site": site, "plan_id": uuid4(), "confirmation_token": "token",
         "expected_plan_fingerprint": "fingerprint"}
        for site in ("jobsdb", "ctgoodjobs", "offertoday")
    ])
    attempted = []

    def reject(plan_id, **kwargs):
        attempted.append(plan_id)
        raise ValueError("stale plan")

    monkeypatch.setattr(control.service, "_dispatch_plan_service_factory",
                        lambda db: SimpleNamespace(lock_prepared_for_dispatch=reject))
    with control.factory() as db:
        response = control.service.dispatch_multi_source_launch(db, request)
        assert response.failed_count == 3
        assert attempted == [item.plan_id for item in request.items]
        assert [r.url.path.split("/")[-1] for r in control.calls] == ["flow-1", "flow-2"]


@pytest.mark.parametrize("txn", ["implicit", "pending", "flushed", "explicit", "nested", "external"])
def test_recovery_only_owns_implicit_reads(control, txn):
    key = _job(control)
    unrelated = _job(control, "completed", "flow-2")
    control.reply = lambda req: httpx.Response(200, json={"state_type": "FAILED"})
    with control.factory() as db:
        if txn == "external":
            with db.connection() as connection, control.factory(bind=connection) as borrowed:
                borrowed.get(CrawlJob, unrelated)
                assert control.service.reconcile_orphaned_active_jobs(borrowed) == 0
                assert borrowed.in_transaction() and not control.calls
            return
        if txn == "explicit":
            db.begin()
        if txn == "nested":
            db.begin_nested()
        other = db.get(CrawlJob, unrelated)
        if txn in ("pending", "flushed"):
            other.metrics = {"uncommitted": 1}
            if txn == "flushed":
                db.flush()
        assert control.service.reconcile_orphaned_active_jobs(db) == int(txn == "implicit")
        if txn != "implicit":
            assert db.in_transaction() and not control.calls
            if txn in ("pending", "flushed"):
                assert other.metrics == {"uncommitted": 1}
        db.rollback()
    with control.factory() as db:
        assert not db.get(CrawlJob, unrelated).metrics
        assert db.get(CrawlJob, key).status == ("failed" if txn == "implicit" else "running")


@pytest.mark.parametrize("change", ["state_type", "state_id", "start_time", "owner", "heartbeat", "elapsed"])
def test_recovery_confirms_same_flow_after_worker_inventory(control, change):
    key = _job(control)

    def reply(request):
        if request.method == "GET":
            run = _running().json()
            if len(control.calls) > 1:
                if change == "heartbeat":
                    _live_worker(control, key, "heartbeat")
                elif change == "elapsed":
                    run["estimated_run_time"] = 45
                elif change == "owner":
                    run["id"] = "flow-2"
                else:
                    run[change] = {"state_type": "PAUSED", "state_id": "new",
                                   "start_time": "2026-09-01T12:05:00Z"}[change]
            return httpx.Response(200, json=run)
        if request.url.path.endswith("/workers/filter"):
            return httpx.Response(200, json=[{"created": "2026-09-01T12:03:00Z", "status": "ONLINE"}])
        return _accepted("CRASHED")

    control.reply = reply
    with control.factory() as db:
        assert control.service.reconcile_orphaned_active_jobs(db) == int(change == "elapsed")
        expected_calls = ["GET", "POST", "GET"] + (["POST"] if change == "elapsed" else [])
        assert [r.method for r in control.calls] == expected_calls
        assert db.get(CrawlJob, key).status == ("failed" if change == "elapsed" else "running")


@pytest.mark.parametrize("kind", ["heartbeat", "active", "queued"])
@pytest.mark.parametrize("status", ["running", "cancelling"])
def test_reconciliation_skips_live_workers_before_prefect(control, status, kind):
    key = _job(control, status)
    _live_worker(control, key, kind)
    control.reply = lambda req: pytest.fail("live workers are not orphan candidates")
    with control.factory() as db:
        assert control.service.reconcile_terminal_cancelling_jobs(db) == 0
        assert db.get(CrawlJob, key).status == status
    assert not control.calls and not control.released


@pytest.mark.parametrize("change", ["worker", "lease", "progress", "empty", "offline", "reject", "timeout", "confirmed"])
def test_reconciliation_requires_a_replacement_and_a_confirmed_transition(control, change):
    key = _job(control)
    replacements = [{"name": "new", "created": "2026-09-01T12:03:00Z", "status": "ONLINE"}]

    def reply(request):
        if request.method == "GET":
            return _running()
        if request.url.path.endswith("/workers/filter"):
            if change == "empty":
                return httpx.Response(200, json=[])
            if change == "offline":
                return httpx.Response(200, json=[{"name": "old", "status": "OFFLINE"}])
            if change == "worker":
                _live_worker(control, key, "heartbeat")
            if change == "lease":
                _live_worker(control, key, "active")
            if change == "progress":
                with control.factory.begin() as db:
                    db.get(CrawlJob, key).metrics = {"pages": 8}
            return httpx.Response(200, json=replacements)
        assert request.url.path.endswith("/set_state") and not json.loads(request.content)["force"]
        if change == "reject":
            return httpx.Response(200, json={"status": "REJECT"})
        if change == "timeout":
            raise httpx.ReadTimeout("timeout")
        assert change == "confirmed"
        return _accepted("CRASHED")

    control.reply = reply
    with control.factory() as db:
        assert control.service.reconcile_orphaned_active_jobs(db) == int(change == "confirmed")
        assert db.get(CrawlJob, key).status == ("failed" if change == "confirmed" else "running")
        if change == "progress":
            assert db.get(CrawlJob, key).metrics == {"pages": 8}
    assert len(control.calls) == (4 if change in {"confirmed", "timeout", "reject"} else 2)
    assert control.released == ([str(key)] if change == "confirmed" else [])


@pytest.mark.parametrize("status", ["running", "cancelling"])
@pytest.mark.parametrize("change", ["progress", "replacement", "lease"])
def test_reconciliation_rechecks_the_locked_row_after_remote_state(control, status, change):
    key = _job(control, status)

    def reply(request):
        if change == "lease":
            _live_worker(control, key, "queued")
        else:
            with control.factory.begin() as db:
                job = db.get(CrawlJob, key)
                if change == "replacement":
                    job.prefect_flow_run_id = "changed"
                else:
                    job.status = "completed" if status == "running" else "cancelled"
        return httpx.Response(200, json={"state_type": "FAILED"})

    control.reply = reply
    with control.factory() as db:
        # An unexpired identity-map entry must not obscure a concurrent update.
        original = db.get(CrawlJob, key)
        db.commit()
        assert control.service.reconcile_terminal_cancelling_jobs(db) == 0
        assert original.status != "failed"
    assert len(control.calls) == 1 and not control.released


@pytest.mark.parametrize("status", ["manual_action_required", "cancelling", "cancelled", "failed", "completed"])
def test_late_worker_does_not_overwrite_protected_metrics_or_recover_rows(control, status):
    from app.crawl_cancellation import CrawlCancellationRequested
    from app.repositories.crawl_job_repository import CrawlJobRepository
    from app.services.crawl_job_runtime import CrawlJobRuntime

    key = _job(control, status)
    repository = CrawlJobRepository()
    with control.factory.begin() as db:
        db.get(CrawlJob, key).metrics = {"pages_processed": 7}
        db.add(CrawlJobListing(
            crawl_job_id=key, source_site="jobsdb", source_job_id="99",
            source_url="https://example.test/99", listing_payload={},
            last_detail_crawl_job_id=key, detail_status="running",
        ))
    with control.factory() as db:
        for next_status in ("running", "completed", "failed", "manual_action_required"):
            repository.record_runtime_event(
                db, crawl_job_id=key, status=next_status, event_type=f"crawl.{next_status}",
                payload={}, metrics={"pages_processed": 1, "listing_completed": True},
            )
        with pytest.raises(CrawlCancellationRequested):
            repository.merge_metrics(db, crawl_job_id=key, metrics_patch={"pages_processed": 2}, worker_update=True)
        db.rollback()
        with pytest.raises(CrawlCancellationRequested):
            repository.increment_metrics(db, crawl_job_id=key, metrics_delta={"ingest_items_seen": 1})
        db.rollback()
        repository.merge_metrics(db, crawl_job_id=key, metrics_patch={"ai_completed_items": 1})
    runtime = CrawlJobRuntime(db_session_factory=control.factory)
    with pytest.raises(CrawlCancellationRequested):
        runtime.write_progress_event(
            crawl_job_id=key, event_type="crawl.page_processed", payload={"current_page": 1},
            emitted_by="jobsdb-crawl",
        )
    with control.factory() as db, pytest.raises(CrawlCancellationRequested):
        repository.lock_active_worker(db, key)
    runtime.mark_detail_run_failed(
        crawl_job_id=key, source_site="jobsdb", error_message="worker arrived too late",
    )
    with control.factory() as db:
        row = db.get(CrawlJob, key)
        assert row.status == status and row.metrics == {"pages_processed": 7, "ai_completed_items": 1}
        assert db.query(CrawlJobListing).one().detail_status == "running"
        assert db.query(CrawlJobEvent).count() == 0


def test_manual_wait_remains_cancellable_while_page_writes_are_frozen(control):
    from app.crawl_cancellation import CrawlCancellationRequested
    from app.services.crawl_cancellation_token import CrawlCancellationToken

    key = _job(control, "manual_action_required")
    token = CrawlCancellationToken(crawl_job_id=key, session_factory=control.factory)
    token.raise_if_cancelled()
    with control.factory.begin() as db:
        db.get(CrawlJob, key).status = "cancelling"
    with pytest.raises(CrawlCancellationRequested):
        token.raise_if_cancelled()


@pytest.mark.parametrize("scenario", [
    "state_timeout", "running", "empty", "offline", "invalid", "crash_rejected", "crash_timeout",
    "unconfirmed_state", "resume_timeout", "owner_timeout", "active", "orphan", "finished",
])
def test_paused_recovery_only_replaces_a_confirmed_stopped_flow(control, scenario):
    def reply(request):
        if request.method == "GET":
            if scenario == "state_timeout":
                raise httpx.ReadTimeout("owner read timed out")
            state = {"running": "RUNNING", "finished": "FAILED"}.get(scenario, "PAUSED")
            return httpx.Response(200, json={
                "state_type": state, "work_pool_name": "crawler", "start_time": "2026-09-01T12:00:00Z",
                "state": {"type": state, "state_details": {"pause_reschedule": False}},
            })
        if request.url.path.endswith("/workers/filter"):
            if scenario == "owner_timeout":
                raise httpx.ReadTimeout("inventory unavailable")
            workers = {
                "empty": [], "offline": [{"status": "OFFLINE"}], "invalid": [None],
            }.get(scenario, [{
                "status": "ONLINE",
                "created": "2026-09-01T11:59:00Z" if scenario in ("active", "resume_timeout")
                else "2026-09-01T12:05:00Z",
            }])
            return httpx.Response(200, json=workers)
        if request.url.path.endswith("/set_state"):
            assert not json.loads(request.content)["force"]
            if scenario == "crash_timeout":
                raise httpx.ReadTimeout("transition ambiguous")
            if scenario == "crash_rejected":
                return httpx.Response(200, json={"status": "REJECT"})
            if scenario == "unconfirmed_state":
                return _accepted("RUNNING")
            assert scenario == "orphan"
            return _accepted("CRASHED")
        assert request.url.path.endswith("/resume") and scenario in ("active", "resume_timeout")
        if scenario == "resume_timeout":
            raise httpx.ReadTimeout("resume timed out")
        return _accepted("RUNNING")

    control.reply = reply
    result = control.service.prefect_orchestrator.request_crawl_resume("flow-1")
    assert result is {"active": True, "orphan": False, "finished": False}.get(scenario)


def _manual_pause(control, monkeypatch):
    from app.services.crawl_job_dispatch_service import DispatchPlanService

    key = _job(control, "manual_action_required")
    with control.factory.begin() as db:
        row = db.get(CrawlJob, key)
        row.error_message = "Check browser"
        control.service.crawl_job_repository.append_event(
            db, crawl_job_id=key, event_type="crawl.manual_action_required",
            payload={"manual_action": {
                "action_type": "human_verification", "classification": "waf_challenge",
                "source_site": "jobsdb", "resume_supported": True, "blocked_url": "https://hk.jobsdb.com/jobs",
            }},
            emitted_by="worker", auto_commit=False,
        )
    content = SimpleNamespace(
        crawl_phase="listing", source_site="jobsdb", listing_settings=SimpleNamespace(crawl_mode="headless"),
    )
    plan = SimpleNamespace(content=content, plan_id=uuid4())
    monkeypatch.setattr(
        DispatchPlanService, "load_execution_authority", lambda *_: SimpleNamespace(dispatch_plan=plan),
    )
    monkeypatch.setattr(DispatchPlanService, "require_worker_runtime_supported", lambda *a, **kw: None)
    return key


@pytest.mark.parametrize("case", ["timeout", "replacement_error", "cancel", "new_owner", "new_pause", "worker"])
def test_resume_rechecks_owner_and_leaves_ambiguous_attempts_retryable(control, monkeypatch, case):
    from app.crawl_control.errors import CrawlControlError

    key = _manual_pause(control, monkeypatch)

    def reply(request):
        path = request.url.path
        if path.endswith("/flow_runs/flow-1"):
            if case == "timeout":
                raise httpx.ReadTimeout("lost status")
            if case in ("cancel", "new_pause"):
                with control.factory.begin() as db:
                    db.get(CrawlJob, key).status = "cancelled" if case == "cancel" else "manual_action_required"
            if case == "worker":
                _live_worker(control, key, "active")
            return httpx.Response(200, json={"state_type": "FAILED"})
        if path.endswith("/deployments/name/crawl-dispatch-flow/crawl-dispatch"):
            assert case in ("new_owner", "replacement_error")
            return httpx.Response(200, json={"id": "dep"})
        if path.endswith("/flow_runs/filter"):
            assert case == "replacement_error"
            assert json.loads(request.content)["flow_runs"]["idempotency_key"] == {"any_": [f"crawl-job:{key}:resume-1"]}
            return httpx.Response(200, json=[])
        assert path.endswith("/create_flow_run")
        assert json.loads(request.content)["idempotency_key"] == f"crawl-job:{key}:resume-1"
        if case == "replacement_error":
            raise httpx.ReadTimeout("lost dispatch")
        with control.factory.begin() as db:
            row = db.get(CrawlJob, key)
            row.prefect_flow_run_id = "owner-3"
            row.status = "running"
        return httpx.Response(201, json={"id": "owner-2"})

    control.reply = reply
    with control.factory() as db:
        if case in ("timeout", "replacement_error", "worker"):
            with pytest.raises(CrawlControlError, match="confirm"):
                control.service.resume_crawl_job(db, crawl_job_id=key)
        else:
            control.service.resume_crawl_job(db, crawl_job_id=key)
    with control.factory() as db:
        row = db.get(CrawlJob, key)
        assert row.status == {"cancel": "cancelled", "new_owner": "running"}.get(case, "manual_action_required")
        assert row.prefect_flow_run_id == ("owner-3" if case == "new_owner" else "flow-1")
        if case in ("timeout", "replacement_error", "worker"):
            assert row.resume_context is None
            assert row.error_message == "Check browser"
    if case == "timeout":
        control.reply = lambda req: (
            httpx.Response(200, json={"state_type": "PAUSED"})
            if req.method == "GET" else _accepted("RUNNING")
        )
        with control.factory() as db:
            resumed = control.service.resume_crawl_job(db, crawl_job_id=key)
            assert resumed.status == "dispatching"
            assert resumed.resume_context["manual_action_event_sequence"] == 1


@pytest.mark.parametrize("case", [
    "terminal", "paused", "old_owner", "old_resume", "claim", "replacement", "running", "mid_fetch",
])
def test_prefect_ownership_checked_before_browser_and_before_exit(control, monkeypatch, case):
    from app.workflows import crawl_flows
    from app.crawl_cancellation import PREFECT_CRAWL_OWNER_ENV, expected_flow_owner
    from app.scraper.browser_worker_budget import BROWSER_LEASE_OWNER_ENV

    key = _manual_pause(control, monkeypatch)
    old_id, current_id = str(uuid4()), str(uuid4())
    status = {
        "terminal": "completed", "paused": "manual_action_required", "old_owner": "running",
        "running": "running", "mid_fetch": "running",
    }.get(case, "dispatching")
    with control.factory.begin() as db:
        row = db.get(CrawlJob, key)
        row.status = status
        row.prefect_flow_run_id = (
            None if case == "claim" else old_id if case in ("old_owner", "old_resume", "replacement") else current_id
        )
        if case in ("old_resume", "replacement"):
            row.resume_context = {"manual_action_event_sequence": 9}

    token = f"crawl-job:{key}"
    if case in ("replacement", "old_resume"):
        token += ":resume-9" if case == "replacement" else ":resume-3"
    flow = SimpleNamespace(flow_run=SimpleNamespace(id=current_id, idempotency_key=token))
    monkeypatch.setattr(crawl_flows, "FlowRunContext", SimpleNamespace(get=lambda: flow))
    monkeypatch.setattr(crawl_flows, "run_listing_task", SimpleNamespace(
        with_options=lambda **kwargs: crawl_flows.run_listing_task.fn,
        fn=crawl_flows.run_listing_task.fn,
    ))
    calls = []

    def invoke(command, *, check, env):
        calls.append(command[-1])
        assert not check and expected_flow_owner(key) == current_id
        assert env[PREFECT_CRAWL_OWNER_ENV] == f"{key}:{current_id}"
        assert len(env[BROWSER_LEASE_OWNER_ENV]) == 32
        with control.factory.begin() as db:
            current = db.get(CrawlJob, key)
            assert current.prefect_flow_run_id == current_id
            if case == "mid_fetch":
                current.prefect_flow_run_id = old_id
                current.status = "cancelling"
            else:
                current.status = "completed"
        return SimpleNamespace(returncode=0)

    monkeypatch.setattr(crawl_flows.subprocess, "run", invoke)
    outcome = crawl_flows.crawl_dispatch_flow.fn(crawl_job_id=str(key), session_factory=control.factory)
    starts = case in ("claim", "replacement", "running", "mid_fetch")
    assert calls == control.released == ([str(key)] if starts else [])
    assert expected_flow_owner(key) is None
    assert bool(outcome.get("skipped")) == (not starts or case == "mid_fetch")
    with control.factory() as db:
        row = db.get(CrawlJob, key)
        assert outcome["status"] == row.status
        if case == "mid_fetch":
            assert (row.status, row.prefect_flow_run_id) == ("cancelling", old_id)


@pytest.mark.parametrize("mode", ["subprocess", "in_process"])
def test_replaced_worker_cannot_commit_progress_heartbeat_or_acknowledge(control, monkeypatch, mode):
    from contextlib import nullcontext

    from app.crawl_cancellation import (
        PREFECT_CRAWL_OWNER_ENV, CrawlCancellationRequested, CrawlOwnerChanged, crawl_flow_owner,
    )
    from app.repositories.crawl_job_repository import CrawlJobRepository
    from app.services.crawl_cancellation_token import CrawlCancellationToken
    from app.services.crawl_job_cancellation_service import CrawlJobCancellationService
    from app.workflows.crawl_flows import _worker_should_stop

    key, sibling = _job(control), _job(control, flow_id="unrelated")
    repo = CrawlJobRepository()
    if mode == "subprocess":
        monkeypatch.setenv(PREFECT_CRAWL_OWNER_ENV, f"{key}:flow-1")
    with crawl_flow_owner(key, "flow-1") if mode == "in_process" else nullcontext():
        token = CrawlCancellationToken(crawl_job_id=key, session_factory=control.factory)
        token.raise_if_cancelled()
        assert not _worker_should_stop(control.factory, key)
        with control.factory.begin() as db:
            row = db.get(CrawlJob, key)
            row.prefect_flow_run_id = "flow-2"
        with pytest.raises(CrawlCancellationRequested):
            token.raise_if_cancelled()
        assert _worker_should_stop(control.factory, key)
        with control.factory() as db:
            repo.lock_active_worker(db, sibling)
            with pytest.raises(CrawlOwnerChanged):
                repo.lock_active_worker(db, key)
            with pytest.raises(CrawlOwnerChanged):
                repo.record_runtime_event(
                    db, crawl_job_id=key, status="failed", event_type="crawl.failed",
                    payload={}, metrics={"stale": True},
                )
        with control.factory.begin() as db:
            row = db.get(CrawlJob, key)
            assert row.status == "running" and not row.metrics
            row.status = "cancelling"
        assert not CrawlJobCancellationService(session_factory=control.factory).acknowledge_cancelled(
            crawl_job_id=key,
        )
    with control.factory() as db:
        assert db.get(CrawlJob, key).status == "cancelling"
        assert db.query(CrawlJobEvent).count() == 0
    assert not control.released


@pytest.mark.parametrize(("result", "followup"), [
    ("WAIT", "missing"), ("REJECT", "PAUSED"), ("ABORT", "RUNNING"),
    ("ABORT", "missing"), ("REJECT", "timeout"), ("ACCEPT", "PAUSED"),
    ("ACCEPT", "FAILED"),
])
def test_missing_read_route_and_ambiguous_resume_never_start_another_task(control, monkeypatch, result, followup):
    from app.crawl_control.errors import CrawlControlError

    key = _manual_pause(control, monkeypatch)
    reads = 0

    def reply(request):
        nonlocal reads
        if request.method == "GET":
            reads += 1
            if reads == 1 or followup == "missing":
                return httpx.Response(404)
            if followup == "timeout":
                raise httpx.ReadTimeout("retry unavailable")
            return httpx.Response(200, json={"state_type": followup})
        assert request.url.path.endswith("/resume"), "ambiguous response triggered a replacement"
        if result == "ACCEPT":
            return _accepted(followup)
        return httpx.Response(200, json={"status": result})

    control.reply = reply
    with control.factory() as db:
        with pytest.raises(CrawlControlError, match="confirm"):
            control.service.resume_crawl_job(db, crawl_job_id=key)
        job = db.get(CrawlJob, key)
        assert job.status == "manual_action_required"
        assert job.prefect_flow_run_id == "flow-1"
        assert not job.resume_context
        assert db.query(CrawlJobEvent).filter_by(crawl_job_id=key).order_by(
            CrawlJobEvent.sequence_no.desc(),
        ).first().event_type == "crawl.resume_unconfirmed"
    assert not any("deployments/" in request.url.path for request in control.calls)


@pytest.mark.parametrize("run", [
    {"id": "foreign", "state_type": "CANCELLED"},
    {"state_type": "FAILED", "state": {"type": "RUNNING"}},
    {"state_type": "RUNNING", "state": {"type": "FAILED"}},
    {"state_type": "FAILED", "state": "invalid"},
])
def test_contradictory_or_misrouted_prefect_data_is_not_terminal_evidence(control, run):
    control.reply = lambda _: httpx.Response(200, json=run)
    orchestrator = control.service.prefect_orchestrator
    assert orchestrator.request_crawl_resume("flow-1") is None
    assert orchestrator.get_flow_run_state_type("flow-1") is None
    assert all(req.method == "GET" for req in control.calls)


@pytest.mark.parametrize(("reply_code", "status", "state", "expected"), [
    (404, None, None, False), (200, "ACCEPT", "RUNNING", True),
    (200, "ACCEPT", "SCHEDULED", True), (200, "ACCEPT", None, True),
    (200, "ABORT", None, False), (200, "REJECT", None, False),
])
def test_resume_accepts_reschedules_and_replaces_only_confirmed_terminal_or_missing_runs(
    control, reply_code, status, state, expected,
):
    def reply(request):
        if request.method == "GET":
            if len(control.calls) == 1:
                return httpx.Response(404)
            return httpx.Response(200, json={"state_type": "FAILED"})
        assert request.url.path.endswith("/resume")
        payload = {"status": status}
        if state:
            payload["state"] = {"type": state}
        return httpx.Response(reply_code, json=payload)

    control.reply = reply
    assert control.service.prefect_orchestrator.request_crawl_resume("flow-1") is expected
    assert len(control.calls) == (3 if status in ("ABORT", "REJECT") else 2)


@pytest.mark.parametrize("case", [
    "matched", "resume", "empty", "timeout", "bad_json", "many", "wrong_job",
    "wrong_plan", "wrong_attempt", "wrong_deployment", "missing_identity", "invalid_id",
])
def test_lost_submission_checks_exact_prefect_identity_without_resubmitting(control, case):
    job, plan = uuid4(), uuid4()
    suffix = "resume-8" if case == "resume" else None
    key = f"crawl-job:{job}" + (f":{suffix}" if suffix else "")
    params = {"crawl_job_id": str(job), "dispatch_plan_id": str(plan)}

    def reply(request):
        if request.method == "GET":
            return httpx.Response(200, json={"id": "dep"})
        body = json.loads(request.content)
        if request.url.path.endswith("/create_flow_run"):
            assert body["idempotency_key"] == key and body["parameters"] == params
            if case == "matched":
                return httpx.Response(200, json={"id": "bad", "deployment_id": "unrelated"})
            raise httpx.ReadTimeout("accepted then disconnected")
        assert request.url.path.endswith("/flow_runs/filter")
        assert body == {"flow_runs": {"idempotency_key": {"any_": [key]}}, "limit": 2}
        match = {"id": "correct", "deployment_id": "dep", "idempotency_key": key, "parameters": dict(params)}
        if case == "timeout":
            raise httpx.ReadTimeout("could not verify")
        if case == "bad_json":
            return httpx.Response(502, content=b"Bad gateway")
        if case == "wrong_job":
            match["parameters"]["crawl_job_id"] = str(uuid4())
        if case == "wrong_plan":
            match["parameters"]["dispatch_plan_id"] = str(uuid4())
        if case == "wrong_attempt":
            match["idempotency_key"] += ":resume-1"
        if case == "wrong_deployment":
            match["deployment_id"] = "other"
        if case == "invalid_id":
            match["id"] = "../unrelated"
        if case == "missing_identity":
            match.pop("parameters")
        return httpx.Response(200, json=[] if case == "empty" else [match] * (2 if case == "many" else 1))

    control.reply = reply
    receipt = control.service.prefect_orchestrator.trigger_crawl_flow(job, plan, idempotency_suffix=suffix)
    assert len(control.calls) == 3
    assert receipt.submission_attempted
    assert receipt.triggered is (case in {"matched", "resume"})
    assert receipt.flow_run_id == ("correct" if receipt.triggered else None)


@pytest.mark.parametrize("pause", [True, False])
def test_server_delay_blocks_early_resume_without_calling_prefect(control, monkeypatch, pause):
    from app.crawl_control.task_control_board_service import _manual_action_guidance, _run_actions

    key = _manual_pause(control, monkeypatch)
    until = utc_now() + timedelta(minutes=3 if pause else -3)
    with control.factory.begin() as db:
        event = db.query(CrawlJobEvent).filter_by(crawl_job_id=key).one()
        action = dict(event.payload["manual_action"])
        action["evidence"] = {"retry_after_utc": until.isoformat(), "private": "ignored"}
        action["resume_context"] = {"retry_after_utc": until.isoformat()}
        event.payload = {"manual_action": action}

    with control.factory() as db:
        row = db.get(CrawlJob, key)
        event = control.service.crawl_job_repository.get_latest_manual_action_event(db, key)
        normalized = {"manual_action": event.payload["manual_action"], "status": row.status}
        guidance = _manual_action_guidance(normalized)
        assert guidance.retry_after_utc == until
        assert "ignored" not in guidance.model_dump_json()
        actions = {item.action: item for item in _run_actions(row, normalized)}
        assert actions["cancel"].enabled
        assert actions["resume_manual_action"].enabled is not pause
        if pause:
            assert actions["resume_manual_action"].reason_code == "SOURCE_RETRY_AFTER"
            with pytest.raises(RuntimeError, match="source requested a pause"):
                control.service.resume_crawl_job(db, crawl_job_id=key)
            assert not control.calls
            assert row.status == "manual_action_required"
            assert row.resume_context is None
        else:
            assert actions["resume_manual_action"].reason_code is None


@pytest.mark.parametrize(
    "scenario",
    [
        "cancelling_orphaned",
        "running_orphaned",
        "cancelling_fresh",
        "cancelling_healthy_worker",
        "cancelling_crash_rejected",
        "cancelling_terminal",
    ],
)
def test_cancelling_reconciler_recovers_orphaned_cancelling_flow_after_worker_restart(
    control, scenario
):
    key = _job(control, "cancelling")
    with control.factory.begin() as db:
        job = db.get(CrawlJob, key)
        if scenario in ("cancelling_fresh", "cancelling_terminal"):
            job.updated_at = utc_now() - timedelta(seconds=5)
        db.add(
            CrawlJobListing(
                crawl_job_id=key,
                source_site="jobsdb",
                source_job_id="stuck-cancel-1",
                source_url="https://example.test/stuck-cancel-1",
                listing_payload={},
                last_detail_crawl_job_id=key,
                detail_status="running",
            )
        )

    def reply(request):
        if request.method == "GET":
            if scenario == "cancelling_terminal":
                return httpx.Response(200, json={"id": "flow-1", "state_type": "CANCELLED"})
            state_type = "RUNNING" if scenario == "running_orphaned" else "CANCELLING"
            return httpx.Response(
                200,
                json={
                    "id": "flow-1",
                    "state_type": state_type,
                    "work_pool_name": "crawler",
                    "start_time": "2026-09-01T12:00:00Z",
                },
            )
        if request.url.path.endswith("/workers/filter"):
            if scenario == "cancelling_healthy_worker":
                return httpx.Response(
                    200,
                    json=[{"name": "crawler-old", "status": "ONLINE", "created": "2026-09-01T11:55:00Z"}],
                )
            return httpx.Response(
                200,
                json=[{"name": "crawler-new", "status": "ONLINE", "created": "2026-09-01T12:05:00Z"}],
            )
        assert request.url.path.endswith("/set_state")
        body = json.loads(request.content)
        assert body["state"]["type"] == "CRASHED" and not body["force"]
        if scenario == "cancelling_crash_rejected":
            return httpx.Response(200, json={"status": "REJECT"})
        return _accepted("CRASHED")

    control.reply = reply
    should_settle = scenario in ("cancelling_orphaned", "running_orphaned", "cancelling_terminal")
    with control.factory() as db:
        settled = control.service.reconcile_terminal_cancelling_jobs(db)
        assert settled == int(should_settle)
        refreshed = db.get(CrawlJob, key)
        listing = db.query(CrawlJobListing).one()
        if should_settle:
            assert refreshed.status == "cancelled"
            assert listing.detail_status == "pending"
            assert control.released == [str(key)]
            assert [
                e.event_type
                for e in db.query(CrawlJobEvent).order_by(CrawlJobEvent.sequence_no).all()
            ] == ["crawl.cancelled", "crawl.detail_cancelled_recovered"]
        else:
            assert refreshed.status == "cancelling"
            assert listing.detail_status == "running"
            assert control.released == []
            assert db.query(CrawlJobEvent).count() == 0
        if scenario == "cancelling_fresh":
            assert [r.method for r in control.calls] == ["GET"]
