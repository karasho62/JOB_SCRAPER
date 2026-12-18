from __future__ import annotations

from datetime import timedelta
import logging
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from uuid import uuid4

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.crawl_control.automation_service import AutomationService
from app.crawl_control.task_control_board_contracts import (
    BoardActionV1,
    CrawlControlRunProjectionV1,
    CrawlTaskIssueProjectionV1,
    DetailSnapshotProjectionV1,
    RemovedDispatchPlanAuthorityProjectionV1,
)
from app.crawl_control.task_control_board_service import (
    TaskControlBoardProjectionService,
)
from app.database import Base
from app.manual_actions.live_browser_registry import LiveBrowserRegistry
from app.models.browser_worker_slot_lease import BrowserWorkerSlotLease
from app.models.crawl_dispatch_plan import (
    CrawlDispatchPlan,
    CrawlDispatchPlanTarget,
    CrawlDispatchPlanTargetRow,
)
from app.models.crawl_job import CrawlJob, CrawlJobEvent
from app.models.crawl_job_execution import CrawlJobExecution
from app.models.crawl_job_listing import CrawlJobListing
from app.models.crawl_run import CrawlRun
from app.models.schedule import ScrapeSchedule, ScheduleExecution
from app.services.crawl_job_dispatch_service import (
    CrawlJobDispatchService,
    reset_orphan_reconcile_throttle,
)
from app.utils.time import utc_now
from app.workflows import crawl_flows
from app.workflows.prefect_runtime import PrefectOrchestrator


def _make_session_factory():
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(
        engine,
        tables=[
            ScrapeSchedule.__table__,
            CrawlDispatchPlan.__table__,
            CrawlDispatchPlanTarget.__table__,
            CrawlDispatchPlanTargetRow.__table__,
            CrawlJob.__table__,
            CrawlJobExecution.__table__,
            CrawlJobListing.__table__,
            CrawlJobEvent.__table__,
            CrawlRun.__table__,
            ScheduleExecution.__table__,
            BrowserWorkerSlotLease.__table__,
        ],
    )
    return engine, sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)


def test_reconcile_stale_manual_action_jobs_expires_aged_idle_runs_and_preserves_fresh_or_live_runs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    reset_orphan_reconcile_throttle()
    monkeypatch.setattr(
        "app.scraper.browser_worker_budget.get_browser_worker_budget_coordinator",
        lambda: SimpleNamespace(release_all_for_crawl_job_sync=lambda _jid: None),
    )

    engine, SessionFactory = _make_session_factory()
    try:
        now = utc_now()
        with SessionFactory() as db:
            stale_job = CrawlJob(
                source_site="ambition_hk",
                trigger_type="manual",
                status="manual_action_required",
                prefect_flow_run_id="flow-stale-ambition",
                queued_at=now - timedelta(days=12),
                updated_at=now - timedelta(days=12),
                request_payload={"crawl_phase": "detail", "crawl_mode": "headed"},
            )
            fresh_job = CrawlJob(
                source_site="jobsdb",
                trigger_type="manual",
                status="manual_action_required",
                queued_at=now - timedelta(hours=1),
                updated_at=now - timedelta(hours=1),
                request_payload={"crawl_phase": "detail", "crawl_mode": "headed"},
            )
            live_job = CrawlJob(
                source_site="ctgoodjobs",
                trigger_type="manual",
                status="manual_action_required",
                queued_at=now - timedelta(hours=48),
                updated_at=now - timedelta(hours=48),
                request_payload={"crawl_phase": "detail", "crawl_mode": "headed"},
            )
            db.add_all([stale_job, fresh_job, live_job])
            db.flush()

            db.add(
                CrawlJobExecution(
                    crawl_job_id=stale_job.id,
                    generation=cast(Any, uuid4()),
                    launcher_instance_id="test-launcher",
                    pid=999999,
                    status="launching",
                    launched_at=now - timedelta(days=12),
                    heartbeat_at=now - timedelta(days=12),
                )
            )
            db.add(
                CrawlJobExecution(
                    crawl_job_id=live_job.id,
                    generation=cast(Any, uuid4()),
                    launcher_instance_id="test-launcher",
                    pid=999998,
                    status="running",
                    launched_at=now - timedelta(hours=48),
                    heartbeat_at=now,
                )
            )
            db.commit()

            service = CrawlJobDispatchService(
                prefect_orchestrator=PrefectOrchestrator(api_url="", enabled=False)
            )
            settled = service.reconcile_orphaned_active_jobs(db)
            assert settled == 1

            db.expire_all()
            refreshed_stale = db.get(CrawlJob, stale_job.id)
            refreshed_fresh = db.get(CrawlJob, fresh_job.id)
            refreshed_live = db.get(CrawlJob, live_job.id)
            assert refreshed_stale is not None and refreshed_stale.status == "failed"
            assert refreshed_stale.completed_at is not None
            assert "24h" in (refreshed_stale.error_message or "")
            assert refreshed_fresh is not None and refreshed_fresh.status == "manual_action_required"
            assert refreshed_live is not None and refreshed_live.status == "manual_action_required"

            events = (
                db.query(CrawlJobEvent)
                .filter(
                    CrawlJobEvent.crawl_job_id == stale_job.id,
                    CrawlJobEvent.event_type == "crawl.failed",
                )
                .all()
            )
            assert len(events) == 1
            assert isinstance(events[0].payload, dict)
            assert events[0].payload.get("manual_action_expired") is True

            stale_exec = (
                db.query(CrawlJobExecution)
                .filter(CrawlJobExecution.crawl_job_id == stale_job.id)
                .one()
            )
            assert stale_exec.status == "stale"
    finally:
        engine.dispose()


def test_task_control_board_attention_surfaces_cancel_action_for_manual_action() -> None:
    now = utc_now()
    run = CrawlControlRunProjectionV1(
        crawl_job_id=uuid4(),
        source_site="ambition_hk",
        crawl_phase="detail",
        crawl_mode="headed",
        trigger_kind="one_off",
        status="manual_action_required",
        queued_at=now,
        updated_at=now,
        authority=RemovedDispatchPlanAuthorityProjectionV1(
            dispatch_plan_id=uuid4(),
            dispatch_plan_fingerprint="a" * 64,
        ),
        detail_snapshot=DetailSnapshotProjectionV1(
            backlog_scope={"kind": "selected_sources"},
            limit_kind="entire_snapshot",
            target_count=10,
            fetched_count=2,
            saved_count=1,
            failed_count=0,
            unavailable_count=0,
            manual_action_count=1,
            remaining_count=7,
            future_eligible_count=0,
            detail_run_cap=100,
        ),
    )
    issue = CrawlTaskIssueProjectionV1(
        issue_class="manual_action_required",
        code="MANUAL_ACTION_REQUIRED",
        summary="Solve verification challenge.",
    )
    actions = (
        BoardActionV1(action="view_task", enabled=True),
        BoardActionV1(action="view_logs", enabled=True),
        BoardActionV1(action="cancel", enabled=True),
        BoardActionV1(action="resume_manual_action", enabled=True),
    )

    item = TaskControlBoardProjectionService._run_attention(
        run,
        issue=issue,
        actions=actions,
    )
    assert item is not None
    assert item.kind == "manual_action"
    assert item.primary_action.action == "resume_manual_action"
    secondary = {action.action: action for action in item.secondary_actions}
    assert "cancel" in secondary
    assert secondary["cancel"].enabled is True

    stale_run = run.model_copy(update={"updated_at": now - timedelta(hours=30)})
    stale_item = TaskControlBoardProjectionService._run_attention(
        stale_run,
        issue=issue,
        actions=actions,
    )
    assert stale_item is not None
    assert "Stale manual action required (>24h)" in stale_item.title
    assert ">24h" in stale_item.summary


def test_automation_best_effort_reconcile_and_scheduled_flow_and_registry_log_failures(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    tmp_path: Path,
) -> None:
    automation = SimpleNamespace(id=uuid4())

    # 1. AutomationService._best_effort_reconcile / _best_effort_remove must log failures
    monkeypatch.setattr(
        "app.crawl_control.automation_service.sync_schedule_deployment",
        lambda _auto: {"synced": False, "reason": "prefect_sync_failed:ConnectError"},
    )
    with caplog.at_level(logging.WARNING):
        AutomationService._best_effort_reconcile(automation)  # type: ignore[arg-type]
    assert "prefect_sync_failed:ConnectError" in caplog.text

    caplog.clear()

    def _boom(_arg: Any) -> Any:
        raise RuntimeError("boom-sync")

    monkeypatch.setattr("app.crawl_control.automation_service.sync_schedule_deployment", _boom)
    monkeypatch.setattr("app.crawl_control.automation_service.remove_schedule_deployment", _boom)
    with caplog.at_level(logging.ERROR):
        AutomationService._best_effort_reconcile(automation)  # type: ignore[arg-type]
        AutomationService._best_effort_remove(automation.id)
    assert caplog.text.count("boom-sync") >= 2

    # 2. scheduled_automation_dispatch_flow logs missing/inactive schedules and dispatch errors
    class _DummyQuery:
        def filter(self, *_args: Any, **_kwargs: Any) -> _DummyQuery:
            return self

        def one_or_none(self) -> None:
            return None

    class _DummyDb:
        def query(self, _model: Any) -> _DummyQuery:
            return _DummyQuery()

        def close(self) -> None:
            return None

    caplog.clear()
    with caplog.at_level(logging.WARNING):
        res = crawl_flows.scheduled_automation_dispatch_flow.fn(
            str(automation.id),
            session_factory=lambda: _DummyDb(),
        )
    assert res["status"] == "skipped"
    assert "automation_inactive_or_missing" in caplog.text

    # 3. LiveBrowserRegistry.revalidate logs probe errors + live->stale transitions without aborting
    reg = LiveBrowserRegistry(storage_path=tmp_path / "sessions.json")
    reg.register(
        browser_channel="chrome",
        browser_profile_path="C:\\profiles\\ambition_hk",
        blocked_url="https://ambition.example/challenge",
        debug_port=47652,
        status="live",
    )
    reg.register(
        browser_channel="chrome",
        browser_profile_path="C:\\profiles\\jobsdb",
        blocked_url="https://jobsdb.example/challenge",
        debug_port=47653,
        status="live",
    )

    def _probe(session: Any) -> bool:
        if session.debug_port == 47652:
            raise OSError("cdp port connection reset")
        return False

    caplog.clear()
    with caplog.at_level(logging.INFO):
        summary = reg.revalidate(_probe)
    assert summary == {"total_sessions": 2, "live_sessions": 0, "stale_sessions": 2}
    assert "cdp port connection reset" in caplog.text
    assert "stale" in caplog.text
