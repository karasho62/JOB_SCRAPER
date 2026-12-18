"""Regression and integration tests for Fix Builder 1A:
Prefect 3.9.5 pause/resume, cancellation, runtime authority, LinkedIn HITL
lifecycle, schedule sync, per-source browser profiles, jobstreet_sg parity,
automation next_run_at, review validation, and sync crawl_jobs routes.
"""

from __future__ import annotations

import inspect
import json
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID, uuid4

import httpx
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.api import crawl_jobs as crawl_jobs_api
from app.crawl_control import task_control_board_service as board_service
from app.crawl_control.automation_contracts import AutomationConfigurationV1
from app.crawl_control.automation_review_contracts import AutomationReviewRequestV1
from app.crawl_control.automation_review_service import AutomationReviewService
from app.crawl_control.automation_service import AutomationService
from app.crawl_control.contracts import (
    AuthoredCrawlScopeV1,
    CrawlScopePreviewV1,
    DetailSettingsV1,
    ListingSettingsV1,
    QueryTargetSnapshotV1,
    ResolvedRunScopeV1,
    SelectedClassificationSnapshotV1,
    SourceBacklogScopeV1,
    StopAfterDetailLimitV1,
)
from app.crawl_control.detail_runtime import DetailBacklogPreview
from app.crawl_control.dispatch_plan_contracts import (
    ExecutionResumeContextV1,
    OneOffRunV1,
)
from app.crawl_control.dispatch_plan_service import DispatchPlanService
from app.crawl_control.runtime_authority import load_worker_startup_input
from app.database import Base, get_db
from app.models.crawl_dispatch_plan import CRAWL_DISPATCH_PLAN_TABLES
from app.models.crawl_job import CrawlJob, CrawlJobEvent
from app.models.crawl_job_execution import CrawlJobExecution
from app.models.crawl_job_listing import CrawlJobListing
from app.models.crawl_run import CrawlRun
from app.models.schedule import (
    AutomationDeleteReview,
    ScheduleExecution,
    ScrapeSchedule,
)
from app.models.scraper_pacing_settings import ScraperPacingSettings
from app.models.source_classification import SourceClassification
from app.repositories.crawl_job_repository import CrawlJobRepository
from app.scraper.manual_action import (
    ManualActionRequiredError,
    derive_source_browser_profile_path,
)
from app.services.crawl_job_dispatch_service import CrawlJobDispatchService
from app.services.crawl_snapshots.snapshot_metrics import extract_snapshot_metrics
from app.services.crawl_task_snapshot_service import build_crawl_task_snapshot
from app.services.source_classification_registry import SourceClassificationRegistry
from app.source_classifications.adapters.ctgoodjobs import (
    CTgoodjobsSourceClassificationAdapter,
)
from app.source_classifications.adapters.jobsdb import (
    JobsDBSourceClassificationAdapter,
    JobStreetSGSourceClassificationAdapter,
)
from app.source_classifications.adapters.linkedin import (
    LinkedInSourceClassificationAdapter,
)
from app.source_classifications.adapters.offertoday import (
    OfferTodaySourceClassificationAdapter,
)
from app.scraper.ctgoodjobs.category_registry import get_static_ctgoodjobs_categories
from app.source_classifications.domain import SourceQueryTarget, payload_fingerprint
from app.sources.linkedin.request import LinkedInAccessBlockedError
from app.utils.time import utc_now
from app.workflows import crawl_flows, linkedin_flows, schedule_sync
from app.workflows.prefect_runtime import (
    LINKEDIN_POSTS_TRIAGE_DEPLOYMENT_NAME,
    SCHEDULED_AUTOMATION_DEPLOYMENT_NAME,
    PrefectOrchestrator,
)


@compiles(PG_UUID, "sqlite")
def _compile_pg_uuid_sqlite(_type, _compiler, **_kwargs):
    return "CHAR(36)"


def _create_dispatch_db():
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    tables = (
        SourceClassification.__table__,
        ScrapeSchedule.__table__,
        CrawlJob.__table__,
        CrawlJobEvent.__table__,
        CrawlJobExecution.__table__,
        CrawlRun.__table__,
        CrawlJobListing.__table__,
        *CRAWL_DISPATCH_PLAN_TABLES,
        ScheduleExecution.__table__,
        AutomationDeleteReview.__table__,
        ScraperPacingSettings.__table__,
    )
    Base.metadata.create_all(engine, tables=tables)
    factory = sessionmaker(bind=engine)
    return engine, factory


def _mock_prefect_client(routes: dict[tuple[str, str], Any]):
    recorded: list[tuple[str, str, dict | None]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8")) if request.content else None
        recorded.append((request.method, request.url.path, body))
        key = (request.method, request.url.path)
        if key not in routes:
            return httpx.Response(404, json={"detail": f"Unmocked {key}"})
        route = routes[key]
        status_code, payload = route(body) if callable(route) else route
        return httpx.Response(status_code, json=payload)

    return httpx.Client(transport=httpx.MockTransport(handler)), recorded


# ---------------------------------------------------------------------------
# 1. Prefect 3.9.5 pause_flow_run, resume retry loop, cancellation & failed
# ---------------------------------------------------------------------------


def test_pause_for_manual_action_respects_flow_run_context_and_no_reschedule(
    monkeypatch,
) -> None:
    called: list[dict[str, object]] = []

    def fake_pause(**kwargs):
        assert "reschedule" not in kwargs
        called.append(kwargs)

    monkeypatch.setattr(crawl_flows, "pause_flow_run", fake_pause)

    # Outside FlowRunContext -> returns False without calling pause_flow_run
    monkeypatch.setattr(crawl_flows.FlowRunContext, "get", classmethod(lambda cls: None))
    assert crawl_flows._pause_for_manual_action("waf challenge", timeout=120) is False
    assert called == []

    # Inside FlowRunContext -> calls pause_flow_run(timeout=...) without reschedule
    monkeypatch.setattr(
        crawl_flows.FlowRunContext,
        "get",
        classmethod(lambda cls: SimpleNamespace(flow_run=SimpleNamespace(id="run-1"))),
    )
    assert crawl_flows._pause_for_manual_action("waf challenge", timeout=120) is True
    assert called == [{"timeout": 120}]

    # RuntimeError inside pause_flow_run -> guarded cleanly and returns False
    def raising_pause(**_kwargs):
        raise RuntimeError("Flow runs can only be paused from within a flow run.")

    monkeypatch.setattr(crawl_flows, "pause_flow_run", raising_pause)
    assert crawl_flows._pause_for_manual_action("waf challenge", timeout=120) is False


def test_crawl_dispatch_flow_reexecutes_after_operator_resume(monkeypatch) -> None:
    engine, factory = _create_dispatch_db()
    try:
        with factory() as db:
            adapter = JobsDBSourceClassificationAdapter()
            SourceClassificationRegistry(db).synchronize_catalog(
                adapter.discover(), complete=True, compiler=adapter
            )
            db.commit()
            prep = DispatchPlanService(db).prepare_run(
                OneOffRunV1(
                    scope=AuthoredCrawlScopeV1(
                        source_site="jobsdb",
                        mode="selected",
                        classification_ids=("jobsdb:6281",),
                    ),
                    listing_settings=ListingSettingsV1(
                        crawl_mode="headless", page_depth=1, run_page_cap=10
                    ),
                ),
                prepared_by="operator@example.com",
            )
            dispatch_result = CrawlJobDispatchService(
                prefect_orchestrator=PrefectOrchestrator(enabled=False)
            ).dispatch_prepared_plan(
                db,
                plan_id=prep.plan.plan_id,
                confirmation_token=prep.confirmation_token,
                requested_by="operator@example.com",
            )
            crawl_job_id = str(dispatch_result.crawl_job.id)
            assert dispatch_result.dispatch_plan is not None
            plan_id = str(dispatch_result.dispatch_plan.plan_id)

        attempts = 0
        observed_resume_contexts: list[dict | None] = []

        class _TwoPhaseTask:
            def with_options(self, **_kwargs):
                return self

            def __call__(self, *, crawl_job_id, **_kwargs):
                nonlocal attempts
                attempts += 1
                with factory() as inner_db:
                    row = CrawlJobRepository().get_crawl_job_by_id(
                        inner_db, UUID(str(crawl_job_id))
                    )
                    assert row is not None
                    observed_resume_contexts.append(row.resume_context)
                    if attempts == 1:
                        row.status = "manual_action_required"
                        row.error_message = "Cloudflare challenge"
                        CrawlJobRepository().append_event(
                            inner_db,
                            crawl_job_id=row.id,
                            event_type="crawl.manual_action_required",
                            payload={
                                "manual_action": {
                                    "action_type": "human_verification",
                                    "classification": "waf_challenge",
                                    "source_site": "jobsdb",
                                    "stage": "listing",
                                    "blocked_url": "https://hk.jobsdb.com/jobs",
                                    "resume_supported": True,
                                }
                            },
                            emitted_by="jobsdb-worker",
                            auto_commit=False,
                        )
                        inner_db.commit()
                        return {"returncode": 1, "crawl_job_id": str(crawl_job_id)}
                    row.status = "completed"
                    inner_db.commit()
                    return {"returncode": 0, "crawl_job_id": str(crawl_job_id)}

        def fake_pause_and_resume(_reason: str, timeout: int = 86_400) -> bool:
            # Simulate operator clicking Resume via FastAPI control plane while paused
            with factory() as resume_db:
                CrawlJobDispatchService(
                    prefect_orchestrator=PrefectOrchestrator(enabled=False)
                ).resume_crawl_job(
                    resume_db,
                    crawl_job_id=UUID(crawl_job_id),
                    requested_by="operator",
                    strategy="reuse_open_browser",
                )
            return True

        monkeypatch.setattr(crawl_flows, "run_listing_task", _TwoPhaseTask())
        monkeypatch.setattr(crawl_flows, "_pause_for_manual_action", fake_pause_and_resume)

        outcome = crawl_flows.crawl_dispatch_flow.fn(
            crawl_job_id=crawl_job_id,
            dispatch_plan_id=plan_id,
            session_factory=factory,
        )
        assert attempts == 2
        assert outcome["status"] == "completed"
        assert observed_resume_contexts[0] is None
        assert observed_resume_contexts[1] is not None
        assert observed_resume_contexts[1]["resume_strategy"] == "reuse_open_browser"
    finally:
        engine.dispose()


def test_crawl_dispatch_flow_acknowledges_cancellation_and_never_reports_failed_as_completed(
    monkeypatch,
) -> None:
    engine, factory = _create_dispatch_db()
    try:
        with factory() as db:
            adapter = JobsDBSourceClassificationAdapter()
            SourceClassificationRegistry(db).synchronize_catalog(
                adapter.discover(), complete=True, compiler=adapter
            )
            db.commit()

            def _make_job():
                prep = DispatchPlanService(db).prepare_run(
                    OneOffRunV1(
                        scope=AuthoredCrawlScopeV1(
                            source_site="jobsdb",
                            mode="selected",
                            classification_ids=("jobsdb:6281",),
                        ),
                        listing_settings=ListingSettingsV1(
                            crawl_mode="headless", page_depth=1, run_page_cap=10
                        ),
                    ),
                    prepared_by="operator@example.com",
                )
                return CrawlJobDispatchService(
                    prefect_orchestrator=PrefectOrchestrator(enabled=False)
                ).dispatch_prepared_plan(
                    db,
                    plan_id=prep.plan.plan_id,
                    confirmation_token=prep.confirmation_token,
                    requested_by="operator@example.com",
                )

            res_cancel = _make_job()
            cancel_job_id = str(res_cancel.crawl_job.id)
            cancel_plan_id = str(res_cancel.dispatch_plan.plan_id)

            res_failed = _make_job()
            failed_job_id = str(res_failed.crawl_job.id)
            failed_plan_id = str(res_failed.dispatch_plan.plan_id)

            res_interrupt = _make_job()
            interrupt_job_id = str(res_interrupt.crawl_job.id)
            interrupt_plan_id = str(res_interrupt.dispatch_plan.plan_id)

        # Case A: subprocess exits while DB status == cancelling -> acknowledged as cancelled
        class _CancellingTask:
            def with_options(self, **_kwargs):
                return self

            def __call__(self, *, crawl_job_id, **_kwargs):
                with factory() as inner_db:
                    row = CrawlJobRepository().get_crawl_job_by_id(
                        inner_db, UUID(str(crawl_job_id))
                    )
                    assert row is not None
                    row.status = "cancelling"
                    row.error_message = "Operator cancelled"
                    inner_db.commit()
                return {"returncode": 0}

        monkeypatch.setattr(crawl_flows, "run_listing_task", _CancellingTask())
        out_cancel = crawl_flows.crawl_dispatch_flow.fn(
            crawl_job_id=cancel_job_id,
            dispatch_plan_id=cancel_plan_id,
            session_factory=factory,
        )
        assert out_cancel["status"] == "cancelled"
        with factory() as check_db:
            refreshed = CrawlJobRepository().get_crawl_job_by_id(
                check_db, UUID(cancel_job_id)
            )
            assert refreshed is not None and refreshed.status == "cancelled"

        # Case B: DB post_status == "failed" with returncode == 0 -> returns "failed"
        class _FailedZeroExitTask:
            def with_options(self, **_kwargs):
                return self

            def __call__(self, *, crawl_job_id, **_kwargs):
                with factory() as inner_db:
                    row = CrawlJobRepository().get_crawl_job_by_id(
                        inner_db, UUID(str(crawl_job_id))
                    )
                    assert row is not None
                    row.status = "failed"
                    row.error_message = "Worker recorded fatal error"
                    inner_db.commit()
                return {"returncode": 0}

        monkeypatch.setattr(crawl_flows, "run_listing_task", _FailedZeroExitTask())
        out_failed = crawl_flows.crawl_dispatch_flow.fn(
            crawl_job_id=failed_job_id,
            dispatch_plan_id=failed_plan_id,
            session_factory=factory,
        )
        assert out_failed["status"] == "failed"

        # Case C: BaseException while DB status == cancelling -> acknowledged before re-raise
        class _InterruptTask:
            def with_options(self, **_kwargs):
                return self

            def __call__(self, *, crawl_job_id, **_kwargs):
                with factory() as inner_db:
                    row = CrawlJobRepository().get_crawl_job_by_id(
                        inner_db, UUID(str(crawl_job_id))
                    )
                    assert row is not None
                    row.status = "cancelling"
                    inner_db.commit()
                raise KeyboardInterrupt("SIGTERM from Prefect")

        monkeypatch.setattr(crawl_flows, "run_listing_task", _InterruptTask())
        with pytest.raises(KeyboardInterrupt):
            crawl_flows.crawl_dispatch_flow.fn(
                crawl_job_id=interrupt_job_id,
                dispatch_plan_id=interrupt_plan_id,
                session_factory=factory,
            )
        with factory() as check_db:
            refreshed = CrawlJobRepository().get_crawl_job_by_id(
                check_db, UUID(interrupt_job_id)
            )
            assert refreshed is not None and refreshed.status == "cancelled"
    finally:
        engine.dispose()


# ---------------------------------------------------------------------------
# 2. PrefectOrchestrator HTTP 200 ABORT/REJECT, client leak, LinkedIn posts triage
# ---------------------------------------------------------------------------


def test_prefect_orchestrator_parses_200_abort_reject_and_immediate_cancelled() -> None:
    flow_run_id = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"

    # ABORT / REJECT on resume and pause return False
    for bad_status in ("ABORT", "REJECT", "WAIT"):
        client, _ = _mock_prefect_client(
            {
                ("POST", f"/api/flow_runs/{flow_run_id}/resume"): (
                    200,
                    {"status": bad_status, "details": {"reason": "not paused"}},
                ),
                ("POST", f"/api/flow_runs/{flow_run_id}/set_state"): (
                    200,
                    {"status": bad_status, "state": {"type": "CANCELLING"}},
                ),
            }
        )
        orch = PrefectOrchestrator(
            api_url="http://prefect.test/api", enabled=True, http_client=client
        )
        assert orch.resume_crawl_flow_run(flow_run_id) is False
        assert orch.pause_crawl_flow_run(flow_run_id) is False
        assert orch.cancel_flow_run(flow_run_id) is False

    # cancel_flow_run returns False when Prefect transitions immediately to CANCELLED
    client_cancelled, _ = _mock_prefect_client(
        {
            ("POST", f"/api/flow_runs/{flow_run_id}/set_state"): (
                200,
                {"status": "ACCEPT", "state": {"type": "CANCELLED"}},
            ),
        }
    )
    orch_cancelled = PrefectOrchestrator(
        api_url="http://prefect.test/api",
        enabled=True,
        http_client=client_cancelled,
    )
    assert orch_cancelled.cancel_flow_run(flow_run_id) is False

    # cancel_flow_run returns True ONLY when ACCEPT + CANCELLING
    client_cancelling, _ = _mock_prefect_client(
        {
            ("POST", f"/api/flow_runs/{flow_run_id}/set_state"): (
                200,
                {"status": "ACCEPT", "state": {"type": "CANCELLING"}},
            ),
        }
    )
    orch_cancelling = PrefectOrchestrator(
        api_url="http://prefect.test/api",
        enabled=True,
        http_client=client_cancelling,
    )
    assert orch_cancelling.cancel_flow_run(flow_run_id) is True


def test_prefect_get_runtime_status_closes_owned_client_on_health_error(
    monkeypatch,
) -> None:
    closed_flags: list[bool] = []

    class _TrackingClient:
        def get(self, _url: str):
            raise httpx.ConnectError("down")

        def close(self) -> None:
            closed_flags.append(True)

    orch = PrefectOrchestrator(api_url="http://prefect.test/api", enabled=True)
    monkeypatch.setattr(orch, "_client", lambda: _TrackingClient())
    status = orch.get_runtime_status()
    assert status["status"] == "unreachable"
    assert closed_flags == [True]


def test_prefect_orchestrator_triggers_linkedin_posts_triage_flow() -> None:
    assert (
        SCHEDULED_AUTOMATION_DEPLOYMENT_NAME
        == "scheduled-automation-dispatch-flow/scheduled-automation-dispatch"
    )
    assert (
        LINKEDIN_POSTS_TRIAGE_DEPLOYMENT_NAME
        == "linkedin-hiring-posts-triage-flow/linkedin-posts-triage"
    )
    client, recorded = _mock_prefect_client(
        {
            ("GET", f"/api/deployments/name/{LINKEDIN_POSTS_TRIAGE_DEPLOYMENT_NAME}"): (
                200,
                {"id": "dep-triage-1"},
            ),
            ("POST", "/api/deployments/dep-triage-1/create_flow_run"): (
                201,
                {"id": "run-triage-99"},
            ),
        }
    )
    orch = PrefectOrchestrator(
        api_url="http://prefect.test/api",
        ui_base_url="http://prefect-ui.test",
        enabled=True,
        http_client=client,
    )
    result = orch.trigger_linkedin_posts_triage_flow(
        queries=["hiring python hk", "  "],
        provider="brave",
        limit_per_query=15,
        include_pending=True,
    )
    assert result.triggered is True
    assert result.flow_run_id == "run-triage-99"
    assert result.deployment_name == LINKEDIN_POSTS_TRIAGE_DEPLOYMENT_NAME
    create_body = recorded[1][2]
    assert create_body is not None
    assert create_body["parameters"] == {
        "queries": ["hiring python hk"],
        "limit_per_query": 15,
        "include_pending": True,
        "provider_name": "brave",
    }


def test_cancel_and_resume_fallback_on_prefect_abort_or_immediate_cancelled() -> None:
    engine, factory = _create_dispatch_db()
    try:
        with factory() as db:
            adapter = JobsDBSourceClassificationAdapter()
            SourceClassificationRegistry(db).synchronize_catalog(
                adapter.discover(), complete=True, compiler=adapter
            )
            db.commit()
            prep = DispatchPlanService(db).prepare_run(
                OneOffRunV1(
                    scope=AuthoredCrawlScopeV1(
                        source_site="jobsdb",
                        mode="selected",
                        classification_ids=("jobsdb:6281",),
                    ),
                    listing_settings=ListingSettingsV1(
                        crawl_mode="headless", page_depth=1, run_page_cap=10
                    ),
                ),
                prepared_by="operator@example.com",
            )
            flow_id = "22222222-3333-4444-5555-666666666666"
            owner_reads = iter([(404, {}), (200, {"state_type": "FAILED"})])
            client, recorded = _mock_prefect_client(
                {
                    ("GET", "/api/deployments/name/crawl-dispatch-flow/crawl-dispatch"): (
                        200,
                        {"id": "dep-1"},
                    ),
                    ("POST", "/api/deployments/dep-1/create_flow_run"): (
                        201,
                        {"id": "33333333-4444-5555-6666-777777777777"},
                    ),
                    ("GET", f"/api/flow_runs/{flow_id}"): lambda _: next(owner_reads),
                    ("POST", f"/api/flow_runs/{flow_id}/resume"): (
                        200,
                        {"status": "ABORT"},
                    ),
                    (
                        "POST",
                        "/api/flow_runs/33333333-4444-5555-6666-777777777777/set_state",
                    ): (
                        200,
                        {"status": "ACCEPT", "state": {"type": "CANCELLED"}},
                    ),
                }
            )
            orch = PrefectOrchestrator(
                api_url="http://prefect.test/api", enabled=True, http_client=client
            )
            service = CrawlJobDispatchService(prefect_orchestrator=orch)
            dispatched = service.dispatch_prepared_plan(
                db,
                plan_id=prep.plan.plan_id,
                confirmation_token=prep.confirmation_token,
                requested_by="operator@example.com",
            )
            # Mark manual_action_required with flow_id that ABORTs resume
            dispatched.crawl_job.prefect_flow_run_id = flow_id
            dispatched.crawl_job.status = "manual_action_required"
            CrawlJobRepository().append_event(
                db,
                crawl_job_id=dispatched.crawl_job.id,
                event_type="crawl.manual_action_required",
                payload={
                    "manual_action": {
                        "action_type": "human_verification",
                        "classification": "waf_challenge",
                        "source_site": "jobsdb",
                        "blocked_url": "https://hk.jobsdb.com/jobs",
                        "resume_supported": True,
                    }
                },
                emitted_by="jobsdb-worker",
                auto_commit=False,
            )
            db.commit()

            # ABORT followed by confirmed FAILED permits a replacement with the resume suffix.
            resumed = service.resume_crawl_job(
                db, crawl_job_id=dispatched.crawl_job.id, requested_by="operator"
            )
            assert resumed.prefect_flow_run_id == "33333333-4444-5555-6666-777777777777"
            create_calls = [
                body
                for method, path, body in recorded
                if method == "POST" and path.endswith("/create_flow_run")
            ]
            assert any(
                "resume-" in str((body or {}).get("idempotency_key") or "")
                for body in create_calls
            )

            # Cancel sees immediate CANCELLED -> acknowledges cancelled in DB immediately
            cancelled = service.cancel_crawl_job(
                db, crawl_job_id=resumed.id, requested_by="operator"
            )
            assert cancelled.status == "cancelled"
    finally:
        engine.dispose()


# ---------------------------------------------------------------------------
# 3. schedule_sync.py looks up scheduled-automation-dispatch, never crawl-dispatch
# ---------------------------------------------------------------------------


def test_schedule_sync_targets_scheduled_automation_deployment_and_omits_empty_work_pool() -> None:
    automation_id = uuid4()
    slug = schedule_sync.build_schedule_deployment_name(automation_id)
    fake_schedule = SimpleNamespace(
        id=automation_id,
        source_site="jobsdb",
        cron_expression="0 9 * * 1-5",
        timezone="Asia/Hong_Kong",
        lifecycle_state="active",
        is_active=True,
    )

    # Base deployment registered under prefect.serve() (work_pool_name=None)
    client, recorded = _mock_prefect_client(
        {
            ("GET", f"/api/deployments/name/{SCHEDULED_AUTOMATION_DEPLOYMENT_NAME}"): (
                200,
                {
                    "id": "base-sched-dep",
                    "name": "scheduled-automation-dispatch",
                    "flow_id": "flow-sched-1",
                    "entrypoint": "app/workflows/crawl_flows.py:scheduled_automation_dispatch_flow",
                    "path": "/app",
                    "parameter_openapi_schema": {"type": "object", "properties": {}},
                    "work_pool_name": None,
                },
            ),
            ("POST", "/api/deployments/"): (201, {"id": "dep-new-1"}),
        }
    )
    orch = PrefectOrchestrator(
        api_url="http://prefect.test/api", enabled=True, http_client=client
    )
    res = schedule_sync.sync_schedule_deployment(cast(Any, fake_schedule), orchestrator=orch)
    assert res["synced"] is True
    assert all("crawl-dispatch" not in path for _m, path, _b in recorded)
    create_body = next(body for m, p, body in recorded if m == "POST" and p == "/api/deployments/")
    assert create_body is not None
    assert create_body["name"] == slug
    assert create_body["flow_id"] == "flow-sched-1"
    assert create_body["entrypoint"] == "app/workflows/crawl_flows.py:scheduled_automation_dispatch_flow"
    assert create_body["path"] == "/app"
    assert create_body["parameter_openapi_schema"] == {"type": "object", "properties": {}}
    assert "work_pool_name" not in create_body

    # 404 on base scheduled-automation-dispatch -> returns gracefully without fallback to crawl-dispatch
    client_404, recorded_404 = _mock_prefect_client(
        {
            ("GET", "/api/deployments/name/crawl-dispatch-flow/crawl-dispatch"): (
                200,
                {"id": "dep-crawl-should-not-be-used", "flow_id": "wrong-flow"},
            ),
        }
    )
    orch_404 = PrefectOrchestrator(
        api_url="http://prefect.test/api", enabled=True, http_client=client_404
    )
    res_404 = schedule_sync.sync_schedule_deployment(cast(Any, fake_schedule), orchestrator=orch_404)
    assert res_404["synced"] is False
    assert res_404["reason"] == "deployment_not_found"
    assert all("crawl-dispatch" not in path for _m, path, _b in recorded_404)


# ---------------------------------------------------------------------------
# 4. Listing resume_context & Detail detail_pacing in runtime plans
# ---------------------------------------------------------------------------


def test_runtime_authority_populates_listing_resume_context_and_detail_pacing() -> None:
    engine, factory = _create_dispatch_db()
    try:
        with factory() as db:
            adapter = JobsDBSourceClassificationAdapter()
            SourceClassificationRegistry(db).synchronize_catalog(
                adapter.discover(), complete=True, compiler=adapter
            )
            db.commit()

            # Listing job with resume_context
            listing_prep = DispatchPlanService(db).prepare_run(
                OneOffRunV1(
                    scope=AuthoredCrawlScopeV1(
                        source_site="jobsdb",
                        mode="selected",
                        classification_ids=("jobsdb:6281",),
                    ),
                    listing_settings=ListingSettingsV1(
                        crawl_mode="headless", page_depth=1, run_page_cap=10
                    ),
                ),
                prepared_by="operator@example.com",
            )
            listing_dispatch = CrawlJobDispatchService(
                prefect_orchestrator=PrefectOrchestrator(enabled=False)
            ).dispatch_prepared_plan(
                db,
                plan_id=listing_prep.plan.plan_id,
                confirmation_token=listing_prep.confirmation_token,
                requested_by="operator@example.com",
            )
            resume_ctx = ExecutionResumeContextV1(
                manual_action_event_sequence=2,
                requested_at=utc_now(),
                resume_strategy="reuse_open_browser",
                manual_action_classification="waf_challenge",
                detail_statuses=("manual_action_required", "pending"),
                browser_channel="msedge",
                browser_profile_path="/tmp/jobsdb-browser-profile",
            )
            listing_dispatch.crawl_job.resume_context = resume_ctx.model_dump(mode="json")
            db.commit()

            listing_startup = load_worker_startup_input(
                db,
                crawl_job_id=listing_dispatch.crawl_job.id,
                default_source_site="jobsdb",
            )
            assert listing_startup.listing_runtime_plan is not None
            assert listing_startup.listing_runtime_plan.resume_context == resume_ctx

            # Detail job with detail_pacing populated from DispatchPlan capabilities
            db.add(
                CrawlJobListing(
                    crawl_job_id=listing_dispatch.crawl_job.id,
                    source_site="jobsdb",
                    source_job_id="j-detail-1",
                    source_url="https://hk.jobsdb.com/job/j-detail-1",
                    source_classification_id="6281",
                    listing_payload={"id": "j-detail-1"},
                    detail_status="pending",
                    created_at=utc_now(),
                    updated_at=utc_now(),
                )
            )
            db.commit()

            detail_prep = DispatchPlanService(db).prepare_run(
                OneOffRunV1(
                    scope=AuthoredCrawlScopeV1(source_site="jobsdb", mode="all"),
                    detail_settings=DetailSettingsV1(
                        crawl_mode="headless",
                        backlog_scope=SourceBacklogScopeV1(),
                        limit=StopAfterDetailLimitV1(detail_run_cap=5),
                    ),
                ),
                prepared_by="operator@example.com",
            )
            detail_dispatch = CrawlJobDispatchService(
                prefect_orchestrator=PrefectOrchestrator(enabled=False)
            ).dispatch_prepared_plan(
                db,
                plan_id=detail_prep.plan.plan_id,
                confirmation_token=detail_prep.confirmation_token,
                requested_by="operator@example.com",
            )
            detail_startup = load_worker_startup_input(
                db,
                crawl_job_id=detail_dispatch.crawl_job.id,
                default_source_site="jobsdb",
            )
            assert detail_startup.detail_runtime_plan is not None
            assert detail_startup.detail_runtime_plan.detail_pacing is not None
            assert set(detail_startup.detail_runtime_plan.detail_pacing.keys()) == {
                "interval_min_seconds",
                "interval_max_seconds",
                "burst_size",
                "burst_pause_seconds",
            }
    finally:
        engine.dispose()


# ---------------------------------------------------------------------------
# 5. LinkedIn crawl_dispatch_flow lifecycle, HITL pause/resume (listing & detail)
# ---------------------------------------------------------------------------


def test_linkedin_dispatch_flow_lifecycle_hitl_resume_and_failure(monkeypatch) -> None:
    engine, factory = _create_dispatch_db()
    try:
        with factory() as db:
            li_adapter = LinkedInSourceClassificationAdapter()
            SourceClassificationRegistry(db).synchronize_catalog(
                li_adapter.discover(), complete=True, compiler=li_adapter
            )
            db.commit()

            def _dispatch_li_listing():
                prep = DispatchPlanService(db).prepare_run(
                    OneOffRunV1(
                        scope=AuthoredCrawlScopeV1(
                            source_site="linkedin",
                            mode="selected",
                            classification_ids=("linkedin:it",),
                        ),
                        listing_settings=ListingSettingsV1(
                            crawl_mode="headless", page_depth=2, run_page_cap=20
                        ),
                    ),
                    prepared_by="operator@example.com",
                )
                return CrawlJobDispatchService(
                    prefect_orchestrator=PrefectOrchestrator(enabled=False)
                ).dispatch_prepared_plan(
                    db,
                    plan_id=prep.plan.plan_id,
                    confirmation_token=prep.confirmation_token,
                    requested_by="operator@example.com",
                )

            dispatched_resume = _dispatch_li_listing()
            resume_job_id = str(dispatched_resume.crawl_job.id)
            resume_plan_id = str(dispatched_resume.dispatch_plan.plan_id)

            dispatched_fail = _dispatch_li_listing()
            fail_job_id = str(dispatched_fail.crawl_job.id)
            fail_plan_id = str(dispatched_fail.dispatch_plan.plan_id)

            dispatched_cancel = _dispatch_li_listing()
            cancel_job_id = str(dispatched_cancel.crawl_job.id)
            cancel_plan_id = str(dispatched_cancel.dispatch_plan.plan_id)

            # Also seed a LinkedIn listing row for a LinkedIn detail run
            db.add(
                CrawlJobListing(
                    crawl_job_id=dispatched_resume.crawl_job.id,
                    source_site="linkedin",
                    source_job_id="li-job-42",
                    source_url="https://www.linkedin.com/jobs/view/li-job-42",
                    source_classification_id="it",
                    listing_payload={"id": "li-job-42"},
                    detail_status="pending",
                    created_at=utc_now(),
                    updated_at=utc_now(),
                )
            )
            db.commit()
            detail_prep = DispatchPlanService(db).prepare_run(
                OneOffRunV1(
                    scope=AuthoredCrawlScopeV1(source_site="linkedin", mode="all"),
                    detail_settings=DetailSettingsV1(
                        crawl_mode="headless",
                        backlog_scope=SourceBacklogScopeV1(),
                        limit=StopAfterDetailLimitV1(detail_run_cap=5),
                    ),
                ),
                prepared_by="operator@example.com",
            )
            dispatched_detail = CrawlJobDispatchService(
                prefect_orchestrator=PrefectOrchestrator(enabled=False)
            ).dispatch_prepared_plan(
                db,
                plan_id=detail_prep.plan.plan_id,
                confirmation_token=detail_prep.confirmation_token,
                requested_by="operator@example.com",
            )
            detail_job_id = str(dispatched_detail.crawl_job.id)
            assert dispatched_detail.dispatch_plan is not None
            detail_plan_id = str(dispatched_detail.dispatch_plan.plan_id)

        # Case 1: LinkedIn listing hits ManualActionRequiredError -> records event -> resumes -> completes
        li_calls: list[dict[str, Any]] = []

        async def fake_li_hitl_then_complete(**kwargs):
            li_calls.append(kwargs)
            if len(li_calls) == 1:
                raise ManualActionRequiredError(
                    source_site="linkedin",
                    stage="listing",
                    blocked_url="https://www.linkedin.com/jobs/search",
                    message="LinkedIn authwall challenge",
                    classification="waf_challenge",
                )
            return {
                "status": "completed",
                "source_site": "linkedin",
                "targets_run": 1,
                "pages_fetched": 2,
                "cards_seen": 12,
                "jobs_created": 8,
                "jobs_updated": 2,
                "jobs_skipped": 2,
                "ingested_job_ids": [],
                "meilisearch_sync": {"synced_count": 0, "job_ids": []},
            }

        def simulate_li_resume(_reason: str, timeout: int = 86_400) -> bool:
            with factory() as rdb:
                CrawlJobDispatchService(
                    prefect_orchestrator=PrefectOrchestrator(enabled=False)
                ).resume_crawl_job(
                    rdb,
                    crawl_job_id=UUID(resume_job_id),
                    requested_by="operator",
                    strategy="reuse_open_browser",
                )
            return True

        monkeypatch.setattr(linkedin_flows, "linkedin_jobs_crawl_flow", fake_li_hitl_then_complete)
        monkeypatch.setattr(crawl_flows, "_pause_for_manual_action", simulate_li_resume)

        outcome = crawl_flows.crawl_dispatch_flow.fn(
            crawl_job_id=resume_job_id,
            dispatch_plan_id=resume_plan_id,
            session_factory=factory,
        )
        assert outcome["status"] == "completed"
        assert len(li_calls) == 2
        assert li_calls[0]["crawl_phase"] == "listing"
        assert li_calls[0]["run_page_cap"] == 20
        assert len(li_calls[0]["query_targets"]) >= 1
        assert callable(li_calls[0]["cancel_check"])
        assert li_calls[0]["resume_context"] is None
        assert li_calls[1]["resume_context"] is not None
        assert li_calls[1]["resume_context"].resume_strategy == "reuse_open_browser"
        with factory() as db:
            job = CrawlJobRepository().get_crawl_job_by_id(db, UUID(resume_job_id))
            assert job is not None
            assert job.status == "completed"
            assert job.started_at is not None
            assert job.completed_at is not None
            assert job.metrics is not None
            assert job.metrics["jobs_created"] == 8
            events = CrawlJobRepository().list_events(db, job.id, limit=50)
            event_types = [e.event_type for e in events]
            assert "crawl.started" in event_types
            assert "crawl.manual_action_required" in event_types
            assert "crawl.completed" in event_types

        # Case 2: LinkedIn detail run passes detail_runtime_plan & detail_pacing
        detail_calls: list[dict[str, Any]] = []

        async def fake_li_detail(**kwargs):
            detail_calls.append(kwargs)
            return {
                "status": "completed",
                "source_site": "linkedin",
                "jobs_updated": 1,
                "ingested_job_ids": [],
                "meilisearch_sync": {"synced_count": 0, "job_ids": []},
            }

        monkeypatch.setattr(linkedin_flows, "linkedin_jobs_crawl_flow", fake_li_detail)
        detail_outcome = crawl_flows.crawl_dispatch_flow.fn(
            crawl_job_id=detail_job_id,
            dispatch_plan_id=detail_plan_id,
            session_factory=factory,
        )
        assert detail_outcome["status"] == "completed"
        assert detail_calls[0]["crawl_phase"] == "detail"
        assert detail_calls[0]["detail_runtime_plan"] is not None
        assert detail_calls[0]["detail_runtime_plan"].selected_target_count == 1
        assert detail_calls[0]["detail_pacing"] is not None

        # Case 3: LinkedInAccessBlockedError records failed before re-raising
        async def fake_li_blocked(**_kwargs):
            raise LinkedInAccessBlockedError(
                SimpleNamespace(
                    classification="rate_limited",
                    reason="HTTP 429 rate limited",
                ),
                attempts=3,
            )

        monkeypatch.setattr(linkedin_flows, "linkedin_jobs_crawl_flow", fake_li_blocked)
        with pytest.raises(LinkedInAccessBlockedError):
            crawl_flows.crawl_dispatch_flow.fn(
                crawl_job_id=fail_job_id,
                dispatch_plan_id=fail_plan_id,
                session_factory=factory,
            )
        with factory() as db:
            failed_job = CrawlJobRepository().get_crawl_job_by_id(
                db, UUID(fail_job_id)
            )
            assert failed_job is not None
            assert failed_job.status == "failed"
            assert "HTTP 429" in (failed_job.error_message or "")

        # Case 4: LinkedIn cancellation acknowledges cancelled
        async def fake_li_cancelled(**kwargs):
            with factory() as cdb:
                row = CrawlJobRepository().get_crawl_job_by_id(
                    cdb, UUID(cancel_job_id)
                )
                assert row is not None
                row.status = "cancelling"
                cdb.commit()
            assert kwargs["cancel_check"]() is True
            return {"status": "cancelled", "source_site": "linkedin"}

        monkeypatch.setattr(linkedin_flows, "linkedin_jobs_crawl_flow", fake_li_cancelled)
        cancel_out = crawl_flows.crawl_dispatch_flow.fn(
            crawl_job_id=cancel_job_id,
            dispatch_plan_id=cancel_plan_id,
            session_factory=factory,
        )
        assert cancel_out["status"] == "cancelled"
        with factory() as db:
            cancelled_job = CrawlJobRepository().get_crawl_job_by_id(
                db, UUID(cancel_job_id)
            )
            assert cancelled_job is not None and cancelled_job.status == "cancelled"
    finally:
        engine.dispose()


# ---------------------------------------------------------------------------
# 6. Per-source browser profiles, jobstreet_sg parity, sync routes, next_run_at, review
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("source_site", "expected_channel", "expected_dir_name"),
    [
        ("offertoday", "edge-ot", "offertoday-browser-profile"),
        ("jobsdb", "edge-shared", "jobsdb-browser-profile"),
        ("jobstreet_sg", "edge-shared", "jobstreet-sg-browser-profile"),
        ("ctgoodjobs", "edge-shared", "ctgoodjobs-browser-profile"),
        ("linkedin", "edge-shared", "linkedin-browser-profile"),
    ],
)
def test_snapshot_presenter_and_dispatch_service_resolve_consistent_browser_defaults(
    monkeypatch,
    source_site: str,
    expected_channel: str,
    expected_dir_name: str,
) -> None:
    monkeypatch.setattr(
        "app.services.crawl_task_snapshot_service.settings.jobsdb_headed_browser_channel",
        "edge-shared",
    )
    monkeypatch.setattr(
        "app.services.crawl_task_snapshot_service.settings.jobsdb_headed_browser_user_data_dir",
        "/var/profiles/jobsdb-browser-profile",
    )
    monkeypatch.setattr(
        "app.services.crawl_task_snapshot_service.settings.offertoday_headed_browser_channel",
        "edge-ot",
    )
    monkeypatch.setattr(
        "app.services.crawl_task_snapshot_service.settings.offertoday_headed_browser_user_data_dir",
        "/var/profiles/offertoday-browser-profile",
    )
    monkeypatch.setattr(
        "app.services.crawl_job_dispatch_service.settings.jobsdb_headed_browser_channel",
        "edge-shared",
    )
    monkeypatch.setattr(
        "app.services.crawl_job_dispatch_service.settings.jobsdb_headed_browser_user_data_dir",
        "/var/profiles/jobsdb-browser-profile",
    )
    monkeypatch.setattr(
        "app.services.crawl_job_dispatch_service.settings.offertoday_headed_browser_channel",
        "edge-ot",
    )
    monkeypatch.setattr(
        "app.services.crawl_job_dispatch_service.settings.offertoday_headed_browser_user_data_dir",
        "/var/profiles/offertoday-browser-profile",
    )

    adapters: dict[str, Any] = {
        "offertoday": lambda: OfferTodaySourceClassificationAdapter(),
        "jobsdb": lambda: JobsDBSourceClassificationAdapter(),
        "jobstreet_sg": lambda: JobStreetSGSourceClassificationAdapter(),
        "ctgoodjobs": lambda: CTgoodjobsSourceClassificationAdapter(
            category_provider=get_static_ctgoodjobs_categories
        ),
        "linkedin": lambda: LinkedInSourceClassificationAdapter(),
    }
    engine, factory = _create_dispatch_db()
    try:
        with factory() as db:
            adapter = adapters[source_site]()
            SourceClassificationRegistry(db).synchronize_catalog(
                adapter.discover(), complete=True, compiler=adapter
            )
            db.commit()
            if source_site == "offertoday":
                seed_job = CrawlJobRepository().create_crawl_job(
                    db,
                    source_site="offertoday",
                    trigger_type="manual",
                    status="completed",
                    request_payload={"crawl_phase": "listing", "crawl_mode": "headless"},
                    requested_by="operator@example.com",
                    auto_commit=False,
                )
                db.flush()
                db.add(
                    CrawlJobListing(
                        crawl_job_id=seed_job.id,
                        source_site="offertoday",
                        source_job_id="ot-job-1",
                        source_url="https://www.offertoday.com/hk/job/ot-job-1",
                        source_classification_id="118000",
                        listing_payload={"id": "ot-job-1"},
                        detail_status="pending",
                        created_at=utc_now(),
                        updated_at=utc_now(),
                    )
                )
                db.commit()
                plan_request = OneOffRunV1(
                    scope=AuthoredCrawlScopeV1(source_site="offertoday", mode="all"),
                    detail_settings=DetailSettingsV1(
                        crawl_mode="headless",
                        backlog_scope=SourceBacklogScopeV1(),
                        limit=StopAfterDetailLimitV1(detail_run_cap=5),
                    ),
                )
            else:
                plan_request = OneOffRunV1(
                    scope=AuthoredCrawlScopeV1(source_site=source_site, mode="all"),
                    listing_settings=ListingSettingsV1(
                        crawl_mode="headless", page_depth=1, run_page_cap=3600
                    ),
                )
            prep = DispatchPlanService(db).prepare_run(
                plan_request,
                prepared_by="operator@example.com",
            )
            dispatch_svc = CrawlJobDispatchService(
                prefect_orchestrator=PrefectOrchestrator(enabled=False)
            )
            dispatched = dispatch_svc.dispatch_prepared_plan(
                db,
                plan_id=prep.plan.plan_id,
                confirmation_token=prep.confirmation_token,
                requested_by="operator@example.com",
            )
            crawl_job = dispatched.crawl_job
            crawl_job.status = "manual_action_required"
            ev = CrawlJobRepository().append_event(
                db,
                crawl_job_id=crawl_job.id,
                event_type="crawl.manual_action_required",
                payload={
                    "manual_action": {
                        "action_type": "human_verification",
                        "classification": "waf_challenge",
                        "source_site": source_site,
                        "stage": "listing",
                        "resume_supported": True,
                    }
                },
                emitted_by=f"{source_site}-worker",
                auto_commit=False,
            )
            db.commit()
            db.refresh(crawl_job)

            snapshot = build_crawl_task_snapshot(
                crawl_job, ev, now=utc_now(), events=[ev]
            )
            ma = snapshot["manual_action"]
            assert ma["browser_channel"] == expected_channel
            assert Path(ma["browser_profile_path"]).name == expected_dir_name
            assert ma["reuse_open_browser_supported"] is True

            resumed = dispatch_svc.resume_crawl_job(
                db,
                crawl_job_id=crawl_job.id,
                requested_by="operator",
                strategy="reuse_open_browser",
            )
            assert resumed.resume_context is not None
            assert resumed.resume_context["browser_channel"] == expected_channel
            assert (
                Path(resumed.resume_context["browser_profile_path"]).name
                == expected_dir_name
            )
    finally:
        engine.dispose()


def test_crawl_jobs_api_mutation_routes_are_sync_and_reset_supports_all_five_sources(
    monkeypatch, tmp_path
) -> None:
    assert not inspect.iscoroutinefunction(crawl_jobs_api.resume_crawl_job)
    assert not inspect.iscoroutinefunction(crawl_jobs_api.dismiss_failed_attention)
    assert not inspect.iscoroutinefunction(crawl_jobs_api.reset_browser_profile)
    assert not inspect.iscoroutinefunction(crawl_jobs_api.cancel_crawl_job)

    engine, factory = _create_dispatch_db()
    app = FastAPI()
    app.include_router(crawl_jobs_api.router, prefix="/api")

    def _override_db():
        db = factory()
        try:
            yield db
        finally:
            db.close()

    app.dependency_overrides[get_db] = _override_db
    client = TestClient(app)

    base_shared = str(tmp_path / "jobsdb-browser-profile")
    base_ot = str(tmp_path / "offertoday-browser-profile")
    monkeypatch.setattr(crawl_jobs_api.settings, "jobsdb_headed_browser_user_data_dir", base_shared)
    monkeypatch.setattr(crawl_jobs_api.settings, "offertoday_headed_browser_user_data_dir", base_ot)
    monkeypatch.setattr(board_service.settings, "jobsdb_headed_browser_user_data_dir", base_shared)
    monkeypatch.setattr(board_service.settings, "offertoday_headed_browser_user_data_dir", base_ot)

    monkeypatch.setattr(
        crawl_jobs_api,
        "reset_profile",
        lambda path, **kwargs: SimpleNamespace(
            available=True,
            profile_path=path,
            profile_scope=kwargs["profile_scope"],
            liveness=SimpleNamespace(state="dead"),
            removed_lock_markers=("SingletonLock",),
            recreated=False,
        ),
    )
    monkeypatch.setattr(
        board_service,
        "inspect_profile",
        lambda *_args, **_kwargs: SimpleNamespace(state="dead", reason=None),
    )

    try:
        for source_site in ("jobsdb", "jobstreet_sg", "ctgoodjobs", "offertoday", "linkedin"):
            expected_profile = (
                base_ot
                if source_site == "offertoday"
                else derive_source_browser_profile_path(source_site, base_shared)
            )
            assert expected_profile is not None
            with factory() as db:
                job = CrawlJobRepository().create_crawl_job(
                    db,
                    source_site=source_site,
                    trigger_type="manual",
                    status="manual_action_required",
                    request_payload={"crawl_phase": "detail", "crawl_mode": "headless"},
                    requested_by="operator",
                    auto_commit=False,
                )
                CrawlJobRepository().append_event(
                    db,
                    crawl_job_id=job.id,
                    event_type="crawl.manual_action_required",
                    payload={
                        "manual_action": {
                            "source_site": source_site,
                            "stage": "browser_profile_in_use",
                            "browser_channel": "msedge",
                            "browser_profile_path": expected_profile,
                            "profile_scope": "fixed_profile",
                            "resume_supported": True,
                        }
                    },
                    emitted_by=f"{source_site}-worker",
                    auto_commit=False,
                )
                db.commit()
                job_id = str(job.id)

            resp = client.post(f"/api/crawl-jobs/{job_id}/reset-browser-profile")
            assert resp.status_code == 200, f"failed for {source_site}: {resp.text}"
            assert resp.json()["status"] == "reset"

            guidance = board_service._manual_action_guidance(
                {
                    "source_site": source_site,
                    "manual_action": {
                        "stage": "browser_profile_in_use",
                        "browser_channel": "msedge",
                        "browser_profile_path": expected_profile,
                        "reset_supported": True,
                        "resume_supported": True,
                    },
                }
            )
            assert guidance is not None
            assert guidance.reset_supported is True
    finally:
        engine.dispose()


def test_snapshot_metrics_jobstreet_sg_detail_saved_count_parity() -> None:
    now = datetime(2026, 7, 21, 3, 0, tzinfo=UTC)
    crawl_job = SimpleNamespace(
        id=uuid4(),
        source_site="jobstreet_sg",
        status="running",
        request_payload={"crawl_phase": "detail"},
        metrics={"detail_run_completed": 7, "jobs_saved": 2},
        queued_at=now,
        started_at=now,
        completed_at=None,
        updated_at=now,
        created_at=now,
    )
    result = extract_snapshot_metrics(
        crawl_job=crawl_job,
        event_payload={},
        listing_completed_payload={},
        request_payload={"crawl_phase": "detail"},
        events=[],
    )
    assert result["detail_saved_count"] == 7


def test_automation_service_computes_and_clears_next_run_at() -> None:
    engine, factory = _create_dispatch_db()
    try:
        with factory() as db:
            stub_scope = SimpleNamespace(
                preview=lambda scope, *, listing_settings=None: SimpleNamespace(
                    resolved_scope=scope, listing_workload=None
                )
            )
            service = AutomationService(db, scope_service=cast(Any, stub_scope))
            cfg = AutomationConfigurationV1(
                name="JobsDB Daily",
                cron_expression="0 9 * * *",
                timezone="Asia/Hong_Kong",
                scope=AuthoredCrawlScopeV1(source_site="jobsdb", mode="all"),
                listing_settings=ListingSettingsV1(
                    crawl_mode="headless", page_depth=1, run_page_cap=20
                ),
            )

            # Create paused -> next_run_at is None
            paused = service.create(cfg, actor="op", initial_state="paused")
            assert paused.next_run_at is None

            # Resume -> active -> next_run_at populated
            active = service.resume(paused.snapshot.automation_id, actor="op")
            assert active.next_run_at is not None
            assert active.next_run_at.tzinfo is not None

            # Update cron while active -> next_run_at recomputed
            updated_cfg = cfg.model_copy(update={"cron_expression": "30 14 * * *"})
            updated = service.update_configuration(
                paused.snapshot.automation_id, configuration=updated_cfg, actor="op"
            )
            assert updated.next_run_at is not None
            assert updated.next_run_at != active.next_run_at

            # Pause -> cleared to None
            re_paused = service.pause(paused.snapshot.automation_id, actor="op")
            assert re_paused.next_run_at is None

            # Archive & restore(activate=True) -> populated again
            archived = service.archive(paused.snapshot.automation_id, actor="op")
            assert archived.next_run_at is None
            restored_active = service.restore(
                paused.snapshot.automation_id, actor="op", activate=True
            )
            assert restored_active.next_run_at is not None

            # Create active directly -> populated
            direct_active = service.create(
                cfg.model_copy(update={"name": "Direct Active"}),
                actor="op",
                initial_state="active",
            )
            assert direct_active.next_run_at is not None
    finally:
        engine.dispose()


def test_automation_review_blocks_linkedin_headed_detail_and_preserves_blocking_errors() -> None:
    scope = AuthoredCrawlScopeV1(
        source_site="linkedin",
        mode="all",
    )
    selected = SelectedClassificationSnapshotV1(
        node_key="linkedin:it",
        classification_id="linkedin:it",
        native_label="Information Technology",
        native_path=("Information Technology",),
        query_semantics_hash="a" * 64,
    )
    target = QueryTargetSnapshotV1.from_source_target(
        SourceQueryTarget(
            adapter="linkedin.job_function",
            classification_id="linkedin:it",
            payload={
                "function_code": "it",
                "country_code": "HK",
                "geo_id": "103291313",
                "time_range": None,
                "keyword": "",
                "normalized_keyword": None,
                "keyword_catalog_fingerprint": None,
            },
        )
    )
    expansion_hash = payload_fingerprint(
        [
            {
                "node_key": selected.node_key,
                "classification_id": selected.classification_id,
                "query_semantics_hash": selected.query_semantics_hash,
            }
        ]
    )
    resolved = ResolvedRunScopeV1(
        source_site="linkedin",
        authored_scope=scope,
        selected_classifications=(selected,),
        classification_expansion_hash=expansion_hash,
        query_targets=(target,),
        query_target_count=1,
    )
    stub_scope_service = SimpleNamespace(
        preview=lambda _scope, **_kwargs: CrawlScopePreviewV1(
            resolved_scope=resolved, listing_workload=None
        )
    )
    # Trigger BOTH unsupported crawl_mode (headed on linkedin) AND safety cap exceeded
    over_cap_builder = SimpleNamespace(
        preview=lambda _db, **_kwargs: DetailBacklogPreview(
            eligible_target_count=200_000,
            selected_target_count=150_000,
            absolute_safety_cap=100_000,
        )
    )
    review = AutomationReviewService(
        cast(Any, SimpleNamespace()),
        scope_service=cast(Any, stub_scope_service),
        automation_service=cast(Any, SimpleNamespace()),
        detail_backlog_builder=cast(Any, over_cap_builder),
        runtime_readiness_check=lambda **_kwargs: None,
        clock=lambda: datetime(2026, 7, 21, 3, 0, tzinfo=UTC),
    ).review(
        AutomationReviewRequestV1(
            configuration=AutomationConfigurationV1(
                name="LinkedIn Headed Detail",
                cron_expression="0 9 * * 1-5",
                timezone="Asia/Hong_Kong",
                scope=scope,
                detail_settings=DetailSettingsV1(
                    crawl_mode="headed",
                    backlog_scope=SourceBacklogScopeV1(),
                    limit=StopAfterDetailLimitV1(detail_run_cap=10),
                ),
            )
        )
    )
    assert review.readiness.status == "blocked"
    codes = [err.code for err in review.readiness.blocking_errors]
    assert "UNSUPPORTED_CRAWL_MODE" in codes
    assert "BACKLOG_SAFETY_CAP_EXCEEDED" in codes


def test_generic_dispatch_flow_marks_failed_result_and_crashed_subprocess_failed(
    monkeypatch,
) -> None:
    from app.source_classifications.adapters.generic import GenericSourceClassificationAdapter
    from app.workflows import generic_source_flows

    engine, factory = _create_dispatch_db()
    try:
        with factory() as db:
            adapter = JobsDBSourceClassificationAdapter()
            SourceClassificationRegistry(db).synchronize_catalog(
                adapter.discover(), complete=True, compiler=adapter
            )
            indeed_adapter = GenericSourceClassificationAdapter("indeed_hk")
            SourceClassificationRegistry(db).synchronize_catalog(
                indeed_adapter.discover(), complete=True, compiler=indeed_adapter
            )
            db.commit()

            # 1. Generic source returning status="failed" must NOT be recorded as completed.
            prep_generic = DispatchPlanService(db).prepare_run(
                OneOffRunV1(
                    scope=AuthoredCrawlScopeV1(
                        source_site="indeed_hk",
                        mode="all",
                    ),
                    listing_settings=ListingSettingsV1(
                        crawl_mode="headless", page_depth=1, run_page_cap=20
                    ),
                ),
                prepared_by="operator@example.com",
            )
            res_generic = CrawlJobDispatchService(
                prefect_orchestrator=PrefectOrchestrator(enabled=False)
            ).dispatch_prepared_plan(
                db,
                plan_id=prep_generic.plan.plan_id,
                confirmation_token=prep_generic.confirmation_token,
                requested_by="operator@example.com",
            )
            generic_job_id = str(res_generic.crawl_job.id)
            assert res_generic.dispatch_plan is not None
            generic_plan_id = str(res_generic.dispatch_plan.plan_id)

            # 2. Standalone browser subprocess crashing with returncode=137 while DB is running.
            prep_browser = DispatchPlanService(db).prepare_run(
                OneOffRunV1(
                    scope=AuthoredCrawlScopeV1(
                        source_site="jobsdb",
                        mode="selected",
                        classification_ids=("jobsdb:6281",),
                    ),
                    listing_settings=ListingSettingsV1(
                        crawl_mode="headless", page_depth=1, run_page_cap=20
                    ),
                ),
                prepared_by="operator@example.com",
            )
            res_browser = CrawlJobDispatchService(
                prefect_orchestrator=PrefectOrchestrator(enabled=False)
            ).dispatch_prepared_plan(
                db,
                plan_id=prep_browser.plan.plan_id,
                confirmation_token=prep_browser.confirmation_token,
                requested_by="operator@example.com",
            )
            browser_job_id = str(res_browser.crawl_job.id)
            assert res_browser.dispatch_plan is not None
            browser_plan_id = str(res_browser.dispatch_plan.plan_id)

        async def _fake_generic_failed(**_kwargs):
            return {"status": "failed", "error": "upstream parser failed", "jobs_failed": 2}

        monkeypatch.setattr(generic_source_flows, "generic_source_crawl_flow", _fake_generic_failed)
        generic_out = crawl_flows.crawl_dispatch_flow.fn(
            crawl_job_id=generic_job_id,
            dispatch_plan_id=generic_plan_id,
            session_factory=factory,
        )
        assert generic_out["status"] == "failed"
        with factory() as check_db:
            generic_row = CrawlJobRepository().get_crawl_job_by_id(check_db, UUID(generic_job_id))
            assert generic_row is not None
            assert generic_row.status == "failed"
            assert "upstream parser failed" in (generic_row.error_message or "")
            assert [
                e.event_type
                for e in check_db.query(CrawlJobEvent)
                .filter_by(crawl_job_id=UUID(generic_job_id))
                .order_by(CrawlJobEvent.sequence_no)
            ][-1] == "crawl.failed"

        class _CrashedTask:
            def with_options(self, **_kwargs):
                return self

            def __call__(self, *, crawl_job_id, **_kwargs):
                with factory() as inner_db:
                    row = CrawlJobRepository().get_crawl_job_by_id(inner_db, UUID(str(crawl_job_id)))
                    assert row is not None
                    row.status = "running"
                    inner_db.commit()
                return {"returncode": 137, "crawl_job_id": str(crawl_job_id)}

        monkeypatch.setattr(crawl_flows, "run_listing_task", _CrashedTask())
        browser_out = crawl_flows.crawl_dispatch_flow.fn(
            crawl_job_id=browser_job_id,
            dispatch_plan_id=browser_plan_id,
            session_factory=factory,
        )
        assert browser_out["status"] == "failed"
        with factory() as check_db:
            browser_row = CrawlJobRepository().get_crawl_job_by_id(check_db, UUID(browser_job_id))
            assert browser_row is not None
            assert browser_row.status == "failed"
            assert "137" in (browser_row.error_message or "")
            assert [
                e.event_type
                for e in check_db.query(CrawlJobEvent)
                .filter_by(crawl_job_id=UUID(browser_job_id))
                .order_by(CrawlJobEvent.sequence_no)
            ][-1] == "crawl.failed"
    finally:
        engine.dispose()
