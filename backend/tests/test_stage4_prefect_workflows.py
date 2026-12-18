"""Stage 4 tests: Prefect one-way orchestration, croniter sync, OfferToday tasks, and Alembic 0005."""

from __future__ import annotations

import builtins
import json
import sys
from datetime import UTC, datetime
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any, cast
from uuid import uuid4

import httpx
import pytest
import sqlalchemy as sa
from sqlalchemy import create_engine, inspect
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from alembic import command
from app.crawl_control.contracts import AuthoredCrawlScopeV1, ListingSettingsV1
from app.crawl_control.dispatch_plan_contracts import OneOffRunV1
from app.crawl_control.dispatch_plan_service import DispatchPlanService
from app.database import Base
from app.job_intelligence.source_attributes import EMPLOYMENT_TYPE_SEEDS
from app.models.company import Company
from app.models.crawl_dispatch_plan import CRAWL_DISPATCH_PLAN_TABLES
from app.models.crawl_job import CrawlJob, CrawlJobEvent
from app.models.crawl_job_execution import CrawlJobExecution
from app.models.crawl_job_listing import CrawlJobListing
from app.models.crawl_run import CrawlRun
from app.models.job import Job
from app.models.schedule import AutomationDeleteReview, ScheduleExecution, ScrapeSchedule
from app.models.scraper_pacing_settings import ScraperPacingSettings
from app.models.source_classification import SourceClassification
from app.models.source_job_attributes import (
    SOURCE_JOB_ATTRIBUTE_TABLES,
    EmploymentType,
)
from app.scraper import browser_profile_recovery
from app.scraper.manual_action import ManualActionRequiredError
from app.services import runtime_capabilities_service
from app.services.crawl_job_dispatch_service import CrawlJobDispatchService
from app.services.source_classification_registry import SourceClassificationRegistry
from app.source_classifications.adapters.jobsdb import JobsDBSourceClassificationAdapter
from app.sources.contracts import build_jobsdb_listing_canonical_job
from app.sources.jobsdb.parsers import parse_search_response
from app.sources.offertoday import listing_runner as offertoday_listing_runner
from app.sources.offertoday.listing import (
    ListingRetryPolicy,
    ListingStopPolicy,
    OfferTodayListingCondition,
    fetch_offertoday_listing_page_task,
    run_offertoday_listing_condition_task,
)
from app.workflows import crawl_flows, enrichment_flows, prefect_runtime, schedule_sync
from app.workflows.ingest_service import InvalidIngestPayloadError, JobIngestService
from app.workflows.prefect_runtime import (
    PrefectOrchestrator,
    PrefectTriggerResult,
    build_prefect_flow_run_url,
)
from scripts.migrate_db import build_alembic_config


@compiles(PG_UUID, "sqlite")
def _compile_pg_uuid_sqlite(_type, _compiler, **_kwargs):
    return "CHAR(32)"


def _mock_prefect_client(routes: dict[tuple[str, str], Any]):
    recorded: list[tuple[str, str, dict | None]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8")) if request.content else None
        recorded.append((request.method, request.url.path, body))
        key = (request.method, request.url.path)
        if key not in routes:
            return httpx.Response(404, json={"detail": f"Unmocked {key}"})
        route_value = routes[key]
        status_code, payload = (
            route_value(body) if callable(route_value) else route_value
        )
        return httpx.Response(status_code, json=payload)

    transport = httpx.MockTransport(handler)
    return httpx.Client(transport=transport), recorded


def test_prefect_orchestrator_one_way_trigger_cancel_pause_resume_and_status() -> None:
    flow_run_id = "11111111-2222-3333-4444-555555555555"
    client, recorded = _mock_prefect_client(
        {
            (
                "GET",
                "/api/deployments/name/crawl-dispatch-flow/crawl-dispatch",
            ): (200, {"id": "dep-crawl-1"}),
            (
                "POST",
                "/api/deployments/dep-crawl-1/create_flow_run",
            ): (201, {"id": flow_run_id}),
            (
                "POST",
                f"/api/flow_runs/{flow_run_id}/set_state",
            ): lambda body: (
                200,
                {
                    "status": "ACCEPT",
                    "state": {
                        "type": (body or {}).get("state", {}).get("type", "RUNNING")
                    },
                },
            ),
            (
                "POST",
                f"/api/flow_runs/{flow_run_id}/resume",
            ): (200, {"status": "ACCEPT"}),
            ("GET", "/api/health"): (200, {"status": "ok"}),
            ("POST", "/api/work_pools/filter"): (
                200,
                [
                    {
                        "name": "default",
                        "status": "READY",
                        "is_paused": False,
                        "concurrency_limit": 4,
                    },
                    {
                        "name": "crawler",
                        "status": "READY",
                        "is_paused": False,
                        "concurrency_limit": 2,
                    },
                ],
            ),
        }
    )
    orchestrator = PrefectOrchestrator(
        api_url="http://prefect.test/api",
        ui_base_url="http://prefect-ui.test",
        enabled=True,
        http_client=client,
    )

    crawl_job_id = uuid4()
    plan_id = uuid4()
    trigger = orchestrator.trigger_crawl_flow(
        crawl_job_id,
        plan_id,
        source_site="jobsdb",
        crawl_phase="listing",
        crawl_mode="headless",
    )
    assert trigger.triggered is True
    assert trigger.flow_run_id == flow_run_id
    assert trigger.prefect_ui_url == f"http://prefect-ui.test/runs/flow-run/{flow_run_id}"
    create_body = recorded[1][2]
    assert create_body is not None
    assert create_body["parameters"] == {
        "crawl_job_id": str(crawl_job_id),
        "dispatch_plan_id": str(plan_id),
    }
    assert "source:jobsdb" in create_body["tags"]

    assert orchestrator.pause_crawl_flow_run(flow_run_id, reason="Cloudflare challenge") is True
    assert (
        orchestrator.resume_crawl_flow_run(
            flow_run_id, run_input={"strategy": "reuse_open_browser"}
        )
        is True
    )
    assert orchestrator.cancel_flow_run(flow_run_id, message="Operator cancel") is True

    runtime_status = orchestrator.get_runtime_status()
    assert runtime_status["engine"] == "prefect"
    assert runtime_status["available"] is True
    assert runtime_status["work_pools"]["default"]["available"] is True
    assert runtime_status["work_pools"]["crawler"]["available"] is True
    assert build_prefect_flow_run_url(flow_run_id, ui_base_url="http://prefect-ui.test") == (
        f"http://prefect-ui.test/runs/flow-run/{flow_run_id}"
    )


def test_prefect_orchestrator_degrades_gracefully_when_offline() -> None:
    def failing_handler(_request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("Prefect server offline")

    client = httpx.Client(transport=httpx.MockTransport(failing_handler))
    orchestrator = PrefectOrchestrator(
        api_url="http://127.0.0.1:4200/api",
        enabled=True,
        http_client=client,
    )

    result = orchestrator.trigger_crawl_flow(uuid4(), source_site="jobsdb")
    assert result.triggered is False
    assert result.flow_run_id is None
    assert result.reason is not None and "prefect_unreachable" in result.reason
    assert orchestrator.cancel_flow_run("flow-1") is False
    assert orchestrator.pause_crawl_flow_run("flow-1") is False
    assert orchestrator.resume_crawl_flow_run("flow-1") is False

    status = orchestrator.get_runtime_status()
    assert status["available"] is False
    assert status["status"] == "unreachable"


def test_runtime_capabilities_expose_prefect_orchestration_and_work_pools(
    monkeypatch,
) -> None:
    fake_status = {
        "engine": "prefect",
        "enabled": True,
        "available": True,
        "running": True,
        "status": "running",
        "api_url": "http://127.0.0.1:4200/api",
        "ui_url": "http://127.0.0.1:4200",
        "work_pools": {
            "default": {"name": "default", "available": True, "status": "ready"},
            "crawler": {"name": "crawler", "available": True, "status": "ready"},
        },
        "reason": None,
    }
    monkeypatch.setattr(
        runtime_capabilities_service,
        "get_prefect_runtime_status",
        lambda: fake_status,
    )
    monkeypatch.setattr(
        runtime_capabilities_service,
        "_runtime_status",
        lambda _scope: {"available": True},
    )
    monkeypatch.setattr(
        runtime_capabilities_service,
        "_source_capabilities",
        dict,
    )

    caps = runtime_capabilities_service.build_runtime_capabilities()
    assert caps["orchestration"]["engine"] == "prefect"
    assert caps["scheduler"]["engine"] == "prefect"
    assert caps["scheduler"]["available"] is True
    assert caps["crawl_workers"]["headed"]["available"] is True
    assert caps["crawl_workers"]["default"]["available"] is True
    assert caps["crawl_workers"]["crawler"]["available"] is True


def test_croniter_validation_and_one_way_schedule_sync() -> None:
    tz = schedule_sync.validate_cron_expression("0 9 * * 1-5", "Asia/Hong_Kong")
    assert str(tz) == "Asia/Hong_Kong"

    now = datetime(2026, 7, 1, 0, 0, tzinfo=UTC)  # 08:00 HKT Wednesday
    next_run = schedule_sync.compute_next_run_at("0 9 * * 1-5", "Asia/Hong_Kong", now=now)
    assert next_run.hour == 9
    assert next_run.minute == 0
    assert str(next_run.tzinfo) == "Asia/Hong_Kong"

    with pytest.raises(ValueError):
        schedule_sync.validate_cron_expression("* * * *", "UTC")
    with pytest.raises(ValueError):
        schedule_sync.validate_cron_expression("0 9 * * *", "Invalid/Timezone")

    automation_id = uuid4()
    slug = schedule_sync.build_schedule_deployment_name(automation_id)
    client, recorded = _mock_prefect_client(
        {
            ("GET", f"/api/deployments/name/scheduled-automation-dispatch-flow/{slug}"): (
                200,
                {"id": "dep-sched-1", "name": slug},
            ),
            ("PATCH", "/api/deployments/dep-sched-1"): (200, {"id": "dep-sched-1"}),
            ("DELETE", "/api/deployments/dep-sched-1"): (204, {}),
        }
    )
    orchestrator = PrefectOrchestrator(
        api_url="http://prefect.test/api",
        enabled=True,
        http_client=client,
    )
    fake_schedule = SimpleNamespace(
        id=automation_id,
        source_site="jobsdb",
        cron_expression="0 9 * * 1-5",
        timezone="Asia/Hong_Kong",
        lifecycle_state="active",
        is_active=True,
    )

    sync_res = schedule_sync.sync_schedule_deployment(
        cast(Any, fake_schedule), orchestrator=orchestrator
    )
    assert sync_res["synced"] is True
    assert sync_res["active"] is True
    assert recorded[1][0] == "PATCH"
    assert recorded[1][2]["paused"] is False

    assert schedule_sync.remove_schedule_deployment(
        automation_id, orchestrator=orchestrator
    ) is True


def test_crawl_dispatch_flow_pauses_on_manual_action_without_mutating_plan(
    monkeypatch,
) -> None:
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

    with factory() as db:
        adapter = JobsDBSourceClassificationAdapter()
        SourceClassificationRegistry(db).synchronize_catalog(
            adapter.discover(),
            complete=True,
            compiler=adapter,
        )
        db.commit()

        class FakePrefect(PrefectOrchestrator):
            def __init__(self):
                super().__init__(enabled=False)

            def trigger_crawl_flow(self, crawl_job_id, dispatch_plan_id=None, **_kwargs):
                return PrefectTriggerResult(
                    triggered=True,
                    flow_run_id="flow-run-authoritative-1",
                )

        preparation = DispatchPlanService(db).prepare_run(
            OneOffRunV1(
                scope=AuthoredCrawlScopeV1(
                    source_site="jobsdb",
                    mode="selected",
                    classification_ids=("jobsdb:6281",),
                ),
                listing_settings=ListingSettingsV1(
                    crawl_mode="headless",
                    page_depth=1,
                    run_page_cap=10,
                ),
            ),
            prepared_by="operator@example.com",
        )
        dispatch_result = CrawlJobDispatchService(
            prefect_orchestrator=FakePrefect()
        ).dispatch_prepared_plan(
            db,
            plan_id=preparation.plan.plan_id,
            confirmation_token=preparation.confirmation_token,
            requested_by="operator@example.com",
        )
        crawl_job_id = str(dispatch_result.crawl_job.id)
        assert dispatch_result.dispatch_plan is not None
        plan_id = str(dispatch_result.dispatch_plan.plan_id)
        assert dispatch_result.crawl_job.prefect_flow_run_id == "flow-run-authoritative-1"

    paused_reasons: list[str] = []

    class FakeTaskHandle:
        def with_options(self, **_kwargs):
            return self

        def __call__(self, **_kwargs):
            raise ManualActionRequiredError(
                "jobsdb",
                "listing",
                "https://hk.jobsdb.com/jobs",
                "Cloudflare verification required",
            )

    monkeypatch.setattr(crawl_flows, "run_listing_task", FakeTaskHandle())
    def _pause_for_manual_action(reason: str, timeout: int = 86400) -> bool:
        paused_reasons.append(reason)
        return True

    monkeypatch.setattr(
        crawl_flows,
        "_pause_for_manual_action",
        _pause_for_manual_action,
    )

    flow_outcome = crawl_flows.crawl_dispatch_flow.fn(
        crawl_job_id=crawl_job_id,
        dispatch_plan_id=plan_id,
        session_factory=factory,
    )
    assert flow_outcome["status"] == "paused_for_manual_action"
    assert flow_outcome["paused"] is True
    assert paused_reasons == ["Cloudflare verification required"]
    engine.dispose()


def test_pure_job_ingest_service_upserts_without_redis_or_outbox() -> None:
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    tables = (
        Company.__table__,
        Job.__table__,
        SourceClassification.__table__,
        *SOURCE_JOB_ATTRIBUTE_TABLES,
    )
    Base.metadata.create_all(engine, tables=tables)
    factory = sessionmaker(bind=engine)
    with factory() as db:
        db.add_all(
            EmploymentType(code=code, label=label, sort_order=order)
            for code, label, order in EMPLOYMENT_TYPE_SEEDS
        )
        db.commit()

    parsed = parse_search_response(
        {
            "data": [
                {
                    "id": "prefect-ingest-1",
                    "title": "Staff Backend Engineer",
                    "teaser": "Design Prefect + FastAPI systems.",
                    "companyName": "Prefect Test Co",
                    "salaryLabel": "HK$60,000 - HK$75,000 per month",
                    "advertiser": {
                        "id": "adv-1",
                        "description": "Prefect Test Co",
                    },
                    "classifications": [
                        {
                            "classification": {
                                "id": "6281",
                                "description": "Information Technology",
                            }
                        }
                    ],
                    "workTypes": ["Full-time"],
                }
            ]
        }
    )["jobs"][0]
    canonical = build_jobsdb_listing_canonical_job(
        parsed,
        source_url="https://hk.jobsdb.com/job/prefect-ingest-1",
    ).to_dict()

    service = JobIngestService(session_factory=factory)
    result = service.ingest_payload({"job": canonical}, sync_meilisearch=False)
    assert result is not None
    assert result.action == "created"
    assert result.source_job_id == "prefect-ingest-1"

    with pytest.raises(InvalidIngestPayloadError) as missing_ev:
        service.ingest_payload(
            {
                "job": {
                    "source_site": "jobsdb",
                    "source_job_id": "missing-ev-1",
                    "title": "No Attributes",
                    "company_name": "Prefect Test Co",
                    "raw_data": {"advertiser": {"id": "adv-1"}},
                }
            },
            sync_meilisearch=False,
            raise_on_invalid=True,
        )
    assert missing_ev.value.reason == "missing_source_attribute_evidence"
    engine.dispose()


@pytest.mark.asyncio
async def test_offertoday_modular_listing_tasks_and_slim_facade() -> None:
    facade_path = Path(offertoday_listing_runner.__file__).resolve()
    line_count = len(facade_path.read_text(encoding="utf-8").splitlines())
    assert line_count < 200, f"listing_runner.py should stay <200 LOC, got {line_count}"

    pages = [
        {
            "code": 0,
            "data": {
                "hasMore": False,
                "total": 1,
                "resultList": [
                    {
                        "jobId": "ot-job-1",
                        "encryptJobId": "enc-ot-job-1",
                        "jobName": "Backend Engineer",
                        "jobFunctions": [{"code": "118000", "name": "IT"}],
                    }
                ],
            },
        },
        {
            "code": 0,
            "data": {
                "hasMore": False,
                "total": 1,
                "resultList": [],
            },
        },
    ]

    class FakeTransport:
        def __init__(self) -> None:
            self.calls = 0

        async def fetch_listing_json(self, _payload, *, listing_url=None):
            _ = listing_url
            index = min(self.calls, len(pages) - 1)
            self.calls += 1
            return pages[index]

    class FakeObservationSink:
        def __init__(self) -> None:
            self.attempts: list[Any] = []
            self.outcomes: list[Any] = []

        async def record_page_attempt(self, observation) -> None:
            self.attempts.append(observation)

        async def record_condition_outcome(self, outcome) -> None:
            self.outcomes.append(outcome)

    class FakeStagingSink:
        def __init__(self) -> None:
            self.staged: list[tuple[Any, int, int]] = []

        async def stage_page(self, *, condition, page, rows) -> None:
            self.staged.append((condition.condition_id, page, len(rows)))

        async def defer_identity_conflict(self, **_kwargs) -> None:
            return None

    condition = OfferTodayListingCondition(
        search_family="it",
        category_id=118000,
        keyword="",
        endpoint="browse",
    )
    single_fetch = await fetch_offertoday_listing_page_task.fn(
        transport=FakeTransport(),
        payload={"pageNum": 1},
        listing_url="https://www.offertoday.com/api/browse",
    )
    assert single_fetch.classification.kind.value == "success"

    obs_sink = FakeObservationSink()
    stage_sink = FakeStagingSink()
    outcome = await run_offertoday_listing_condition_task.fn(
        condition=condition,
        transport=FakeTransport(),
        stop_policy=ListingStopPolicy(max_pages_per_condition=5),
        retry_policy=ListingRetryPolicy(max_attempts_per_page=1),
        observation_sink=obs_sink,
        staging_sink=stage_sink,
        session_mode="headless",
    )
    assert outcome.is_complete is True
    assert outcome.stop_reason == "natural_exhaustion"
    assert outcome.pages_observed == 2
    assert len(stage_sink.staged) == 1


@pytest.mark.asyncio
async def test_enrichment_flow_lazy_imports_batch_adapter(monkeypatch) -> None:
    submitted_calls: list[tuple[str, list[str]]] = []

    fake_module = ModuleType("app.ai.batch_adapter")

    class FakeBatchAdapter:
        def submit_job_enrichment_batch(self, *, run_id: str, job_ids: list[str]):
            submitted_calls.append((run_id, list(job_ids)))
            return {"provider_batch_id": "gemini-batch-001"}

    setattr(fake_module, "BatchEnrichmentAdapter", FakeBatchAdapter)
    monkeypatch.setitem(sys.modules, "app.ai.batch_adapter", fake_module)

    fake_run = SimpleNamespace(
        id="run-batch-1",
        status="running",
        started_at=None,
        prefect_flow_run_id="flow-batch-1",
        execution_mode="batch",
        provider_batch_id=None,
    )

    class FakeSession:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            self.close()

        def get(self, _model, run_id, *, populate_existing, with_for_update):
            assert run_id == fake_run.id
            assert populate_existing and with_for_update
            return fake_run

        def commit(self):
            return None

        def rollback(self):
            return None

        def close(self):
            return None

    class FakeEnrichmentRunService:
        def __init__(self, _db):
            pass

        def claim_run(self, _run_id):
            return fake_run

        def list_run_items(self, _run_id, status=None):
            _ = status
            return [SimpleNamespace(job_id="job-a"), SimpleNamespace(job_id="job-b")]

    monkeypatch.setattr(enrichment_flows, "EnrichmentRunService", FakeEnrichmentRunService)

    result = await enrichment_flows.submit_job_batch_enrichment_task.fn(
        "run-batch-1",
        session_factory=FakeSession,
    )
    assert result["provider_batch_id"] == "gemini-batch-001"
    assert result["submitted_items"] == 2
    assert fake_run.provider_batch_id == "gemini-batch-001"
    assert submitted_calls == [("run-batch-1", ["job-a", "job-b"])]


@pytest.mark.asyncio
async def test_enrichment_flows_integrate_with_stage4a_mock_batch_adapter(
    monkeypatch,
) -> None:
    from app.ai.batch_adapter import MockBatchAdapter
    from app.models.enrichment_run import EnrichmentRun, EnrichmentRunItem

    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(
        engine,
        tables=(
            Company.__table__,
            Job.__table__,
            CrawlJob.__table__,
            EnrichmentRun.__table__,
            EnrichmentRunItem.__table__,
        ),
    )
    factory = sessionmaker(bind=engine)
    with factory() as db:
        company = Company(
            company_id="batch-corp-1",
            source_site="jobsdb",
            source_company_id="batch-corp-1",
            name="Batch Corp",
        )
        db.add(company)
        db.flush()
        job = Job(
            job_id="batch-job-1",
            source_site="jobsdb",
            source_job_id="batch-job-1",
            title="Senior Backend Engineer",
            company_id=company.id,
            description="Build Python FastAPI services.",
        )
        db.add(job)
        db.flush()
        run = EnrichmentRun(
            id="run-stage4-batch-1",
            source_type="manual",
            status="pending",
            execution_mode="batch",
            job_ids=[str(job.id)],
            total_items=1,
            pending_items=1,
        )
        db.add(run)
        db.add(
            EnrichmentRunItem(
                run_id=run.id,
                job_id=cast(Any, job.id),
                position=0,
                status="pending",
            )
        )
        db.commit()
        job_id_str = str(job.id)

    adapter = MockBatchAdapter(
        responses={
            job_id_str: {
                "summary": "Strong backend role",
                "experience": {
                    "min_years": 3,
                    "max_years": 5,
                    "level": "mid",
                    "raw_text": "3-5 years",
                },
                "skills": [],
                "related_job_titles": [],
            }
        },
        polls_until_complete=1,
    )
    synced_batches: list[list[str]] = []
    def _sync_meili(job_ids: list[str], **_kwargs: Any) -> dict[str, Any]:
        synced_batches.append(list(job_ids))
        return {"synced_count": len(job_ids), "job_ids": list(job_ids)}

    monkeypatch.setattr(
        enrichment_flows,
        "sync_meilisearch_task",
        _sync_meili,
    )

    submit_res = await enrichment_flows.submit_job_batch_enrichment_task.fn(
        "run-stage4-batch-1",
        session_factory=factory,
        batch_adapter=adapter,
    )
    assert submit_res["execution_mode"] == "batch"
    assert submit_res["provider_batch_id"] is not None
    assert submit_res["submitted_items"] == 1

    first_poll = await enrichment_flows.poll_batch_enrichment_runs_flow.fn(
        session_factory=factory,
        batch_adapter=adapter,
    )
    assert first_poll["pending_runs"] == ["run-stage4-batch-1"]
    assert first_poll["settled_runs"] == []

    second_poll = await enrichment_flows.poll_batch_enrichment_runs_flow.fn(
        session_factory=factory,
        batch_adapter=adapter,
    )
    assert second_poll["settled_runs"] == ["run-stage4-batch-1"]
    assert second_poll["synced_jobs"] == 1
    assert synced_batches == [[job_id_str]]

    with factory() as db:
        settled = db.get(EnrichmentRun, "run-stage4-batch-1")
        assert settled is not None
        assert settled.status == "completed"
        assert settled.completed_items == 1
        assert settled.pending_items == 0
    engine.dispose()


def test_alembic_0005_upgrade_and_reversible_downgrade_sqlite() -> None:
    engine = create_engine("sqlite:///:memory:")
    legacy_metadata = sa.MetaData()
    sa.Table(
        "crawl_jobs",
        legacy_metadata,
        sa.Column("id", sa.String(36), primary_key=True),
        sa.Column("source_site", sa.String(32), nullable=False),
    )
    sa.Table(
        "enrichment_runs",
        legacy_metadata,
        sa.Column("id", sa.String(36), primary_key=True),
        sa.Column("status", sa.String(32), nullable=False),
    )
    sa.Table(
        "company_enrichment_runs",
        legacy_metadata,
        sa.Column("id", sa.String(36), primary_key=True),
        sa.Column("status", sa.String(32), nullable=False),
    )
    sa.Table(
        "event_outbox",
        legacy_metadata,
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("topic", sa.String(100), nullable=False),
    )
    legacy_metadata.create_all(engine)

    with engine.connect() as connection:
        cfg = build_alembic_config(connection=connection, metadata=legacy_metadata)
        command.stamp(cfg, "0004_multi_region_employer")
        command.upgrade(cfg, "0005_ai_batch_and_prefect")

        insp = inspect(connection)
        assert not insp.has_table("event_outbox")
        assert "prefect_flow_run_id" in {c["name"] for c in insp.get_columns("crawl_jobs")}
        for tbl in ("enrichment_runs", "company_enrichment_runs"):
            cols = {c["name"] for c in insp.get_columns(tbl)}
            assert {"execution_mode", "provider_batch_id", "prefect_flow_run_id"} <= cols

        command.downgrade(cfg, "0004_multi_region_employer")
        insp_after_down = inspect(connection)
        assert insp_after_down.has_table("event_outbox")
        assert "prefect_flow_run_id" not in {
            c["name"] for c in insp_after_down.get_columns("crawl_jobs")
        }
        for tbl in ("enrichment_runs", "company_enrichment_runs"):
            cols = {c["name"] for c in insp_after_down.get_columns(tbl)}
            assert not ({"execution_mode", "provider_batch_id", "prefect_flow_run_id"} & cols)

        command.upgrade(cfg, "0005_ai_batch_and_prefect")
        assert not inspect(connection).has_table("event_outbox")
    engine.dispose()


def test_browser_profile_recovery_degrades_gracefully_without_psutil(monkeypatch) -> None:
    real_import = builtins.__import__

    def blocked_psutil(name, *args, **kwargs):
        if name == "psutil":
            raise ImportError("psutil removed in Stage 4")
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", blocked_psutil)
    processes = browser_profile_recovery._default_process_lister()
    assert isinstance(processes, list)
    assert all(
        isinstance(item, dict) and {"pid", "name", "cmdline", "status"} <= set(item)
        for item in processes
    )
    prefect_runtime.ensure_crawl_runtime_ready(
        crawl_mode="headless", source_site="jobsdb"
    )
