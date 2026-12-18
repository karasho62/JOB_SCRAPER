"""Regression and performance hardening tests for GitHub Issue #360 (Slice 1)."""

from __future__ import annotations

import asyncio
import inspect
import io
from datetime import UTC, datetime, timedelta
from threading import Event
from types import SimpleNamespace
from typing import Any, cast
from uuid import uuid4

import httpx
import pytest
from alembic import command
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, event, inspect as sa_inspect
from sqlalchemy.dialects.postgresql import UUID as PostgreSQLUUID
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.api import capabilities as capabilities_api
from app.api import crawl_control as crawl_control_api
from app.api import crawl_jobs as crawl_jobs_api
from app.api import health as health_api
from app.api import leads as leads_api
from app.api import progress as progress_api
from app.crawl_control.contracts import (
    AuthoredCrawlScopeV1,
    ListingSettingsV1,
)
from app.crawl_control.dispatch_plan_contracts import OneOffRunV1
from app.crawl_control.dispatch_plan_service import DispatchPlanService
from app.crawl_control.task_control_board_service import (
    TaskControlBoardProjectionService,
)
from app.database import Base, get_db
from app.models.app_runtime_settings import AppRuntimeSettings
from app.models.browser_worker_slot_lease import BrowserWorkerSlotLease
from app.models.canonical_employer import CanonicalEmployer, CompanyIndustry
from app.models.company import Company
from app.models.crawl_dispatch_plan import CRAWL_DISPATCH_PLAN_TABLES
from app.models.crawl_job import CrawlJob, CrawlJobEvent
from app.models.crawl_job_execution import CrawlJobExecution
from app.models.crawl_job_listing import CrawlJobListing
from app.models.crawl_run import CrawlRun
from app.models.job import Job
from app.models.manual_job import ManualJobEvidence
from app.models.offertoday_coverage import (
    OFFERTODAY_COVERAGE_TABLES,
    OfferTodayTaxonomySnapshot,
)
from app.models.related_jobs_snapshot import JobRelatedJobsSnapshot
from app.models.schedule import (
    AutomationDeleteReview,
    ScheduleExecution,
    ScrapeSchedule,
)
from app.models.scraper_pacing_settings import ScraperPacingSettings
from app.models.social_hiring import SocialPostJobEvidence
from app.models.source_classification import SourceClassification
from app.models.source_job_attributes import SOURCE_JOB_ATTRIBUTE_TABLES
from app.models.current_taxonomy import CURRENT_TAXONOMY_TABLES
from app.repositories.crawl_job_repository import CrawlJobRepository
from app.search.meilisearch_service import MeilisearchSimilarHit
from app.services import job_detail_read_service
from app.services import runtime_capabilities_service
from app.services.crawl_job_dispatch_service import CrawlJobDispatchService
from app.services.job_recommendation_service import JobRecommendationService
from app.services.source_category_registry import SourceCategoryRegistry
from app.services.source_classification_registry import SourceClassificationRegistry
from app.source_classifications.adapters import (
    CTgoodjobsSourceClassificationAdapter,
    JobsDBSourceClassificationAdapter,
    OfferTodaySourceClassificationAdapter,
)
from app.scraper.ctgoodjobs.category_registry import get_static_ctgoodjobs_categories
from app.workflows.prefect_runtime import PrefectOrchestrator
from scripts.migrate_db import build_alembic_config


@compiles(PostgreSQLUUID, "sqlite")
def _compile_pg_uuid_sqlite(_type, _compiler, **_kwargs):
    return "CHAR(32)"


# ---------------------------------------------------------------------------
# Fix 1: Unblock asyncio event loop & cache /api/capabilities + /health
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_capabilities_route_is_sync_and_does_not_block_event_loop(monkeypatch):
    assert not inspect.iscoroutinefunction(capabilities_api.get_capabilities)

    started, release = Event(), Event()

    def slow_capabilities():
        started.set()
        release.wait(timeout=5.0)
        return {"ok": True}

    monkeypatch.setattr(capabilities_api, "build_runtime_capabilities", slow_capabilities)
    app = FastAPI()
    app.include_router(capabilities_api.router, prefix="/api")

    @app.get("/ping")
    async def ping():
        return {"pong": True}

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        req = asyncio.create_task(client.get("/api/capabilities"))
        try:
            assert await asyncio.to_thread(started.wait, 5.0)
            ping_resp = await client.get("/ping")
            assert ping_resp.json() == {"pong": True}
            assert not req.done(), "/api/capabilities blocked the asyncio event loop"
        finally:
            release.set()
            resp = await req
            assert resp.status_code == 200
            assert resp.json() == {"ok": True}


def test_runtime_capabilities_single_grouped_classification_query_and_ttl_cache(monkeypatch):
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    SourceClassification.metadata.create_all(engine, tables=(SourceClassification.__table__,))
    SessionFactory = sessionmaker(bind=engine)
    db = SessionFactory()
    try:
        registry = SourceClassificationRegistry(db)
        for adapter in (
            JobsDBSourceClassificationAdapter(),
            CTgoodjobsSourceClassificationAdapter(
                category_provider=get_static_ctgoodjobs_categories
            ),
        ):
            registry.synchronize_catalog(adapter.discover(), complete=True, compiler=adapter)
        db.commit()
    finally:
        db.close()

    monkeypatch.setattr(runtime_capabilities_service, "SessionLocal", SessionFactory)

    statements: list[str] = []

    def capture_sql(_conn, _cursor, statement, *_args):
        statements.append(" ".join(statement.lower().split()))

    event.listen(engine, "before_cursor_execute", capture_sql)
    try:
        health = runtime_capabilities_service._source_classification_health()
    finally:
        event.remove(engine, "before_cursor_execute", capture_sql)

    assert len(statements) == 1, f"Expected 1 grouped query, saw {len(statements)}: {statements}"
    assert "group by" in statements[0]
    assert health["jobsdb"]["available"] is True
    assert health["jobsdb"]["active_top_level_count"] > 0
    assert health["ctgoodjobs"]["active_top_level_count"] > 0
    assert health["linkedin"]["active_top_level_count"] == 0

    # TTL cache test + reset + automatic invalidation on new monkeypatch
    assert hasattr(runtime_capabilities_service, "reset_capabilities_cache")
    runtime_capabilities_service.reset_capabilities_cache()

    probe_calls = 0

    def spy_meili():
        nonlocal probe_calls
        probe_calls += 1
        return {"available": True, "configured": True, "vector_support": True, "reason": None}

    monkeypatch.setattr(runtime_capabilities_service, "_probe_meilisearch_health", spy_meili)
    monkeypatch.setattr(
        runtime_capabilities_service, "_runtime_status", lambda _scope: {"available": True}
    )
    monkeypatch.setattr(
        runtime_capabilities_service,
        "get_prefect_runtime_status",
        lambda: {"engine": "prefect", "enabled": True, "available": True, "work_pools": {}},
    )
    monkeypatch.setattr(runtime_capabilities_service, "_source_capabilities", dict)

    first = runtime_capabilities_service.build_runtime_capabilities()
    first["meilisearch"]["mutated"] = True
    second = runtime_capabilities_service.build_runtime_capabilities()
    assert probe_calls == 1
    assert "mutated" not in second["meilisearch"]

    runtime_capabilities_service.reset_capabilities_cache()
    runtime_capabilities_service.build_runtime_capabilities()
    assert probe_calls == 2

    # Swapping a monkeypatch invalidates automatically without manual reset
    monkeypatch.setattr(
        runtime_capabilities_service,
        "_probe_meilisearch_health",
        lambda: {"available": False, "configured": True, "vector_support": False, "reason": "down"},
    )
    third = runtime_capabilities_service.build_runtime_capabilities()
    assert third["meilisearch"]["available"] is False
    engine.dispose()


def test_probe_meilisearch_health_respects_1s_timeout_without_force_check_stall(monkeypatch):
    from app.search import meilisearch_service

    init_timeouts: list[int] = []
    health_calls = 0

    class FakeClient:
        def health(self):
            nonlocal health_calls
            health_calls += 1
            return {"status": "available"}

    original_init = meilisearch_service.MeilisearchSyncService.__init__

    def spy_init(self, *args, **kwargs):
        init_timeouts.append(kwargs.get("timeout", 10))
        original_init(self, *args, **kwargs)
        self._client = FakeClient()

    monkeypatch.setattr(meilisearch_service.MeilisearchSyncService, "__init__", spy_init)
    monkeypatch.setattr(runtime_capabilities_service.settings, "meilisearch_url", "http://127.0.0.1:7700")

    result = runtime_capabilities_service._probe_meilisearch_health()
    assert init_timeouts == [1]
    assert health_calls == 1
    assert result["available"] is True


def test_health_endpoint_caches_with_ttl_and_respects_monkeypatches(monkeypatch):
    assert hasattr(health_api, "reset_health_cache")
    health_api.reset_health_cache()

    calls: list[str] = []

    def healthy_status(scope: str = "jobs"):
        calls.append(scope)
        return {"is_degraded": False, "degradation_reason": None}

    monkeypatch.setattr(health_api, "get_llm_status", healthy_status)
    res1 = health_api.health_check()
    res2 = health_api.health_check()
    assert res1 == {"status": "healthy", "service": "backend-api"}
    assert res2 == res1
    assert len(calls) == 2  # jobs + companies called only once across both requests

    # Reset clears cache
    health_api.reset_health_cache()
    health_api.health_check()
    assert len(calls) == 4

    # Swapping get_llm_status in a test bypasses stale cache immediately
    monkeypatch.setattr(
        health_api,
        "get_llm_status",
        lambda scope="jobs": {"is_degraded": True, "degradation_reason": f"{scope}-broken"},
    )
    degraded = health_api.health_check()
    assert degraded["status"] == "degraded"
    assert len(degraded["issues"]) == 2


@pytest.mark.asyncio
async def test_progress_and_leads_async_routes_do_not_block_event_loop(monkeypatch):
    started, release = Event(), Event()

    def slow_progress():
        started.set()
        release.wait(timeout=5.0)
        return {"active": {}, "all": {}, "backlog": {}, "has_active": False, "has_backlog": False}

    monkeypatch.setattr(progress_api, "_collect_progress_payload", slow_progress)
    app = FastAPI()
    app.include_router(progress_api.router, prefix="/api")

    @app.get("/ping")
    async def ping():
        return {"pong": True}

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        req = asyncio.create_task(client.get("/api/scrape/progress"))
        try:
            assert await asyncio.to_thread(started.wait, 5.0)
            assert (await client.get("/ping")).json() == {"pong": True}
            assert not req.done(), "/api/scrape/progress blocked the event loop"
        finally:
            release.set()
            resp = await req
            assert resp.status_code == 200

    # Also test POST /api/leads/triage non-blocking sync provider probe
    started2, release2 = Event(), Event()

    def slow_provider_status():
        started2.set()
        release2.wait(timeout=5.0)
        return {
            "configured_providers": [],
            "default_provider": "serper",
            "providers": {"serper": {"configured": False, "env_var": "SERPER_API_KEY"}},
            "linkedin_social_browser": {"status": "browser_closed"},
        }

    monkeypatch.setattr(leads_api, "_discovery_provider_status", slow_provider_status)
    leads_app = FastAPI()
    leads_app.include_router(leads_api.router, prefix="/api")
    leads_app.dependency_overrides[get_db] = lambda: object()

    @leads_app.get("/ping")
    async def leads_ping():
        return {"pong": True}

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=leads_app), base_url="http://test"
    ) as client:
        req2 = asyncio.create_task(
            client.post("/api/leads/triage", json={"queries": ["python hk"], "provider": "serper"})
        )
        try:
            assert await asyncio.to_thread(started2.wait, 5.0)
            assert (await client.get("/ping")).json() == {"pong": True}
            assert not req2.done(), "/api/leads/triage blocked the event loop"
        finally:
            release2.set()
            resp2 = await req2
            assert resp2.status_code == 409


# ---------------------------------------------------------------------------
# Fix 2: Multi-worker Uvicorn & safe DB pool
# ---------------------------------------------------------------------------


def test_server_runtime_passes_uvicorn_workers_only_when_gt_1_and_not_reload(monkeypatch):
    from app import server_runtime

    recorded: list[dict] = []
    monkeypatch.setattr(
        server_runtime.uvicorn,
        "run",
        lambda app_path, **kwargs: recorded.append({"app_path": app_path, **kwargs}),
    )

    no_reload_settings = SimpleNamespace(
        uvicorn_reload=False, debug=False, uvicorn_reload_force_polling=False
    )
    reload_settings = SimpleNamespace(
        uvicorn_reload=True, debug=True, uvicorn_reload_force_polling=False
    )

    monkeypatch.setenv("UVICORN_WORKERS", "4")
    server_runtime.run_api_app("app.main:app", settings_obj=no_reload_settings)
    assert recorded[-1]["workers"] == 4
    assert recorded[-1]["reload"] is False

    # Reload enabled -> never pass workers
    server_runtime.run_api_app("app.main:app", settings_obj=reload_settings)
    assert "workers" not in recorded[-1]
    assert recorded[-1]["reload"] is True

    # UVICORN_WORKERS=1 -> omit workers
    monkeypatch.setenv("UVICORN_WORKERS", "1")
    server_runtime.run_api_app("app.main:app", settings_obj=no_reload_settings)
    assert "workers" not in recorded[-1]


def test_database_engine_kwargs_sets_pg_pool_recycle_and_timeout_only_for_postgres():
    from app import database as db_mod

    assert hasattr(db_mod, "build_engine_kwargs")
    settings_stub = SimpleNamespace(
        debug=False, sqlalchemy_echo=False, db_pool_size=10, db_max_overflow=20
    )

    pg_kwargs = db_mod.build_engine_kwargs(
        "postgresql://admin:pass@postgres-db:5432/jobsdb",
        settings_obj=settings_stub,
    )
    assert pg_kwargs["pool_recycle"] == 1800
    assert pg_kwargs["pool_timeout"] == 10
    assert pg_kwargs["pool_size"] == 10
    assert pg_kwargs["max_overflow"] == 20

    sqlite_kwargs = db_mod.build_engine_kwargs(
        "sqlite:///:memory:",
        settings_obj=settings_stub,
    )
    assert "pool_recycle" not in sqlite_kwargs
    assert "pool_timeout" not in sqlite_kwargs
    assert "pool_size" not in sqlite_kwargs
    assert "max_overflow" not in sqlite_kwargs


# ---------------------------------------------------------------------------
# Fix 3: Lock-free Prefect inspection, shared throttle, grouped backlog summary
# ---------------------------------------------------------------------------


def _make_crawl_db():
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    tables = (
        SourceClassification.__table__,
        *OFFERTODAY_COVERAGE_TABLES,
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
        AppRuntimeSettings.__table__,
        BrowserWorkerSlotLease.__table__,
    )
    CrawlJob.metadata.create_all(engine, tables=tables)
    return engine, sessionmaker(bind=engine, expire_on_commit=False)


def test_reconcile_runs_prefect_before_for_update_and_skips_locking_healthy_jobs(monkeypatch):
    engine, factory = _make_crawl_db()
    stale_time = datetime.now(UTC) - timedelta(minutes=5)
    healthy_id = uuid4()
    orphan_id = uuid4()
    cancelling_live_id = uuid4()
    cancelling_dead_id = uuid4()
    call_order: list[tuple[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        call_order.append(("prefect", path))
        if path == "/api/flow_runs/fr-healthy":
            return httpx.Response(
                200,
                json={
                    "id": "fr-healthy",
                    "state_type": "RUNNING",
                    "work_pool_name": "default",
                    "start_time": "2026-12-06T01:00:00Z",
                },
            )
        if path == "/api/work_pools/default/workers/filter":
            return httpx.Response(
                200,
                json=[{"name": "w1", "status": "ONLINE", "created": "2026-12-06T00:50:00Z"}],
            )
        if path == "/api/flow_runs/fr-orphan":
            return httpx.Response(200, json={"id": "fr-orphan", "state_type": "FAILED"})
        if path == "/api/flow_runs/fr-cancel-live":
            return httpx.Response(200, json={"id": "fr-cancel-live", "state_type": "CANCELLING"})
        if path == "/api/flow_runs/fr-cancel-dead":
            return httpx.Response(200, json={"id": "fr-cancel-dead", "state_type": "CANCELLED"})
        return httpx.Response(404)

    orch = PrefectOrchestrator(
        api_url="http://prefect.local/api",
        enabled=True,
        http_client=httpx.Client(transport=httpx.MockTransport(handler)),
    )
    svc = CrawlJobDispatchService(prefect_orchestrator=orch)
    orig_lock = svc.crawl_job_repository.get_crawl_job_by_id_for_update

    def spy_lock(db, cid):
        call_order.append(("lock", str(cid)))
        return orig_lock(db, cid)

    monkeypatch.setattr(svc.crawl_job_repository, "get_crawl_job_by_id_for_update", spy_lock)

    try:
        with factory() as db:
            db.add_all(
                [
                    CrawlJob(
                        id=healthy_id,
                        source_site="jobsdb",
                        trigger_type="manual",
                        status="running",
                        prefect_flow_run_id="fr-healthy",
                        request_payload={"crawl_phase": "listing"},
                        created_at=stale_time,
                        updated_at=stale_time,
                    ),
                    CrawlJob(
                        id=orphan_id,
                        source_site="jobsdb",
                        trigger_type="manual",
                        status="running",
                        prefect_flow_run_id="fr-orphan",
                        request_payload={"crawl_phase": "listing"},
                        created_at=stale_time,
                        updated_at=stale_time,
                    ),
                    CrawlJob(
                        id=cancelling_live_id,
                        source_site="jobsdb",
                        trigger_type="manual",
                        status="cancelling",
                        prefect_flow_run_id="fr-cancel-live",
                        request_payload={"crawl_phase": "listing"},
                        created_at=stale_time,
                        updated_at=stale_time,
                    ),
                    CrawlJob(
                        id=cancelling_dead_id,
                        source_site="jobsdb",
                        trigger_type="manual",
                        status="cancelling",
                        prefect_flow_run_id="fr-cancel-dead",
                        request_payload={"crawl_phase": "listing"},
                        created_at=stale_time,
                        updated_at=stale_time,
                    ),
                ]
            )
            db.commit()

            assert svc.reconcile_orphaned_active_jobs(db) == 1
            # Healthy job was NEVER locked!
            assert ("lock", str(healthy_id)) not in call_order
            # Orphan job checked Prefect BEFORE taking FOR UPDATE lock!
            orphan_prefect_idx = call_order.index(("prefect", "/api/flow_runs/fr-orphan"))
            orphan_lock_idx = call_order.index(("lock", str(orphan_id)))
            assert orphan_prefect_idx < orphan_lock_idx

            call_order.clear()
            assert svc.reconcile_terminal_cancelling_jobs(db) == 1
            assert ("lock", str(cancelling_live_id)) not in call_order
            dead_prefect_idx = call_order.index(("prefect", "/api/flow_runs/fr-cancel-dead"))
            dead_lock_idx = call_order.index(("lock", str(cancelling_dead_id)))
            assert dead_prefect_idx < dead_lock_idx
    finally:
        engine.dispose()


def test_shared_orphan_reconcile_throttle_across_dispatch_service_instances(monkeypatch):
    engine, factory = _make_crawl_db()
    svc_a = CrawlJobDispatchService(prefect_orchestrator=PrefectOrchestrator(enabled=False))
    svc_b = CrawlJobDispatchService(prefect_orchestrator=PrefectOrchestrator(enabled=False))

    calls: list[str] = []
    monkeypatch.setattr(svc_a, "reconcile_orphaned_active_jobs", lambda _db: calls.append("a") or 0)
    monkeypatch.setattr(svc_b, "reconcile_orphaned_active_jobs", lambda _db: calls.append("b") or 0)

    try:
        with factory() as db:
            svc_a.reconcile_orphaned_active_jobs_throttled(db, min_interval_seconds=15.0)
            svc_b.reconcile_orphaned_active_jobs_throttled(db, min_interval_seconds=15.0)
            assert calls == ["a"], f"Expected shared throttle across instances, got {calls}"
    finally:
        engine.dispose()


def test_hot_get_routes_skip_blocking_reconcile(monkeypatch):
    engine, factory = _make_crawl_db()
    reconcile_calls = 0

    def fail_reconcile(*_args, **_kwargs):
        nonlocal reconcile_calls
        reconcile_calls += 1
        return 0

    monkeypatch.setattr(CrawlJobDispatchService, "reconcile_terminal_cancelling_jobs", fail_reconcile)
    monkeypatch.setattr(CrawlJobDispatchService, "reconcile_orphaned_active_jobs", fail_reconcile)

    app = FastAPI()
    app.include_router(crawl_control_api.router, prefix="/api")
    app.include_router(crawl_jobs_api.router, prefix="/api")

    def override_get_db():
        with factory() as db:
            yield db

    app.dependency_overrides[get_db] = override_get_db
    try:
        with TestClient(app) as client:
            assert client.get("/api/task-control-board?source_site=jobsdb").status_code == 200
            assert client.get("/api/crawl-jobs/tasks").status_code == 200
            assert (
                client.get("/api/dispatch-plans/multi-source/backlog-summary").status_code
                == 200
            )
        assert reconcile_calls == 0
    finally:
        engine.dispose()


def test_multi_source_backlog_summary_uses_single_grouped_query_and_bulk_pacing():
    engine, factory = _make_crawl_db()
    try:
        with factory() as db:
            listing_job_id = uuid4()
            terminal_owner_id = uuid4()
            active_owner_id = uuid4()
            db.add_all(
                [
                    CrawlJob(
                        id=terminal_owner_id,
                        source_site="jobsdb",
                        trigger_type="manual",
                        status="failed",
                        request_payload={"crawl_phase": "detail"},
                    ),
                    CrawlJob(
                        id=active_owner_id,
                        source_site="jobsdb",
                        trigger_type="manual",
                        status="running",
                        request_payload={"crawl_phase": "detail"},
                    ),
                    ScraperPacingSettings(
                        source_site="jobsdb",
                        interval_min_seconds=1.5,
                        interval_max_seconds=3.5,
                        burst_size=20,
                        burst_pause_seconds=20.0,
                        listing_concurrency=2,
                        detail_concurrency=3,
                        lightweight_page_mode=True,
                    ),
                ]
            )
            db.flush()
            # JobsDB: 1 pending (duplicated), 1 stale running (terminal owner -> counts!), 1 live running (active owner -> excluded)
            db.add_all(
                [
                    CrawlJobListing(
                        crawl_job_id=listing_job_id,
                        source_site="jobsdb",
                        source_job_id="j1",
                        source_url="https://example.test/j1",
                        listing_payload={},
                        detail_status="pending",
                    ),
                    CrawlJobListing(
                        crawl_job_id=uuid4(),
                        source_site="jobsdb",
                        source_job_id="j1",
                        source_url="https://example.test/j1-dup",
                        listing_payload={},
                        detail_status="failed",
                    ),
                    CrawlJobListing(
                        crawl_job_id=listing_job_id,
                        source_site="jobsdb",
                        source_job_id="j2-stale",
                        source_url="https://example.test/j2",
                        listing_payload={},
                        detail_status="running",
                        last_detail_crawl_job_id=terminal_owner_id,
                    ),
                    CrawlJobListing(
                        crawl_job_id=listing_job_id,
                        source_site="jobsdb",
                        source_job_id="j3-live",
                        source_url="https://example.test/j3",
                        listing_payload={},
                        detail_status="running",
                        last_detail_crawl_job_id=active_owner_id,
                    ),
                    # OfferToday: ot-1 has terminal_unavailable sibling (excluded!), ot-2 is pending (counts!)
                    CrawlJobListing(
                        crawl_job_id=listing_job_id,
                        source_site="offertoday",
                        source_job_id="ot-1",
                        source_url="https://example.test/ot1a",
                        listing_payload={},
                        detail_status="pending",
                    ),
                    CrawlJobListing(
                        crawl_job_id=uuid4(),
                        source_site="offertoday",
                        source_job_id="ot-1",
                        source_url="https://example.test/ot1b",
                        listing_payload={},
                        detail_status="terminal_unavailable",
                    ),
                    CrawlJobListing(
                        crawl_job_id=listing_job_id,
                        source_site="offertoday",
                        source_job_id="ot-2",
                        source_url="https://example.test/ot2",
                        listing_payload={},
                        detail_status="pending",
                    ),
                ]
            )
            db.commit()

            statements: list[str] = []

            def capture_sql(_conn, _cursor, statement, *_args):
                statements.append(" ".join(statement.lower().split()))

            event.listen(engine, "before_cursor_execute", capture_sql)
            try:
                summary = CrawlJobDispatchService().get_multi_source_backlog_summary(db)
            finally:
                event.remove(engine, "before_cursor_execute", capture_sql)

        by_source = {row.source_site: row for row in summary.sources}
        assert by_source["jobsdb"].pending_detail_count == 2  # j1 + j2-stale
        assert by_source["jobsdb"].detail_concurrency == 3
        assert by_source["jobsdb"].lightweight_page_mode is True
        assert by_source["offertoday"].pending_detail_count == 1  # ot-2 only
        assert by_source["ctgoodjobs"].pending_detail_count == 0

        listing_queries = [s for s in statements if "crawl_job_listings" in s]
        pacing_queries = [s for s in statements if "scraper_pacing_settings" in s]
        assert len(listing_queries) <= 2, f"Expected <=2 listing queries, saw {len(listing_queries)}"
        assert any("group by" in s for s in listing_queries)
        assert len(pacing_queries) == 1, f"Expected 1 bulk pacing query, saw {len(pacing_queries)}"
    finally:
        engine.dispose()


# ---------------------------------------------------------------------------
# Fix 4: Task Control Board, Crawl Tasks eager-load, Category cache, OfferToday preview
# ---------------------------------------------------------------------------


def test_task_control_board_only_hydrates_selected_source_and_aggregates_others(monkeypatch):
    engine, factory = _make_crawl_db()
    now = datetime.now(UTC)
    try:
        with factory() as db:
            # Seed jobsdb selected source with 1 active job
            jobsdb_plan = _seed_consumed_listing_job(db, source_site="jobsdb", status="running", now=now)
            # Seed non-selected ctgoodjobs: 1 running, 1 failed (undismissed), 1 failed (dismissed)
            _seed_consumed_listing_job(db, source_site="ctgoodjobs", status="running", now=now)
            _seed_consumed_listing_job(db, source_site="ctgoodjobs", status="failed", now=now)
            dismissed_job = _seed_consumed_listing_job(
                db, source_site="ctgoodjobs", status="failed", now=now
            )
            CrawlJobRepository().append_event(
                db,
                crawl_job_id=dismissed_job.id,
                event_type="crawl.failed",
                payload={"error": "transient"},
                auto_commit=False,
            )
            CrawlJobRepository().append_event(
                db,
                crawl_job_id=dismissed_job.id,
                event_type="crawl.failed_attention_dismissed",
                payload={"crawl_job_id": str(dismissed_job.id), "failure_event_sequence": 1},
                auto_commit=False,
            )
            # Seed non-selected linkedin automation needing scope review + 1 archived
            db.add_all(
                [
                    ScrapeSchedule(
                        name="LinkedIn Review",
                        source_site="linkedin",
                        category_ids=[],
                        cron_expression="0 2 * * *",
                        timezone="UTC",
                        lifecycle_state="scope_review_required",
                        is_active=False,
                        crawl_phase="listing",
                        crawl_mode="headless",
                        listing_page_depth=1,
                        listing_run_page_cap=10,
                        scope_contract={"source_site": "linkedin", "mode": "all", "classification_ids": []},
                    ),
                    ScrapeSchedule(
                        name="LinkedIn Archived",
                        source_site="linkedin",
                        category_ids=[],
                        cron_expression="0 2 * * *",
                        timezone="UTC",
                        lifecycle_state="archived",
                        is_active=False,
                        archived_at=now,
                        crawl_phase="listing",
                        crawl_mode="headless",
                        listing_page_depth=1,
                        listing_run_page_cap=10,
                        scope_contract={"source_site": "linkedin", "mode": "all", "classification_ids": []},
                    ),
                ]
            )
            db.commit()

            list_page_sources: list[str] = []
            orig_list_page = CrawlJobRepository.list_crawl_task_page

            def spy_list_page(self, session, **kwargs):
                list_page_sources.append(kwargs["source_site"])
                return orig_list_page(self, session, **kwargs)

            monkeypatch.setattr(CrawlJobRepository, "list_crawl_task_page", spy_list_page)

            from app.crawl_control import task_control_board_service as tcb_mod

            proj_calls = 0
            orig_proj = tcb_mod.build_crawl_control_run_projection

            def spy_proj(*args, **kwargs):
                nonlocal proj_calls
                proj_calls += 1
                return orig_proj(*args, **kwargs)

            guidance_calls = 0
            orig_guidance = tcb_mod._manual_action_guidance

            def spy_guidance(*args, **kwargs):
                nonlocal guidance_calls
                guidance_calls += 1
                return orig_guidance(*args, **kwargs)

            monkeypatch.setattr(tcb_mod, "build_crawl_control_run_projection", spy_proj)
            monkeypatch.setattr(tcb_mod, "_manual_action_guidance", spy_guidance)

            board = TaskControlBoardProjectionService(db).get_current(
                selected_source="jobsdb", run_limit=100
            )

        assert list_page_sources == ["jobsdb"]
        assert proj_calls == 1, f"Duplicate build_crawl_control_run_projection calls: {proj_calls}"
        assert guidance_calls == 1, f"Duplicate _manual_action_guidance calls: {guidance_calls}"
        assert len(board.active_runs) == 1
        assert board.active_runs[0].run.crawl_job_id == jobsdb_plan.id

        summaries = {item.source_site: item for item in board.source_summaries}
        assert summaries["jobsdb"].active_run_count == 1
        assert summaries["jobsdb"].attention_count == 0
        assert summaries["ctgoodjobs"].active_run_count == 1
        assert summaries["ctgoodjobs"].attention_count == 1  # only undismissed failed!
        assert summaries["ctgoodjobs"].state == "attention"
        assert summaries["linkedin"].upcoming_count == 1  # archived excluded
        assert summaries["linkedin"].attention_count == 1  # scope_review_required
        assert summaries["linkedin"].state == "attention"
    finally:
        engine.dispose()


def _seed_consumed_listing_job(db, *, source_site: str, status: str, now: datetime) -> CrawlJob:
    from tests.test_dispatch_plan_service import _classification_fixture, _listing_content, _ready

    content = _listing_content(_classification_fixture())
    if source_site != "jobsdb":
        from app.crawl_control.contracts import (
            QueryTargetSnapshotV1,
            ResolvedRunScopeV1,
            SelectedClassificationSnapshotV1,
        )
        from app.crawl_control.dispatch_plan_contracts import DispatchPlanContentV1
        from app.source_classifications.domain import SourceQueryTarget, payload_fingerprint

        authored = AuthoredCrawlScopeV1(source_site=source_site, mode="all")
        src_target = SourceQueryTarget(
            adapter="ctgoodjobs.category",
            classification_id="ctgoodjobs:cat1",
            payload={
                "native_id": "cat1",
                "url_path": "/jobs/jobs-in-cat1",
                "crawl_mode": "headed",
            },
        )
        cid = "ctgoodjobs:cat1"
        sel = SelectedClassificationSnapshotV1(
            node_key=cid,
            classification_id=cid,
            native_label="General",
            native_path=("General",),
            query_semantics_hash=src_target.fingerprint,
        )
        resolved = ResolvedRunScopeV1(
            source_site=source_site,
            authored_scope=authored,
            selected_classifications=(sel,),
            classification_expansion_hash=payload_fingerprint(
                [
                    {
                        "node_key": sel.node_key,
                        "classification_id": sel.classification_id,
                        "query_semantics_hash": sel.query_semantics_hash,
                    }
                ]
            ),
            query_targets=(QueryTargetSnapshotV1.from_source_target(src_target),),
            query_target_count=1,
        )
        content = DispatchPlanContentV1(
            source_site=source_site,
            crawl_phase="listing",
            trigger_kind="one_off",
            authored_scope=authored,
            resolved_scope=resolved,
            listing_settings=ListingSettingsV1(
                crawl_mode="headed", page_depth=1, run_page_cap=10
            ),
        )

    plan_svc = DispatchPlanService(db, clock=lambda: now)
    prep = plan_svc.prepare(content, readiness=_ready(now), prepared_by="test")
    job = CrawlJobRepository().create_crawl_job(
        db,
        source_site=source_site,
        trigger_type="manual",
        status=status,
        request_payload={"crawl_phase": "listing", "crawl_mode": "headless"},
        dispatch_plan_id=prep.plan.plan_id,
        dispatch_plan_fingerprint=prep.plan.plan_fingerprint,
    )
    plan_svc.consume(
        prep.plan.plan_id,
        crawl_job_id=cast(Any, job.id),
        confirmation_token=prep.confirmation_token,
        expected_plan_fingerprint=prep.plan.plan_fingerprint,
    )
    return job


def test_crawl_tasks_eager_loads_dispatch_plans_and_skips_unneeded_detail_attempt_events():
    engine, factory = _make_crawl_db()
    now = datetime.now(UTC)
    try:
        with factory() as db:
            jobs = [
                _seed_consumed_listing_job(
                    db, source_site="jobsdb", status="completed", now=now + timedelta(seconds=i)
                )
                for i in range(6)
            ]
            # Attach noisy crawl.detail_attempt events to a non-offertoday job
            for seq in range(1, 21):
                db.add(
                    CrawlJobEvent(
                        crawl_job_id=jobs[0].id,
                        sequence_no=seq,
                        event_type="crawl.detail_attempt",
                        payload={"source_job_id": f"j-{seq}", "classification": "success"},
                        created_at=now,
                    )
                )
            db.commit()

        app = FastAPI()
        app.include_router(crawl_jobs_api.router, prefix="/api")

        def override_get_db():
            with factory() as session:
                yield session

        app.dependency_overrides[get_db] = override_get_db

        statements: list[str] = []

        def capture_sql(_conn, _cursor, statement, *_args):
            statements.append(" ".join(statement.lower().split()))

        event.listen(engine, "before_cursor_execute", capture_sql)
        try:
            with TestClient(app) as client:
                resp = client.get("/api/crawl-jobs/tasks?page=1&page_size=10")
            assert resp.status_code == 200, resp.text
            assert resp.json()["total"] == 6
        finally:
            event.remove(engine, "before_cursor_execute", capture_sql)

        plan_queries = [s for s in statements if "crawl_dispatch_plans" in s]
        assert len(plan_queries) == 1, f"Expected 1 bulk dispatch_plan query, saw {len(plan_queries)}"
        assert not any("crawl.detail_attempt" in s for s in statements)
    finally:
        engine.dispose()


def test_source_category_registry_reuses_db_and_caches_per_bind():
    engine, factory = _make_crawl_db()
    try:
        with factory() as db:
            adapter = JobsDBSourceClassificationAdapter()
            SourceClassificationRegistry(db).synchronize_catalog(
                adapter.discover(), complete=True, compiler=adapter
            )
            db.commit()

            opened_sessions = 0

            def fail_factory():
                nonlocal opened_sessions
                opened_sessions += 1
                raise AssertionError("Should not open nested SessionLocal when db is supplied")

            registry = SourceCategoryRegistry(session_factory=fail_factory)
            statements: list[str] = []

            def capture_sql(_conn, _cursor, statement, *_args):
                statements.append(" ".join(statement.lower().split()))

            event.listen(engine, "before_cursor_execute", capture_sql)
            try:
                first = registry.list_categories(source_site="jobsdb", db=db)
                second = registry.list_categories(source_site="jobsdb", db=db)
            finally:
                event.remove(engine, "before_cursor_execute", capture_sql)

            assert opened_sessions == 0
            assert len(first) > 0
            assert first == second
            assert len(statements) == 1, f"Expected 1 cached SQL read, saw {len(statements)}"
    finally:
        engine.dispose()


def test_dispatch_plan_preview_skips_live_offertoday_refresh_when_verified_snapshot_exists():
    engine, factory = _make_crawl_db()
    try:
        with factory() as db:
            # Seed a verified OfferToday taxonomy snapshot
            adapter = OfferTodaySourceClassificationAdapter(live_discovery=False)
            catalog = adapter.discover()
            SourceClassificationRegistry(db).synchronize_catalog(
                catalog, complete=True, compiler=adapter
            )
            db.add(
                OfferTodayTaxonomySnapshot(
                    fingerprint=catalog.fingerprint,
                    catalog_payload={
                        "normalized": catalog.normalized_payload(),
                        "source": catalog.source_payload,
                    },
                    provenance={"source": "verified-test"},
                    verified_at=datetime.now(UTC),
                )
            )
            db.commit()

            recorded_refresh_flags: list[bool] = []

            class SpyScopeService:
                def preview(
                    self,
                    scope,
                    *,
                    listing_settings=None,
                    refresh_offertoday_taxonomy: bool = False,
                ):
                    recorded_refresh_flags.append(refresh_offertoday_taxonomy)
                    from app.crawl_control.scope_service import CrawlScopeService

                    return CrawlScopeService(db).preview(
                        scope,
                        listing_settings=listing_settings,
                        refresh_offertoday_taxonomy=False,
                    )

            root_id = SourceClassificationRegistry(db).list_top_level("offertoday")[0].classification_id
            req = OneOffRunV1(
                scope=AuthoredCrawlScopeV1(
                    source_site="offertoday",
                    mode="selected",
                    classification_ids=(root_id,),
                ),
                listing_settings=ListingSettingsV1(
                    crawl_mode="headless", page_depth=1, run_page_cap=100
                ),
            )
            plan_svc = DispatchPlanService(
                db,
                scope_service=SpyScopeService(),
                runtime_readiness_check=lambda **_kw: None,
            )
            plan_svc.prepare_run(req, prepared_by="test", auto_commit=False)
            assert recorded_refresh_flags == [False]
    finally:
        engine.dispose()


# ---------------------------------------------------------------------------
# Fix 5: Job Detail table-existence cache & Job Recommendation narrowing
# ---------------------------------------------------------------------------


def test_job_detail_caches_table_existence_per_engine():
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    tables = (
        CompanyIndustry.__table__,
        CanonicalEmployer.__table__,
        Company.__table__,
        Job.__table__,
        ManualJobEvidence.__table__,
        SocialPostJobEvidence.__table__,
        JobRelatedJobsSnapshot.__table__,
        *SOURCE_JOB_ATTRIBUTE_TABLES,
        *CURRENT_TAXONOMY_TABLES,
    )
    Base.metadata.create_all(engine, tables=tables)
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    job_detail_read_service.reset_table_existence_cache()
    try:
        with factory() as db:
            co = Company(
                company_id="jd-co",
                source_site="jobsdb",
                source_company_id="jd-co",
                name="Detail Co",
            )
            db.add(co)
            db.flush()
            job = Job(
                job_id="jobsdb:detail-1",
                source_site="jobsdb",
                source_job_id="detail-1",
                company_id=co.id,
                title="Staff Engineer",
                description="Build fast APIs",
            )
            db.add(job)
            db.commit()

            # First call populates cache
            job_detail_read_service.compose_current_job_detail(db, job)

            # Second call emits ZERO schema metadata lookups (sqlite_master / pg_class)
            statements: list[str] = []

            def capture_sql(_conn, _cursor, statement, *_args):
                statements.append(" ".join(statement.lower().split()))

            event.listen(engine, "before_cursor_execute", capture_sql)
            try:
                detail = job_detail_read_service.compose_current_job_detail(db, job)
            finally:
                event.remove(engine, "before_cursor_execute", capture_sql)

            assert detail.id == job.id
            schema_queries = [
                s for s in statements if "sqlite_master" in s or "pg_class" in s
            ]
            assert schema_queries == [], f"Expected 0 schema lookups on 2nd read, saw {schema_queries}"
    finally:
        engine.dispose()


def test_job_recommendation_defers_description_and_narrows_before_intelligence_reads(monkeypatch):
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    tables = (
        Company.__table__,
        Job.__table__,
        ManualJobEvidence.__table__,
        JobRelatedJobsSnapshot.__table__,
        *SOURCE_JOB_ATTRIBUTE_TABLES,
        *CURRENT_TAXONOMY_TABLES,
    )
    Base.metadata.create_all(engine, tables=tables)
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    try:
        with factory() as db:
            co = Company(
                company_id="rec-co",
                source_site="jobsdb",
                source_company_id="rec-co",
                name="Rec Co",
            )
            db.add(co)
            db.flush()
            source = Job(
                id=uuid4(),
                job_id="jobsdb:src",
                source_site="jobsdb",
                source_job_id="src",
                company_id=co.id,
                title="Senior Python Backend Engineer",
                description="X" * 5000,
                posted_date=datetime(2026, 12, 1),
            )
            candidates = [
                Job(
                    id=uuid4(),
                    job_id=f"jobsdb:cand-{i}",
                    source_site="jobsdb",
                    source_job_id=f"cand-{i}",
                    company_id=co.id,
                    title=f"Python Backend Engineer {i}",
                    description="Y" * 5000,
                    posted_date=datetime(2026, 12, 1),
                )
                for i in range(40)
            ]
            db.add_all([source, *candidates])
            db.commit()

            skill_id_counts: list[int] = []
            emp_id_counts: list[int] = []

            def spy_emp(_self, job_ids):
                emp_id_counts.append(len(job_ids))
                return {
                    jid: {
                        "employment_types": [],
                        "source_attributes_availability": {
                            "available": False,
                            "unavailable_code": "NOT_PROJECTED",
                        },
                    }
                    for jid in job_ids
                }

            def spy_skills(_self, job_ids):
                skill_id_counts.append(len(job_ids))
                return {
                    jid: {
                        "governed_skill_names": [],
                        "skills_availability": {
                            "available": False,
                            "unavailable_code": "NOT_COMPOSED",
                        },
                    }
                    for jid in job_ids
                }

            monkeypatch.setattr(
                "app.job_intelligence.product_read_model.JobIntelligenceProductReadModel.get_employment_type_states",
                spy_emp,
            )
            monkeypatch.setattr(
                "app.job_intelligence.product_read_model.JobIntelligenceProductReadModel.get_governed_skill_name_states",
                spy_skills,
            )

            class FakeMeili:
                has_vector_support = True

                def get_similar_jobs(self, _job_id, *, limit=50, offset=0):
                    hits = [
                        MeilisearchSimilarHit(
                            doc_id=c.job_id,
                            db_id=str(c.id),
                            job_id=c.job_id,
                            title=c.title,
                            cosine_score=0.95 - (idx * 0.005),
                            ranking_score=0.9,
                        )
                        for idx, c in enumerate(candidates)
                    ]
                    return hits[offset : offset + limit]

            statements: list[str] = []

            def capture_sql(_conn, _cursor, statement, *_args):
                statements.append(" ".join(statement.lower().split()))

            event.listen(engine, "before_cursor_execute", capture_sql)
            try:
                recs = JobRecommendationService(
                    db, meilisearch_service=FakeMeili()
                ).recommend_for_job(source.id, limit=5)
            finally:
                event.remove(engine, "before_cursor_execute", capture_sql)

            assert len(recs) == 5
            # Candidate queries must NOT select jobs.description TOAST column
            job_selects = [s for s in statements if "from jobs" in s]
            assert job_selects
            assert all("jobs.description" not in s for s in job_selects), job_selects
            # Narrowed candidate set before intelligence reads (<= 1 + 15 = 16 for skills, <= 5 for employment)
            assert skill_id_counts == [16], f"Expected <=16 skill IDs, got {skill_id_counts}"
            assert emp_id_counts == [5], f"Expected <=5 employment IDs, got {emp_id_counts}"
    finally:
        engine.dispose()


# ---------------------------------------------------------------------------
# Fix 6: Additive Alembic migration 0012_crawl_perf_indexes
# ---------------------------------------------------------------------------


def test_alembic_0012_migration_adds_and_drops_crawl_perf_indexes():
    upgrade_buf = io.StringIO()
    cfg = build_alembic_config(
        database_url="postgresql://admin:dev_password@localhost:5432/jobsdb",
        output_buffer=upgrade_buf,
    )
    command.upgrade(cfg, "head", sql=True)
    sql_out = upgrade_buf.getvalue()
    assert "ix_crawl_jobs_updated_at" in sql_out
    assert "ix_crawl_jobs_source_site_updated_at" in sql_out
    assert "ix_crawl_job_executions_crawl_job_id_status" in sql_out

    # Online SQLite upgrade + downgrade on real crawl_jobs & crawl_job_executions tables
    engine = create_engine("sqlite:///:memory:")
    CrawlJob.metadata.create_all(
        engine,
        tables=(
            ScrapeSchedule.__table__,
            *CRAWL_DISPATCH_PLAN_TABLES,
            CrawlJob.__table__,
            CrawlJobExecution.__table__,
        ),
    )
    try:
        with engine.connect() as conn:
            online_cfg = build_alembic_config(connection=conn)
            command.stamp(online_cfg, "0011_linkedin_social_capture")
            command.upgrade(online_cfg, "head")
            # Idempotent re-run
            command.upgrade(online_cfg, "head")

            cj_indexes = {idx["name"] for idx in sa_inspect(conn).get_indexes("crawl_jobs")}
            exec_indexes = {
                idx["name"] for idx in sa_inspect(conn).get_indexes("crawl_job_executions")
            }
            assert "ix_crawl_jobs_updated_at" in cj_indexes
            assert "ix_crawl_jobs_source_site_updated_at" in cj_indexes
            assert "ix_crawl_job_executions_crawl_job_id_status" in exec_indexes

            command.downgrade(online_cfg, "0011_linkedin_social_capture")
            cj_indexes_after = {idx["name"] for idx in sa_inspect(conn).get_indexes("crawl_jobs")}
            exec_indexes_after = {
                idx["name"] for idx in sa_inspect(conn).get_indexes("crawl_job_executions")
            }
            assert "ix_crawl_jobs_updated_at" not in cj_indexes_after
            assert "ix_crawl_jobs_source_site_updated_at" not in cj_indexes_after
            assert "ix_crawl_job_executions_crawl_job_id_status" not in exec_indexes_after
    finally:
        engine.dispose()
