from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any, cast
from uuid import UUID, uuid4

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest
from sqlalchemy import create_engine
from sqlalchemy.dialects.postgresql import UUID as PostgreSQLUUID
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.api import crawl_control as crawl_control_api
from app.api import router as production_api_router
from app.database import get_db
from app.models.app_runtime_settings import AppRuntimeSettings
from app.models.browser_worker_slot_lease import BrowserWorkerSlotLease
from app.models.crawl_dispatch_plan import (
    CRAWL_DISPATCH_PLAN_TABLES,
    CrawlDispatchPlan,
)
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
from app.scraper.ctgoodjobs.category_registry import get_static_ctgoodjobs_categories
from app.services.crawl_job_dispatch_service import CrawlJobDispatchService
from app.services.source_classification_registry import SourceClassificationRegistry
from app.source_classifications.adapters import (
    CTgoodjobsSourceClassificationAdapter,
    JobsDBSourceClassificationAdapter,
    LinkedInSourceClassificationAdapter,
    OfferTodaySourceClassificationAdapter,
    SeekSourceClassificationAdapter,
)
from app.sources.seek.config import JOBSTREET_SG_CONFIG
from app.workflows.prefect_runtime import PrefectOrchestrator, PrefectTriggerResult


@compiles(PostgreSQLUUID, "sqlite")
def compile_uuid_for_sqlite(_type, _compiler, **_kwargs):
    return "CHAR(32)"


class RecordingPrefectOrchestrator(PrefectOrchestrator):
    def __init__(self) -> None:
        super().__init__(enabled=False)
        self.triggered_calls: list[dict] = []

    def trigger_crawl_flow(
        self,
        crawl_job_id,
        dispatch_plan_id=None,
        *,
        source_site: str | None = None,
        crawl_phase: str | None = None,
        crawl_mode: str | None = None,
        idempotency_suffix: str | None = None,
    ) -> PrefectTriggerResult:
        self.triggered_calls.append(
            {
                "crawl_job_id": crawl_job_id,
                "dispatch_plan_id": dispatch_plan_id,
                "source_site": source_site,
                "crawl_phase": crawl_phase,
                "crawl_mode": crawl_mode,
            }
        )
        return PrefectTriggerResult(
            triggered=True,
            flow_run_id=f"flow-{source_site}-{len(self.triggered_calls)}",
        )


def _seed_all_source_classifications(db) -> None:
    registry = SourceClassificationRegistry(db)
    adapters = (
        JobsDBSourceClassificationAdapter(),
        SeekSourceClassificationAdapter(JOBSTREET_SG_CONFIG),
        CTgoodjobsSourceClassificationAdapter(
            category_provider=get_static_ctgoodjobs_categories,
        ),
        OfferTodaySourceClassificationAdapter(live_discovery=False),
        LinkedInSourceClassificationAdapter(),
    )
    for adapter in adapters:
        catalog = adapter.discover()
        registry.synchronize_catalog(
            catalog,
            complete=True,
            compiler=adapter,
        )


def _app_state(client: TestClient) -> Any:
    return cast(FastAPI, client.app).state


def _seed_listing_row(
    db,
    *,
    crawl_job_id: UUID,
    source_site: str,
    source_job_id: str,
    detail_status: str = "pending",
    listing_rank: int = 1,
) -> CrawlJobListing:
    row = CrawlJobListing(
        crawl_job_id=cast(Any, crawl_job_id),
        source_site=source_site,
        source_job_id=source_job_id,
        source_url=f"https://example.test/{source_site}/job/{source_job_id}",
        source_classification_id=f"{source_site}:1",
        source_classification_name="General",
        listing_page=1,
        listing_rank=listing_rank,
        listing_payload={"title": f"Role {source_job_id}"},
        detail_status=detail_status,
    )
    db.add(row)
    return row


@pytest.fixture
def multi_source_client(monkeypatch):
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    SourceClassification.metadata.create_all(
        engine,
        tables=(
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
            AppRuntimeSettings.__table__,
            BrowserWorkerSlotLease.__table__,
        ),
    )
    session_factory = sessionmaker(bind=engine)
    db = session_factory()
    _seed_all_source_classifications(db)
    db.add_all(
        [
            ScraperPacingSettings(
                source_site="jobsdb",
                interval_min_seconds=2.0,
                interval_max_seconds=4.0,
                burst_size=25,
                burst_pause_seconds=20.0,
                listing_concurrency=2,
                detail_concurrency=3,
                lightweight_page_mode=True,
            ),
            ScraperPacingSettings(
                source_site="ctgoodjobs",
                interval_min_seconds=2.0,
                interval_max_seconds=4.0,
                burst_size=20,
                burst_pause_seconds=30.0,
                listing_concurrency=2,
                detail_concurrency=2,
                lightweight_page_mode=False,
            ),
            ScraperPacingSettings(
                source_site="offertoday",
                interval_min_seconds=2.0,
                interval_max_seconds=4.0,
                burst_size=20,
                burst_pause_seconds=30.0,
                listing_concurrency=1,
                detail_concurrency=2,
                lightweight_page_mode=False,
            ),
            ScraperPacingSettings(
                source_site="jobstreet_sg",
                interval_min_seconds=2.0,
                interval_max_seconds=4.0,
                burst_size=25,
                burst_pause_seconds=20.0,
                listing_concurrency=2,
                detail_concurrency=3,
                lightweight_page_mode=False,
            ),
            ScraperPacingSettings(
                source_site="linkedin",
                interval_min_seconds=3.0,
                interval_max_seconds=6.0,
                burst_size=12,
                burst_pause_seconds=45.0,
                listing_concurrency=2,
                detail_concurrency=4,
                lightweight_page_mode=False,
            ),
            AppRuntimeSettings(
                id=1,
                global_browser_worker_budget=6,
            ),
        ]
    )
    db.commit()
    db.close()

    recorder = RecordingPrefectOrchestrator()
    app = FastAPI()
    app.state.session_factory = session_factory
    app.state.prefect_recorder = recorder
    app.include_router(crawl_control_api.router, prefix="/api")
    monkeypatch.setattr(
        crawl_control_api,
        "crawl_job_dispatch_service",
        CrawlJobDispatchService(prefect_orchestrator=recorder),
        raising=False,
    )

    def override_get_db():
        request_db = session_factory()
        try:
            yield request_db
        finally:
            request_db.close()

    app.dependency_overrides[get_db] = override_get_db
    with TestClient(app) as client:
        yield client
    engine.dispose()


def test_multi_source_routes_registered_in_openapi_and_before_plan_id_route():
    app = FastAPI()
    app.include_router(production_api_router)
    paths = app.openapi()["paths"]

    assert "get" in paths["/api/dispatch-plans/multi-source/backlog-summary"]
    assert "post" in paths["/api/dispatch-plans/multi-source/preview"]
    assert "post" in paths["/api/dispatch-plans/multi-source/dispatch"]
    assert "202" in paths["/api/dispatch-plans/multi-source/dispatch"]["post"]["responses"]

    route_paths = [getattr(route, "path", "") for route in crawl_control_api.router.routes]
    plan_id_idx = route_paths.index("/dispatch-plans/{plan_id}")
    for static_path in (
        "/dispatch-plans/multi-source/backlog-summary",
        "/dispatch-plans/multi-source/preview",
        "/dispatch-plans/multi-source/dispatch",
    ):
        assert route_paths.index(static_path) < plan_id_idx


def test_backlog_summary_reports_pending_counts_conflicts_budget_and_defaults(
    multi_source_client: TestClient,
):
    db = _app_state(multi_source_client).session_factory()
    try:
        listing_job_id = uuid4()
        # JobsDB: 2 distinct eligible targets (job-1 appears twice, job-2 failed, job-3 completed)
        _seed_listing_row(
            db,
            crawl_job_id=listing_job_id,
            source_site="jobsdb",
            source_job_id="jdb-1",
            detail_status="pending",
            listing_rank=1,
        )
        _seed_listing_row(
            db,
            crawl_job_id=uuid4(),
            source_site="jobsdb",
            source_job_id="jdb-1",
            detail_status="pending",
            listing_rank=2,
        )
        _seed_listing_row(
            db,
            crawl_job_id=listing_job_id,
            source_site="jobsdb",
            source_job_id="jdb-2",
            detail_status="failed",
            listing_rank=3,
        )
        _seed_listing_row(
            db,
            crawl_job_id=listing_job_id,
            source_site="jobsdb",
            source_job_id="jdb-3",
            detail_status="completed",
            listing_rank=4,
        )
        # CTgoodjobs: 3 pending
        for idx in range(1, 4):
            _seed_listing_row(
                db,
                crawl_job_id=listing_job_id,
                source_site="ctgoodjobs",
                source_job_id=f"ct-{idx}",
                detail_status="pending",
                listing_rank=idx,
            )
        # LinkedIn: 2 pending
        for idx in range(1, 3):
            _seed_listing_row(
                db,
                crawl_job_id=listing_job_id,
                source_site="linkedin",
                source_job_id=f"li-{idx}",
                detail_status="pending",
                listing_rank=idx,
            )

        # Active manual detail run conflict on JobsDB
        active_jobsdb_detail = CrawlJobRepository().create_crawl_job(
            db,
            source_site="jobsdb",
            trigger_type="manual",
            request_payload={"crawl_phase": "detail", "crawl_mode": "headless"},
            status="running",
            auto_commit=False,
        )
        # Active browser leases (1 active, 1 queued, 1 expired)
        now = datetime.now(UTC).replace(tzinfo=None)
        db.add_all(
            [
                BrowserWorkerSlotLease(
                    lease_id="lease-active",
                    crawl_job_id=str(active_jobsdb_detail.id),
                    source_site="jobsdb",
                    worker_index=1,
                    status="active",
                    acquired_at=now,
                    heartbeat_at=now,
                    expires_at=now + timedelta(seconds=120),
                ),
                BrowserWorkerSlotLease(
                    lease_id="lease-queued",
                    crawl_job_id=str(active_jobsdb_detail.id),
                    source_site="ctgoodjobs",
                    worker_index=1,
                    status="queued",
                    acquired_at=now,
                    heartbeat_at=now,
                    expires_at=now + timedelta(seconds=120),
                ),
                BrowserWorkerSlotLease(
                    lease_id="lease-expired",
                    crawl_job_id=str(active_jobsdb_detail.id),
                    source_site="jobsdb",
                    worker_index=2,
                    status="active",
                    acquired_at=now - timedelta(seconds=300),
                    heartbeat_at=now - timedelta(seconds=300),
                    expires_at=now - timedelta(seconds=10),
                ),
            ]
        )
        db.commit()
        active_detail_id = str(active_jobsdb_detail.id)
    finally:
        db.close()

    response = multi_source_client.get("/api/dispatch-plans/multi-source/backlog-summary")
    assert response.status_code == 200, response.text
    payload = response.json()

    assert payload["global_browser_worker_budget"] == 6
    assert payload["active_browser_workers"] == 1
    assert payload["queued_browser_workers"] == 1

    from app.services.source_sites import ACTIVE_CRAWL_SOURCE_SITES

    by_source = {row["source_site"]: row for row in payload["sources"]}
    assert set(by_source) == set(ACTIVE_CRAWL_SOURCE_SITES)

    assert by_source["jobsdb"]["pending_detail_count"] == 2
    assert by_source["jobsdb"]["has_active_detail_conflict"] is True
    assert by_source["jobsdb"]["active_detail_crawl_job_id"] == active_detail_id
    assert by_source["jobsdb"]["active_run_count"] == 1
    assert by_source["jobsdb"]["listing_concurrency"] == 2
    assert by_source["jobsdb"]["detail_concurrency"] == 3
    assert by_source["jobsdb"]["lightweight_page_mode"] is True
    assert by_source["jobsdb"]["is_browser_backed"] is True

    assert by_source["ctgoodjobs"]["pending_detail_count"] == 3
    assert by_source["ctgoodjobs"]["has_active_detail_conflict"] is False
    assert by_source["ctgoodjobs"]["active_detail_crawl_job_id"] is None
    assert by_source["ctgoodjobs"]["is_browser_backed"] is True

    assert by_source["offertoday"]["pending_detail_count"] == 0
    assert by_source["offertoday"]["has_active_detail_conflict"] is False

    assert by_source["linkedin"]["pending_detail_count"] == 2
    assert by_source["linkedin"]["detail_concurrency"] == 4
    assert by_source["linkedin"]["is_browser_backed"] is False
    assert by_source["linkedin"]["lightweight_page_mode"] is False
    assert by_source["linkedin"]["supported_crawl_modes"] == ["headless"]


def test_preview_detail_classifies_ready_conflict_empty_and_browser_slots(
    multi_source_client: TestClient,
):
    db = _app_state(multi_source_client).session_factory()
    try:
        listing_job_id = uuid4()
        # JobsDB: pending item + active manual detail conflict
        _seed_listing_row(
            db,
            crawl_job_id=listing_job_id,
            source_site="jobsdb",
            source_job_id="jdb-100",
        )
        CrawlJobRepository().create_crawl_job(
            db,
            source_site="jobsdb",
            trigger_type="manual",
            request_payload={"crawl_phase": "detail", "crawl_mode": "headless"},
            status="running",
            auto_commit=False,
        )
        # CTgoodjobs: 3 pending items
        for idx in range(1, 4):
            _seed_listing_row(
                db,
                crawl_job_id=listing_job_id,
                source_site="ctgoodjobs",
                source_job_id=f"ct-10{idx}",
                listing_rank=idx,
            )
        # LinkedIn: 2 pending items
        for idx in range(1, 3):
            _seed_listing_row(
                db,
                crawl_job_id=listing_job_id,
                source_site="linkedin",
                source_job_id=f"li-10{idx}",
                listing_rank=idx,
            )
        # OfferToday: 0 pending items
        db.commit()
    finally:
        db.close()

    response = multi_source_client.post(
        "/api/dispatch-plans/multi-source/preview",
        json={
            "phase": "detail",
            "sources": [
                {"source_site": "jobsdb"},
                {"source_site": "ctgoodjobs", "detail_run_cap": 2},
                {"source_site": "CTgoodjobs", "detail_run_cap": 99},  # duplicate, deduplicated
                {"source_site": "offertoday"},
                {"source_site": "linkedin", "crawl_mode": "headed"},  # normalized to headless
            ],
        },
    )
    assert response.status_code == 200, response.text
    payload = response.json()

    assert payload["phase"] == "detail"
    assert payload["global_browser_worker_budget"] == 6
    assert payload["ready_count"] == 2
    assert payload["skipped_count"] == 2
    # ctgoodjobs detail_concurrency=2 (browser), linkedin=0 (HTTP-only)
    assert payload["total_browser_slots_requested"] == 2
    assert len(payload["rows"]) == 4

    rows = {row["source_site"]: row for row in payload["rows"]}

    assert rows["jobsdb"]["status"] == "skipped_conflict"
    assert rows["jobsdb"]["reason"]
    assert rows["jobsdb"]["plan_id"] is None
    assert rows["jobsdb"]["confirmation_token"] is None
    assert rows["jobsdb"]["browser_slots_requested"] == 0

    assert rows["offertoday"]["status"] == "skipped_empty"
    assert rows["offertoday"]["reason"]
    assert rows["offertoday"]["backlog_eligible_count"] == 0
    assert rows["offertoday"]["selected_target_count"] == 0
    assert rows["offertoday"]["plan_id"] is None
    assert rows["offertoday"]["confirmation_token"] is None
    assert rows["offertoday"]["browser_slots_requested"] == 0

    assert rows["ctgoodjobs"]["status"] == "ready"
    assert rows["ctgoodjobs"]["crawl_phase"] == "detail"
    assert rows["ctgoodjobs"]["backlog_eligible_count"] == 3
    assert rows["ctgoodjobs"]["selected_target_count"] == 2
    assert rows["ctgoodjobs"]["detail_run_cap"] == 2
    assert rows["ctgoodjobs"]["detail_concurrency"] == 2
    assert rows["ctgoodjobs"]["is_browser_backed"] is True
    assert rows["ctgoodjobs"]["browser_slots_requested"] == 2
    assert rows["ctgoodjobs"]["plan_id"] is not None
    assert rows["ctgoodjobs"]["plan_fingerprint"] is not None
    assert rows["ctgoodjobs"]["confirmation_token"] is not None
    assert rows["ctgoodjobs"]["expires_at"] is not None

    assert rows["linkedin"]["status"] == "ready"
    assert rows["linkedin"]["crawl_phase"] == "detail"
    assert rows["linkedin"]["crawl_mode"] == "headless"
    assert rows["linkedin"]["backlog_eligible_count"] == 2
    assert rows["linkedin"]["selected_target_count"] == 2
    assert rows["linkedin"]["detail_run_cap"] is None
    assert rows["linkedin"]["detail_concurrency"] == 4
    assert rows["linkedin"]["is_browser_backed"] is False
    assert rows["linkedin"]["browser_slots_requested"] == 0
    assert rows["linkedin"]["plan_id"] is not None
    assert rows["linkedin"]["confirmation_token"] is not None

    # Verify only the 2 ready single-Source Dispatch Plans were persisted (no blocked/empty plan pollution)
    db = _app_state(multi_source_client).session_factory()
    try:
        persisted_plans = db.query(CrawlDispatchPlan).all()
        assert len(persisted_plans) == 2
        assert {plan.source_site for plan in persisted_plans} == {"ctgoodjobs", "linkedin"}
    finally:
        db.close()

    # Verify each ready plan is readable through the standard single-Source Dispatch Plan endpoint
    for source_key in ("ctgoodjobs", "linkedin"):
        plan_resp = multi_source_client.get(f"/api/dispatch-plans/{rows[source_key]['plan_id']}")
        assert plan_resp.status_code == 200
        assert plan_resp.json()["content"]["source_site"] == source_key


def test_preview_listing_and_detail_expands_into_single_phase_plans(
    multi_source_client: TestClient,
):
    db = _app_state(multi_source_client).session_factory()
    try:
        listing_job_id = uuid4()
        _seed_listing_row(
            db,
            crawl_job_id=listing_job_id,
            source_site="jobsdb",
            source_job_id="jdb-ld-1",
        )
        db.commit()
    finally:
        db.close()

    response = multi_source_client.post(
        "/api/dispatch-plans/multi-source/preview",
        json={
            "phase": "listing_and_detail",
            "sources": [
                {"source_site": "jobsdb", "max_pages": 2, "detail_run_cap": 10},
                {"source_site": "jobstreet_sg"},
            ],
        },
    )
    assert response.status_code == 200, response.text
    payload = response.json()

    assert payload["phase"] == "listing_and_detail"
    assert len(payload["rows"]) == 4

    by_key = {(row["source_site"], row["crawl_phase"]): row for row in payload["rows"]}

    jobsdb_listing = by_key[("jobsdb", "listing")]
    jobsdb_detail = by_key[("jobsdb", "detail")]
    sg_listing = by_key[("jobstreet_sg", "listing")]
    sg_detail = by_key[("jobstreet_sg", "detail")]

    assert jobsdb_listing["status"] == "ready"
    assert jobsdb_listing["max_pages"] == 2
    assert jobsdb_listing["detail_run_cap"] is None
    assert jobsdb_listing["selected_target_count"] > 0
    assert jobsdb_listing["browser_slots_requested"] == 2
    assert jobsdb_listing["plan_id"] is not None

    assert jobsdb_detail["status"] == "ready"
    assert jobsdb_detail["max_pages"] is None
    assert jobsdb_detail["detail_run_cap"] == 10
    assert jobsdb_detail["selected_target_count"] == 1
    assert jobsdb_detail["browser_slots_requested"] == 3
    assert jobsdb_detail["plan_id"] is not None
    assert jobsdb_detail["plan_id"] != jobsdb_listing["plan_id"]

    assert sg_listing["status"] == "ready"
    assert sg_listing["max_pages"] == 3
    assert sg_listing["browser_slots_requested"] == 2

    assert sg_detail["status"] == "skipped_empty"
    assert sg_detail["plan_id"] is None
    assert sg_detail["browser_slots_requested"] == 0

    assert payload["ready_count"] == 3
    assert payload["skipped_count"] == 1
    assert payload["total_browser_slots_requested"] == 2 + 3 + 2


def test_preview_validates_request_constraints(multi_source_client: TestClient):
    empty_sources = multi_source_client.post(
        "/api/dispatch-plans/multi-source/preview",
        json={"phase": "detail", "sources": []},
    )
    assert empty_sources.status_code == 422

    unknown_source = multi_source_client.post(
        "/api/dispatch-plans/multi-source/preview",
        json={"phase": "detail", "sources": [{"source_site": "unknown_board"}]},
    )
    assert unknown_source.status_code == 422

    bad_cap = multi_source_client.post(
        "/api/dispatch-plans/multi-source/preview",
        json={"phase": "detail", "sources": [{"source_site": "jobsdb", "detail_run_cap": 0}]},
    )
    assert bad_cap.status_code == 422

    bad_pages = multi_source_client.post(
        "/api/dispatch-plans/multi-source/preview",
        json={"phase": "listing", "sources": [{"source_site": "jobsdb", "max_pages": 101}]},
    )
    assert bad_pages.status_code == 422


def test_dispatch_launches_ready_plans_independently_and_isolates_failures(
    multi_source_client: TestClient,
):
    db = _app_state(multi_source_client).session_factory()
    try:
        listing_job_id = uuid4()
        for source_site in ("ctgoodjobs", "linkedin", "jobstreet_sg", "jobsdb"):
            _seed_listing_row(
                db,
                crawl_job_id=listing_job_id,
                source_site=source_site,
                source_job_id=f"{source_site}-job-1",
            )
        db.commit()
    finally:
        db.close()

    preview_resp = multi_source_client.post(
        "/api/dispatch-plans/multi-source/preview",
        json={
            "phase": "detail",
            "sources": [
                {"source_site": "ctgoodjobs"},
                {"source_site": "linkedin"},
                {"source_site": "jobstreet_sg"},
                {"source_site": "jobsdb"},
            ],
        },
    )
    assert preview_resp.status_code == 200, preview_resp.text
    preview_rows = {row["source_site"]: row for row in preview_resp.json()["rows"]}
    assert all(row["status"] == "ready" for row in preview_rows.values())

    # Simulate a conflict appearing on jobstreet_sg between preview and confirm
    db = _app_state(multi_source_client).session_factory()
    try:
        CrawlJobRepository().create_crawl_job(
            db,
            source_site="jobstreet_sg",
            trigger_type="manual",
            request_payload={"crawl_phase": "detail", "crawl_mode": "headless"},
            status="running",
            auto_commit=True,
        )
    finally:
        db.close()

    dispatch_resp = multi_source_client.post(
        "/api/dispatch-plans/multi-source/dispatch",
        json={
            "items": [
                {
                    "source_site": "ctgoodjobs",
                    "plan_id": preview_rows["ctgoodjobs"]["plan_id"],
                    "confirmation_token": preview_rows["ctgoodjobs"]["confirmation_token"],
                    "expected_plan_fingerprint": preview_rows["ctgoodjobs"]["plan_fingerprint"],
                },
                {
                    "source_site": "jobstreet_sg",
                    "plan_id": preview_rows["jobstreet_sg"]["plan_id"],
                    "confirmation_token": preview_rows["jobstreet_sg"]["confirmation_token"],
                    "expected_plan_fingerprint": preview_rows["jobstreet_sg"]["plan_fingerprint"],
                },
                {
                    "source_site": "jobsdb",
                    "plan_id": preview_rows["jobsdb"]["plan_id"],
                    "confirmation_token": "wrong-confirmation-token-value",
                    "expected_plan_fingerprint": preview_rows["jobsdb"]["plan_fingerprint"],
                },
                {
                    "source_site": "linkedin",
                    "plan_id": preview_rows["linkedin"]["plan_id"],
                    "confirmation_token": preview_rows["linkedin"]["confirmation_token"],
                    "expected_plan_fingerprint": preview_rows["linkedin"]["plan_fingerprint"],
                },
            ]
        },
    )
    assert dispatch_resp.status_code == 202, dispatch_resp.text
    result = dispatch_resp.json()

    assert result["dispatched_count"] == 2
    assert result["skipped_count"] == 1
    assert result["failed_count"] == 1

    by_source = {row["source_site"]: row for row in result["results"]}
    assert by_source["ctgoodjobs"]["status"] == "dispatched"
    assert by_source["ctgoodjobs"]["crawl_job_id"] is not None
    assert by_source["ctgoodjobs"]["reason"] is None

    assert by_source["linkedin"]["status"] == "dispatched"
    assert by_source["linkedin"]["crawl_job_id"] is not None
    assert by_source["linkedin"]["crawl_job_id"] != by_source["ctgoodjobs"]["crawl_job_id"]

    assert by_source["jobstreet_sg"]["status"] == "skipped_conflict"
    assert by_source["jobstreet_sg"]["crawl_job_id"] is None
    assert by_source["jobstreet_sg"]["reason"]

    assert by_source["jobsdb"]["status"] == "failed"
    assert by_source["jobsdb"]["crawl_job_id"] is None
    assert by_source["jobsdb"]["reason"]

    # Verify Prefect was triggered independently for both dispatched sources
    triggered_sources = [
        call["source_site"] for call in _app_state(multi_source_client).prefect_recorder.triggered_calls
    ]
    assert triggered_sources == ["ctgoodjobs", "linkedin"]

    # Verify DB state: ctgoodjobs & linkedin plans consumed and linked to independent CrawlJobs
    db = _app_state(multi_source_client).session_factory()
    try:
        for source_key in ("ctgoodjobs", "linkedin"):
            job = (
                db.query(CrawlJob)
                .filter(CrawlJob.id == UUID(by_source[source_key]["crawl_job_id"]))
                .one()
            )
            assert job.source_site == source_key
            assert str(job.dispatch_plan_id) == preview_rows[source_key]["plan_id"]
            assert job.dispatch_plan_fingerprint == preview_rows[source_key]["plan_fingerprint"]
    finally:
        db.close()


def test_dispatch_fails_source_mismatch_item_without_blocking_siblings(
    multi_source_client: TestClient,
):
    db = _app_state(multi_source_client).session_factory()
    try:
        listing_job_id = uuid4()
        for source_site in ("ctgoodjobs", "linkedin"):
            _seed_listing_row(
                db,
                crawl_job_id=listing_job_id,
                source_site=source_site,
                source_job_id=f"{source_site}-mm-1",
            )
        db.commit()
    finally:
        db.close()

    preview_resp = multi_source_client.post(
        "/api/dispatch-plans/multi-source/preview",
        json={
            "phase": "detail",
            "sources": [
                {"source_site": "ctgoodjobs"},
                {"source_site": "linkedin"},
            ],
        },
    )
    assert preview_resp.status_code == 200
    preview_rows = {row["source_site"]: row for row in preview_resp.json()["rows"]}

    dispatch_resp = multi_source_client.post(
        "/api/dispatch-plans/multi-source/dispatch",
        json={
            "items": [
                {
                    "source_site": "jobsdb",  # mismatched with ctgoodjobs plan!
                    "plan_id": preview_rows["ctgoodjobs"]["plan_id"],
                    "confirmation_token": preview_rows["ctgoodjobs"]["confirmation_token"],
                    "expected_plan_fingerprint": preview_rows["ctgoodjobs"]["plan_fingerprint"],
                },
                {
                    "source_site": "linkedin",
                    "plan_id": preview_rows["linkedin"]["plan_id"],
                    "confirmation_token": preview_rows["linkedin"]["confirmation_token"],
                    "expected_plan_fingerprint": preview_rows["linkedin"]["plan_fingerprint"],
                },
            ]
        },
    )
    assert dispatch_resp.status_code == 202, dispatch_resp.text
    payload = dispatch_resp.json()
    assert payload["dispatched_count"] == 1
    assert payload["failed_count"] == 1
    assert payload["results"][0]["status"] == "failed"
    assert payload["results"][0]["crawl_job_id"] is None
    assert payload["results"][1]["status"] == "dispatched"
    assert payload["results"][1]["crawl_job_id"] is not None

    # Ensure ctgoodjobs plan was NOT consumed on mismatch
    plan_resp = multi_source_client.get(
        f"/api/dispatch-plans/{preview_rows['ctgoodjobs']['plan_id']}"
    )
    assert plan_resp.status_code == 200
    assert plan_resp.json()["state"] == "prepared"


def test_preview_isolates_skipped_error_without_rolling_back_ready_siblings(
    multi_source_client: TestClient,
):
    db = _app_state(multi_source_client).session_factory()
    try:
        _seed_listing_row(
            db,
            crawl_job_id=uuid4(),
            source_site="linkedin",
            source_job_id="li-err-1",
        )
        db.commit()
    finally:
        db.close()

    response = multi_source_client.post(
        "/api/dispatch-plans/multi-source/preview",
        json={
            "phase": "detail",
            "sources": [
                {"source_site": "jobsdb", "classification_ids": ["jobsdb:999999"]},
                {"source_site": "linkedin"},
            ],
        },
    )
    assert response.status_code == 200, response.text
    payload = response.json()
    assert payload["ready_count"] == 1
    assert payload["skipped_count"] == 1

    by_source = {row["source_site"]: row for row in payload["rows"]}
    assert by_source["jobsdb"]["status"] == "skipped_error"
    assert by_source["jobsdb"]["reason"]
    assert by_source["jobsdb"]["plan_id"] is None
    assert by_source["jobsdb"]["browser_slots_requested"] == 0

    assert by_source["linkedin"]["status"] == "ready"
    assert by_source["linkedin"]["plan_id"] is not None

    plan_resp = multi_source_client.get(f"/api/dispatch-plans/{by_source['linkedin']['plan_id']}")
    assert plan_resp.status_code == 200


def test_listing_and_detail_preview_and_dispatch_launches_both_phases(
    multi_source_client: TestClient,
):
    db = _app_state(multi_source_client).session_factory()
    try:
        _seed_listing_row(
            db,
            crawl_job_id=uuid4(),
            source_site="jobsdb",
            source_job_id="jdb-both-1",
        )
        db.commit()
    finally:
        db.close()

    preview_resp = multi_source_client.post(
        "/api/dispatch-plans/multi-source/preview",
        json={
            "phase": "listing_and_detail",
            "sources": [{"source_site": "jobsdb", "max_pages": 2, "detail_run_cap": 5}],
        },
    )
    assert preview_resp.status_code == 200, preview_resp.text
    ready_rows = [row for row in preview_resp.json()["rows"] if row["status"] == "ready"]
    assert len(ready_rows) == 2

    dispatch_resp = multi_source_client.post(
        "/api/dispatch-plans/multi-source/dispatch",
        json={
            "items": [
                {
                    "source_site": row["source_site"],
                    "plan_id": row["plan_id"],
                    "confirmation_token": row["confirmation_token"],
                    "expected_plan_fingerprint": row["plan_fingerprint"],
                }
                for row in ready_rows
            ]
        },
    )
    assert dispatch_resp.status_code == 202, dispatch_resp.text
    payload = dispatch_resp.json()
    assert payload["dispatched_count"] == 2
    assert payload["skipped_count"] == 0
    assert payload["failed_count"] == 0

    phases = [
        call["crawl_phase"] for call in _app_state(multi_source_client).prefect_recorder.triggered_calls
    ]
    assert phases == ["listing", "detail"]


def test_dispatch_handles_duplicate_consumed_and_missing_plan_ids(
    multi_source_client: TestClient,
):
    db = _app_state(multi_source_client).session_factory()
    try:
        listing_job_id = uuid4()
        for source_site in ("ctgoodjobs", "linkedin"):
            _seed_listing_row(
                db,
                crawl_job_id=listing_job_id,
                source_site=source_site,
                source_job_id=f"{source_site}-dup-1",
            )
        db.commit()
    finally:
        db.close()

    preview_resp = multi_source_client.post(
        "/api/dispatch-plans/multi-source/preview",
        json={
            "phase": "detail",
            "sources": [{"source_site": "ctgoodjobs"}, {"source_site": "linkedin"}],
        },
    )
    assert preview_resp.status_code == 200
    rows = {row["source_site"]: row for row in preview_resp.json()["rows"]}

    dispatch_resp = multi_source_client.post(
        "/api/dispatch-plans/multi-source/dispatch",
        json={
            "items": [
                {
                    "source_site": "ctgoodjobs",
                    "plan_id": rows["ctgoodjobs"]["plan_id"],
                    "confirmation_token": rows["ctgoodjobs"]["confirmation_token"],
                    "expected_plan_fingerprint": rows["ctgoodjobs"]["plan_fingerprint"],
                },
                {
                    "source_site": "ctgoodjobs",
                    "plan_id": rows["ctgoodjobs"]["plan_id"],
                    "confirmation_token": rows["ctgoodjobs"]["confirmation_token"],
                    "expected_plan_fingerprint": rows["ctgoodjobs"]["plan_fingerprint"],
                },
                {
                    "source_site": "jobsdb",
                    "plan_id": str(uuid4()),
                    "confirmation_token": "x" * 24,
                    "expected_plan_fingerprint": "0" * 64,
                },
                {
                    "source_site": "linkedin",
                    "plan_id": rows["linkedin"]["plan_id"],
                    "confirmation_token": rows["linkedin"]["confirmation_token"],
                    "expected_plan_fingerprint": rows["linkedin"]["plan_fingerprint"],
                },
            ]
        },
    )
    assert dispatch_resp.status_code == 202, dispatch_resp.text
    payload = dispatch_resp.json()
    assert payload["dispatched_count"] == 2
    assert payload["skipped_count"] == 0
    assert payload["failed_count"] == 2
    assert [row["status"] for row in payload["results"]] == [
        "dispatched",
        "failed",
        "failed",
        "dispatched",
    ]



def test_parallel_submission_keeps_input_order_and_isolates_missing_and_lost_receipts(
    multi_source_client, monkeypatch,
):
    from threading import Barrier

    sites = ("jobsdb", "ctgoodjobs", "linkedin", "jobstreet_sg")
    factory = _app_state(multi_source_client).session_factory
    with factory.begin() as db:
        for site in sites:
            _seed_listing_row(
                db, crawl_job_id=uuid4(), source_site=site, source_job_id=f"{site}-dispatch",
            )
    preview = multi_source_client.post(
        "/api/dispatch-plans/multi-source/preview",
        json={"phase": "detail", "sources": [{"source_site": site} for site in sites]},
    )
    assert preview.status_code == 200
    previews = {row["source_site"]: row for row in preview.json()["rows"]}
    items = [{
        "source_site": site, "plan_id": previews[site]["plan_id"],
        "confirmation_token": previews[site]["confirmation_token"],
        "expected_plan_fingerprint": previews[site]["plan_fingerprint"],
    } for site in sites]

    started = Barrier(len(sites), timeout=5)

    def submit(job_id, plan_id, *, source_site, **kwargs):
        assert isinstance(job_id, UUID) and str(plan_id) == previews[source_site]["plan_id"]
        # No submission can return until all of its siblings are in flight.
        started.wait()
        if source_site == "jobsdb":
            return PrefectTriggerResult(
                triggered=False, reason="deployment_not_found", submission_attempted=False,
            )
        if source_site == "ctgoodjobs":
            raise TimeoutError("lost response")
        return PrefectTriggerResult(triggered=True, flow_run_id=f"flow-{source_site}")

    monkeypatch.setattr(_app_state(multi_source_client).prefect_recorder, "trigger_crawl_flow", submit)
    response = multi_source_client.post("/api/dispatch-plans/multi-source/dispatch", json={"items": items})
    assert response.status_code == 202
    data = response.json()
    assert (data["dispatched_count"], data["failed_count"], data["unconfirmed_count"]) == (2, 1, 1)
    assert [row["source_site"] for row in data["results"]] == list(sites)
    assert [row["status"] for row in data["results"]] == ["failed", "unconfirmed", "dispatched", "dispatched"]
    with factory() as db:
        for row in data["results"]:
            site = row["source_site"]
            job = db.get(CrawlJob, UUID(row["crawl_job_id"]))
            assert str(job.dispatch_plan_id) == row["plan_id"]
            listing = db.query(CrawlJobListing).filter_by(source_site=site).one()
            if row["status"] == "failed":
                assert row["reason"] and job.status == "failed" and listing.detail_status == "pending"
            else:
                assert job.status == "queued" and listing.detail_status == "running"
                if row["status"] == "unconfirmed":
                    assert row["reason"] and job.prefect_flow_run_id is None
                else:
                    assert job.prefect_flow_run_id == f"flow-{site}" and row["reason"] is None
