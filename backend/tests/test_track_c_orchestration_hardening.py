from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from uuid import uuid4

import httpx
import pytest
from sqlalchemy import create_engine, event
from sqlalchemy.dialects.postgresql import UUID as PostgreSQLUUID
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

import app.main as main_module
from app.api.ai import get_pending_filter_options as get_pending_filter_options_endpoint
from app.config import Settings
from app.crawl_control.contracts import (
    AuthoredCrawlScopeV1,
    ListingSettingsV1,
    QueryTargetSnapshotV1,
    ResolvedRunScopeV1,
    SelectedClassificationSnapshotV1,
)
from app.crawl_control.dispatch_plan_contracts import (
    DispatchPlanContentV1,
    DispatchPlanReadinessV1,
    DispatchPlanSnapshotV1,
    ExecutionAuthorityV1,
    dispatch_plan_fingerprint,
)
from app.crawl_control.dispatch_plan_service import DispatchPlanService
from app.models.browser_worker_slot_lease import BrowserWorkerSlotLease
from app.models.canonical_employer import CanonicalEmployer, CompanyIndustry
from app.models.company import Company
from app.models.crawl_dispatch_plan import (
    CrawlDispatchPlan,
    CrawlDispatchPlanTarget,
    CrawlDispatchPlanTargetRow,
)
from app.models.crawl_job import CrawlJob, CrawlJobEvent
from app.models.crawl_job_execution import CrawlJobExecution
from app.models.crawl_job_listing import CrawlJobListing
from app.models.crawl_run import CrawlRun
from app.models.enrichment_run import EnrichmentRun, EnrichmentRunItem
from app.models.job import Job
from app.models.manual_job import ManualJobEvidence
from app.models.related_jobs_snapshot import JobRelatedJobsSnapshot
from app.models.schedule import ScrapeSchedule, ScheduleExecution
from app.models.social_hiring import SocialPostJobEvidence
from app.models.source_job_attributes import (
    JobSourceAttributeProjection,
    JobSourceClassificationPath,
    JobSourceClassificationPathNode,
)
from app.repositories.company_repository import CompanyRepository
from app.repositories.job_repository import JobRepository
from app.services.canonical_employer_service import reconcile_company_industry_taxonomy
from app.services.crawl_job_dispatch_service import CrawlJobDispatchService
from app.services.enrichment_run_service import EnrichmentRunService
from app.source_classifications.domain import payload_fingerprint
from app.workflows.prefect_runtime import PrefectOrchestrator, PrefectTriggerResult


@compiles(PostgreSQLUUID, "sqlite")
def _compile_pg_uuid_sqlite(_type, _compiler, **_kwargs):
    return "CHAR(32)"


@pytest.fixture()
def repo_db_factory():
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
        JobSourceAttributeProjection.__table__,
    )
    Company.metadata.create_all(engine, tables=tables)
    with engine.begin() as conn:
        reconcile_company_industry_taxonomy(conn)
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    try:
        yield engine, factory
    finally:
        engine.dispose()


@pytest.fixture()
def dispatch_db_factory():
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    tables = (
        ScrapeSchedule.__table__,
        CrawlDispatchPlan.__table__,
        CrawlJob.__table__,
        CrawlJobEvent.__table__,
        CrawlRun.__table__,
        CrawlJobListing.__table__,
        CrawlDispatchPlanTarget.__table__,
        CrawlDispatchPlanTargetRow.__table__,
        CrawlJobExecution.__table__,
        ScheduleExecution.__table__,
        BrowserWorkerSlotLease.__table__,
    )
    CrawlJob.metadata.create_all(engine, tables=tables)
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    try:
        yield factory
    finally:
        engine.dispose()


def test_upsert_company_savepoint_recovers_race_without_poisoning_outer_tx(
    repo_db_factory,
) -> None:
    engine, factory = repo_db_factory
    repo = CompanyRepository()

    with factory() as db:
        outer = Company(
            company_id="outer-co",
            source_site="jobsdb",
            source_company_id="outer-co",
            name="Outer Co",
        )
        db.add(outer)
        db.flush()

        def competing_commit(_session, _ctx, _instances) -> None:
            with factory() as writer:
                writer.add(
                    Company(
                        company_id="race-co",
                        source_site="offertoday",
                        source_company_id="race-co",
                        name="Winner Co",
                    )
                )
                writer.commit()

        event.listen(db, "before_flush", competing_commit, once=True)
        company, action = repo.upsert_company(
            db,
            {
                "company_id": "race-co",
                "source_site": "offertoday",
                "source_company_id": "race-co",
                "name": "Caller Co",
            },
            auto_commit=False,
        )
        assert action == "updated"
        assert company.name == "Caller Co"
        assert db.is_active is True
        db.commit()

    with factory() as observer:
        assert observer.query(Company).count() == 2
        saved = (
            observer.query(Company)
            .filter_by(source_site="offertoday", source_company_id="race-co")
            .one()
        )
        assert saved.name == "Caller Co"


def test_upsert_source_job_savepoint_and_autocommit_recover_race(
    repo_db_factory,
    monkeypatch,
) -> None:
    engine, factory = repo_db_factory
    company_repo = CompanyRepository()
    job_repo = JobRepository()
    monkeypatch.setattr(
        "app.repositories.job_repository.JobDescriptionProjection.sync",
        lambda *_args, **_kwargs: None,
    )

    with factory() as seed_db:
        co, _ = company_repo.upsert_company(
            seed_db,
            {
                "company_id": "co-1",
                "source_site": "offertoday",
                "source_company_id": "co-1",
                "name": "Co 1",
            },
        )
        co_id = co.id

    # auto_commit=False: savepoint rollback preserves outer write
    with factory() as db:
        outer_job = Job(
            job_id="outer-job",
            source_site="offertoday",
            source_job_id="outer-job",
            company_id=co_id,
            title="Outer Job",
        )
        db.add(outer_job)
        db.flush()

        def competing_job_insert(_session, _ctx, _instances) -> None:
            with factory() as writer:
                writer.add(
                    Job(
                        job_id="race-job-1",
                        source_site="offertoday",
                        source_job_id="race-job-1",
                        company_id=co_id,
                        title="Winner Title",
                    )
                )
                writer.commit()

        event.listen(db, "before_flush", competing_job_insert, once=True)
        recovered, action = job_repo.upsert_source_job(
            db,
            {
                "job_id": "race-job-1",
                "source_site": "offertoday",
                "source_job_id": "race-job-1",
                "company_id": co_id,
                "title": "Updated Title",
            },
            auto_commit=False,
        )
        assert action == "updated"
        assert recovered.title == "Updated Title"
        assert db.is_active is True
        db.commit()

    with factory() as observer:
        assert observer.query(Job).count() == 2

    # auto_commit=True: clean rollback + re-select recovery
    with factory() as db:
        def competing_job_insert_2(_session, _ctx, _instances) -> None:
            with factory() as writer:
                writer.add(
                    Job(
                        job_id="race-job-2",
                        source_site="offertoday",
                        source_job_id="race-job-2",
                        company_id=co_id,
                        title="Winner Title 2",
                    )
                )
                writer.commit()

        event.listen(db, "before_flush", competing_job_insert_2, once=True)
        recovered_2, action_2 = job_repo.upsert_source_job(
            db,
            {
                "job_id": "race-job-2",
                "source_site": "offertoday",
                "source_job_id": "race-job-2",
                "company_id": co_id,
                "title": "Winner Title 2",
            },
            skip_existing=True,
            auto_commit=True,
        )
        assert action_2 == "skipped"
        assert recovered_2.title == "Winner Title 2"


def _make_listing_authority(crawl_job_id) -> ExecutionAuthorityV1:
    selected = SelectedClassificationSnapshotV1(
        node_key="jobsdb:6281",
        classification_id="jobsdb:6281",
        native_label="IT",
        native_path=("IT",),
        query_semantics_hash="a" * 64,
    )
    target = QueryTargetSnapshotV1(
        adapter="jobsdb.classification",
        classification_id="jobsdb:6281",
        parameters={"native_id": 6281},
        query_target_fingerprint=payload_fingerprint(
            {
                "adapter": "jobsdb.classification",
                "classification_id": "jobsdb:6281",
                "native_id": 6281,
            }
        ),
    )
    authored_scope = AuthoredCrawlScopeV1(
        source_site="jobsdb",
        mode="selected",
        classification_ids=("jobsdb:6281",),
    )
    scope = ResolvedRunScopeV1(
        source_site="jobsdb",
        authored_scope=authored_scope,
        selected_classifications=(selected,),
        classification_expansion_hash=payload_fingerprint(
            [
                {
                    "node_key": selected.node_key,
                    "classification_id": selected.classification_id,
                    "query_semantics_hash": selected.query_semantics_hash,
                }
            ]
        ),
        query_targets=(target,),
        query_target_count=1,
    )
    now = datetime.now(UTC)
    content = DispatchPlanContentV1(
        source_site="jobsdb",
        crawl_phase="listing",
        trigger_kind="one_off",
        authored_scope=authored_scope,
        resolved_scope=scope,
        listing_settings=ListingSettingsV1(
            crawl_mode="headless", page_depth=1, run_page_cap=1
        ),
        detail_settings=None,
    )
    readiness = DispatchPlanReadinessV1(status="ready", checked_at=now)
    plan_id = uuid4()
    expires_at = now + timedelta(hours=1)
    plan_fp = dispatch_plan_fingerprint(
        plan_id=plan_id,
        content=content,
        readiness=readiness,
        targets=(),
        confirmation_required=False,
        prepared_by="api",
        prepared_at=now,
        expires_at=expires_at,
    )
    plan = DispatchPlanSnapshotV1(
        plan_id=plan_id,
        plan_fingerprint=plan_fp,
        state="consumed",
        prepared_at=now,
        expires_at=expires_at,
        consumed_at=now,
        crawl_job_id=crawl_job_id,
        confirmation_required=False,
        prepared_by="api",
        detail_target_count=0,
        content=content,
        readiness=readiness,
    )
    return ExecutionAuthorityV1(crawl_job_id=crawl_job_id, dispatch_plan=plan)


def test_resume_crawl_job_locks_row_and_is_idempotent_in_active_resume_cycle(
    dispatch_db_factory,
    monkeypatch,
) -> None:
    crawl_job_id = uuid4()
    authority = _make_listing_authority(crawl_job_id)

    class _FakePrefect:
        enabled = True

        def __init__(self) -> None:
            self.resume_calls = 0
            self.trigger_calls = 0

        def resume_crawl_flow_run(self, *_args, **_kwargs) -> bool:
            self.resume_calls += 1
            return False

        def trigger_crawl_flow(self, *_args, **_kwargs) -> PrefectTriggerResult:
            self.trigger_calls += 1
            return PrefectTriggerResult(triggered=True, flow_run_id="fr-resumed-1")

    prefect = _FakePrefect()
    service = CrawlJobDispatchService(prefect_orchestrator=prefect)  # type: ignore[arg-type]

    monkeypatch.setattr(
        DispatchPlanService,
        "load_execution_authority",
        lambda _self, _cj_id: authority,
    )
    monkeypatch.setattr(
        "app.services.crawl_job_dispatch_service.ensure_headed_crawl_worker_available",
        lambda **_kwargs: None,
    )

    lock_calls = []
    orig_lock = service.crawl_job_repository.get_crawl_job_by_id_for_update

    def spy_lock(db, cid):
        lock_calls.append(cid)
        return orig_lock(db, cid)

    monkeypatch.setattr(
        service.crawl_job_repository,
        "get_crawl_job_by_id_for_update",
        spy_lock,
    )

    with dispatch_db_factory() as db:
        job = CrawlJob(
            id=cast(Any, crawl_job_id),
            source_site="jobsdb",
            trigger_type="manual",
            status="manual_action_required",
            request_payload={"crawl_phase": "listing", "crawl_mode": "headless"},
        )
        db.add(job)
        db.flush()
        service.crawl_job_repository.append_event(
            db,
            crawl_job_id=crawl_job_id,
            event_type="crawl.manual_action_required",
            payload={
                "manual_action": {
                    "classification": "challenge",
                    "resume_supported": True,
                }
            },
            auto_commit=False,
        )
        db.commit()

        first = service.resume_crawl_job(db, crawl_job_id=crawl_job_id)
        assert first.status == "dispatching"
        assert prefect.trigger_calls == 1
        assert len(lock_calls) == 1

        # Second concurrent/duplicate resume across active resume states is idempotent
        for active_status in ("dispatching", "queued", "running"):
            first.status = active_status
            db.commit()
            second = service.resume_crawl_job(db, crawl_job_id=crawl_job_id)
            assert second.status == active_status
            assert prefect.trigger_calls == 1

        # A running job WITHOUT resume_context still cannot be resumed
        other_id = uuid4()
        db.add(
            CrawlJob(
                id=cast(Any, other_id),
                source_site="jobsdb",
                trigger_type="manual",
                status="running",
                request_payload={"crawl_phase": "listing", "crawl_mode": "headless"},
            )
        )
        db.commit()
        with pytest.raises(RuntimeError, match="cannot be resumed"):
            service.resume_crawl_job(db, crawl_job_id=other_id)


def test_reconcile_orphaned_active_jobs_handles_terminal_restarted_fresh_and_healthy(
    dispatch_db_factory,
    monkeypatch,
) -> None:
    now = datetime.now(UTC)
    stale_updated = now - timedelta(minutes=5)
    fresh_updated = now - timedelta(seconds=5)

    terminal_job_id = uuid4()
    restarted_job_id = uuid4()
    healthy_job_id = uuid4()
    fresh_job_id = uuid4()
    crashed_marked: list[str] = []
    released_leases: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/api/flow_runs/fr-terminal":
            return httpx.Response(200, json={"id": "fr-terminal", "state_type": "FAILED"})
        if path == "/api/flow_runs/fr-fresh":
            return httpx.Response(200, json={"id": "fr-fresh", "state_type": "CRASHED"})
        if path == "/api/flow_runs/fr-restarted":
            return httpx.Response(
                200,
                json={
                    "id": "fr-restarted",
                    "state_type": "RUNNING",
                    "work_pool_name": "crawler",
                    "start_time": "2026-12-06T01:00:00Z",
                },
            )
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
        if path == "/api/work_pools/crawler/workers/filter":
            # Online worker started strictly after start_time + 60s
            return httpx.Response(
                200,
                json=[
                    {
                        "name": "crawler-new",
                        "status": "ONLINE",
                        "created": "2026-12-06T01:02:00Z",
                    }
                ],
            )
        if path == "/api/work_pools/default/workers/filter":
            # Online worker existed before start_time + 60s
            return httpx.Response(
                200,
                json=[
                    {
                        "name": "default-survivor",
                        "status": "ONLINE",
                        "created": "2026-12-06T00:50:00Z",
                    }
                ],
            )
        if path.endswith("/set_state"):
            body = json.loads(request.content.decode())
            if body["state"]["type"] == "CRASHED":
                crashed_marked.append(path)
            return httpx.Response(200, json={"status": "ACCEPT"})
        return httpx.Response(404)

    orch = PrefectOrchestrator(
        api_url="http://prefect.local/api",
        enabled=True,
        http_client=httpx.Client(transport=httpx.MockTransport(handler)),
    )
    service = CrawlJobDispatchService(prefect_orchestrator=orch)

    def _release_lease(cid: Any) -> int:
        released_leases.append(cid)
        return 1

    monkeypatch.setattr(
        "app.scraper.browser_worker_budget.get_browser_worker_budget_coordinator",
        lambda: SimpleNamespace(
            release_all_for_crawl_job_sync=_release_lease
        ),
    )

    with dispatch_db_factory() as db:
        schedule = ScrapeSchedule(
            id=cast(Any, uuid4()),
            name="Nightly",
            source_site="jobsdb",
            category_ids=["6281"],
            cron_expression="0 2 * * *",
        )
        db.add(schedule)
        db.flush()

        db.add_all(
            [
                CrawlJob(
                    id=cast(Any, terminal_job_id),
                    source_site="jobsdb",
                    trigger_type="schedule",
                    schedule_id=schedule.id,
                    status="running",
                    prefect_flow_run_id="fr-terminal",
                    request_payload={"crawl_phase": "detail", "crawl_mode": "headless"},
                    created_at=stale_updated,
                    updated_at=stale_updated,
                ),
                CrawlJob(
                    id=cast(Any, restarted_job_id),
                    source_site="ctgoodjobs",
                    trigger_type="manual",
                    status="dispatching",
                    prefect_flow_run_id="fr-restarted",
                    request_payload={"crawl_phase": "detail", "crawl_mode": "headless"},
                    created_at=stale_updated,
                    updated_at=stale_updated,
                ),
                CrawlJob(
                    id=cast(Any, healthy_job_id),
                    source_site="offertoday",
                    trigger_type="manual",
                    status="running",
                    prefect_flow_run_id="fr-healthy",
                    request_payload={"crawl_phase": "listing", "crawl_mode": "headless"},
                    created_at=stale_updated,
                    updated_at=stale_updated,
                ),
                CrawlJob(
                    id=cast(Any, fresh_job_id),
                    source_site="linkedin",
                    trigger_type="manual",
                    status="queued",
                    prefect_flow_run_id="fr-fresh",
                    request_payload={"crawl_phase": "listing", "crawl_mode": "headless"},
                    created_at=fresh_updated,
                    updated_at=fresh_updated,
                ),
            ]
        )
        db.flush()

        db.add(
            ScheduleExecution(
                id=cast(Any, uuid4()),
                schedule_id=schedule.id,
                crawl_job_id=cast(Any, terminal_job_id),
                status="running",
            )
        )
        db.add(
            CrawlJobExecution(
                id=cast(Any, uuid4()),
                crawl_job_id=cast(Any, restarted_job_id),
                generation=cast(Any, uuid4()),
                launcher_instance_id="old-worker",
                status="running",
                command=["python"],
            )
        )
        db.add(
            CrawlJobListing(
                id=cast(Any, uuid4()),
                crawl_job_id=cast(Any, restarted_job_id),
                source_site="ctgoodjobs",
                source_job_id="ct-stuck-1",
                source_url="https://www.ctgoodjobs.hk/job/ct-stuck-1",
                listing_payload={},
                last_detail_crawl_job_id=cast(Any, restarted_job_id),
                detail_status="running",
            )
        )
        db.commit()

        settled = service.reconcile_orphaned_active_jobs(db)
        assert settled == 2

        terminal_job = db.get(CrawlJob, terminal_job_id)
        restarted_job = db.get(CrawlJob, restarted_job_id)
        healthy_job = db.get(CrawlJob, healthy_job_id)
        fresh_job = db.get(CrawlJob, fresh_job_id)

        assert terminal_job.status == "failed"
        assert restarted_job.status == "failed"
        assert healthy_job.status == "running"
        assert fresh_job.status == "queued"

        assert crashed_marked == ["/api/flow_runs/fr-restarted/set_state"]
        assert set(released_leases) == {str(terminal_job_id), str(restarted_job_id)}

        sched_exec = (
            db.query(ScheduleExecution)
            .filter_by(crawl_job_id=terminal_job_id)
            .one()
        )
        assert sched_exec.status == "failed"

        exec_row = (
            db.query(CrawlJobExecution)
            .filter_by(crawl_job_id=restarted_job_id)
            .one()
        )
        assert exec_row.status == "stale"

        listing = (
            db.query(CrawlJobListing)
            .filter_by(last_detail_crawl_job_id=restarted_job_id)
            .one()
        )
        assert listing.detail_status == "pending"

        # Verify 15s throttling on board reads + startup helper wiring
        calls: list[int] = []

        def _fake_reconcile_orphaned(_db: Any) -> int:
            calls.append(1)
            return 0

        monkeypatch.setattr(
            service,
            "reconcile_orphaned_active_jobs",
            _fake_reconcile_orphaned,
        )
        service.reconcile_terminal_cancelling_jobs(db)
        service.reconcile_terminal_cancelling_jobs(db)
        assert len(calls) == 1

        called_startup: list[int] = []

        def _fake_startup_reconcile(_self: Any, _db: Any) -> int:
            called_startup.append(1)
            return 0

        monkeypatch.setattr(
            main_module,
            "SessionLocal",
            dispatch_db_factory,
        )
        monkeypatch.setattr(
            main_module.CrawlJobDispatchService,
            "reconcile_orphaned_active_jobs",
            _fake_startup_reconcile,
        )
        assert main_module.reconcile_orphaned_crawl_jobs_on_startup() == 0
        assert len(called_startup) == 1


def test_enrichment_run_service_case_short_circuit_and_dedup_filter_options() -> None:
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
        JobSourceAttributeProjection.__table__,
        JobSourceClassificationPath.__table__,
        JobSourceClassificationPathNode.__table__,
        JobRelatedJobsSnapshot.__table__,
        ManualJobEvidence.__table__,
        SocialPostJobEvidence.__table__,
        EnrichmentRun.__table__,
        EnrichmentRunItem.__table__,
    )
    Company.metadata.create_all(engine, tables=tables)
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    try:
        with factory() as db:
            co = Company(
                company_id="ai-co",
                source_site="jobsdb",
                source_company_id="ai-co",
                name="AI Co",
            )
            db.add(co)
            db.flush()

            for i in range(5):
                jid = uuid4()
                db.add(
                    Job(
                        id=cast(Any, jid),
                        job_id=f"jdb-{i}",
                        source_site="jobsdb",
                        source_job_id=f"jdb-{i}",
                        company_id=co.id,
                        title=f"Engineer {i}",
                        description="Build Python services",
                    )
                )
                db.add(
                    JobSourceAttributeProjection(
                        job_id=cast(Any, jid),
                        source_site="jobsdb",
                        evidence_hash="a" * 64,
                    )
                )
                path_id = uuid4()
                db.add(
                    JobSourceClassificationPath(
                        id=cast(Any, path_id),
                        job_id=cast(Any, jid),
                        source_site="jobsdb",
                        source_order=0,
                        path_fingerprint="c" * 64,
                        is_primary=True,
                        primary_basis="declared",
                        provenance={"source": "test"},
                    )
                )
                db.add_all(
                    [
                        JobSourceClassificationPathNode(
                            path_id=cast(Any, path_id),
                            source_site="jobsdb",
                            source_position=0,
                            native_depth=0,
                            source_classification_id="jobsdb:6281",
                            native_id="6281",
                            label="IT",
                        ),
                        JobSourceClassificationPathNode(
                            path_id=cast(Any, path_id),
                            source_site="jobsdb",
                            source_position=1,
                            native_depth=1,
                            source_classification_id="jobsdb:6282",
                            native_id="6282",
                            label="Developers",
                        ),
                    ]
                )

            manual_id = uuid4()
            db.add(
                Job(
                    id=cast(Any, manual_id),
                    job_id=f"manual-{manual_id}",
                    source_site="manual",
                    source_job_id=str(manual_id),
                    company_id=co.id,
                    title="Manual Role",
                    description="Build systems",
                )
            )
            db.add(
                ManualJobEvidence(
                    job_id=cast(Any, manual_id),
                    evidence_hash="m" * 64,
                    enriched_evidence_hash=None,
                )
            )
            db.commit()

            svc = EnrichmentRunService(db)
            compiled_sql = str(svc._pending_evidence_predicate().compile())
            assert "CASE WHEN" in compiled_sql

            raw_options = svc.get_pending_filter_options()
            # 5 identical jobsdb paths deduplicated in SQL to 1 entry + 1 manual entry = 2
            assert len(raw_options) == 2

            endpoint_payload = get_pending_filter_options_endpoint(db)
            assert [s["source_site"] for s in endpoint_payload["sources"]] == [
                "jobsdb",
                "manual",
            ]
            assert len(endpoint_payload["sources"][0]["classification_paths"]) == 1
            assert svc.get_job_queue_counts()["pending_jobs"] == 6
    finally:
        engine.dispose()


def test_db_pool_settings_and_docker_compose_limits(monkeypatch) -> None:
    monkeypatch.delenv("DB_POOL_SIZE", raising=False)
    monkeypatch.delenv("DB_MAX_OVERFLOW", raising=False)
    default_cfg = Settings()
    assert default_cfg.db_pool_size == 10
    assert default_cfg.db_max_overflow == 20

    monkeypatch.setenv("DB_POOL_SIZE", "2")
    monkeypatch.setenv("DB_MAX_OVERFLOW", "4")
    worker_cfg = Settings()
    assert worker_cfg.db_pool_size == 2
    assert worker_cfg.db_max_overflow == 4

    repo_root = Path(__file__).resolve().parents[2]
    compose_text = (repo_root / "docker-compose.yml").read_text(encoding="utf-8")
    assert compose_text.count("restart: unless-stopped") == 7
    assert "--limit ${PREFECT_CRAWLER_CONCURRENCY_LIMIT:-8}" in compose_text
    assert "--limit ${PREFECT_DEFAULT_CONCURRENCY_LIMIT:-4}" in compose_text
    assert 'DB_POOL_SIZE: "2"' in compose_text
    assert 'DB_MAX_OVERFLOW: "4"' in compose_text
