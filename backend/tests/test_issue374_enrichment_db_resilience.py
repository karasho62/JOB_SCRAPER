"""Regression tests for Issue #374: AI enrichment DB resilience, lock ordering, cancel cleanup, and bulk creation."""

from __future__ import annotations

import asyncio
from datetime import datetime
from types import SimpleNamespace
from typing import Any, cast
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, event
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import QueuePool, StaticPool

from app.database import Base
from app.job_intelligence.current_taxonomies.enrichment import CurrentSkillEnrichment
from app.models.app_runtime_settings import AppRuntimeSettings
from app.models.company import Company
from app.models.company_enrichment_run import (
    CompanyEnrichmentRun,
    CompanyEnrichmentRunItem,
)
from app.models.crawl_job import CrawlJob
from app.models.current_taxonomy import (
    CurrentJobSkillAssignment,
    CurrentJobSkillMention,
    CurrentSkillCandidate,
    CurrentTaxonomyAliasRecord,
    CurrentTaxonomyNodeRecord,
)
from app.models.enrichment_run import EnrichmentRun, EnrichmentRunItem
from app.models.job import Job
from app.models.manual_job import ManualJobEvidence
from app.models.related_jobs_snapshot import (
    JobRelatedJobsSnapshot,
    JobRelatedJobsSnapshotItem,
)
from app.models.social_hiring import SocialPostJobEvidence
from app.models.source_job_attributes import SOURCE_JOB_ATTRIBUTE_TABLES
from app.services import ai_enrichment_service as ai_enrichment_mod
from app.services.ai_enrichment_service import AIEnrichmentService
from app.services.company_enrichment_run_service import CompanyEnrichmentRunService
from app.services.enrichment_run_service import (
    EnrichmentRunService,
    _resolve_db_session_budget,
)


@compiles(PG_UUID, "sqlite")
def _compile_pg_uuid_sqlite(_type, _compiler, **_kwargs):
    return "CHAR(32)"


def _create_sqlite_factory(*, file_path=None):
    if file_path is None:
        engine = create_engine(
            "sqlite:///:memory:",
            connect_args={"check_same_thread": False},
            poolclass=StaticPool,
        )
    else:
        engine = create_engine(
            f"sqlite:///{file_path}",
            connect_args={"check_same_thread": False, "timeout": 30},
        )
    Base.metadata.create_all(
        engine,
        tables=(
            AppRuntimeSettings.__table__,
            Company.__table__,
            Job.__table__,
            ManualJobEvidence.__table__,
            SocialPostJobEvidence.__table__,
            *SOURCE_JOB_ATTRIBUTE_TABLES,
            CurrentTaxonomyNodeRecord.__table__,
            CurrentTaxonomyAliasRecord.__table__,
            CurrentJobSkillAssignment.__table__,
            CurrentSkillCandidate.__table__,
            CurrentJobSkillMention.__table__,
            JobRelatedJobsSnapshot.__table__,
            JobRelatedJobsSnapshotItem.__table__,
            CrawlJob.__table__,
            EnrichmentRun.__table__,
            EnrichmentRunItem.__table__,
            CompanyEnrichmentRun.__table__,
            CompanyEnrichmentRunItem.__table__,
        ),
    )
    return engine, sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)


def _seed_manual_jobs(db, count: int) -> tuple[Company, list[Job]]:
    suffix = uuid4().hex[:8]
    company = Company(
        company_id=f"resilience-co-{suffix}",
        source_site="manual",
        source_company_id=f"resilience-co-{suffix}",
        name="Resilience Corp",
    )
    db.add(company)
    db.flush()
    if db.query(AppRuntimeSettings).first() is None:
        db.add(AppRuntimeSettings(ai_enrichment_run_concurrency=8))
    db.flush()

    jobs: list[Job] = []
    for idx in range(count):
        job = Job(
            id=cast(Any, uuid4()),
            job_id=f"manual-res-{suffix}-{idx}",
            source_site="manual",
            source_job_id=f"manual-res-{suffix}-{idx}",
            title=f"Platform Engineer {idx}",
            description="Build distributed Python services with FastAPI and Postgres.",
            company_id=company.id,
        )
        db.add(job)
        db.flush()
        db.add(
            ManualJobEvidence(
                job_id=job.id,
                evidence_hash=f"{idx:064d}",
                operator_authored_fields=["title", "description"],
            )
        )
        jobs.append(job)
    db.flush()
    return company, jobs


def test_resolve_db_session_budget_protects_small_worker_queue_pool():
    small_pool = QueuePool(lambda: None, pool_size=2, max_overflow=4)
    fake_bind = SimpleNamespace(pool=small_pool)
    assert _resolve_db_session_budget(fake_bind, 10) == 3

    large_pool = QueuePool(lambda: None, pool_size=10, max_overflow=20)
    assert _resolve_db_session_budget(SimpleNamespace(pool=large_pool), 10) == 10
    assert _resolve_db_session_budget(SimpleNamespace(pool=None), 10) == 10


def test_finalize_and_reconcile_clear_lingering_running_items_on_terminal_runs():
    engine, factory = _create_sqlite_factory()
    try:
        with factory() as db:
            _co, jobs = _seed_manual_jobs(db, 3)
            run = EnrichmentRun(
                id="cancelled-with-lingering-running",
                source_type="manual_pending",
                status="cancelled",
                job_ids=[str(j.id) for j in jobs],
                total_items=3,
                pending_items=0,
                completed_items=1,
                failed_items=0,
                cancelled_items=0,
                excluded_items=0,
                started_at=datetime(2026, 12, 6, 9, 0, 0),
                completed_at=datetime(2026, 12, 6, 9, 23, 15),
            )
            db.add(run)
            db.flush()
            db.add_all(
                [
                    EnrichmentRunItem(
                        run_id=run.id,
                        job_id=jobs[0].id,
                        position=0,
                        status="completed",
                        completed_at=datetime(2026, 12, 6, 9, 5, 0),
                    ),
                    EnrichmentRunItem(
                        run_id=run.id,
                        job_id=jobs[1].id,
                        position=1,
                        status="running",
                        started_at=datetime(2026, 12, 6, 9, 6, 0),
                    ),
                    EnrichmentRunItem(
                        run_id=run.id,
                        job_id=jobs[2].id,
                        position=2,
                        status="pending",
                    ),
                ]
            )
            db.commit()

        with factory() as db:
            service = EnrichmentRunService(db)
            settled = service.reconcile_terminal_stopping_runs()
            assert settled == 1

            refreshed = service.get_run("cancelled-with-lingering-running")
            assert refreshed is not None
            assert refreshed.status == "cancelled"
            assert refreshed.pending_items == 0
            assert refreshed.completed_items == 1
            assert refreshed.cancelled_items == 2
            statuses = [item.status for item in service.list_run_items(refreshed.id)]
            assert statuses == ["completed", "cancelled", "cancelled"]

        with factory() as db:
            _co, jobs2 = _seed_manual_jobs(db, 2)
            run2 = EnrichmentRun(
                id="running-with-unsettled-item",
                source_type="manual_pending",
                status="running",
                job_ids=[str(j.id) for j in jobs2],
                total_items=2,
                pending_items=1,
                completed_items=1,
                failed_items=0,
                cancelled_items=0,
                excluded_items=0,
                started_at=datetime(2026, 12, 18, 1, 0, 0),
            )
            db.add(run2)
            db.flush()
            db.add_all(
                [
                    EnrichmentRunItem(
                        run_id=run2.id,
                        job_id=jobs2[0].id,
                        position=0,
                        status="completed",
                        completed_at=datetime(2026, 12, 18, 1, 1, 0),
                    ),
                    EnrichmentRunItem(
                        run_id=run2.id,
                        job_id=jobs2[1].id,
                        position=1,
                        status="running",
                        started_at=datetime(2026, 12, 18, 1, 2, 0),
                    ),
                ]
            )
            db.commit()

        with factory() as db:
            finalized = EnrichmentRunService(db)._finalize_execution(
                "running-with-unsettled-item"
            )
            assert finalized.status == "completed_with_failures"
            assert finalized.pending_items == 0
            assert finalized.completed_items == 1
            assert finalized.failed_items == 1
            item_statuses = [
                item.status
                for item in EnrichmentRunService(db).list_run_items(finalized.id)
            ]
            assert item_statuses == ["completed", "failed"]
    finally:
        engine.dispose()


def test_skill_candidate_upsert_and_metrics_use_deterministic_key_order_without_n_plus_1():
    engine, factory = _create_sqlite_factory()
    statements: list[str] = []

    def capture(_conn, _cursor, statement, _params, _context, _many):
        statements.append(statement)

    try:
        with factory() as db:
            _co, jobs = _seed_manual_jobs(db, 2)
            db.commit()

            event.listen(engine, "before_cursor_execute", capture)
            try:
                enrichment = CurrentSkillEnrichment(db)
                enrichment.replace_job_skills(
                    job_id=jobs[0].id,
                    extracted_skills=[
                        {"name": "ZetaTool", "disposition": "unresolved"},
                        {"name": "AlphaTool", "disposition": "unresolved"},
                        {"name": "MidTool", "disposition": "unresolved"},
                    ],
                    confidence=0.8,
                    provenance={"method": "test"},
                )
                db.commit()
            finally:
                event.remove(engine, "before_cursor_execute", capture)

            candidate_lock_queries = [
                sql
                for sql in statements
                if "FROM current_skill_candidates" in sql
                and "ORDER BY current_skill_candidates.normalized_key ASC" in sql
            ]
            assert len(candidate_lock_queries) == 2

            metric_group_queries = [
                sql
                for sql in statements
                if "FROM current_job_skill_mentions" in sql
                and "GROUP BY current_job_skill_mentions.candidate_id" in sql
            ]
            assert len(metric_group_queries) == 1

            # Reverse order on second job updates counts cleanly
            enrichment.replace_job_skills(
                job_id=jobs[1].id,
                extracted_skills=[
                    {"name": "MidTool", "disposition": "unresolved"},
                    {"name": "AlphaTool", "disposition": "unresolved"},
                ],
                confidence=0.9,
                provenance={"method": "test"},
            )
            db.commit()

            by_key = {
                row.normalized_key: (row.occurrence_count, row.distinct_job_count)
                for row in db.query(CurrentSkillCandidate).all()
            }
            assert by_key == {
                "alphatool": (2, 2),
                "midtool": (2, 2),
                "zetatool": (1, 1),
            }
    finally:
        engine.dispose()


@pytest.mark.asyncio
async def test_execute_run_bounds_db_sessions_below_pool_limit_and_retries_deadlocks(
    monkeypatch, tmp_path
):
    engine, factory = _create_sqlite_factory(file_path=tmp_path / "resilience.db")
    try:
        with factory() as db:
            db.add(AppRuntimeSettings(ai_enrichment_run_concurrency=6))
            _co, jobs = _seed_manual_jobs(db, 6)
            db.commit()
            run = EnrichmentRunService(db).create_manual_pending_run(limit=6)
            db.commit()
            assert run is not None
            run_id = run.id
            job_ids = [j.id for j in jobs]

        # Track concurrent active sessions against a simulated 2+4=6 QueuePool budget (=3)
        active_sessions = 0
        max_active_sessions = 0
        in_flight_llm = 0
        max_in_flight_llm = 0
        all_llm_entered = asyncio.Event()
        publish_attempts: dict[str, int] = {}

        class BoundedFactory:
            kw = {"bind": SimpleNamespace(pool=QueuePool(lambda: None, pool_size=2, max_overflow=4))}

            def __call__(self):
                nonlocal active_sessions, max_active_sessions
                active_sessions += 1
                max_active_sessions = max(max_active_sessions, active_sessions)
                session = factory()
                orig_close = session.close

                def tracked_close():
                    nonlocal active_sessions
                    active_sessions -= 1
                    return orig_close()

                session.close = tracked_close
                return session

        class ConcurrentExtractor:
            llm = None

            async def extract_with_runtime(self, **_inputs):
                nonlocal in_flight_llm, max_in_flight_llm
                in_flight_llm += 1
                max_in_flight_llm = max(max_in_flight_llm, in_flight_llm)
                if max_in_flight_llm >= 4:
                    all_llm_entered.set()
                try:
                    try:
                        await asyncio.wait_for(all_llm_entered.wait(), timeout=2.0)
                    except TimeoutError:
                        pass
                finally:
                    in_flight_llm -= 1
                return SimpleNamespace(
                    insight={
                        "summary": "Platform role building Python APIs.",
                        "skills": [{"name": "LangChain", "disposition": "unresolved"}],
                        "experience": {
                            "experience_level": "mid_level",
                            "experience_min_years": 2,
                            "experience_max_years": None,
                            "summary": "2+ years",
                            "evidence": ["2+ years"],
                        },
                        "related_jobs": [],
                        "confidence": 0.9,
                    },
                    runtime_status={"active_provider": "mock", "active_model": "mock"},
                )

        monkeypatch.setattr(ai_enrichment_mod, "SessionLocal", BoundedFactory())
        monkeypatch.setattr(
            "app.services.ai_enrichment_service.JobRecommendationService.recommend_for_job",
            lambda *_args, **_kwargs: [],
        )
        monkeypatch.setattr(
            "app.ai.llm_client.resolve_current_llm_runtime",
            lambda _scope="jobs": (object(), {"active_provider": "mock", "active_model": "mock"}),
        )

        service = AIEnrichmentService()
        service.insight_extractor = ConcurrentExtractor()
        orig_publish = service._publish_job

        def flaky_publish(job, db, results, enrichment_input, inputs, insight, llm_status, **kwargs):
            key = str(job.id)
            publish_attempts[key] = publish_attempts.get(key, 0) + 1
            if key == str(job_ids[0]) and publish_attempts[key] == 1:
                raise OperationalError(
                    "UPDATE current_skill_candidates",
                    {},
                    SimpleNamespace(pgcode="40P01"),
                )
            return orig_publish(
                job, db, results, enrichment_input, inputs, insight, llm_status, **kwargs
            )

        monkeypatch.setattr(service, "_publish_job", flaky_publish)

        with factory() as db:
            finalized = await EnrichmentRunService(db).execute_run(
                run_id, enrichment_service=service
            )

        assert finalized.status == "completed"
        assert finalized.completed_items == 6
        assert finalized.failed_items == 0
        # DB sessions bounded to 3 while >3 LLM requests ran concurrently
        assert max_active_sessions <= 3
        assert max_in_flight_llm >= 4
        assert publish_attempts[str(job_ids[0])] == 2
    finally:
        engine.dispose()


def test_create_manual_pending_run_uses_lightweight_projection_and_bulk_inserts():
    engine, factory = _create_sqlite_factory()
    statements: list[str] = []

    def capture(_conn, _cursor, statement, _params, _context, _many):
        statements.append(statement)

    try:
        with factory() as db:
            _co, jobs = _seed_manual_jobs(db, 120)
            db.commit()

        with factory() as db:
            event.listen(engine, "before_cursor_execute", capture)
            try:
                run = EnrichmentRunService(db).create_manual_pending_run(limit=120)
                db.commit()
            finally:
                event.remove(engine, "before_cursor_execute", capture)

            assert run is not None
            assert run.total_items == 120
            assert run.pending_items == 120
            assert len(run.items) == 120
            assert [item.job_id for item in run.items] == [j.id for j in jobs]

            # Must not fetch full Job.description or Job.raw_data blobs during run selection
            selection_queries = [
                sql
                for sql in statements
                if "FROM jobs" in sql and "ORDER BY jobs.created_at ASC" in sql
            ]
            assert len(selection_queries) == 1
            assert "jobs.raw_data" not in selection_queries[0]
            # Must use bulk insert rather than 120 separate INSERT statements
            item_inserts = [
                sql for sql in statements if "INSERT INTO enrichment_run_items" in sql
            ]
            assert len(item_inserts) == 1
    finally:
        engine.dispose()


@pytest.mark.asyncio
async def test_abort_run_exception_propagates_through_builtin_job_and_company_runs():
    engine, factory = _create_sqlite_factory()
    try:
        with factory() as db:
            co, jobs = _seed_manual_jobs(db, 1)
            run = EnrichmentRunService(db).create_manual_pending_run(limit=1)
            comp_run = CompanyEnrichmentRunService(db).create_pending_run(
                requested_limit=1
            )
            db.commit()
            assert run is not None and comp_run is not None
            job_run_id = run.id
            comp_run_id = comp_run.id
            company_id = co.id

        class AbortError(RuntimeError):
            abort_run = True

        class AbortCompanyService:
            async def enrich_company_id(self, _cid, **_kwargs):
                raise AbortError("403 PermissionDeniedError")

        with factory() as db:
            failed = await CompanyEnrichmentRunService(db).execute_run(
                comp_run_id, enrichment_service=AbortCompanyService()
            )
            assert failed.status == "failed"
            assert failed.failed_items == 1

        class AbortExtractor:
            llm = None

            async def extract_with_runtime(self, **_kwargs):
                raise AbortError("403 PermissionDeniedError")

        svc = AIEnrichmentService()
        svc.insight_extractor = AbortExtractor()
        orig_session_local = ai_enrichment_mod.SessionLocal
        ai_enrichment_mod.SessionLocal = factory
        try:
            with factory() as db:
                with pytest.raises(AbortError):
                    await EnrichmentRunService(db).execute_run(
                        job_run_id, enrichment_service=svc
                    )
            with factory() as db:
                settled = db.get(EnrichmentRun, job_run_id)
                assert settled is not None
                assert settled.status == "failed"
                assert settled.failed_items == 1
                assert db.get(Company, company_id) is not None
        finally:
            ai_enrichment_mod.SessionLocal = orig_session_local
    finally:
        engine.dispose()
