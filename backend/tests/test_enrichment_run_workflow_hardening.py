"""Regression tests for enrichment_run_service, enrichment_batch_items, and enrichment_flows."""

from __future__ import annotations

import asyncio
from datetime import timedelta
from typing import Any, cast
from uuid import UUID

import pytest
from sqlalchemy import create_engine
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.ai.batch_adapter import BatchPollStatus
from app.ai.gateway import LLMUpstreamError
from app.database import Base
from app.models.app_runtime_settings import AppRuntimeSettings
from app.models.company import Company
from app.models.crawl_job import CrawlJob
from app.models.enrichment_run import EnrichmentRun, EnrichmentRunItem
from app.models.job import Job
from app.models.manual_job import ManualJobEvidence
from app.models.social_hiring import SocialPostJobEvidence
from app.models.source_job_attributes import SOURCE_JOB_ATTRIBUTE_TABLES
from app.services.ai_enrichment_service import AIEnrichmentService
from app.services.enrichment_run_service import (
    ORPHANED_STOPPING_GRACE_SECONDS,
    EnrichmentRunService,
    _run_sync_with_db_retry,
)
from app.utils.time import utc_now_naive
from app.workflows import enrichment_flows
from app.workflows.enrichment_batch_items import publish_job_batch_entry


def _make_sqlite_factory():
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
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
            CrawlJob.__table__,
            EnrichmentRun.__table__,
            EnrichmentRunItem.__table__,
        ),
    )
    return engine, sessionmaker(bind=engine)


def _seed_company_and_jobs(db, count: int = 2) -> list[Job]:
    company = Company(
        company_id="resilience-corp",
        source_site="manual",
        source_company_id="resilience-corp",
        name="Resilience Corp",
    )
    db.add(company)
    if db.query(AppRuntimeSettings).first() is None:
        db.add(AppRuntimeSettings(ai_enrichment_run_concurrency=2))
    db.flush()
    jobs: list[Job] = []
    for idx in range(count):
        job = Job(
            job_id=f"resilience-job-{idx}",
            source_site="manual",
            source_job_id=f"resilience-job-{idx}",
            title=f"Platform Engineer {idx}",
            company_id=company.id,
            description="Requires 4-6 years of Python and PostgreSQL experience.",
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
    return jobs


def test_reconcile_settles_stale_unattached_stopping_run_but_preserves_fresh() -> None:
    engine, factory = _make_sqlite_factory()
    try:
        now = utc_now_naive()
        with factory() as db:
            jobs = _seed_company_and_jobs(db, count=2)
            fresh_run = EnrichmentRun(
                id="stopping-fresh-no-flow",
                source_type="manual",
                status="stopping",
                prefect_flow_run_id=None,
                stop_requested_at=now - timedelta(seconds=10),
                job_ids=[str(jobs[0].id)],
                total_items=1,
                pending_items=1,
            )
            db.add(fresh_run)
            db.add(
                EnrichmentRunItem(
                    run_id=fresh_run.id, job_id=cast(Any, jobs[0].id), position=0, status="running"
                )
            )
            db.commit()

            assert fresh_run.id is not None
            service = EnrichmentRunService(db)
            assert service.reconcile_terminal_stopping_runs() == 0
            fetched_fresh = service.get_run(fresh_run.id)
            assert fetched_fresh is not None
            assert fetched_fresh.status == "stopping"

            # Age past grace period -> reconciled & unblocks active slot
            fresh_run.stop_requested_at = now - timedelta(
                seconds=ORPHANED_STOPPING_GRACE_SECONDS + 5
            )
            db.commit()

            assert service.reconcile_terminal_stopping_runs() == 1
            settled = service.get_run(fresh_run.id)
            assert settled is not None
            assert settled.status == "cancelled"
            assert settled.cancelled_items == 1
            assert settled.pending_items == 0
            service._require_active_slot()
    finally:
        engine.dispose()


@pytest.mark.asyncio
async def test_run_sync_with_db_retry_rolls_back_on_non_retryable_failure() -> None:
    rollbacks = 0

    def fail():
        raise ValueError("non-retryable error")

    def rollback():
        nonlocal rollbacks
        rollbacks += 1

    with pytest.raises(ValueError, match="non-retryable"):
        await _run_sync_with_db_retry(fail, rollback_fn=rollback)

    assert rollbacks == 1


@pytest.mark.asyncio
async def test_execute_run_shielded_cancel_completes_under_repeated_cancellation(
    monkeypatch,
) -> None:
    engine, factory = _make_sqlite_factory()
    try:
        with factory() as db:
            jobs = _seed_company_and_jobs(db, count=1)
            run = EnrichmentRun(
                id="run-repeated-cancel",
                source_type="manual",
                status="pending",
                job_ids=[str(jobs[0].id)],
                total_items=1,
                pending_items=1,
            )
            db.add(run)
            db.add(
                EnrichmentRunItem(
                    run_id=run.id, job_id=cast(Any, jobs[0].id), position=0, status="pending"
                )
            )
            db.commit()

        entered = asyncio.Event()

        class BlockingProvider:
            async def enrich_job_id(self, _job_id):
                entered.set()
                await asyncio.Event().wait()

        orig_handle = EnrichmentRunService._handle_cancelled_execution
        cancel_attempts = 0
        retry_sleeping = asyncio.Event()

        def flaky_once_handle(self, run_id: str) -> None:
            nonlocal cancel_attempts
            cancel_attempts += 1
            if cancel_attempts == 1:
                retry_sleeping.set()
                raise OperationalError("stmt", {}, Exception("database is locked"))
            orig_handle(self, run_id)

        monkeypatch.setattr(
            EnrichmentRunService, "_handle_cancelled_execution", flaky_once_handle
        )

        with factory() as db:
            task = asyncio.create_task(
                EnrichmentRunService(db).execute_run(
                    "run-repeated-cancel", BlockingProvider()
                )
            )
            await asyncio.wait_for(entered.wait(), timeout=2)
            with factory() as stop_db:
                EnrichmentRunService(stop_db).request_stop("run-repeated-cancel")
                stop_db.commit()

            task.cancel()
            await asyncio.wait_for(retry_sleeping.wait(), timeout=2)
            # Deliver a second cancellation while _handle_cancelled_execution retries
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

        with factory() as verify_db:
            settled = verify_db.get(EnrichmentRun, "run-repeated-cancel")
            assert settled is not None
            assert settled.status == "cancelled"
            assert settled.cancelled_items == 1
    finally:
        engine.dispose()


def test_publish_job_batch_entry_repairs_experience_bounds_and_rolls_back_on_miss() -> None:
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
    try:
        with factory() as db:
            company = Company(
                company_id="batch-repair-corp",
                source_site="manual",
                source_company_id="batch-repair-corp",
                name="Batch Repair Corp",
            )
            db.add(company)
            db.flush()
            job = Job(
                job_id="batch-repair-job-1",
                source_site="manual",
                source_job_id="batch-repair-job-1",
                title="Platform Engineer",
                company_id=company.id,
                description="Requires 4-6 years of Python and PostgreSQL experience.",
            )
            db.add(job)
            db.flush()
            job_id = job.id
            db.commit()

        with factory() as db:
            # Missing job rolls back cleanly without raising
            ok_miss, status_miss, err_miss = publish_job_batch_entry(
                resolved_factory=lambda: db,
                ai_service=AIEnrichmentService(),
                job_id=UUID("00000000-0000-0000-0000-000000000000"),
                parsed_output={
                    "summary": "Backend role",
                    "skills": [],
                    "experience": {
                        "experience_level": "senior_level",
                        "experience_min_years": 5,
                        "experience_max_years": None,
                        "summary": "Senior",
                        "evidence": ["Senior"],
                    },
                    "related_jobs": [],
                    "confidence": 0.9,
                },
                llm_status={},
            )
            assert ok_miss is False
            assert status_miss == "failed"
            assert "not found" in (err_miss or "").lower()

            ok, status, err = publish_job_batch_entry(
                resolved_factory=lambda: db,
                ai_service=AIEnrichmentService(),
                job_id=job_id,
                parsed_output={
                    "summary": "Backend role",
                    "skills": [],
                    "experience": {
                        "experience_level": "senior_level",
                        "experience_min_years": None,
                        "experience_max_years": None,
                        "summary": "Senior Python",
                        "evidence": ["4-6 years"],
                    },
                    "related_jobs": [],
                    "confidence": 0.9,
                },
                llm_status={},
            )
            assert ok is True, err
            assert status == "completed"

        with factory() as verify_db:
            updated = verify_db.get(Job, job_id)
            assert updated is not None
            assert updated.experience_level == "senior_level"
            assert updated.experience_min_years == 4
            assert updated.experience_max_years == 6
    finally:
        engine.dispose()


@pytest.mark.asyncio
async def test_poll_batch_settles_terminal_non_retryable_upstream_error_and_preserves_transient(
    monkeypatch,
) -> None:
    engine, factory = _make_sqlite_factory()
    try:
        with factory() as db:
            jobs = _seed_company_and_jobs(db, count=2)
            bad_run = EnrichmentRun(
                id="batch-run-403",
                source_type="manual",
                status="running",
                execution_mode="batch",
                provider_batch_id="batches/bad-403",
                job_ids=[str(jobs[0].id)],
                total_items=1,
                pending_items=1,
            )
            transient_run = EnrichmentRun(
                id="batch-run-503",
                source_type="manual",
                status="running",
                execution_mode="batch",
                provider_batch_id="batches/transient-503",
                job_ids=[str(jobs[1].id)],
                total_items=1,
                pending_items=1,
            )
            db.add_all([bad_run, transient_run])
            db.add_all(
                [
                    EnrichmentRunItem(
                        run_id=bad_run.id, job_id=cast(Any, jobs[0].id), position=0, status="pending"
                    ),
                    EnrichmentRunItem(
                        run_id=transient_run.id,
                        job_id=cast(Any, jobs[1].id),
                        position=0,
                        status="pending",
                    ),
                ]
            )
            db.commit()

        class _MixedPollAdapter:
            provider_name = "gemini"
            model = "gemini-2.5-flash"

            async def poll_batch(self, batch_id: str) -> BatchPollStatus:
                if batch_id == "batches/bad-403":
                    raise LLMUpstreamError(
                        "gemini batch poll failed with status 403",
                        provider_name="gemini",
                        retryable=False,
                        status_code=403,
                        abort_run=True,
                    )
                raise LLMUpstreamError(
                    "gemini batch poll failed with status 503",
                    provider_name="gemini",
                    retryable=True,
                    status_code=503,
                )

        monkeypatch.setattr(
            enrichment_flows,
            "sync_meilisearch_task",
            lambda job_ids, **_kw: {"synced_count": len(job_ids), "job_ids": list(job_ids)},
        )

        with pytest.raises(LLMUpstreamError, match="403"):
            await enrichment_flows.poll_batch_enrichment_runs_flow.fn(
                session_factory=factory,
                batch_adapter=_MixedPollAdapter(),
            )

        with factory() as verify_db:
            settled_bad = verify_db.get(EnrichmentRun, "batch-run-403")
            still_running = verify_db.get(EnrichmentRun, "batch-run-503")
            assert settled_bad is not None and settled_bad.status == "failed"
            bad_item = (
                verify_db.query(EnrichmentRunItem)
                .filter_by(run_id="batch-run-403")
                .one()
            )
            assert bad_item.status == "failed"
            assert bad_item.started_at is not None
            assert bad_item.completed_at is not None
            assert still_running is not None and still_running.status == "running"
    finally:
        engine.dispose()
