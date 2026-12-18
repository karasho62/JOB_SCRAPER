from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any, cast
from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest
from sqlalchemy import create_engine, event
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.api import ai as ai_api
from app.database import Base, get_db
from app.models import (
    CanonicalEmployer,
    Company,
    CompanyIndustry,
    CrawlJob,
    EnrichmentRun,
    EnrichmentRunItem,
    Job,
    ManualJobEvidence,
)
from app.models.related_jobs_snapshot import JobRelatedJobsSnapshot
from app.models.social_hiring import SocialHiringPost, SocialPostJobEvidence
from app.models.source_job_attributes import JobSourceAttributeProjection
from app.services.enrichment_run_service import EnrichmentRunService


def _make_sqlite_factory():
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )

    @event.listens_for(engine, "connect")
    def _enable_fk(dbapi_connection, _record):
        cursor = dbapi_connection.cursor()
        cursor.execute("PRAGMA foreign_keys=ON")
        cursor.close()

    Base.metadata.create_all(
        engine,
        tables=[
            CompanyIndustry.__table__,
            CanonicalEmployer.__table__,
            Company.__table__,
            CrawlJob.__table__,
            Job.__table__,
            ManualJobEvidence.__table__,
            SocialHiringPost.__table__,
            SocialPostJobEvidence.__table__,
            JobSourceAttributeProjection.__table__,
            JobRelatedJobsSnapshot.__table__,
            EnrichmentRun.__table__,
            EnrichmentRunItem.__table__,
        ],
    )
    return engine, sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)


def _seed_manual_job(db, company_id, *, idx: int, enriched: bool = False, deleted: bool = False) -> Job:
    now = datetime(2026, 12, 1, 10, 0) + timedelta(minutes=idx)
    digest = f"{idx:064x}"
    job = Job(
        job_id=f"manual:diag-{idx}",
        source_site="manual",
        source_job_id=f"manual:diag-{idx}",
        company_id=company_id,
        title=f"Diagnostic Job {idx}",
        description="Build resilient FastAPI services.",
        ai_enriched_at=now if enriched else None,
        is_deleted=deleted,
        created_at=now,
    )
    db.add(job)
    db.flush()
    db.add(
        ManualJobEvidence(
            job_id=job.id,
            evidence_hash=digest,
            enriched_evidence_hash=digest if enriched else None,
            operator_authored_fields=["title", "description"],
        )
    )
    return job


def test_retry_failed_skips_already_enriched_deleted_and_reserved_jobs() -> None:
    engine, factory = _make_sqlite_factory()
    try:
        with factory() as db:
            company = Company(
                company_id="manual:diag-co",
                source_site="manual",
                source_company_id="manual:diag-co",
                name="Diag Co",
            )
            db.add(company)
            db.flush()

            job_eligible = _seed_manual_job(db, company.id, idx=1)
            job_enriched = _seed_manual_job(db, company.id, idx=2, enriched=True)
            job_deleted = _seed_manual_job(db, company.id, idx=3, deleted=True)
            job_reserved = _seed_manual_job(db, company.id, idx=4)
            db.flush()

            failed_run = EnrichmentRun(
                id="run-old-failed",
                source_type="manual_pending",
                status="failed",
                job_ids=[
                    str(job_eligible.id),
                    str(job_enriched.id),
                    str(job_deleted.id),
                    str(job_reserved.id),
                ],
                total_items=4,
                pending_items=0,
                failed_items=4,
            )
            db.add(failed_run)
            db.flush()
            for pos, jid in enumerate(
                [job_eligible.id, job_enriched.id, job_deleted.id, job_reserved.id]
            ):
                db.add(
                    EnrichmentRunItem(
                        run_id=failed_run.id,
                        job_id=cast(Any, jid),
                        position=pos,
                        status="failed",
                        error_message="Provider timeout",
                    )
                )

            waiting_run = EnrichmentRun(
                id="run-waiting-reserved",
                source_type="crawl_auto",
                status="waiting",
                job_ids=[str(job_reserved.id)],
                total_items=1,
                pending_items=1,
            )
            db.add(waiting_run)
            db.flush()
            db.add(
                EnrichmentRunItem(
                    run_id=waiting_run.id,
                    job_id=cast(Any, job_reserved.id),
                    position=0,
                    status="pending",
                )
            )

            resolved_only_run = EnrichmentRun(
                id="run-already-resolved",
                source_type="manual_pending",
                status="failed",
                job_ids=[str(job_enriched.id), str(job_deleted.id)],
                total_items=2,
                pending_items=0,
                failed_items=2,
            )
            db.add(resolved_only_run)
            db.flush()
            for pos, jid in enumerate([job_enriched.id, job_deleted.id]):
                db.add(
                    EnrichmentRunItem(
                        run_id=resolved_only_run.id,
                        job_id=cast(Any, jid),
                        position=pos,
                        status="failed",
                        error_message="Transient error",
                    )
                )
            db.commit()

            assert failed_run.id is not None
            assert resolved_only_run.id is not None
            service = EnrichmentRunService(db)
            retry_run = service.create_retry_run_from_failed_items(failed_run.id)
            assert retry_run is not None
            assert retry_run.source_type == "retry_failed"
            assert retry_run.job_ids == [str(job_eligible.id)]
            assert retry_run.total_items == 1

            db.rollback()
            with pytest.raises(ValueError, match="no remaining eligible failed items"):
                service.create_retry_run_from_failed_items(resolved_only_run.id)
    finally:
        engine.dispose()


def test_list_runs_supports_comma_separated_failure_statuses() -> None:
    engine, factory = _make_sqlite_factory()
    try:
        base = datetime(2026, 12, 1, 10, 0)
        with factory() as db:
            db.add_all(
                [
                    EnrichmentRun(
                        id="run-ok",
                        source_type="manual_pending",
                        status="completed",
                        job_ids=[],
                        total_items=1,
                        pending_items=0,
                        completed_items=1,
                        created_at=base + timedelta(minutes=3),
                    ),
                    EnrichmentRun(
                        id="run-partial",
                        source_type="manual_pending",
                        status="completed_with_failures",
                        job_ids=[],
                        total_items=2,
                        pending_items=0,
                        completed_items=1,
                        failed_items=1,
                        created_at=base + timedelta(minutes=2),
                    ),
                    EnrichmentRun(
                        id="run-failed",
                        source_type="manual_pending",
                        status="failed",
                        job_ids=[],
                        total_items=2,
                        pending_items=0,
                        failed_items=2,
                        created_at=base + timedelta(minutes=1),
                    ),
                ]
            )
            db.commit()

            runs = EnrichmentRunService(db).list_runs(status="failed,completed_with_failures")
            assert [r.id for r in runs] == ["run-partial", "run-failed"]

        app = FastAPI()
        app.include_router(ai_api.router)

        def override_db():
            with factory() as session:
                yield session

        app.dependency_overrides[get_db] = override_db
        with TestClient(app) as client:
            resp = client.get("/api/ai/runs?status=failed,completed_with_failures&limit=50")
            assert resp.status_code == 200, resp.text
            assert [r["id"] for r in resp.json()["runs"]] == ["run-partial", "run-failed"]
    finally:
        engine.dispose()
