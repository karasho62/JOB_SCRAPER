"""Regression tests for Issue #357/#39 Alembic 0016 indexes and persisted input hash."""

from __future__ import annotations

import io
from datetime import UTC, datetime
from uuid import uuid4

from sqlalchemy import create_engine
from sqlalchemy.dialects import postgresql
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from alembic import command
from app.database import Base
from app.models import (
    Company,
    EnrichmentRun,
    EnrichmentRunItem,
    Job,
    JobSourceAttributeProjection,
    ManualJobEvidence,
)
from app.models.related_jobs_snapshot import JobRelatedJobsSnapshot
from app.services.enrichment_run_service import EnrichmentRunService
from scripts.migrate_db import build_alembic_config


@compiles(PG_UUID, "sqlite")
def _compile_pg_uuid_sqlite(_type, _compiler, **_kwargs):
    return "CHAR(32)"


def _create_sqlite_factory():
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
            ManualJobEvidence.__table__,
            JobSourceAttributeProjection.__table__,
            JobRelatedJobsSnapshot.__table__,
            EnrichmentRun.__table__,
            EnrichmentRunItem.__table__,
        ),
    )
    return engine, sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)


def test_pending_evidence_predicate_short_circuits_with_persisted_hash():
    engine, factory = _create_sqlite_factory()
    try:
        with factory() as db:
            company = Company(
                company_id="perf-357-co",
                source_site="jobsdb",
                source_company_id="perf-357-co",
                name="Perf Co",
            )
            db.add(company)
            db.flush()

            matched_job = Job(
                id=uuid4(),
                job_id="perf-matched",
                source_site="jobsdb",
                source_job_id="perf-matched",
                company_id=company.id,
                title="Engineer",
                description="Current description",
                ai_enriched_at=datetime.now(UTC),
                source_enrichment_input_hash="1" * 64,
            )
            stale_job = Job(
                id=uuid4(),
                job_id="perf-stale",
                source_site="jobsdb",
                source_job_id="perf-stale",
                company_id=company.id,
                title="Senior Engineer",
                description="Updated description",
                ai_enriched_at=datetime.now(UTC),
                source_enrichment_input_hash="2" * 64,
            )
            fallback_job = Job(
                id=uuid4(),
                job_id="perf-fallback",
                source_site="jobsdb",
                source_job_id="perf-fallback",
                company_id=company.id,
                title="Legacy Row",
                description="No stored hash yet",
                ai_enriched_at=datetime.now(UTC),
                source_enrichment_input_hash=None,
            )
            db.add_all([matched_job, stale_job, fallback_job])
            db.flush()

            for row, snap_hash in (
                (matched_job, "1" * 64),
                (stale_job, "1" * 64),
                (fallback_job, "3" * 64),
            ):
                db.add(
                    JobSourceAttributeProjection(
                        job_id=row.id,
                        source_site="jobsdb",
                        evidence_hash="3" * 64,
                    )
                )
                db.add(
                    JobRelatedJobsSnapshot(
                        source_job_id=row.id,
                        source_evidence_hash=snap_hash,
                        model_provenance={},
                    )
                )
            db.commit()

            service = EnrichmentRunService(db)
            counts = service.get_job_queue_counts()
            # Only stale_job has mismatched hash; matched_job & fallback_job match
            assert counts["total_jobs"] == 3
            assert counts["enriched_jobs"] == 3
            assert counts["pending_jobs"] == 1

            pending_rows = service._select_pending_job_summaries(filters=None, limit=None)
            assert [row.id for row in pending_rows] == [stale_job.id]

            # Compiled PostgreSQL SQL must wrap source_enrichment_input_hash in COALESCE
            pg_sql = str(
                service._job_queue_counts_query()
                .statement.compile(dialect=postgresql.dialect())
            )
            assert "coalesce(jobs.source_enrichment_input_hash," in pg_sql.lower()
    finally:
        engine.dispose()


def test_migration_0016_offline_sql_contains_indexes_backfill_triggers_and_downgrade():
    upgrade_buf = io.StringIO()
    command.upgrade(
        build_alembic_config(
            database_url="postgresql://admin:dev_password@localhost:5432/jobsdb",
            output_buffer=upgrade_buf,
        ),
        "0016_ai_pending_perf_indexes",
        sql=True,
    )
    up_sql = upgrade_buf.getvalue()
    assert "ADD COLUMN IF NOT EXISTS source_enrichment_input_hash VARCHAR(64)" in up_sql
    assert "ix_jobs_ai_enriched_at_active" in up_sql
    assert "ix_enrichment_run_items_active_job" in up_sql
    assert "ix_enrichment_run_items_failed_job" in up_sql
    assert "ix_enrichment_run_items_job_latest" in up_sql
    assert "compute_job_source_enrichment_input_hash" in up_sql
    assert "trg_jobs_sync_enrichment_input_hash" in up_sql
    assert "trg_job_source_attr_sync_enrichment_input_hash" in up_sql

    downgrade_buf = io.StringIO()
    command.downgrade(
        build_alembic_config(
            database_url="postgresql://admin:dev_password@localhost:5432/jobsdb",
            output_buffer=downgrade_buf,
        ),
        "0016_ai_pending_perf_indexes:0015_listing_page_progress",
        sql=True,
    )
    down_sql = downgrade_buf.getvalue()
    assert "DROP TRIGGER IF EXISTS trg_jobs_sync_enrichment_input_hash" in down_sql
    assert "DROP TRIGGER IF EXISTS trg_job_source_attr_sync_enrichment_input_hash" in down_sql
    assert "DROP FUNCTION IF EXISTS compute_job_source_enrichment_input_hash" in down_sql
    assert "DROP INDEX IF EXISTS ix_enrichment_run_items_active_job" in down_sql
    assert "DROP COLUMN IF EXISTS source_enrichment_input_hash" in down_sql
