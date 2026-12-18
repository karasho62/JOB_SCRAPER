from datetime import UTC, datetime
import os
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, event
from sqlalchemy.engine import make_url

from app.database import Base, build_application_session_factory
from app.job_intelligence.enrichment_evidence import source_enrichment_input_fingerprint
from app.models import (
    Company, EnrichmentRun, EnrichmentRunItem, Job,
    JobSourceAttributeProjection, ManualJobEvidence,
)
from app.services.enrichment_run_service import EnrichmentRunService
from app.models.related_jobs_snapshot import JobRelatedJobsSnapshot
from tests.db_test_helpers import bootstrap_database

pytestmark = pytest.mark.integration


@pytest.fixture
def queue_db():
    database_url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not database_url:
        pytest.skip("JOB_INTELLIGENCE_TEST_DATABASE_URL is not configured")
    if not (make_url(database_url).database or "").endswith("_test"):
        pytest.fail("Queue snapshot tests require a dedicated *_test database")
    engine = create_engine(database_url)
    bootstrap_database(db_engine=engine)
    with build_application_session_factory(engine, autoflush=True, expire_on_commit=False)() as db:
        try:
            yield db
        finally:
            db.rollback()
            Base.metadata.drop_all(engine)
            engine.dispose()


def test_empty_corpus_has_truthful_zero_queue_counts(queue_db):
    assert EnrichmentRunService(queue_db).get_job_queue_counts() == {
        "total_jobs": 0, "enriched_jobs": 0, "eligible_enriched_jobs": 0,
        "ai_eligible_jobs": 0, "ineligible_jobs": 0, "pending_jobs": 0,
        "manual_pending_jobs": 0, "needs_job_description": 0,
    }


def test_queue_snapshot_preserves_evidence_freshness_and_reservation_counts(queue_db):
    company = Company(company_id="snapshot", source_site="jobsdb", name="Snapshot")
    queue_db.add(company)
    queue_db.flush()

    def job(*, source="jobsdb", ready=True, enriched=False, deleted=False,
            description="Build systems", manual_hash=None):
        identity = str(uuid4())
        row = Job(
            job_id=identity, source_site=source, source_job_id=identity,
            company_id=company.id, title="Engineer", description=description,
            ai_enriched_at=datetime.now(UTC) if enriched else None, is_deleted=deleted,
        )
        queue_db.add(row)
        queue_db.flush()
        if source != "manual" and ready:
            queue_db.add(JobSourceAttributeProjection(
                job_id=row.id, source_site=source, evidence_hash="a" * 64,
            ))
            if enriched:
                queue_db.add(JobRelatedJobsSnapshot(
                    source_job_id=row.id,
                    source_evidence_hash=source_enrichment_input_fingerprint(row, "a" * 64),
                    model_provenance={},
                ))
        if source == "manual" and ready:
            queue_db.add(ManualJobEvidence(
                job_id=row.id, evidence_hash="a" * 64,
                enriched_evidence_hash=manual_hash,
            ))
        return row

    job(enriched=True)
    pending = job()
    job(ready=False)
    job(ready=False, enriched=True)
    job(source="manual")
    job(source="manual", enriched=True, manual_hash="b" * 64)
    job(source="manual", enriched=True, manual_hash="a" * 64)
    job(source="manual", description="   ")
    job(source="manual", ready=False)
    job(deleted=True)
    reserved = job()
    queue_db.flush()
    # Multiple reservations for one Job must not multiply any corpus count.
    for status in ("waiting", "running"):
        run = EnrichmentRun(
            source_type="manual", status=status, job_ids=[str(reserved.id)],
            total_items=1, pending_items=1,
        )
        queue_db.add(run)
        queue_db.flush()
        queue_db.add(EnrichmentRunItem(
            run_id=run.id, job_id=reserved.id, position=0, status="pending",
        ))
    finished_run = EnrichmentRun(
        source_type="manual", status="completed", job_ids=[str(pending.id)],
        total_items=1, pending_items=0,
    )
    queue_db.add(finished_run)
    queue_db.flush()
    queue_db.add(EnrichmentRunItem(
        run_id=finished_run.id, job_id=pending.id, position=0, status="pending",
    ))
    queue_db.commit()

    statements = []
    def capture(_conn, _cursor, statement, _parameters, _context, _many):
        statements.append(statement)

    event.listen(queue_db.bind, "before_cursor_execute", capture)
    try:
        counts = EnrichmentRunService(queue_db).get_job_queue_counts()
    finally:
        event.remove(queue_db.bind, "before_cursor_execute", capture)
    assert counts == {
        "total_jobs": 10, "enriched_jobs": 4, "eligible_enriched_jobs": 3,
        "ai_eligible_jobs": 6, "ineligible_jobs": 4, "pending_jobs": 3,
        "manual_pending_jobs": 2, "needs_job_description": 1,
    }
    assert len(statements) == 1, "Corpus statistics require one consistent SQL snapshot"
