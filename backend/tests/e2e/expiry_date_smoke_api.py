"""Owned raw expiry evidence through production PostgreSQL/API readers."""

from contextlib import asynccontextmanager
from pathlib import Path
import sys
from uuid import UUID

from sqlalchemy import select
import uvicorn


RAW_DEADLINES = {
    "calendar": {"expiry_date": "2026-03-08", "is_expired": False},
    "naive": {"expiry_date": "2026-07-15T23:59:59.123456", "is_expired": False},
    "offset": {"expiry_date": "2026-04-14T23:30:00-04:00", "is_expired": True},
    "rollover": {"expiry_date": "2026-02-30", "is_expired": True},
    "malformed": {"expiry_date": "not-a-date", "is_expired": False},
    "nonstring": {"expiry_date": {"date": "2026-03-08"}, "is_expired": True},
    "legacy": {
        "expiry_date": 123,
        "expiresAt": {"dateTimeUtc": "2026-05-01T00:00:00Z"},
        "is_expired": False,
    },
    "missing-expired": {"is_expired": True},
    "missing": {},
}


def create_app():
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
    from tests.e2e.job_detail_evidence_smoke_api import create_app as evidence_app
    from tests.e2e.job_detail_evidence_smoke_api import evidence, evidence_snapshot

    app = evidence_app()  # Parsed *_test and empty-schema guards precede writes.
    original_lifespan = app.router.lifespan_context
    from app.database import SessionLocal
    from app.job_intelligence.enrichment_evidence import (
        source_enrichment_input_fingerprint,
    )
    from app.job_intelligence.source_attributes import SourceJobAttributes
    from app.models import Company, Job
    from app.services.related_jobs_service import RelatedJobsService
    from app.utils.time import utc_now

    identities = {}

    @asynccontextmanager
    async def lifespan(application):
        async with original_lifespan(application):
            with SessionLocal() as db:
                company_id = db.scalar(
                    select(Company.id).where(Company.name == "Evidence Company")
                )
                for label, raw in RAW_DEADLINES.items():
                    job = Job(
                        job_id=f"deadline-{label}",
                        source_site="jobsdb",
                        source_job_id=f"deadline-{label}",
                        company_id=company_id,
                        title=f"Deadline {label}",
                        description="Original deadline evidence.",
                        raw_data=raw,
                        ai_enriched_at=utc_now(),
                    )
                    db.add(job)
                    db.flush()
                    assert job.id is not None
                    job_id = UUID(str(job.id))
                    SourceJobAttributes(db).project(job_id, evidence())
                    identities[label] = str(job_id)
                labels = list(identities)
                for index, label in enumerate(labels):
                    job = db.get(Job, UUID(identities[label]))
                    assert job is not None and job.id is not None
                    job_id = UUID(str(job.id))
                    projection = SourceJobAttributes(db).get(job_id)
                    RelatedJobsService(db).replace_snapshot(
                        source_job_id=job_id,
                        source_evidence_hash=source_enrichment_input_fingerprint(
                            job, projection.evidence_hash
                        ),
                        model_provenance={"provider": "owned-deadline-fixture"},
                        selections=[
                            {
                                "job_id": identities[labels[(index + 1) % len(labels)]],
                                "reason": "Saved deadline review path",
                            }
                        ],
                    )
                db.commit()
            yield

    app.router.lifespan_context = lifespan

    @app.get("/api/test/deadline-state")
    def state():
        with SessionLocal() as db:
            return {
                "identities": identities,
                "submitted_deadlines": RAW_DEADLINES,
                "snapshot": evidence_snapshot(
                    db,
                    (
                        "company_enrichment_runs",
                        "company_enrichment_run_items",
                        "app_runtime_settings",
                    ),
                ),
            }

    return app


if __name__ == "__main__":
    uvicorn.run(create_app(), host="127.0.0.1", port=8018, access_log=False)
