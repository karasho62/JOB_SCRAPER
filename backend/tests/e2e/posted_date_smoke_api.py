"""Owned posting-calendar reads over the existing PostgreSQL evidence lifecycle."""

from contextlib import asynccontextmanager
from pathlib import Path
import sys
from uuid import UUID, uuid4

from sqlalchemy import select
import uvicorn


POSTINGS = {
    "calendar-midnight": "2026-03-08",
    "late-clock": "2026-07-15T23:59:59.123456",
    "leap-day": "2024-02-29T00:00:00",
    "first-year": "0001-01-01T00:00:00",
    "undated": None,
}


def create_app():
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
    from tests.e2e.job_detail_evidence_smoke_api import create_app as create_evidence_app
    from tests.e2e.job_detail_evidence_smoke_api import evidence_snapshot

    # The reused app checks parsed *_test identity and empty schema before writes.
    app = create_evidence_app()
    original_lifespan = app.router.lifespan_context
    from app.database import SessionLocal
    from app.models import Company
    from app.models.manual_job import ManualJobEvidence
    from app.schemas.job import ManualJobCreateSchema
    from app.services.manual_job_intake import ManualJobIntake
    from app.services.related_jobs_service import RelatedJobsService

    identities = {}

    @asynccontextmanager
    async def lifespan(application):
        async with original_lifespan(application):
            with SessionLocal() as db:
                company_id = db.scalar(
                    select(Company.id).where(Company.name == "Manual Evidence Company")
                )
                for label, posted in POSTINGS.items():
                    command = ManualJobCreateSchema.model_validate(
                        {
                            "company": {
                                "mode": "existing",
                                "company_id": str(company_id),
                            },
                            "title": f"Evidence posting {label}",
                            "description": "Posting timezone calendar read evidence.",
                            "posted_date": posted,
                            "employment_type_codes": ["full_time"],
                        }
                    )
                    job = (
                        ManualJobIntake(db)
                        .create(command, idempotency_key=f"posting-evidence-{uuid4()}")
                        .job
                    )
                    identities[label] = str(job.id)
                labels = list(identities)
                for index, label in enumerate(labels):
                    job_id = UUID(identities[label])
                    target_id = identities[labels[(index + 1) % len(labels)]]
                    RelatedJobsService(db).replace_snapshot(
                        source_job_id=job_id,
                        source_evidence_hash=db.get(
                            ManualJobEvidence, job_id
                        ).evidence_hash,
                        model_provenance={"provider": "owned-posting-fixture"},
                        selections=[
                            {
                                "job_id": target_id,
                                "reason": "Saved calendar review path",
                            }
                        ],
                    )
                db.commit()
            yield

    app.router.lifespan_context = lifespan

    @app.get("/api/test/posting-state")
    def state():
        with SessionLocal() as db:
            return {
                "identities": identities,
                "submitted_postings": POSTINGS,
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
    uvicorn.run(create_app(), host="127.0.0.1", port=8016, access_log=False)
