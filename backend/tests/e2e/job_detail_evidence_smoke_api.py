"""Owned PostgreSQL Job Detail evidence canary; no provider/Redis/model calls."""

from contextlib import asynccontextmanager
from pathlib import Path
import os
import sys
from typing import Any, cast
from uuid import UUID, uuid4

from fastapi import FastAPI
from sqlalchemy import inspect, text
from sqlalchemy.engine import make_url
import uvicorn


def manual_command(company_id):
    return {
        "company": {"mode": "existing", "company_id": str(company_id)},
        "title": "Evidence Manual Job",
        "description": None,
        "salary_min": 0,
        "salary_max": 10000,
        "salary_currency": "HKD",
        "experience_min_years": 0,
        "experience_max_years": 2,
        "employment_type_codes": ["full_time", "permanent"],
    }


def evidence(rich=False):
    from app.job_intelligence.foundation import Provenance
    from app.job_intelligence.source_attributes import (
        SourceClassificationNodeEvidence,
        SourceClassificationPathEvidence,
        SourceEmploymentLabelEvidence,
        SourceJobAttributeEvidence,
    )
    from app.utils.time import utc_now

    provenance = Provenance(
        method="owned-evidence-fixture",
        evidence_refs=(),
        captured_at=utc_now(),
        source_site="jobsdb",
    )
    return SourceJobAttributeEvidence(
        source_site="jobsdb",
        classification_paths=(
            SourceClassificationPathEvidence(
                source_order=0,
                source_declared_primary=False,
                primary_basis=None,
                provenance=provenance,
                nodes=tuple(
                    SourceClassificationNodeEvidence(
                        source_position=i,
                        native_depth=i,
                        source_classification_id=f"jobsdb:evidence-{i}",
                        native_id=f"evidence-{i}",
                        label=label,
                    )
                    for i, label in enumerate(
                        ("Information Technology", "Backend / 後端工程")
                    )
                ),
            ),
        )
        if rich
        else (),
        employment_labels=(
            SourceEmploymentLabelEvidence(
                source_order=0,
                raw_code=None,
                raw_label="Full-time",
                normalized_lookup_key="full-time",
                mapped_type_code="full_time",
                mapping_id="owned-evidence",
                provenance=provenance,
            ),
        )
        if rich
        else (),
    )


def seed_evidence_state(db):
    from app.job_intelligence.enrichment_evidence import (
        source_enrichment_input_fingerprint,
    )
    from app.job_intelligence.source_attributes import SourceJobAttributes
    from app.models import Company, Job
    from app.models.current_taxonomy import (
        CurrentJobSkillAssignment,
        CurrentJobSkillMention,
        CurrentSkillCandidate,
        CurrentTaxonomyNodeRecord,
    )
    from app.schemas.job import ManualJobCreateSchema
    from app.services.manual_job_intake import ManualJobIntake
    from app.services.related_jobs_service import RelatedJobsService
    from app.utils.time import utc_now

    source_company = Company(
        company_id="evidence-company",
        source_site="jobsdb",
        source_company_id="evidence-company",
        name="Evidence Company",
        ai_description="Saved generated Company description.",
    )
    if os.environ.get("MODAL_INTERACTION_EVIDENCE") == "1":
        source_company.ai_description = (
            (source_company.ai_description or "")
            + " 中文與 English saved Company details." * 120
        )
    manual_company = Company(
        company_id="manual:evidence-company",
        source_site="manual",
        source_company_id="manual:evidence-company",
        name="Manual Evidence Company",
    )
    db.add_all([source_company, manual_company])
    db.flush()
    db.add(
        CurrentTaxonomyNodeRecord(
            taxonomy="skill",
            code="backend.python",
            level="skill",
            labels={"en": "Python"},
            sort_order=0,
            is_active=True,
            is_assignable=True,
        )
    )
    db.flush()
    manual = (
        ManualJobIntake(db)
        .create(
            ManualJobCreateSchema.model_validate(manual_command(manual_company.id)),
            idempotency_key=f"evidence-seed-{uuid4()}",
        )
        .job
    )
    jobs = {}
    long_text = (
        "Evidence canary 原始職位資料 &amp; quoted text. " + "LongEvidence" * 100
    )
    for kind, title in (
        ("current", "Evidence Candidate Role"),
        ("stale", "Evidence Stale Role"),
        ("peer", "Evidence Governed Peer"),
        ("unavailable", "Evidence Missing Source Fields"),
    ):
        # Persist representative read states; production composition/snapshot/attribute APIs remain real.
        job = Job(
            job_id=f"evidence-{kind}",
            source_site="jobsdb",
            source_job_id=f"evidence-{kind}",
            company_id=source_company.id,
            title=title,
            description=f"<p>{long_text}</p>" if kind != "unavailable" else None,
            salary_range="HK$40,000–60,000 per month" if kind == "peer" else "N/A",
            location="Hong Kong / 香港",
            ai_enriched_at=utc_now() if kind != "unavailable" else None,
            ai_summary=f"Saved {kind} interpretation"
            if kind != "unavailable"
            else None,
        )
        db.add(job)
        db.flush()
        jobs[kind] = job
        if kind != "unavailable":
            assert job.id is not None
            job_id = UUID(str(job.id))
            projection = SourceJobAttributes(db).project(
                job_id, evidence(kind == "peer")
            )
            RelatedJobsService(db).replace_snapshot(
                source_job_id=job_id,
                source_evidence_hash=source_enrichment_input_fingerprint(
                    job, projection.view.evidence_hash
                ),
                model_provenance={"provider": "fixture"},
                selections=[],
            )
    candidate = CurrentSkillCandidate(
        normalized_key="unmapped toolkit",
        canonical_raw_name="Unmapped Toolkit",
        occurrence_count=1,
        distinct_job_count=1,
    )
    db.add(candidate)
    db.flush()
    db.add(
        CurrentJobSkillMention(
            job_id=cast(Any, UUID(str(jobs["current"].id))),
            raw_name="Unmapped Toolkit",
            normalized_key="unmapped toolkit",
            resolution="candidate",
            status="active",
            candidate_id=candidate.id,
            source="ai-extraction",
            evidence_hash="a" * 64,
            provenance={"fixture": True},
        )
    )
    for kind in ("stale", "peer"):
        db.add(
            CurrentJobSkillAssignment(
                job_id=cast(Any, UUID(str(jobs[kind].id))),
                skill_code="backend.python",
                source="ai-extraction",
                provenance={"fixture": True},
            )
        )
    current_job_id = UUID(str(jobs["current"].id))
    current_view = SourceJobAttributes(db).get(current_job_id)
    RelatedJobsService(db).replace_snapshot(
        source_job_id=current_job_id,
        source_evidence_hash=source_enrichment_input_fingerprint(
            jobs["current"], current_view.evidence_hash
        ),
        model_provenance={"provider": "fixture"},
        selections=[{"job_id": str(manual.id), "reason": "Saved fixture review path"}],
    )
    jobs[
        "stale"
    ].description = "<p>Updated saved posting evidence; retained Python analysis.</p>"
    db.flush()
    return {
        **{key: str(job.id) for key, job in jobs.items()},
        "manual": str(manual.id),
        "manual_company": str(manual_company.id),
    }


def evidence_snapshot(db, additional_tables=()):
    tables = (
        "jobs",
        "companies",
        "job_source_attribute_projections",
        "job_source_classification_paths",
        "job_source_classification_path_nodes",
        "job_source_employment_labels",
        "job_employment_types",
        "current_job_skill_assignments",
        "current_skill_candidates",
        "current_job_skill_mentions",
        "job_related_jobs_snapshots",
        "job_related_jobs_snapshot_items",
        "manual_job_evidence",
        "manual_job_mutation_receipts",
        "social_post_job_evidence",
        "canonical_employers",
    )
    return {
        table: db.execute(
            text(
                f"SELECT row_to_json(t)::text FROM {table} t ORDER BY row_to_json(t)::text"
            )
        )
        .scalars()
        .all()
        for table in (*tables, *additional_tables)
    }


def create_app(*, seed_evidence=seed_evidence_state):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
    from app.config import settings

    if not (make_url(settings.database_url).database or "").endswith("_test"):
        raise RuntimeError("Evidence smoke API requires a dedicated *_test database")
    from app.api import companies as companies_api
    from app.api import jobs as jobs_api
    from app.api.internal_recommendations import get_similar_jobs_internal
    from app.database import Base, SessionLocal, engine
    from app.job_intelligence.source_attributes import (
        reconcile_employment_type_registry,
        SourceJobAttributes,
    )
    from app.models.source_job_attributes import JobSourceAttributeProjection
    from app.schemas.job import ManualJobCreateSchema
    from app.services.manual_job_intake import ManualJobIntake

    identities = {}
    export_requests = []
    manual_requests = []

    @asynccontextmanager
    async def lifespan(_app):
        if inspect(engine).get_table_names():
            raise RuntimeError("Evidence smoke API requires an empty owned database")
        with engine.begin() as connection:
            connection.execute(text("CREATE EXTENSION IF NOT EXISTS vector"))
            connection.execute(text("CREATE EXTENSION IF NOT EXISTS pg_trgm"))
        Base.metadata.create_all(engine)
        with engine.begin() as connection:
            reconcile_employment_type_registry(connection, allow_unknown_codes=False)
        with SessionLocal() as db:
            identities.update(seed_evidence(db))
            db.commit()
        try:
            yield
        finally:
            engine.dispose()

    app = FastAPI(lifespan=lifespan)

    @app.middleware("http")
    async def observe_owned_request_methods(request, call_next):
        response = await call_next(request)
        path = request.url.path
        record = {
            "method": request.method,
            "path": path,
            "status": response.status_code,
        }
        if path == "/api/jobs/search/export":
            export_requests.append(record)
        elif path.startswith("/api/jobs/manual"):
            manual_requests.append(
                {**record, "idempotency_key": request.headers.get("Idempotency-Key")}
            )
        return response

    app.include_router(jobs_api.router, prefix="/api")
    app.include_router(companies_api.router, prefix="/api")
    app.add_api_route(
        "/api/jobs/{job_id}/similar", get_similar_jobs_internal, methods=["GET"]
    )

    @app.get("/api/capabilities")
    def capabilities():
        return {
            "search": {
                "lexical": {"available": True},
                "semantic": {"available": False},
                "hybrid": {"available": False},
            },
            "recommendations": {"similar_jobs": {"available": True}},
            "ai": {"available": False},
        }

    @app.get("/api/test/evidence-state")
    def state():
        with SessionLocal() as db:
            return {
                "identities": identities,
                "snapshot": evidence_snapshot(
                    db,
                    (
                        "company_enrichment_runs",
                        "company_enrichment_run_items",
                        "app_runtime_settings",
                    ),
                ),
                "export_requests": list(export_requests),
                "manual_requests": list(manual_requests),
            }

    @app.post("/api/test/evidence-reset")
    def reset():
        from uuid import UUID

        with SessionLocal() as db:
            projection = db.get(
                JobSourceAttributeProjection, UUID(identities["unavailable"])
            )
            if projection is not None:
                db.delete(projection)
            ManualJobIntake(db).update(
                UUID(identities["manual"]),
                ManualJobCreateSchema.model_validate(
                    manual_command(identities["manual_company"])
                ),
                idempotency_key=f"evidence-reset-{uuid4()}",
            )
            db.commit()
        return {"reset": True}

    @app.post("/api/test/evidence-restore-projection")
    def restore_projection():
        from uuid import UUID

        with SessionLocal() as db:
            SourceJobAttributes(db).project(UUID(identities["unavailable"]), evidence())
            db.commit()
        return {"restored": True}

    @app.get("/health")
    def health():
        return {"status": "healthy", "service": "job-detail-evidence-smoke-api"}

    return app


if __name__ == "__main__":
    uvicorn.run(create_app(), host="0.0.0.0", port=8015)
