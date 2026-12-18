from __future__ import annotations

import asyncio
import os
from typing import Any, cast
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker

from app.database import Base
from app.models.company import Company
from app.models.current_taxonomy import (
    CurrentJobSkillAssignment,
    CurrentJobSkillMention,
    CurrentTaxonomyNodeRecord,
)
from app.models.job import Job
from app.models.manual_job import ManualJobEvidence
from app.services.ai_enrichment_service import AIEnrichmentService
from app.services.related_jobs_service import RelatedJobsService

pytestmark = pytest.mark.integration


@pytest.fixture()
def database():
    database_url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not database_url:
        pytest.skip("JOB_INTELLIGENCE_TEST_DATABASE_URL is not configured")
    if not (make_url(database_url).database or "").endswith("_test"):
        pytest.fail("Unified AI tests require a dedicated *_test database")
    engine = create_engine(database_url)
    with engine.begin() as connection:
        connection.execute(text("CREATE EXTENSION IF NOT EXISTS vector"))
        connection.execute(text("CREATE EXTENSION IF NOT EXISTS pg_trgm"))
    Base.metadata.drop_all(engine)
    Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
    try:
        with factory() as db:
            yield db
    finally:
        Base.metadata.drop_all(engine)
        engine.dispose()


class _UnifiedExtractor:
    def __init__(self, related_job_id) -> None:
        self.related_job_id = related_job_id
        self.calls: list[dict[str, object]] = []

    async def extract(self, **kwargs):
        self.calls.append(kwargs)
        return {
            "summary": "Build reliable backend services.",
            "skills": [
                {
                    "name": "Python",
                    "disposition": "match_existing",
                    "existing_skill": "backend.python",
                    "evidence": "Python is required.",
                }
            ],
            "confidence": 0.96,
            "experience": {
                "experience_level": "mid_level",
                "experience_min_years": 2,
                "experience_max_years": None,
                "summary": "At least 2 years.",
                "evidence": ["2+ years"],
            },
            "related_jobs": [
                {
                    "job_id": str(self.related_job_id),
                    "reason": "Similar backend responsibilities.",
                }
            ],
        }


def test_enrich_job_atomically_persists_the_unified_result(
    database, monkeypatch
) -> None:
    db = database
    company = Company(
        company_id="unified-company",
        source_site="manual",
        source_company_id="unified-company",
        name="Unified Co",
    )
    db.add(company)
    db.flush()
    job = Job(
        id=cast(Any, uuid4()),
        job_id="unified-source",
        source_site="manual",
        source_job_id="unified-source",
        company_id=company.id,
        title="Backend Engineer",
        description="Python is required. 2+ years.",
    )
    related = Job(
        id=cast(Any, uuid4()),
        job_id="unified-related",
        source_site="manual",
        source_job_id="unified-related",
        company_id=company.id,
        title="Platform Engineer",
    )
    db.add_all((job, related))
    db.flush()
    db.add(
        ManualJobEvidence(
            job_id=job.id,
            evidence_hash="a" * 64,
            operator_authored_fields=["title", "description"],
        )
    )
    db.add(
        CurrentTaxonomyNodeRecord(
            taxonomy="skill",
            code="backend.python",
            parent_code=None,
            level="skill",
            labels={"en": "Python"},
            sort_order=1,
            is_assignable=True,
            is_active=True,
        )
    )
    db.commit()

    frozen_candidate = {
        "id": related.id,
        "job_id": related.job_id,
        "title": related.title,
        "company_name": company.name,
        "combined_score": 0.9,
    }
    monkeypatch.setattr(
        "app.services.ai_enrichment_service.JobRecommendationService.recommend_for_job",
        lambda _service, _job_id, *, limit: [frozen_candidate],
    )
    monkeypatch.setattr(
        "app.services.ai_enrichment_service.get_llm_status",
        lambda _scope: {"active_provider": "test", "active_model": "unified"},
    )
    extractor = _UnifiedExtractor(related.id)
    service = AIEnrichmentService()
    service.insight_extractor = cast(Any, extractor)

    result = asyncio.run(service.enrich_job(job, db))

    assert result["status"] == "success"
    assert len(extractor.calls) == 1
    assert extractor.calls[0]["related_jobs_candidates"] == [frozen_candidate]
    assert job.ai_summary == "Build reliable backend services."
    assert db.get(CurrentJobSkillAssignment, (job.id, "backend.python")) is not None
    assert RelatedJobsService(db).recommend_for_job(cast(Any, job.id)) == {
        "result_source": "ai_ranked",
        "recommendations": [
            {
                "id": related.id,
                "origin": "manual_entry",
                "employment_types": [],
                "job_intelligence_availability": {
                    "source_attributes": {
                        "available": False,
                        "unavailable_code": "SOURCE_JOB_ATTRIBUTES_NOT_PROJECTED",
                    },
                    "skills": {
                        "available": False,
                        "unavailable_code": "JOB_INTELLIGENCE_NOT_COMPOSED",
                    },
                },
                "job_id": "unified-related",
                "title": "Platform Engineer",
                "company_name": "Unified Co",
                "location": None,
                "posted_date": None,
                "reason": "Similar backend responsibilities.",
            }
        ],
    }

    prior_enriched_at = job.ai_enriched_at
    prior_summary = job.ai_summary

    class _InvalidExtractor:
        async def extract(self, **_kwargs):
            return {
                "summary": "This must never be persisted.",
                "skills": [],
                "experience": {
                    "experience_level": "not_specified",
                    "experience_min_years": None,
                    "experience_max_years": None,
                    "summary": None,
                    "evidence": [],
                },
                # Required related_jobs section is deliberately absent.
            }

    service.insight_extractor = cast(Any, _InvalidExtractor())
    failed = asyncio.run(service.enrich_job(job, db))

    db.refresh(job)
    assert failed["status"] == "error"
    assert "missing required sections: related_jobs" in failed["error"]
    assert "This must never be persisted" not in failed["error"]
    assert job.ai_enriched_at is not None
    assert prior_enriched_at is not None
    assert job.ai_enriched_at.replace(tzinfo=None) == prior_enriched_at.replace(
        tzinfo=None
    )
    assert job.ai_summary == prior_summary
    assert db.get(CurrentJobSkillAssignment, (job.id, "backend.python")) is not None
    assert (
        RelatedJobsService(db).recommend_for_job(cast(Any, job.id))["recommendations"][0]["id"]
        == related.id
    )

    class _SnapshotFailureExtractor:
        async def extract(self, **_kwargs):
            return {
                "summary": "This must roll back.",
                "skills": [
                    {
                        "name": "Rust",
                        "disposition": "unresolved",
                        "existing_skill": "",
                        "evidence": "Rust is required.",
                    }
                ],
                "confidence": 0.7,
                "experience": {
                    "experience_level": "senior_level",
                    "experience_min_years": 7,
                    "experience_max_years": None,
                    "summary": "At least 7 years.",
                    "evidence": ["7+ years"],
                },
                "related_jobs": [
                    {
                        "job_id": str(related.id),
                        "reason": "Similar backend responsibilities.",
                    }
                ],
            }

    service.insight_extractor = cast(Any, _SnapshotFailureExtractor())
    monkeypatch.setattr(
        "app.services.ai_enrichment_service.RelatedJobsService.replace_snapshot",
        lambda _service, **_kwargs: (_ for _ in ()).throw(
            RuntimeError("snapshot replacement failed")
        ),
    )
    snapshot_failed = asyncio.run(service.enrich_job(job, db))

    db.refresh(job)
    assert snapshot_failed["status"] == "error"
    assert job.ai_summary == prior_summary
    assert job.experience_min_years == 2
    assert db.get(CurrentJobSkillAssignment, (job.id, "backend.python")) is not None
    active_mentions = (
        db.query(CurrentJobSkillMention).filter_by(job_id=job.id, status="active").all()
    )
    assert [mention.raw_name for mention in active_mentions] == ["Python"]
    assert (
        RelatedJobsService(db).recommend_for_job(cast(Any, job.id))["recommendations"][0]["id"]
        == related.id
    )
