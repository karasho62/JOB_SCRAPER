"""Wave 21A regression & boundary coverage for recommendation schemas, client, services & APIs."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
import math
from typing import Any, cast
from uuid import UUID, uuid4

from fastapi import FastAPI
from fastapi.testclient import TestClient
import httpx
import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from app.api import internal_recommendations as internal_rec_api
from app.api import recommendations as rec_api
from app.database import Base, get_db
from app.models.company import Company
from app.models.current_taxonomy import CURRENT_TAXONOMY_TABLES
from app.models.job import Job
from app.models.manual_job import ManualJobEvidence
from app.models.related_jobs_snapshot import (
    JobRelatedJobsSnapshot,
    JobRelatedJobsSnapshotItem,
)
from app.models.social_hiring import SocialPostJobEvidence
from app.models.source_job_attributes import (
    EmploymentType,
    JobEmploymentType,
    JobSourceAttributeProjection,
)
from app.schemas.recommendations import JobRecommendationSchema
from app.search.meilisearch_service import MeilisearchSimilarHit
from app.services.job_recommendation_service import JobRecommendationService, _freshness_score
from app.services.recommendation_client import (
    RecommendationClient,
    RecommendationClientResponseError,
)
from app.services.related_jobs_service import RelatedJobsService


def _sqlite_rec_session() -> sessionmaker[Session]:
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
        future=True,
    )
    tables = (
        Company.__table__,
        Job.__table__,
        ManualJobEvidence.__table__,
        SocialPostJobEvidence.__table__,
        JobSourceAttributeProjection.__table__,
        JobRelatedJobsSnapshot.__table__,
        JobRelatedJobsSnapshotItem.__table__,
        EmploymentType.__table__,
        JobEmploymentType.__table__,
        *CURRENT_TAXONOMY_TABLES,
    )
    Base.metadata.create_all(engine, tables=tables)
    return sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)


def test_recommendation_schema_rejects_bool_and_non_finite_scores() -> None:
    base_payload: dict[str, Any] = {
        "id": uuid4(),
        "job_id": "jobsdb:12345",
        "origin": "jobsdb",
        "title": "Senior Engineer",
    }
    valid = JobRecommendationSchema.model_validate(
        {
            **base_payload,
            "semantic_score": 0.91,
            "skill_overlap_score": 0.5,
            "freshness_score": 1.0,
            "combined_score": 0.85,
        }
    )
    assert valid.combined_score == 0.85

    for score_field in (
        "semantic_score",
        "skill_overlap_score",
        "freshness_score",
        "combined_score",
    ):
        for bad_val in (True, False, math.nan, math.inf, -math.inf):
            with pytest.raises(ValueError):
                JobRecommendationSchema.model_validate({**base_payload, score_field: bad_val})

    # Unavailable source attributes reject non-empty employment_types for collected origins,
    # while manual_entry/social_post are allowed.
    unavailable_attrs = {
        "source_attributes": {"available": False, "unavailable_code": "NOT_RUN"},
        "skills": {"available": False, "unavailable_code": "NOT_RUN"},
    }
    with pytest.raises(ValueError, match="Unavailable Source Job Attributes"):
        JobRecommendationSchema.model_validate(
            {
                **base_payload,
                "employment_types": [{"code": "full_time", "label": "Full-time", "sort_order": 1}],
                "job_intelligence_availability": unavailable_attrs,
            }
        )
    manual_ok = JobRecommendationSchema.model_validate(
        {
            **base_payload,
            "origin": "manual_entry",
            "employment_types": [{"code": "full_time", "label": "Full-time", "sort_order": 1}],
            "job_intelligence_availability": unavailable_attrs,
        }
    )
    assert len(manual_ok.employment_types) == 1


@pytest.mark.asyncio
async def test_recommendation_client_bounds_and_non_object_json_rejection() -> None:
    for bad_timeout in (True, False, 0, -2.5, math.nan, math.inf, "bad"):
        with pytest.raises(ValueError, match="timeout_s"):
            RecommendationClient(base_url="http://rec.local", timeout_s=cast(Any, bad_timeout))

    client = RecommendationClient(base_url="http://rec.local")
    for bad_limit in (True, False, 0, -1, 21):
        with pytest.raises(ValueError, match="limit"):
            await client.get_job_recommendations(uuid4(), limit=cast(Any, bad_limit))
    with pytest.raises(ValueError, match="job_id"):
        await client.get_job_recommendations("   ", limit=5)

    non_dict_values: list[Any] = [[], "ok", None, 42]
    for payload_value in non_dict_values:

        def _handler(_request: httpx.Request, body: Any = payload_value) -> httpx.Response:
            return httpx.Response(200, json=body)

        bad_shape_client = RecommendationClient(
            base_url="http://rec.local",
            transport=httpx.MockTransport(_handler),
        )
        with pytest.raises(RecommendationClientResponseError) as exc_info:
            await bad_shape_client.get_job_recommendations(uuid4(), limit=5)
        assert exc_info.value.status_code == 502
        assert exc_info.value.detail["code"] == "recommendation_api_invalid_response"


def test_recommendation_service_date_freshness_uuid_normalization_and_snapshot_guards() -> None:
    today = datetime.now(UTC).date()
    assert _freshness_score(today - timedelta(days=2)) == 1.0
    assert _freshness_score(date(2020, 1, 1)) == 0.0

    SessionLocal = _sqlite_rec_session()
    with SessionLocal() as db:
        company = Company(
            id=cast(Any, uuid4()),
            company_id="jobsdb:rec-co",
            source_site="jobsdb",
            source_company_id="rec-co",
            name="Rec Corp",
        )
        source_job = Job(
            id=cast(Any, uuid4()),
            job_id="jobsdb:src-1",
            source_site="jobsdb",
            source_job_id="src-1",
            title="Staff Backend Engineer",
            company_id=company.id,
        )
        target_a = Job(
            id=cast(Any, uuid4()),
            job_id="jobsdb:tgt-a",
            source_site="jobsdb",
            source_job_id="tgt-a",
            title="Senior Backend Engineer",
            company_id=company.id,
        )
        target_b = Job(
            id=cast(Any, uuid4()),
            job_id="jobsdb:tgt-b",
            source_site="jobsdb",
            source_job_id="tgt-b",
            title="Platform Engineer",
            company_id=company.id,
        )
        db.add_all([company, source_job, target_a, target_b])
        db.commit()

        source_id = cast(UUID, source_job.id)
        target_a_id = cast(UUID, target_a.id)
        target_b_id = cast(UUID, target_b.id)

        rec_svc = JobRecommendationService(db)
        with pytest.raises(ValueError, match="limit"):
            rec_svc.recommend_for_job(source_id, limit=cast(Any, True))

        # Uppercase + padded UUID hit.db_id still matches canonical DB row cleanly.
        hit = MeilisearchSimilarHit(
            doc_id="jobsdb__tgt-a",
            db_id=f"  {str(target_a_id).upper()}  ",
            job_id="mismatch-fallback-not-needed",
            title="Senior Backend Engineer",
            cosine_score=0.92,
            ranking_score=0.95,
        )
        hydrated = rec_svc._hydrate_similar_hits(source_id, [hit], seen_ids=set())
        assert len(hydrated) == 1
        assert hydrated[0][0].id == target_a_id

        related_svc = RelatedJobsService(db)
        with pytest.raises(ValueError, match="limit"):
            related_svc.recommend_for_job(source_id, limit=cast(Any, False))
        assert related_svc.recommend_for_job(uuid4(), limit=0) == {
            "result_source": "similarity",
            "recommendations": [],
        }

        # Seed a valid snapshot, then verify invalid replace_snapshot calls leave it intact.
        related_svc.replace_snapshot(
            source_job_id=source_id,
            source_evidence_hash="a" * 64,
            model_provenance={"provider": "test"},
            selections=[{"job_id": str(target_a_id), "reason": "Strong backend overlap"}],
        )
        db.commit()

        with pytest.raises(ValueError, match="source job"):
            related_svc.replace_snapshot(
                source_job_id=source_id,
                source_evidence_hash="b" * 64,
                model_provenance={"provider": "test"},
                selections=[{"job_id": str(source_id), "reason": "Self-reference"}],
            )
        with pytest.raises(ValueError, match="duplicate"):
            related_svc.replace_snapshot(
                source_job_id=source_id,
                source_evidence_hash="b" * 64,
                model_provenance={"provider": "test"},
                selections=[
                    {"job_id": str(target_b_id), "reason": "First"},
                    {"job_id": str(target_b_id), "reason": "Duplicate"},
                ],
            )
        # Original snapshot items survived invalid validation attempts.
        surviving = (
            db.query(JobRelatedJobsSnapshotItem)
            .filter(JobRelatedJobsSnapshotItem.source_job_id == source_id)
            .all()
        )
        assert [item.target_job_id for item in surviving] == [target_a_id]


def test_public_and_internal_recommendation_http_limit_and_404_contracts() -> None:
    SessionLocal = _sqlite_rec_session()
    with SessionLocal() as db:
        company = Company(
            id=cast(Any, uuid4()),
            company_id="jobsdb:api-co",
            source_site="jobsdb",
            source_company_id="api-co",
            name="API Co",
        )
        src = Job(
            id=cast(Any, uuid4()),
            job_id="jobsdb:api-src",
            source_site="jobsdb",
            source_job_id="api-src",
            title="Staff Python Developer",
            company_id=company.id,
        )
        sim = Job(
            id=cast(Any, uuid4()),
            job_id="jobsdb:api-sim",
            source_site="jobsdb",
            source_job_id="api-sim",
            title="Senior Python Developer",
            company_id=company.id,
        )
        db.add_all([company, src, sim])
        db.commit()
        src_id = cast(UUID, src.id)

    def _override_db() -> Any:
        with SessionLocal() as session:
            yield session

    app = FastAPI()
    app.include_router(rec_api.router, prefix="/api")
    app.include_router(internal_rec_api.router, prefix="/api")
    app.dependency_overrides[get_db] = _override_db

    with TestClient(app) as client:
        for prefix in ("/api", "/api/internal"):
            assert client.get(f"{prefix}/jobs/{src_id}/similar?limit=0").status_code == 422
            assert client.get(f"{prefix}/jobs/{src_id}/similar?limit=21").status_code == 422
            assert client.get(f"{prefix}/recommendations/jobs?job_id=not-a-uuid").status_code == 422
            assert client.get(f"{prefix}/jobs/{uuid4()}/similar").status_code == 404

            ok_similar = client.get(f"{prefix}/jobs/{src_id}/similar?limit=5")
            assert ok_similar.status_code == 200
            body = ok_similar.json()
            assert body["source_job_id"] == str(src_id)
            assert body["result_source"] == "similarity"
            assert [item["job_id"] for item in body["recommendations"]] == ["jobsdb:api-sim"]

            ok_rec = client.get(f"{prefix}/recommendations/jobs?job_id={src_id}&limit=1")
            assert ok_rec.status_code == 200
            assert len(ok_rec.json()["recommendations"]) == 1
