from __future__ import annotations

import os
from datetime import UTC, datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID, uuid4

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, event, text
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker

from tests.db_test_helpers import COMPANY_TABLES
from app.api.internal_recommendations import router as recommendations_router
from app.database import Base, get_db
from app.models.company import Company
from app.models.job import Job
from app.models.manual_job import ManualJobEvidence
from app.models.related_jobs_snapshot import (
    JobRelatedJobsSnapshot,
    JobRelatedJobsSnapshotItem,
)
from app.models.source_job_attributes import (
    EmploymentType,
    JobEmploymentType,
    JobSourceAttributeProjection,
)
from app.search.meilisearch_service import MeilisearchSimilarHit
from app.services.job_recommendation_service import (
    JobRecommendationService,
    _recommendation_sort_key,
)
from app.services.related_jobs_service import RelatedJobsService
from app.utils.time import posted_date_sort_key


class FakeSimilarMeilisearchService:
    """In-memory stub simulating Meilisearch `similar` vector pagination."""

    def __init__(self, similar_map: dict[str, list[MeilisearchSimilarHit]]) -> None:
        self.similar_map = similar_map

    def get_similar_jobs(
        self,
        source_job_id: str,
        *,
        limit: int = 50,
        offset: int = 0,
        filter_expression: str | None = None,
        embedder: str = "default",
    ) -> list[MeilisearchSimilarHit]:
        del filter_expression, embedder
        entries = self.similar_map.get(source_job_id, [])
        return entries[offset : offset + limit]


def _make_hit(job: Job, cosine_score: float = 1.0) -> MeilisearchSimilarHit:
    return MeilisearchSimilarHit(
        doc_id=job.job_id or "",
        db_id=str(job.id),
        job_id=job.job_id or "",
        title=job.title or "",
        cosine_score=cosine_score,
        ranking_score=(1.0 + cosine_score) / 2.0,
    )


@pytest.fixture()
def related_db():
    database_url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not database_url:
        pytest.skip("JOB_INTELLIGENCE_TEST_DATABASE_URL is not configured")
    if not (make_url(database_url).database or "").endswith("_test"):
        pytest.fail("Related Jobs tests require a dedicated *_test database")
    engine = create_engine(database_url)
    with engine.begin() as connection:
        connection.execute(text("CREATE EXTENSION IF NOT EXISTS pg_trgm"))
    tables = [
        *COMPANY_TABLES,
        Job.__table__,
        ManualJobEvidence.__table__,
        JobSourceAttributeProjection.__table__,
        JobRelatedJobsSnapshot.__table__,
        JobRelatedJobsSnapshotItem.__table__,
        EmploymentType.__table__,
        JobEmploymentType.__table__,
    ]
    Base.metadata.create_all(engine, tables=tables)
    db = sessionmaker(bind=engine, expire_on_commit=False)()
    try:
        yield db
    finally:
        db.close()
        Base.metadata.drop_all(engine, tables=list(reversed(tables)))
        engine.dispose()


def _stub_unavailable_intelligence(monkeypatch) -> None:
    availability = {
        "available": False,
        "unavailable_code": "SOURCE_JOB_ATTRIBUTES_NOT_PROJECTED",
    }
    skills_availability = {
        "available": False,
        "unavailable_code": "JOB_INTELLIGENCE_NOT_COMPOSED",
    }
    monkeypatch.setattr(
        "app.job_intelligence.product_read_model.JobIntelligenceProductReadModel.get_employment_type_states",
        lambda _self, job_ids: {
            job_id: {
                "employment_types": [],
                "source_attributes_availability": availability,
            }
            for job_id in job_ids
        },
    )
    monkeypatch.setattr(
        "app.job_intelligence.product_read_model.JobIntelligenceProductReadModel.get_governed_skill_name_states",
        lambda _self, job_ids: {
            job_id: {
                "governed_skill_names": [],
                "skills_availability": skills_availability,
            }
            for job_id in job_ids
        },
    )


@pytest.mark.integration
def test_latest_enrichment_snapshot_returns_live_jobs_in_saved_order(
    monkeypatch, related_db
) -> None:
    db = related_db
    try:
        company = Company(
            company_id="related-company",
            source_site="manual",
            source_company_id="related-company",
            name="Related Co",
        )
        db.add(company)
        db.flush()
        source = Job(
            id=cast(Any, uuid4()),
            job_id="source-job",
            source_site="manual",
            source_job_id="source-job",
            company_id=company.id,
            title="Backend Engineer",
        )
        first = Job(
            id=cast(Any, uuid4()),
            job_id="first-job",
            source_site="manual",
            source_job_id="first-job",
            company_id=company.id,
            title="Platform Engineer",
        )
        second = Job(
            id=cast(Any, uuid4()),
            job_id="second-job",
            source_site="manual",
            source_job_id="second-job",
            company_id=company.id,
            title="API Engineer",
        )
        db.add_all((source, first, second))
        db.flush()
        db.add(ManualJobEvidence(job_id=source.id, evidence_hash="a" * 64))
        db.flush()

        service = RelatedJobsService(db)
        service.replace_snapshot(
            source_job_id=cast(Any, source.id),
            source_evidence_hash="a" * 64,
            model_provenance={"provider": "test", "name": "model"},
            selections=[
                {"job_id": str(second.id), "reason": "Closest API ownership."},
                {"job_id": str(first.id), "reason": "Similar platform work."},
            ],
        )
        db.commit()

        result = service.recommend_for_job(cast(Any, source.id), limit=5)

        assert result == {
            "result_source": "ai_ranked",
            "recommendations": [
                {
                    "id": second.id,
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
                    "job_id": "second-job",
                    "title": "API Engineer",
                    "company_name": "Related Co",
                    "location": None,
                    "posted_date": None,
                    "reason": "Closest API ownership.",
                },
                {
                    "id": first.id,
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
                    "job_id": "first-job",
                    "title": "Platform Engineer",
                    "company_name": "Related Co",
                    "location": None,
                    "posted_date": None,
                    "reason": "Similar platform work.",
                },
            ],
        }

        app = FastAPI()
        app.include_router(recommendations_router, prefix="/api")

        def existing_session():
            yield db

        app.dependency_overrides[get_db] = existing_session
        with TestClient(app) as client:
            response = client.get(f"/api/internal/jobs/{source.id}/similar")
        assert response.status_code == 200, response.text
        payload = response.json()
        assert payload["result_source"] == "ai_ranked"
        assert [item["id"] for item in payload["recommendations"]] == [
            str(second.id),
            str(first.id),
        ]
        for item in payload["recommendations"]:
            assert item["combined_score"] is None
            assert item["semantic_score"] is None
            assert item["skill_overlap_score"] is None
            assert item["freshness_score"] is None

        first.is_deleted = True
        second.is_deleted = True
        db.commit()
        fallback = [{"id": uuid4(), "title": "Similarity fallback"}]
        monkeypatch.setattr(
            "app.services.related_jobs_service.JobRecommendationService.recommend_for_job",
            lambda _self, _job_id, *, limit: fallback[:limit],
        )
        assert service.recommend_for_job(cast(Any, source.id)) == {
            "result_source": "similarity",
            "recommendations": fallback,
        }

        service.replace_snapshot(
            source_job_id=cast(Any, source.id),
            source_evidence_hash="b" * 64,
            model_provenance={"provider": "test", "name": "model"},
            selections=[],
        )
        db.commit()
        assert service.recommend_for_job(cast(Any, source.id)) == {
            "result_source": "similarity",
            "recommendations": fallback,
        }
    finally:
        db.rollback()


def test_similarity_ranking_uses_job_id_as_the_final_stable_tie_breaker() -> None:
    lower_id = uuid4()
    higher_id = uuid4()
    if str(lower_id) > str(higher_id):
        lower_id, higher_id = higher_id, lower_id
    common = (0.9, 0.9, 0.7)
    entries = [
        (*common, SimpleNamespace(id=lower_id, posted_date=None, title="Same"), None),
        (*common, SimpleNamespace(id=higher_id, posted_date=None, title="Same"), None),
    ]

    assert [
        entry[3].id
        for entry in sorted(entries, key=cast(Any, _recommendation_sort_key), reverse=True)
    ] == [higher_id, lower_id]


@pytest.mark.integration
def test_similarity_adapts_candidate_window_after_duplicate_title_saturation(
    monkeypatch, related_db
) -> None:
    db = related_db
    company = Company(
        company_id="adaptive-window-company",
        source_site="manual",
        source_company_id="adaptive-window-company",
        name="Adaptive Window Co",
    )
    db.add(company)
    db.flush()
    source = Job(
        id=cast(Any, UUID(int=1)),
        job_id="adaptive-window-source",
        source_site="manual",
        source_job_id="adaptive-window-source",
        company_id=company.id,
        title="Adaptive window source",
        description="Source description",
    )
    duplicates = [
        Job(
            id=cast(Any, UUID(int=100 + index)),
            job_id=f"adaptive-duplicate-{index:03d}",
            source_site="manual",
            source_job_id=f"adaptive-duplicate-{index:03d}",
            company_id=company.id,
            title="Adaptive duplicate",
            description="Duplicate description",
        )
        for index in range(50)
    ]
    unique = [
        Job(
            id=cast(Any, UUID(int=2 + index)),
            job_id=f"adaptive-unique-{index}",
            source_site="manual",
            source_job_id=f"adaptive-unique-{index}",
            company_id=company.id,
            title=f"Adaptive unique {index}",
            description="Unique description",
        )
        for index in range(5)
    ]
    db.add_all([source, *duplicates, *unique])
    db.commit()

    _stub_unavailable_intelligence(monkeypatch)
    fake_meili = FakeSimilarMeilisearchService(
        {
            source.job_id or "": [
                *(_make_hit(job, 1.0) for job in duplicates),
                *(_make_hit(job, 0.99) for job in unique),
            ]
        }
    )

    db.expunge_all()
    loaded = []

    @event.listens_for(db, "loaded_as_persistent")
    def record_load(_db, obj):
        if isinstance(obj, (Job, Company)):
            loaded.append(obj.id)

    result = JobRecommendationService(
        db, meilisearch_service=cast(Any, fake_meili)
    ).recommend_for_job(cast(Any, source.id), limit=5)

    assert loaded == [source.id]
    assert len(result) == 5
    assert all(row["company_name"] == company.name for row in result)
    assert sum(item["job_id"].startswith("adaptive-unique-") for item in result) == 4
    assert sum(item["title"] == "Adaptive duplicate" for item in result) == 1

    # Lexical ranking can use descriptions that the caller loaded previously.
    cached = db.get(Job, unique[0].id)
    lexical = JobRecommendationService(db)._hydrate_similar_hits(
        cast(UUID, source.id), [_make_hit(unique[0])], seen_ids=set(), lexical=True,
    )
    assert lexical[0][0] is cached
    assert cached.description == "Unique description"


def test_similarity_ranking_keeps_missing_posting_dates_after_stored_dates() -> None:
    common = (0.9, 0.9, 0.0)
    dated = SimpleNamespace(
        id=uuid4(), posted_date=datetime(2020, 1, 1), title="Same"
    )
    undated = SimpleNamespace(id=uuid4(), posted_date=None, title="Same")
    entries = [(*common, undated, None), (*common, dated, None)]

    assert [
        entry[3]
        for entry in sorted(entries, key=cast(Any, _recommendation_sort_key), reverse=True)
    ] == [dated, undated]


def test_posted_date_sort_key_preserves_minimum_and_offset_evidence() -> None:
    offset_value = datetime(2020, 1, 2, 8, tzinfo=timezone(timedelta(hours=8)))
    utc_value = datetime(2020, 1, 2, tzinfo=UTC)
    naive_value = datetime(2020, 1, 2)

    assert posted_date_sort_key(offset_value) == posted_date_sort_key(utc_value)
    assert posted_date_sort_key(naive_value) == posted_date_sort_key(utc_value)
    assert posted_date_sort_key(datetime.min) > posted_date_sort_key(None)
    assert offset_value.isoformat() == "2020-01-02T08:00:00+08:00"
    assert naive_value.tzinfo is None


@pytest.mark.integration
def test_similarity_fallback_orders_mixed_dates_through_related_http(
    monkeypatch, related_db
) -> None:
    db = related_db
    company = Company(
        company_id="similarity-date-company",
        source_site="jobsdb",
        source_company_id="similarity-date-company",
        name="Similarity Date Co",
    )
    db.add(company)
    db.flush()
    source = Job(
        id=cast(Any, uuid4()),
        job_id="similarity-date-source",
        source_site="jobsdb",
        source_job_id="similarity-date-source",
        company_id=company.id,
        title="Source role",
        description="Python source",
        posted_date=datetime(2020, 1, 1),
    )
    dated = Job(
        id=cast(Any, uuid4()),
        job_id="similarity-date-dated",
        source_site="jobsdb",
        source_job_id="similarity-date-dated",
        company_id=company.id,
        title="Dated candidate",
        description="Python dated",
        posted_date=datetime(2020, 1, 2),
    )
    undated = Job(
        id=cast(Any, uuid4()),
        job_id="similarity-date-undated",
        source_site="jobsdb",
        source_job_id="similarity-date-undated",
        company_id=company.id,
        title="Undated candidate",
        description="Python undated",
        posted_date=None,
    )
    db.add_all((source, dated, undated))
    db.commit()

    _stub_unavailable_intelligence(monkeypatch)
    fake_meili = FakeSimilarMeilisearchService(
        {
            source.job_id or "": [
                _make_hit(undated, 1.0),
                _make_hit(dated, 1.0),
            ]
        }
    )

    result = JobRecommendationService(
        db, meilisearch_service=cast(Any, fake_meili)
    ).recommend_for_job(cast(Any, source.id), limit=2)
    assert [item["job_id"] for item in result] == [
        "similarity-date-dated",
        "similarity-date-undated",
    ]

    monkeypatch.setattr(
        "app.services.job_recommendation_service.JobRecommendationService._resolve_meilisearch_service",
        lambda _self: fake_meili,
    )
    app = FastAPI()
    app.include_router(recommendations_router, prefix="/api")

    def existing_session():
        yield db

    app.dependency_overrides[get_db] = existing_session
    with TestClient(app) as client:
        response = client.get(f"/api/internal/jobs/{source.id}/similar?limit=2")
    assert response.status_code == 200, response.text
    assert [
        item["job_id"] for item in response.json()["recommendations"]
    ] == ["similarity-date-dated", "similarity-date-undated"]
