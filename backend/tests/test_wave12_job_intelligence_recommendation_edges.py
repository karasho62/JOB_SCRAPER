"""Wave 12C edge-case tests for Job Intelligence and Recommendation services (Issue #555)."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID, uuid4

import httpx
import pytest
from sqlalchemy import create_engine
from sqlalchemy.dialects.postgresql import JSONB, UUID as PG_UUID
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from app.database import Base
from app.job_intelligence.enrichment_evidence import (
    JobEnrichmentEvidence,
    source_enrichment_input_fingerprint,
)
from app.job_intelligence.read_state import resolve_job_intelligence_state
from app.models.company import Company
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
from app.search.meilisearch_service import MeilisearchSimilarHit, MeilisearchSyncService
from app.services.job_recommendation_service import (
    JobRecommendationService,
    _cosine_similarity,
    _freshness_score,
    _narrow_candidates_for_ranking,
    _normalized_governed_skill_names,
    _safe_finite_score,
)
from app.services.recommendation_client import (
    RecommendationClient,
    RecommendationClientResponseError,
    RecommendationClientUnavailableError,
)
from app.services.related_jobs_service import RelatedJobsService


@compiles(PG_UUID, "sqlite")
def _compile_pg_uuid_sqlite(_type: Any, _compiler: Any, **_kwargs: Any) -> str:
    return "CHAR(32)"


@compiles(JSONB, "sqlite")
def _compile_jsonb_sqlite(_type: Any, _compiler: Any, **_kwargs: Any) -> str:
    return "TEXT"


def _sqlite_session() -> Session:
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(
        engine,
        tables=[
            Company.__table__,
            Job.__table__,
            ManualJobEvidence.__table__,
            SocialPostJobEvidence.__table__,
            JobSourceAttributeProjection.__table__,
            JobRelatedJobsSnapshot.__table__,
            JobRelatedJobsSnapshotItem.__table__,
            EmploymentType.__table__,
            JobEmploymentType.__table__,
        ],
    )
    return sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)()


class _EmptySimilarMeilisearch:
    def __init__(self, hits: list[MeilisearchSimilarHit] | None = None) -> None:
        self.hits = list(hits or [])

    def get_similar_jobs(
        self,
        source_job_id: str,
        *,
        limit: int = 50,
        offset: int = 0,
        filter_expression: str | None = None,
        embedder: str = "default",
    ) -> list[MeilisearchSimilarHit]:
        del source_job_id, filter_expression, embedder
        return self.hits[offset : offset + limit]


def test_recommendation_client_unavailable_http_and_invalid_json_edges() -> None:
    unconfigured = RecommendationClient(base_url=None)
    with pytest.raises(RecommendationClientUnavailableError, match="not configured"):
        asyncio.run(unconfigured.get_job_recommendations(uuid4()))

    def _connect_error(_request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("connection refused")

    unreachable = RecommendationClient(
        base_url="http://rec.local",
        transport=httpx.MockTransport(_connect_error),
    )
    with pytest.raises(RecommendationClientUnavailableError, match="ConnectError"):
        asyncio.run(unreachable.get_job_recommendations(uuid4()))

    def _http_error_json(request: httpx.Request) -> httpx.Response:
        del request
        return httpx.Response(503, json={"detail": "model warming"})

    json_err_client = RecommendationClient(
        base_url="http://rec.local",
        transport=httpx.MockTransport(_http_error_json),
    )
    with pytest.raises(RecommendationClientResponseError) as json_exc:
        asyncio.run(json_err_client.get_job_recommendations(uuid4()))
    assert json_exc.value.status_code == 503
    assert json_exc.value.detail == {"detail": "model warming"}

    def _http_error_text(request: httpx.Request) -> httpx.Response:
        del request
        return httpx.Response(502, text="bad gateway")

    text_err_client = RecommendationClient(
        base_url="http://rec.local",
        transport=httpx.MockTransport(_http_error_text),
    )
    with pytest.raises(RecommendationClientResponseError) as text_exc:
        asyncio.run(text_err_client.get_job_recommendations(uuid4()))
    assert text_exc.value.status_code == 502
    assert text_exc.value.detail == {
        "code": "recommendation_api_error",
        "message": "bad gateway",
    }

    def _invalid_json(request: httpx.Request) -> httpx.Response:
        del request
        return httpx.Response(200, content=b"{bad-json")

    bad_json_client = RecommendationClient(
        base_url="http://rec.local",
        transport=httpx.MockTransport(_invalid_json),
    )
    with pytest.raises(RecommendationClientResponseError) as bad_json_exc:
        asyncio.run(bad_json_client.get_job_recommendations(uuid4()))
    assert bad_json_exc.value.status_code == 502
    assert bad_json_exc.value.detail["code"] == "recommendation_api_invalid_response"

    seen_params: list[tuple[str, str]] = []

    def _ok_handler(request: httpx.Request) -> httpx.Response:
        seen_params.extend(request.url.params.items())
        return httpx.Response(200, json={"recommendations": []})

    ok_client = RecommendationClient(
        base_url="http://rec.local",
        transport=httpx.MockTransport(_ok_handler),
    )
    target_id = uuid4()
    payload = asyncio.run(ok_client.get_job_recommendations(target_id, limit=3))
    assert payload == {"recommendations": []}
    assert ("job_id", str(target_id)) in seen_params
    assert ("limit", "3") in seen_params


def test_job_recommendation_scoring_narrowing_and_hydration_edges() -> None:
    assert _cosine_similarity(None, [1.0, 0.0]) == 0.0
    assert _cosine_similarity([1.0], [1.0, 2.0]) == 0.0
    assert _cosine_similarity([0.0, 0.0], [1.0, 0.0]) == 0.0
    assert _cosine_similarity([float("nan"), 1.0], [1.0, 1.0]) == 0.0
    assert _cosine_similarity([float("inf"), 1.0], [1.0, 1.0]) == 0.0
    assert _cosine_similarity([2.0, 0.0], [5.0, 0.0]) == pytest.approx(1.0)
    assert _cosine_similarity([1.0, 0.0], [-1.0, 0.0]) == pytest.approx(-1.0)

    now_naive = datetime.now(UTC).replace(tzinfo=None)
    assert _freshness_score(None) == 0.0
    assert _freshness_score(now_naive - timedelta(days=3)) == 1.0
    assert _freshness_score(datetime.now(UTC) - timedelta(days=15)) == 0.7
    assert _freshness_score(datetime.now(UTC) - timedelta(days=60)) == 0.4
    assert _freshness_score(datetime.now(UTC) - timedelta(days=120)) == 0.0

    assert _safe_finite_score(None) == 0.0
    assert _safe_finite_score("not-a-number") == 0.0
    assert _safe_finite_score(float("nan")) == 0.0
    assert _safe_finite_score(float("inf")) == 0.0
    assert _safe_finite_score("0.75") == 0.75

    assert _normalized_governed_skill_names(None) == set()
    assert _normalized_governed_skill_names({"governed_skill_names": "Python"}) == set()
    assert _normalized_governed_skill_names(
        {"governed_skill_names": [" Python ", "", "fastapi"]}
    ) == {"python", "fastapi"}

    # Duplicate titles must not starve distinct titles within narrow_cap = 6 (limit=2).
    now = datetime.now(UTC)
    duplicate_rows: list[tuple[Job, Company | None, float]] = [
        (
            cast(Job, SimpleNamespace(id=uuid4(), title="Backend Engineer", posted_date=now)),
            None,
            0.99 - (idx * 0.01),
        )
        for idx in range(6)
    ]
    distinct_titles = ("Data Engineer", "Platform Architect", "Site Reliability Engineer")
    distinct_rows: list[tuple[Job, Company | None, float]] = [
        (
            cast(Job, SimpleNamespace(id=uuid4(), title=title, posted_date=now)),
            None,
            0.70 - (idx * 0.01),
        )
        for idx, title in enumerate(distinct_titles)
    ]
    narrowed = _narrow_candidates_for_ranking([*duplicate_rows, *distinct_rows], limit=2)
    assert len(narrowed) == 6
    narrowed_titles = [str(job.title) for job, _company, _score in narrowed]
    assert "Backend Engineer" in narrowed_titles
    for title in distinct_titles:
        assert title in narrowed_titles

    db = _sqlite_session()
    try:
        company = Company(
            id=cast(Any, uuid4()),
            company_id="manual:rec-co",
            source_site="manual",
            source_company_id="manual:rec-co",
            name="Rec Co",
        )
        source = Job(
            id=cast(Any, uuid4()),
            job_id="jobsdb:src-1",
            source_site="jobsdb",
            source_job_id="src-1",
            title="Senior Python Engineer",
            company_id=company.id,
        )
        candidate = Job(
            id=cast(Any, uuid4()),
            job_id="jobsdb:cand-1",
            source_site="jobsdb",
            source_job_id="cand-1",
            title="Platform Python Engineer",
            company_id=company.id,
        )
        db.add_all([company, source, candidate])
        db.commit()

        bad_hit = MeilisearchSimilarHit(
            doc_id="jobsdb__cand-1",
            db_id="not-a-uuid",
            job_id="jobsdb:cand-1",
            title="Platform Python Engineer",
            cosine_score=0.85,
            ranking_score=0.92,
        )
        svc = JobRecommendationService(
            db,
            meilisearch_service=cast(MeilisearchSyncService, _EmptySimilarMeilisearch([bad_hit])),
        )
        with pytest.raises(ValueError, match="not found"):
            svc.recommend_for_job(uuid4())
        assert svc.recommend_for_job(cast(UUID, source.id), limit=0) == []

        hydrated = svc._hydrate_similar_hits(
            cast(UUID, source.id),
            [bad_hit],
            seen_ids=set(),
        )
        assert len(hydrated) == 1
        assert hydrated[0][0].id == candidate.id
    finally:
        db.close()


def test_related_jobs_snapshot_validation_replacement_and_stale_fallback() -> None:
    db = _sqlite_session()
    try:
        company = Company(
            id=cast(Any, uuid4()),
            company_id="jobsdb:rel-co",
            source_site="jobsdb",
            source_company_id="rel-co",
            name="Related Co",
        )
        source_job = Job(
            id=cast(Any, uuid4()),
            job_id="jobsdb:rel-src",
            source_site="jobsdb",
            source_job_id="rel-src",
            title="Staff Engineer",
            description="Original description",
            company_id=company.id,
        )
        target_1 = Job(
            id=cast(Any, uuid4()),
            job_id="jobsdb:rel-t1",
            source_site="jobsdb",
            source_job_id="rel-t1",
            title="Principal Engineer",
            company_id=company.id,
        )
        target_2 = Job(
            id=cast(Any, uuid4()),
            job_id="jobsdb:rel-t2",
            source_site="jobsdb",
            source_job_id="rel-t2",
            title="Lead Engineer",
            company_id=company.id,
        )
        db.add_all([company, source_job, target_1, target_2])
        db.flush()

        attr_hash = "a" * 64
        db.add(
            JobSourceAttributeProjection(
                job_id=cast(Any, source_job.id),
                source_site="jobsdb",
                evidence_hash=attr_hash,
            )
        )
        db.commit()

        service = RelatedJobsService(
            db,
            meilisearch_service=cast(MeilisearchSyncService, _EmptySimilarMeilisearch()),
        )

        with pytest.raises(ValueError, match="at most 5"):
            service.replace_snapshot(
                source_job_id=cast(UUID, source_job.id),
                source_evidence_hash="h",
                model_provenance={},
                selections=[{"job_id": str(uuid4()), "reason": "ok"} for _ in range(6)],
            )
        with pytest.raises(ValueError):
            service.replace_snapshot(
                source_job_id=cast(UUID, source_job.id),
                source_evidence_hash="h",
                model_provenance={},
                selections=[{"job_id": "invalid-uuid", "reason": "ok"}],
            )
        with pytest.raises(ValueError, match="reason is required"):
            service.replace_snapshot(
                source_job_id=cast(UUID, source_job.id),
                source_evidence_hash="h",
                model_provenance={},
                selections=[{"job_id": str(target_1.id), "reason": "   "}],
            )
        db.rollback()

        evidence_hash = source_enrichment_input_fingerprint(source_job, attr_hash)
        service.replace_snapshot(
            source_job_id=cast(UUID, source_job.id),
            source_evidence_hash=evidence_hash,
            model_provenance={"provider": "test"},
            selections=[
                {"job_id": str(target_1.id), "reason": "First match"},
            ],
        )
        service.replace_snapshot(
            source_job_id=cast(UUID, source_job.id),
            source_evidence_hash=evidence_hash,
            model_provenance={"provider": "test", "rev": 2},
            selections=[
                {"job_id": str(target_2.id), "reason": "Replaced match"},
            ],
        )
        db.commit()

        fresh = service.recommend_for_job(cast(UUID, source_job.id))
        assert fresh["result_source"] == "ai_ranked"
        assert [row["id"] for row in fresh["recommendations"]] == [target_2.id]
        assert fresh["recommendations"][0]["reason"] == "Replaced match"

        # Source title mutation invalidates the fingerprint -> falls back cleanly to similarity.
        source_job.title = "Updated Staff Engineer"
        db.commit()
        stale = service.recommend_for_job(cast(UUID, source_job.id))
        assert stale == {"result_source": "similarity", "recommendations": []}
    finally:
        db.close()


def test_enrichment_evidence_batch_gating_and_read_state_freshness_matrix() -> None:
    db = _sqlite_session()
    try:
        evidence = JobEnrichmentEvidence(db)
        assert evidence.inspect_support_batch([]) == {}

        company = Company(
            id=cast(Any, uuid4()),
            company_id="manual:ev-co",
            source_site="manual",
            source_company_id="manual:ev-co",
            name="Evidence Co",
        )
        db.add(company)
        db.flush()

        manual_missing = Job(
            id=cast(Any, uuid4()),
            job_id="manual:1",
            source_site="manual",
            source_job_id="1",
            title="Manual Missing",
            description="Desc",
            company_id=company.id,
        )
        manual_nodesc = Job(
            id=cast(Any, uuid4()),
            job_id="manual:2",
            source_site="manual",
            source_job_id="2",
            title="Manual No Desc",
            description="   ",
            company_id=company.id,
        )
        manual_ok = Job(
            id=cast(Any, uuid4()),
            job_id="manual:3",
            source_site="manual",
            source_job_id="3",
            title="Manual Ok",
            description="Full description",
            company_id=company.id,
        )
        social_missing = Job(
            id=cast(Any, uuid4()),
            job_id="social_post:1",
            source_site="social_post",
            source_job_id="1",
            title="Social Missing",
            description="Desc",
            company_id=company.id,
        )
        source_missing = Job(
            id=cast(Any, uuid4()),
            job_id="jobsdb:1",
            source_site="jobsdb",
            source_job_id="1",
            title="Source Missing",
            description="Desc",
            company_id=company.id,
        )
        source_ok = Job(
            id=cast(Any, uuid4()),
            job_id="jobsdb:2",
            source_site="jobsdb",
            source_job_id="2",
            title="Source Ok",
            description="Desc",
            company_id=company.id,
        )
        db.add_all(
            [manual_missing, manual_nodesc, manual_ok, social_missing, source_missing, source_ok]
        )
        db.flush()
        db.add_all(
            [
                ManualJobEvidence(
                    job_id=cast(Any, manual_nodesc.id),
                    evidence_hash="1" * 64,
                    operator_authored_fields=[],
                ),
                ManualJobEvidence(
                    job_id=cast(Any, manual_ok.id),
                    evidence_hash="2" * 64,
                    operator_authored_fields=[],
                ),
                JobSourceAttributeProjection(
                    job_id=cast(Any, source_ok.id),
                    source_site="jobsdb",
                    evidence_hash="3" * 64,
                ),
            ]
        )
        db.commit()

        batch = evidence.inspect_support_batch(
            [manual_missing, manual_nodesc, manual_ok, social_missing, source_missing, source_ok]
        )
        assert batch[cast(UUID, manual_missing.id)] == (False, "manual_evidence_missing")
        assert batch[cast(UUID, manual_nodesc.id)] == (False, "needs_job_description")
        assert batch[cast(UUID, manual_ok.id)] == (True, None)
        assert batch[cast(UUID, social_missing.id)] == (False, "social_post_evidence_missing")
        assert batch[cast(UUID, source_missing.id)] == (False, "source_attributes_missing")
        assert batch[cast(UUID, source_ok.id)] == (True, None)
    finally:
        db.close()

    enriched_at = datetime.now(UTC)
    manual_stale = resolve_job_intelligence_state(
        SimpleNamespace(source_site="manual", description="x", ai_enriched_at=enriched_at),
        saved_source_hash=None,
        attribute_hash=None,
        saved_manual_hash="old",
        manual_hash="new",
    )
    assert (manual_stale.freshness, manual_stale.eligibility, manual_stale.is_manual) == (
        "stale",
        "stale",
        True,
    )

    social_empty = resolve_job_intelligence_state(
        SimpleNamespace(source_site="social_post", description="", ai_enriched_at=None),
        saved_source_hash=None,
        attribute_hash=None,
        saved_manual_hash=None,
        manual_hash=None,
        saved_social_post_hash=None,
        social_post_hash="h",
    )
    assert (social_empty.freshness, social_empty.eligibility, social_empty.is_social_post) == (
        "not_enriched",
        "needs_job_description",
        True,
    )

    source_job_stub = SimpleNamespace(
        source_site="jobsdb",
        source_job_id="10",
        title="Engineer",
        description="Build",
        source_classification_name="IT",
        source_subclassification_name="Backend",
        ai_enriched_at=enriched_at,
    )
    fp = source_enrichment_input_fingerprint(cast(Job, source_job_stub), "attr-h")
    source_current = resolve_job_intelligence_state(
        source_job_stub,
        saved_source_hash=fp,
        attribute_hash="attr-h",
        saved_manual_hash=None,
        manual_hash=None,
    )
    assert (source_current.freshness, source_current.eligibility) == ("current", "current")
