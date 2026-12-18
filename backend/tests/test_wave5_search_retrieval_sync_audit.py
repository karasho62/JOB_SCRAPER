from __future__ import annotations

import asyncio
import json
import math
from types import SimpleNamespace
from uuid import uuid4

import httpx
import numpy as np
import pytest
from meilisearch.errors import MeilisearchApiError
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.database import Base
from app.models.company import Company
from app.models.current_taxonomy import (
    CurrentJobSkillAssignment,
    CurrentJobSkillMention,
    CurrentSkillCandidate,
    CurrentTaxonomyNodeRecord,
)
from app.models.job import Job
from app.models.manual_job import ManualJobEvidence
from app.models.social_hiring import SocialPostJobEvidence
from app.models.source_job_attributes import (
    EmploymentType,
    JobEmploymentType,
    JobSourceAttributeProjection,
)
from app.schemas.job_search import (
    JobSearchLayerSchema,
    JobSearchRequestSchema,
    JobSearchScopeSchema,
)
from app.search.meilisearch_service import (
    MeilisearchSyncError,
    MeilisearchSyncService,
    OnnxEmbeddingProvider,
    sanitize_finite_vector,
)
from app.services.job_recommendation_service import (
    JobRecommendationService,
    _cosine_similarity,
    _narrow_candidates_for_ranking,
)
from app.services.recommendation_client import (
    RecommendationClient,
    RecommendationClientResponseError,
)
from app.services.retrieval_client import RetrievalClient
from app.services.retrieval_service import RetrievalService


def _session():
    engine = create_engine(
        "sqlite://",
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
            EmploymentType.__table__,
            JobEmploymentType.__table__,
            CurrentTaxonomyNodeRecord.__table__,
            CurrentJobSkillAssignment.__table__,
            CurrentJobSkillMention.__table__,
            CurrentSkillCandidate.__table__,
        ],
    )
    return sessionmaker(bind=engine, expire_on_commit=False)(), engine


def test_cosine_similarity_and_sanitize_finite_vector_guard_null_nan_and_mismatch():
    assert sanitize_finite_vector(None) is None
    assert sanitize_finite_vector([]) is None
    assert sanitize_finite_vector([1.0, float("nan")]) is None
    assert sanitize_finite_vector([1.0, float("inf")]) is None
    assert sanitize_finite_vector([1, 2.5]) == [1.0, 2.5]

    assert _cosine_similarity(None, [1.0, 0.0]) == 0.0
    assert _cosine_similarity([], []) == 0.0
    assert _cosine_similarity([1.0, 2.0], [1.0]) == 0.0
    assert _cosine_similarity([1.0, float("nan")], [1.0, 0.0]) == 0.0
    assert _cosine_similarity([1.0, float("inf")], [1.0, 0.0]) == 0.0
    assert _cosine_similarity([0.0, 0.0], [1.0, 1.0]) == 0.0
    assert math.isclose(_cosine_similarity([1.0, 0.0], [1.0, 0.0]), 1.0)


def test_recommendations_handle_null_and_nan_ranking_scores():
    db, engine = _session()
    try:
        company = Company(
            company_id=f"co-{uuid4()}",
            source_site="jobsdb",
            source_company_id=f"sc-{uuid4()}",
            name="RecCo",
        )
        db.add(company)
        db.flush()
        source = Job(
            job_id="jobsdb:src-1",
            source_site="jobsdb",
            source_job_id="src-1",
            company=company,
            title="Python Engineer",
        )
        cand1 = Job(
            job_id="jobsdb:cand-1",
            source_site="jobsdb",
            source_job_id="cand-1",
            company=company,
            title="Backend Python Engineer",
        )
        cand2 = Job(
            job_id="jobsdb:cand-2",
            source_site="jobsdb",
            source_job_id="cand-2",
            company=company,
            title="Data Python Engineer",
        )
        db.add_all([source, cand1, cand2])
        db.commit()

        narrowed = _narrow_candidates_for_ranking(
            [(cand1, company, None), (cand2, company, float("nan"))],
            limit=2,
        )
        assert len(narrowed) == 2

        class _FakeIndex:
            def get_similar_documents(self, _params):
                return {
                    "hits": [
                        {
                            "id": "doc-1",
                            "db_id": str(cand1.id),
                            "job_id": cand1.job_id,
                            "title": cand1.title,
                            "_rankingScore": None,
                        },
                        {
                            "id": "doc-2",
                            "db_id": str(cand2.id),
                            "job_id": cand2.job_id,
                            "title": cand2.title,
                            "_rankingScore": float("nan"),
                        },
                    ]
                }

        svc = MeilisearchSyncService.__new__(MeilisearchSyncService)
        svc.index_name = "jobs"
        fake_index = _FakeIndex()
        svc._client = SimpleNamespace(index=lambda _name: fake_index)
        svc.embedding_backend = "onnx"
        svc._vector_provider = object()

        recs = JobRecommendationService(db, meilisearch_service=svc).recommend_for_job(
            source.id,
            limit=2,
        )
        assert len(recs) == 2
        for rec in recs:
            assert math.isfinite(rec["semantic_score"])
            assert math.isfinite(rec["combined_score"])
    finally:
        db.close()
        engine.dispose()


def test_onnx_and_meilisearch_reject_nan_vectors_and_fallback_to_lexical():
    provider = OnnxEmbeddingProvider(model_name="dummy/model")

    class _NaNSession:
        def run(self, _outputs, _feeds):
            return [np.array([[[float("nan"), 1.0]]], dtype=np.float32)]

    class _Tokenizer:
        def encode_batch(self, chunk):
            return [SimpleNamespace(ids=[1], attention_mask=[1]) for _ in chunk]

    provider._ensure_loaded = lambda: (
        _NaNSession(),
        _Tokenizer(),
        {"input_ids", "attention_mask"},
    )

    with pytest.raises(RuntimeError, match="non-finite"):
        provider.embed_texts(["python"])

    class _BadProvider:
        def embed_texts(self, _texts):
            return [[float("nan"), 0.5]]

        def embed_query(self, _text):
            return [float("nan"), 0.5]

    svc = MeilisearchSyncService.__new__(MeilisearchSyncService)
    svc.index_name = "jobs"
    svc.embedding_backend = "onnx"
    svc._vector_provider = _BadProvider()
    with pytest.raises(MeilisearchSyncError, match="empty or non-finite"):
        svc._embed_documents([{"id": "1", "title": "Python"}])

    db, engine = _session()
    try:
        scope = JobSearchScopeSchema(
            layers=[JobSearchLayerSchema(client_id="root", text_expression="python")]
        )
        query_text, _filter_expr, impossible, mode, vector = svc._compile_scope_search_params(
            db,
            scope,
            retrieval_mode="hybrid",
            query_vector=[float("nan"), 0.2],
        )
        assert not impossible
        assert mode == "lexical"
        assert vector is None
        assert query_text == "python"
    finally:
        db.close()
        engine.dispose()


def test_delete_db_ids_ignores_index_not_found_and_retrieval_rejects_nan_query_vector():
    class _MissingIndex:
        def delete_documents(self, **_kwargs):
            req = SimpleNamespace(status_code=404, text=json.dumps({"code": "index_not_found", "message": "not found"}))
            raise MeilisearchApiError("Index jobs not found", req)

    svc = MeilisearchSyncService.__new__(MeilisearchSyncService)
    svc.index_name = "jobs"
    missing_index = _MissingIndex()
    svc._client = SimpleNamespace(index=lambda _name: missing_index)
    svc._delete_db_ids([uuid4()], wait=False)

    db, engine = _session()
    try:
        nan_model = SimpleNamespace(encode=lambda _text, normalize_embeddings=True: [float("nan"), 0.1])
        retrieval = RetrievalService(db, query_embedding_model=nan_model)
        assert retrieval._encode_optional_query_vector("python") is None

        empty_model = SimpleNamespace(embed_query=lambda _text: [])
        retrieval_empty = RetrievalService(db, query_embedding_model=empty_model)
        assert retrieval_empty._encode_optional_query_vector("python") is None
        assert retrieval_empty.search(
            JobSearchRequestSchema(
                scope=JobSearchScopeSchema(layers=[]),
                retrieval_mode="lexical",
                include_facets=False,
            )
        ).total == 0
    finally:
        db.close()
        engine.dispose()


def test_internal_clients_disable_trust_env_and_handle_invalid_json(monkeypatch):
    monkeypatch.setenv("ALL_PROXY", "socks5h://127.0.0.1:7890")
    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:7890")

    def _rec_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/bad"):
            return httpx.Response(200, content=b"not-json")
        return httpx.Response(200, json={"source_job_id": str(uuid4()), "result_source": "live", "recommendations": []})

    rec_client = RecommendationClient(
        base_url="http://recommendation-api:8000",
        transport=httpx.MockTransport(_rec_handler),
    )
    payload = asyncio.run(rec_client.get_job_recommendations(uuid4(), limit=3))
    assert payload["result_source"] == "live"

    async def _bad_rec():
        def _bad_handler(_request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, content=b"not-json")

        bad_client = RecommendationClient(
            base_url="http://recommendation-api:8000",
            transport=httpx.MockTransport(_bad_handler),
        )
        await bad_client.get_job_recommendations(uuid4(), limit=3)

    with pytest.raises(RecommendationClientResponseError) as exc_info:
        asyncio.run(_bad_rec())
    assert exc_info.value.status_code == 502

    ret_client = RetrievalClient(
        base_url="http://retrieval-api:8000",
        transport=httpx.MockTransport(
            lambda req: httpx.Response(200, content=b"id\n", headers={"x-export-row-count": "1"})
            if req.url.path.endswith("/export")
            else httpx.Response(200, json={"total": 0, "jobs": []})
        ),
    )
    assert asyncio.run(ret_client.search_jobs({"scope": {"layers": []}}))["total"] == 0
    assert asyncio.run(ret_client.export_jobs_csv({"scope": {"layers": []}})).row_count == 1
