"""Wave 14G edge-case coverage for Meilisearch indexer/search failures and stats aggregation."""

from __future__ import annotations

from datetime import UTC, datetime
import json
import math
from types import SimpleNamespace
from typing import Any, cast
from uuid import uuid4

from fastapi import FastAPI
from fastapi.testclient import TestClient
import httpx
from meilisearch.errors import MeilisearchApiError, MeilisearchCommunicationError
import pytest
import requests
from sqlalchemy import UUID as SQLAlchemyUUID, create_engine, event
from sqlalchemy.dialects.postgresql import UUID as PostgreSQLUUID
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.api.stats import _percentage, get_skill_dashboard_bucket, router as stats_router
from app.database import Base, get_db
from app.models.canonical_employer import CanonicalEmployer, CompanyIndustry
from app.models.company import Company
from app.models.current_taxonomy import (
    CurrentJobSkillAssignment,
    CurrentTaxonomyNodeRecord,
)
from app.models.enrichment_run import EnrichmentRun, EnrichmentRunItem
from app.models.job import Job
from app.models.manual_job import ManualJobEvidence
from app.models.related_jobs_snapshot import JobRelatedJobsSnapshot
from app.models.source_job_attributes import JobSourceAttributeProjection
from app.schemas.job_search import JobSearchLayerSchema, JobSearchScopeSchema
from app.search import meilisearch_service as ms_mod
from app.search.browser_page_query import prepare_browser_page_query
from app.search.meilisearch_service import (
    RANKED_RESULT_LIMIT,
    DeterministicHashVectorProvider,
    GeminiEmbeddingProvider,
    MeilisearchSyncError,
    MeilisearchSyncService,
    _extract_total_hits,
    build_source_classification_facet_entries,
    delete_job_id_best_effort,
    sync_job_ids_best_effort,
)
from app.search.source_classification_labels import (
    is_raw_source_classification_label,
    resolve_source_classification_label,
)


@compiles(SQLAlchemyUUID, "sqlite")
@compiles(PostgreSQLUUID, "sqlite")
def _compile_uuid_sqlite(_type: Any, _compiler: Any, **_kwargs: Any) -> str:
    return "CHAR(32)"


def _col_uuid() -> Any:
    return uuid4()


def _api_error(
    code: str,
    message: str = "meili error",
    *,
    status_code: int = 400,
) -> MeilisearchApiError:
    response = requests.Response()
    response.status_code = status_code
    response._content = json.dumps({"code": code, "message": message}).encode("utf-8")
    return MeilisearchApiError(message, response)


def _create_stats_sqlite_factory():
    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )

    @event.listens_for(engine, "connect")
    def _enable_fk(dbapi_connection: Any, _connection_record: Any) -> None:
        cursor = dbapi_connection.cursor()
        cursor.execute("PRAGMA foreign_keys=ON")
        cursor.close()

    Base.metadata.create_all(
        engine,
        tables=(
            CompanyIndustry.__table__,
            CanonicalEmployer.__table__,
            Company.__table__,
            Job.__table__,
            ManualJobEvidence.__table__,
            JobRelatedJobsSnapshot.__table__,
            JobSourceAttributeProjection.__table__,
            CurrentTaxonomyNodeRecord.__table__,
            CurrentJobSkillAssignment.__table__,
            EnrichmentRun.__table__,
            EnrichmentRunItem.__table__,
        ),
    )
    return engine, sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)


def test_stats_overview_and_skills_empty_db_ineligible_and_bucket_edges():
    assert _percentage(0, 0) == 0
    assert _percentage(1, 3) == 33

    assert get_skill_dashboard_bucket("Misc Skill", "Other") is None
    assert get_skill_dashboard_bucket("Kubernetes", "DevOps") == "Platform & Cloud"
    assert get_skill_dashboard_bucket("Windows Server", "DevOps") == "Systems & Network"
    assert get_skill_dashboard_bucket("Cloud Firewall", "DevOps") == "Security & Identity"
    assert get_skill_dashboard_bucket("Terraform", "DevOps") == "Infrastructure"
    assert get_skill_dashboard_bucket("dbt", "Data") == "Data"

    engine, factory = _create_stats_sqlite_factory()
    try:
        app = FastAPI()
        app.include_router(stats_router)

        def _override_db():
            with factory() as session:
                yield session

        app.dependency_overrides[get_db] = _override_db
        client = TestClient(app)

        # Empty DB overview + empty DB skills
        empty_overview = client.get("/api/stats/overview")
        assert empty_overview.status_code == 200
        assert empty_overview.json() == {
            "total_jobs": 0,
            "enriched_jobs": 0,
            "eligible_enriched_jobs": 0,
            "ai_eligible_jobs": 0,
            "ineligible_jobs": 0,
            "pending_enrichment": 0,
        }

        empty_skills = client.get("/api/stats/skills")
        assert empty_skills.status_code == 200
        assert empty_skills.json() == {
            "processed_total": 0,
            "matched_job_total": 0,
            "match_coverage": 0,
            "skills": [],
        }

        with factory() as db:
            co = Company(
                company_id="stats-edge-co",
                source_site="jobsdb",
                source_company_id="stats-edge-co",
                name="Stats Edge Co",
            )
            db.add(co)
            db.flush()

            # Soft-deleted job should be ignored completely.
            deleted_job = Job(
                job_id="jobsdb:del-1",
                source_site="jobsdb",
                source_job_id="del-1",
                company_id=co.id,
                title="Deleted",
                description="Full valid description text for deleted row.",
                is_deleted=True,
                ai_enriched_at=datetime.now(UTC),
            )
            # Ineligible active job (blank description, no source-ready projection).
            ineligible_job = Job(
                job_id="jobsdb:inelig-1",
                source_site="jobsdb",
                source_job_id="inelig-1",
                company_id=co.id,
                title="Ineligible",
                description=None,
            )
            # Eligible pending job (short description + source attribute projection).
            ready_pending_job = Job(
                job_id="jobsdb:ready-1",
                source_site="jobsdb",
                source_job_id="ready-1",
                company_id=co.id,
                title="Ready Pending",
                description="Short",
            )
            # Enriched eligible job.
            enriched_job = Job(
                job_id="jobsdb:enr-1",
                source_site="jobsdb",
                source_job_id="enr-1",
                company_id=co.id,
                title="Enriched",
                description="Detailed engineering job description with requirements.",
                ai_enriched_at=datetime.now(UTC),
            )
            db.add_all([deleted_job, ineligible_job, ready_pending_job, enriched_job])
            db.flush()
            db.add(
                JobSourceAttributeProjection(
                    job_id=ready_pending_job.id,
                    source_site="jobsdb",
                    evidence_hash="e" * 64,
                )
            )
            db.add(
                JobSourceAttributeProjection(
                    job_id=enriched_job.id,
                    source_site="jobsdb",
                    evidence_hash="f" * 64,
                )
            )
            db.add(
                JobRelatedJobsSnapshot(
                    source_job_id=enriched_job.id,
                    source_evidence_hash="f" * 64,
                )
            )
            db.add_all(
                [
                    CurrentTaxonomyNodeRecord(
                        taxonomy="skill",
                        code="cat_devops",
                        parent_code=None,
                        level="1",
                        labels={"en": "DevOps"},
                        sort_order=0,
                        is_active=True,
                        is_assignable=False,
                    ),
                    CurrentTaxonomyNodeRecord(
                        taxonomy="skill",
                        code="tech_infra",
                        parent_code="cat_devops",
                        level="2",
                        labels={"en": "Infra"},
                        sort_order=0,
                        is_active=True,
                        is_assignable=False,
                    ),
                    CurrentTaxonomyNodeRecord(
                        taxonomy="skill",
                        code="skill_terraform",
                        parent_code="tech_infra",
                        level="3",
                        labels={"en": "Terraform"},
                        sort_order=0,
                        is_active=True,
                        is_assignable=True,
                    ),
                ]
            )
            db.flush()
            db.add(
                CurrentJobSkillAssignment(
                    job_id=cast(Any, enriched_job.id),
                    taxonomy="skill",
                    skill_code="skill_terraform",
                    source="ai_enrichment",
                    provenance={"source": "wave14g-test"},
                    mention_count=1,
                )
            )
            db.commit()

        overview = client.get("/api/stats/overview")
        assert overview.status_code == 200
        assert overview.json() == {
            "total_jobs": 3,
            "enriched_jobs": 1,
            "eligible_enriched_jobs": 1,
            "ai_eligible_jobs": 2,
            "ineligible_jobs": 1,
            "pending_enrichment": 1,
        }

        # Category miss preserves corpus totals (processed_total=1, matched_job_total=1) with skills=[]
        filtered_miss = client.get("/api/stats/skills", params={"category": "NonExistent"})
        assert filtered_miss.status_code == 200
        assert filtered_miss.json() == {
            "processed_total": 1,
            "matched_job_total": 1,
            "match_coverage": 100,
            "skills": [],
        }

        skills_hit = client.get("/api/stats/skills")
        assert skills_hit.status_code == 200
        assert skills_hit.json()["skills"][0]["dashboard_bucket"] == "Infrastructure"
    finally:
        engine.dispose()


def test_meilisearch_client_settings_task_and_gemini_provider_failure_edges(
    monkeypatch: pytest.MonkeyPatch,
):
    svc = MeilisearchSyncService(url="http://127.0.0.1:7700", api_key="test-key")

    # _wait_task handles object and dict task info & raises MeilisearchSyncError on status='failed'.
    fake_client = SimpleNamespace(
        wait_for_task=lambda uid, timeout_in_ms=30000: (
            SimpleNamespace(status="failed", error={"code": "bad"})
            if uid == 99
            else SimpleNamespace(status="succeeded", uid=uid, timeout=timeout_in_ms)
        )
    )
    monkeypatch.setattr(svc, "_client", fake_client)
    assert svc._wait_task({"taskUid": 7}).status == "succeeded"
    with pytest.raises(MeilisearchSyncError, match="task 99 failed"):
        svc._wait_task(SimpleNamespace(task_uid=99))

    # ensure_index_settings creates index on index_not_found and propagates other API errors.
    created_calls: list[tuple[str, dict[str, str]]] = []
    updated_settings: list[dict[str, Any]] = []

    def _update_settings(payload: dict[str, Any]) -> dict[str, int]:
        updated_settings.append(payload)
        return {"taskUid": 11}

    def _create_index(name: str, opts: dict[str, str]) -> dict[str, int]:
        created_calls.append((name, opts))
        return {"taskUid": 10}

    fake_idx = SimpleNamespace(update_settings=_update_settings)

    def _get_index_not_found(_name: str) -> Any:
        raise _api_error("index_not_found", status_code=404)

    monkeypatch.setattr(
        svc,
        "_client",
        SimpleNamespace(
            get_index=_get_index_not_found,
            create_index=_create_index,
            wait_for_task=lambda uid, timeout_in_ms=30000: SimpleNamespace(status="succeeded"),
            index=lambda _name: fake_idx,
        ),
    )
    desired = svc.ensure_index_settings(wait=True, include_embedders=False)
    assert "embedders" not in desired
    assert created_calls == [(svc.index_name, {"primaryKey": "id"})]
    assert len(updated_settings) == 1
    assert svc._settings_applied is False

    monkeypatch.setattr(
        svc,
        "_client",
        SimpleNamespace(
            get_index=lambda _name: (_ for _ in ()).throw(_api_error("internal_error", status_code=500)),
        ),
    )
    with pytest.raises(MeilisearchApiError):
        svc.ensure_index_settings()

    # _ensure_settings_once degrades on vector_embedding_error and re-raises unrelated MeilisearchSyncError.
    embedder_flags: list[bool] = []

    def _flaky_ensure(*, wait: bool = True, include_embedders: bool = True) -> dict[str, Any]:
        embedder_flags.append(include_embedders)
        if include_embedders:
            raise MeilisearchSyncError("vector_embedding_error: missing vectors")
        return {}

    svc._settings_applied = False
    monkeypatch.setattr(svc, "ensure_index_settings", _flaky_ensure)
    svc._ensure_settings_once()
    assert embedder_flags == [True, False]
    assert svc._settings_applied is True

    svc._settings_applied = False
    monkeypatch.setattr(
        svc,
        "ensure_index_settings",
        lambda **_kwargs: (_ for _ in ()).throw(MeilisearchSyncError("other fatal failure")),
    )
    with pytest.raises(MeilisearchSyncError, match="other fatal failure"):
        svc._ensure_settings_once()

    # delete_index swallows index_not_found and re-raises other errors.
    svc._settings_applied = True
    monkeypatch.setattr(
        svc,
        "_client",
        SimpleNamespace(
            delete_index=lambda _name: (_ for _ in ()).throw(_api_error("index_not_found", status_code=404))
        ),
    )
    svc.delete_index(wait=True)
    assert svc._settings_applied is False

    monkeypatch.setattr(
        svc,
        "_client",
        SimpleNamespace(
            delete_index=lambda _name: (_ for _ in ()).throw(_api_error("forbidden", status_code=403))
        ),
    )
    with pytest.raises(MeilisearchApiError):
        svc.delete_index(wait=True)

    # GeminiEmbeddingProvider guards & error handling
    with pytest.raises(ValueError, match="GEMINI_API_KEY"):
        GeminiEmbeddingProvider("your_gemini_api_key_here")

    provider = GeminiEmbeddingProvider("valid-test-key", dimensions=4)
    assert provider.embed_texts([]) == []

    def _make_fake_httpx_client(post_fn):
        class _FakeClient:
            def __init__(self, **_kwargs: Any) -> None:
                pass

            def __enter__(self) -> "_FakeClient":
                return self

            def __exit__(self, *_args: Any) -> None:
                return None

            def post(self, *args: Any, **kwargs: Any) -> Any:
                return post_fn(*args, **kwargs)

        return _FakeClient

    # HTTP 503 non-2xx
    req = httpx.Request("POST", "https://generativelanguage.googleapis.com/v1beta/models/x:embedContent")
    resp_503 = httpx.Response(503, request=req, json={"error": "unavailable"})
    monkeypatch.setattr(httpx, "Client", _make_fake_httpx_client(lambda *_a, **_k: resp_503))
    with pytest.raises(httpx.HTTPStatusError):
        provider.embed_query("python")

    # Timeout
    monkeypatch.setattr(
        httpx,
        "Client",
        _make_fake_httpx_client(
            lambda *_a, **_k: (_ for _ in ()).throw(httpx.ReadTimeout("timed out", request=req))
        ),
    )
    with pytest.raises(httpx.ReadTimeout):
        provider.embed_query("python")

    # Malformed payload missing 'embedding'
    resp_malformed = httpx.Response(200, request=req, json={"unexpected": True})
    monkeypatch.setattr(httpx, "Client", _make_fake_httpx_client(lambda *_a, **_k: resp_malformed))
    with pytest.raises(KeyError):
        provider.embed_query("python")

    # Empty/non-finite vector returned by Gemini
    resp_nan = httpx.Response(200, request=req, json={"embedding": {"values": []}})
    monkeypatch.setattr(httpx, "Client", _make_fake_httpx_client(lambda *_a, **_k: resp_nan))
    with pytest.raises(RuntimeError, match="empty or non-finite"):
        provider.embed_query("python")

    # DeterministicHashVectorProvider unit-norm determinism across empty & CJK inputs
    hasher = DeterministicHashVectorProvider(dimensions=16)
    v_empty = hasher.embed_query("")
    v_cjk = hasher.embed_query("高級軟件工程師 Python")
    assert v_empty == hasher.embed_query("")
    assert len(v_cjk) == 16
    assert math.isclose(sum(x * x for x in v_cjk), 1.0, rel_tol=1e-6)
    assert all(math.isfinite(x) for x in v_empty)


def test_meilisearch_search_scope_degradation_limits_and_malformed_payloads(
    monkeypatch: pytest.MonkeyPatch,
):
    assert _extract_total_hits({"estimatedTotalHits": 42}) == 42
    assert _extract_total_hits({"totalHits": None, "estimatedTotalHits": None}, default=5) == 5

    mock_db = cast(Any, SimpleNamespace())
    empty_scope = JobSearchScopeSchema(layers=[JobSearchLayerSchema(client_id="l1", text_expression="python")])

    # 1. impossible=True short-circuits without hitting index.search.
    svc = MeilisearchSyncService(url="http://127.0.0.1:7700", api_key="test-key", embedding_backend="none")
    monkeypatch.setattr(
        svc,
        "_client",
        SimpleNamespace(
            index=lambda _n: (_ for _ in ()).throw(AssertionError("search should not run on impossible scope"))
        ),
    )
    monkeypatch.setattr(ms_mod, "build_meilisearch_filter", lambda _s, db=None: (None, True))
    res_imp = svc.search_scope(mock_db, empty_scope, include_facets=False)
    assert res_imp.total == 0
    assert res_imp.hits == []
    assert svc.collect_scope_hits(mock_db, empty_scope) == ([], 0)

    # Restore clean empty filter for remaining search degradation checks.
    monkeypatch.setattr(ms_mod, "build_meilisearch_filter", lambda _s, db=None: (None, False))

    # 2. No vector support degrades 'hybrid'/'semantic' -> 'lexical' cleanly.
    search_calls: list[dict[str, Any]] = []

    class _FakeIndex:
        def search(self, query: str, params: dict[str, Any]) -> dict[str, Any]:
            search_calls.append({"query": query, **params})
            return {"hits": None, "facetDistribution": None, "estimatedTotalHits": None}

    monkeypatch.setattr(
        svc,
        "_client",
        SimpleNamespace(
            index=lambda _n: _FakeIndex(),
            multi_search=lambda _queries: {"results": []},
        ),
    )
    monkeypatch.setattr(svc, "_plan_facet_groups", lambda _db, _s, retrieval_mode="lexical": ({}, ""))
    monkeypatch.setattr(svc, "_assemble_facet_schema", lambda _db, counts, selected_sources=frozenset(): counts)

    no_vec_res = svc.search_scope(mock_db, empty_scope, retrieval_mode="hybrid", include_facets=True)
    assert no_vec_res.effective_mode == "lexical"
    assert no_vec_res.hits == []
    assert no_vec_res.total == 0
    assert "hybrid" not in search_calls[-1]

    # 3. Local ONNX embedder failure & non-finite vector degrade hybrid -> lexical.
    broken_provider = SimpleNamespace(
        embed_query=lambda _q: (_ for _ in ()).throw(RuntimeError("onnx crash")),
        embed_texts=lambda _ts: [],
    )
    svc_onnx = MeilisearchSyncService(
        url="http://127.0.0.1:7700",
        api_key="test-key",
        embedding_backend="onnx",
        vector_provider=broken_provider,
    )
    monkeypatch.setattr(svc_onnx, "_client", SimpleNamespace(index=lambda _n: _FakeIndex()))
    degraded_onnx = svc_onnx.search_scope(mock_db, empty_scope, retrieval_mode="hybrid", include_facets=False)
    assert degraded_onnx.effective_mode == "lexical"

    nan_provider = SimpleNamespace(
        embed_query=lambda _q: [float("nan"), 1.0],
        embed_texts=lambda _ts: [],
    )
    svc_nan = MeilisearchSyncService(
        url="http://127.0.0.1:7700",
        api_key="test-key",
        embedding_backend="onnx",
        vector_provider=nan_provider,
    )
    monkeypatch.setattr(svc_nan, "_client", SimpleNamespace(index=lambda _n: _FakeIndex()))
    degraded_nan = svc_nan.search_scope(mock_db, empty_scope, retrieval_mode="semantic", include_facets=False)
    assert degraded_nan.effective_mode == "lexical"

    # 4. Ranked offset >= RANKED_RESULT_LIMIT returns hits=[] and caps total at RANKED_RESULT_LIMIT.
    valid_provider = DeterministicHashVectorProvider(dimensions=4)
    svc_ranked = MeilisearchSyncService(
        url="http://127.0.0.1:7700",
        api_key="test-key",
        embedding_backend="onnx",
        vector_provider=valid_provider,
    )
    ranked_calls: list[dict[str, Any]] = []

    class _RankedIndex:
        def search(self, query: str, params: dict[str, Any]) -> dict[str, Any]:
            ranked_calls.append({"query": query, **params})
            return {"hits": [{"id": "should-not-emit"}], "totalHits": 2500}

    monkeypatch.setattr(svc_ranked, "_client", SimpleNamespace(index=lambda _n: _RankedIndex()))
    capped = svc_ranked.search_scope(
        mock_db,
        empty_scope,
        retrieval_mode="hybrid",
        page=(RANKED_RESULT_LIMIT // 20) + 1,
        page_size=20,
        include_facets=False,
    )
    assert ranked_calls[-1]["limit"] == 0
    assert capped.hits == []
    assert capped.total == RANKED_RESULT_LIMIT
    assert capped.ranked_candidate_count == RANKED_RESULT_LIMIT

    # 5. sync_job_ids_best_effort([]) short-circuits & delete_job_id_best_effort handles transport failure.
    assert sync_job_ids_best_effort(mock_db, [], service=svc) == {"indexed": 0, "deleted": 0}

    svc._probe_ok = True
    svc._probe_until = 9999999999.0
    monkeypatch.setattr(
        svc,
        "delete_job_id",
        lambda *_a, **_k: (_ for _ in ()).throw(MeilisearchCommunicationError("reset")),
    )
    assert delete_job_id_best_effort("jobsdb:1", db=mock_db, service=svc) is False
    assert svc._probe_until == 0.0


def test_source_classification_labels_and_browser_page_query_edges(
    monkeypatch: pytest.MonkeyPatch,
):
    assert is_raw_source_classification_label("jobsdb:1024", None) is True
    assert is_raw_source_classification_label("jobsdb:1024", "1024") is True
    assert is_raw_source_classification_label("jobsdb:1024", "JOBSDB:1024") is True
    assert is_raw_source_classification_label("jobsdb:1024", "Engineering") is False

    monkeypatch.setattr(
        "app.search.source_classification_labels.get_bundled_source_classification_labels",
        lambda: {"jobsdb:1024": "Bundled IT"},
    )
    assert resolve_source_classification_label("jobsdb:1024", "Engineering", "Reg") == "Engineering"
    assert resolve_source_classification_label("jobsdb:1024", "1024", "Registry Label") == "Registry Label"
    assert resolve_source_classification_label("jobsdb:1024", "1024", None) == "Bundled IT"
    assert resolve_source_classification_label("custom:slug", None, None) == "slug"

    path_id = _col_uuid()
    monkeypatch.setattr(
        ms_mod,
        "get_cached_source_classification_catalog_rows",
        lambda _db: [
            SimpleNamespace(
                id=path_id,
                source_classification_id="jobsdb:100",
                label="100",
                registry_label="Technology",
                native_depth=1,
                source_site="jobsdb",
            ),
            SimpleNamespace(
                id=path_id,
                source_classification_id="jobsdb:1024",
                label="1024",
                registry_label=None,
                native_depth=2,
                source_site="jobsdb",
            ),
            SimpleNamespace(
                id=uuid4(),
                source_classification_id="jobsdb:1024",
                label="Software",
                registry_label=None,
                native_depth=2,
                source_site="jobsdb",
            ),
        ],
    )
    entries = build_source_classification_facet_entries(
        cast(Any, SimpleNamespace()),
        counts={"jobsdb:1024": 7},
    )
    assert entries == [
        {
            "id": "jobsdb:100",
            "label": "Technology",
            "count": 0,
            "order": 1,
            "parent_id": None,
            "level": "1",
            "source": "jobsdb",
            "path": "Technology",
        },
        {
            "id": "jobsdb:1024",
            "label": "Bundled IT",
            "count": 7,
            "order": 2,
            "parent_id": "jobsdb:100",
            "level": "2",
            "source": "jobsdb",
            "path": "Technology / Bundled IT",
        },
    ]

    # prepare_browser_page_query preserves query sentinels and handles missing canonical_employers table.
    sentinel = object()
    assert prepare_browser_page_query(sentinel) is sentinel

    engine = create_engine("sqlite:///:memory:")
    try:
        Base.metadata.create_all(engine, tables=(Company.__table__, Job.__table__))
        factory = sessionmaker(bind=engine)
        with factory() as db:
            q = prepare_browser_page_query(db.query(Job, Company).join(Company, Job.company_id == Company.id))
            assert q.all() == []
    finally:
        engine.dispose()
