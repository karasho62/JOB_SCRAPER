"""FastAPI HTTP error contract tests (400/404/409/422/502) across backend routes."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from types import SimpleNamespace
from typing import Any, cast
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from app.api import ai as ai_api
from app.api import category_routes
from app.api import companies as companies_api
from app.database import Base, get_db
from app.main import app
from app.models.canonical_employer import CanonicalEmployer
from app.models.company import Company
from app.models.company_enrichment_run import CompanyEnrichmentRun, CompanyEnrichmentRunItem
from app.models.crawl_job import CrawlJob, CrawlJobEvent
from app.models.enrichment_run import EnrichmentRun, EnrichmentRunItem
from app.services.ai_runtime_settings_service import ProfileRuntimeNotReadyError


@compiles(PG_UUID, "sqlite")
def _compile_pg_uuid_sqlite(_type: Any, _compiler: Any, **_kwargs: Any) -> str:
    return "CHAR(32)"


def _memory_session_factory() -> sessionmaker[Session]:
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(
        engine,
        tables=[
            CanonicalEmployer.__table__,
            Company.__table__,
            CompanyEnrichmentRun.__table__,
            CompanyEnrichmentRunItem.__table__,
            CrawlJob.__table__,
            CrawlJobEvent.__table__,
            EnrichmentRun.__table__,
            EnrichmentRunItem.__table__,
        ],
    )
    return sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)


@contextmanager
def _client_with_db(factory: sessionmaker[Session]) -> Iterator[TestClient]:
    previous_overrides = dict(app.dependency_overrides)

    def _override_get_db() -> Iterator[Session]:
        with factory() as session:
            yield session

    app.dependency_overrides[get_db] = _override_get_db
    try:
        yield TestClient(app)
    finally:
        app.dependency_overrides.clear()
        app.dependency_overrides.update(previous_overrides)


def test_category_and_source_classification_error_contracts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    factory = _memory_session_factory()

    def _raise_value_error(*_args: Any, **_kwargs: Any) -> list[dict[str, Any]]:
        raise ValueError("Unsupported source_site 'unknown'")

    monkeypatch.setattr(
        category_routes,
        "get_source_category_registry",
        lambda: SimpleNamespace(list_categories=_raise_value_error),
    )
    with _client_with_db(factory) as client:
        res_400 = client.get("/api/categories?source_site=unknown")
        assert res_400.status_code == 400
        assert "Unsupported source_site" in res_400.json()["detail"]

        def _raise_storage_error(*_args: Any, **_kwargs: Any) -> list[dict[str, Any]]:
            raise RuntimeError("db offline")

        monkeypatch.setattr(
            category_routes,
            "get_source_category_registry",
            lambda: SimpleNamespace(list_categories=_raise_storage_error),
        )
        res_502 = client.get("/api/categories?source_site=jobsdb")
        assert res_502.status_code == 502
        assert "Failed to load categories" in res_502.json()["detail"]

        monkeypatch.setattr(
            category_routes,
            "get_source_category_registry",
            lambda: SimpleNamespace(list_categories=lambda **_kw: []),
        )
        res_404 = client.get("/api/categories/does-not-exist")
        assert res_404.status_code == 404
        assert res_404.json()["detail"]["code"] == "SOURCE_CLASSIFICATION_UNKNOWN"

        cls_404 = client.get("/api/source-classifications/unsupported-source")
        assert cls_404.status_code == 404
        assert cls_404.json()["detail"] == "Unsupported Source"


def test_recommendation_routes_return_404_on_missing_job_and_422_on_bad_params(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    factory = _memory_session_factory()

    class _MissingRelatedJobsService:
        def __init__(self, _db: Session) -> None:
            pass

        def recommend_for_job(self, source_job_id: Any, *, limit: int = 5) -> dict[str, Any]:
            raise ValueError(f"Job {source_job_id} not found (limit={limit})")

    monkeypatch.setattr(
        "app.api.recommendations.RelatedJobsService",
        _MissingRelatedJobsService,
    )
    monkeypatch.setattr(
        "app.api.internal_recommendations.RelatedJobsService",
        _MissingRelatedJobsService,
    )

    missing_id = uuid4()
    with _client_with_db(factory) as client:
        for url in (
            f"/api/jobs/{missing_id}/similar",
            f"/api/recommendations/jobs?job_id={missing_id}",
            f"/api/internal/jobs/{missing_id}/similar",
            f"/api/internal/recommendations/jobs?job_id={missing_id}",
        ):
            res = client.get(url)
            assert res.status_code == 404
            assert "not found" in res.json()["detail"]

        assert client.get(f"/api/jobs/{missing_id}/similar?limit=0").status_code == 422
        assert client.get(f"/api/jobs/{missing_id}/similar?limit=21").status_code == 422
        assert client.get("/api/jobs/not-a-uuid/similar").status_code == 422


def test_companies_error_contracts_400_404_409_and_422(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    factory = _memory_session_factory()
    with factory() as db, db.begin():
        db.add(
            Company(
                id=cast(Any, uuid4()),
                company_id="manual:dup-1",
                source_site="manual",
                source_company_id="manual:dup-1",
                name="Acme Corp",
            )
        )

    def _raise_not_ready(_scope: str) -> Any:
        raise ProfileRuntimeNotReadyError(
            "companies",
            "Companies LLM key missing",
            code="profile_not_ready",
        )

    monkeypatch.setattr(companies_api, "ensure_profile_runtime_ready", _raise_not_ready)
    missing_company_id = uuid4()

    with _client_with_db(factory) as client:
        bad_status = client.get("/api/companies?status=unknown")
        assert bad_status.status_code == 422
        assert bad_status.json()["detail"] == "Unsupported company status filter"

        dup_res = client.post(
            "/api/companies",
            json={"company_id": "manual:dup-1", "name": "Acme Corp"},
        )
        assert dup_res.status_code == 400
        assert dup_res.json()["detail"] == "Company already exists"

        missing_get = client.get(f"/api/companies/{missing_company_id}")
        assert missing_get.status_code == 404
        assert missing_get.json()["detail"] == "Company not found"

        empty_patch = client.patch(f"/api/companies/{missing_company_id}/classification", json={})
        assert empty_patch.status_code == 422
        assert "At least one of employer_kind or primary_industry_code" in empty_patch.json()["detail"]

        null_kind = client.patch(
            f"/api/companies/{missing_company_id}/classification",
            json={"employer_kind": None},
        )
        assert null_kind.status_code == 422
        assert null_kind.json()["detail"] == "employer_kind must be 'direct' or 'agency'"

        missing_patch = client.patch(
            f"/api/companies/{missing_company_id}/classification",
            json={"employer_kind": "agency"},
        )
        assert missing_patch.status_code == 404
        assert missing_patch.json()["detail"] == "Company not found"

        regen_422 = client.post(
            "/api/companies/enrichment-runs",
            json={"mode": "regenerate_existing", "requested_limit": 5},
        )
        assert regen_422.status_code == 422

        conflict_run = client.post(
            "/api/companies/enrichment-runs",
            json={"mode": "generate_missing", "requested_limit": 5},
        )
        assert conflict_run.status_code == 409
        assert "Companies LLM key missing" in conflict_run.json()["detail"]

        monkeypatch.setattr(
            companies_api,
            "ensure_profile_runtime_ready",
            lambda _scope: SimpleNamespace(),
        )
        missing_options = client.post("/api/companies/enrichment-runs")
        assert missing_options.status_code == 422
        assert missing_options.json()["detail"] == "Company Enrichment run options are required"

        for method, path in (
            ("get", "/api/companies/enrichment-runs/missing-run"),
            ("get", "/api/companies/enrichment-runs/missing-run/items"),
            ("post", "/api/companies/enrichment-runs/missing-run/retry-failed"),
        ):
            run_res = getattr(client, method)(path)
            assert run_res.status_code == 404
            assert run_res.json()["detail"] == "Run not found"


def test_ai_and_crawl_jobs_error_contracts_400_404_409_and_422(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    factory = _memory_session_factory()
    monkeypatch.setattr(
        ai_api,
        "ensure_profile_runtime_ready",
        lambda _scope: (_ for _ in ()).throw(
            ProfileRuntimeNotReadyError(
                "jobs",
                "Jobs LLM profile not configured",
                code="profile_not_ready",
            )
        ),
    )

    missing_crawl_id = uuid4()
    with _client_with_db(factory) as client:
        ai_422 = client.post("/api/ai/runs", json={"limit": 5})
        assert ai_422.status_code == 422

        ai_409 = client.post(
            "/api/ai/runs",
            json={"limit": 5, "all_pending_acknowledged": True},
        )
        assert ai_409.status_code == 409
        assert "Jobs LLM profile not configured" in ai_409.json()["detail"]

        for method, path in (
            ("get", "/api/ai/runs/missing-run"),
            ("get", "/api/ai/runs/missing-run/items"),
            ("get", "/api/ai/runs/missing-run/items?page=1"),
            ("post", "/api/ai/runs/missing-run/stop"),
        ):
            res = getattr(client, method)(path)
            assert res.status_code == 404
            assert res.json()["detail"] == "Run not found"

        monkeypatch.setattr(ai_api, "ensure_profile_runtime_ready", lambda _scope: SimpleNamespace())
        assert client.post("/api/ai/runs/missing-run/retry-failed").status_code == 404

        huge_page = client.get("/api/ai/runs/missing-run/items?page=9223372036854775807&page_size=2")
        assert huge_page.status_code == 422

        bad_batches_src = client.get("/api/crawl-jobs/listing-batches?source_site=unsupported")
        assert bad_batches_src.status_code == 400
        assert bad_batches_src.json()["detail"] == "Unsupported source_site"

        bad_mode = client.get("/api/crawl-jobs/tasks?crawl_mode=invalid")
        assert bad_mode.status_code == 422
        assert bad_mode.json()["detail"] == "Unsupported crawl_mode"

        bad_range = client.get("/api/crawl-jobs/tasks?time_range=invalid")
        assert bad_range.status_code == 422
        assert bad_range.json()["detail"] == "Unsupported time_range"

        crawl_404 = client.get(f"/api/crawl-jobs/{missing_crawl_id}")
        assert crawl_404.status_code == 404
        assert crawl_404.json()["detail"] == "Crawl job not found"

        detail_404 = client.get(f"/api/crawl-jobs/tasks/{missing_crawl_id}")
        assert detail_404.status_code == 404
        assert detail_404.json()["detail"]["code"] == "CRAWL_TASK_NOT_FOUND"
