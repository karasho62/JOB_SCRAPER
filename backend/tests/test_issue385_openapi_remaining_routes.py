"""Regression tests for remaining Issue #385 OpenAPI schemas and runtime shapes."""

from __future__ import annotations

from types import SimpleNamespace

from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.database import Base, get_db
from app.main import app
from app.models.linkedin_coverage import LINKEDIN_COVERAGE_TABLES
from app.models.offertoday_coverage import OFFERTODAY_COVERAGE_TABLES
from app.models.source_classification import SOURCE_CLASSIFICATION_TABLES
from app.api import category_routes, health


@compiles(PG_UUID, "sqlite")
def _compile_pg_uuid_sqlite(_type, _compiler, **_kwargs):
    return "CHAR(32)"


def test_remaining_routes_emit_typed_openapi_schemas():
    spec = app.openapi()
    paths = spec["paths"]

    for path in (
        "/",
        "/health",
        "/api/categories",
        "/api/categories/{classification_id}",
        "/api/settings/proxy-policy",
    ):
        schema = paths[path]["get"]["responses"]["200"]["content"]["application/json"]["schema"]
        assert schema, f"GET {path} still emits empty schema {{}}"
        assert "$ref" in schema or "anyOf" in schema or "properties" in schema

    for csv_path in (
        "/api/offertoday-keyword-packs/csv",
        "/api/linkedin-keyword-packs/csv",
    ):
        content = paths[csv_path]["get"]["responses"]["200"]["content"]
        assert "application/json" not in content
        assert content["text/csv"]["schema"] == {"type": "string", "format": "binary"}


def test_remaining_routes_preserve_runtime_payloads(monkeypatch):
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(
        engine,
        tables=(
            *SOURCE_CLASSIFICATION_TABLES,
            *OFFERTODAY_COVERAGE_TABLES,
            *LINKEDIN_COVERAGE_TABLES,
        ),
    )
    factory = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)

    fake_categories = [
        {"id": "6281", "name": "Information Technology", "slug": "6281", "source_site": "jobsdb"},
    ]
    monkeypatch.setattr(
        category_routes,
        "get_source_category_registry",
        lambda: SimpleNamespace(list_categories=lambda source_site="jobsdb": fake_categories),
    )
    monkeypatch.setattr(
        health,
        "get_llm_status",
        lambda scope="jobs": {"is_degraded": False, "degradation_reason": None},
    )
    health.reset_health_cache()

    def override_get_db():
        with factory() as session:
            yield session

    app.dependency_overrides[get_db] = override_get_db
    try:
        with TestClient(app) as client:
            root_res = client.get("/")
            assert root_res.status_code == 200
            assert root_res.json() == {"message": "JobsDB Scraper API", "docs": "/docs"}

            health_res = client.get("/health")
            assert health_res.status_code == 200
            assert health_res.json() == {"status": "healthy", "service": "backend-api"}

            cats_res = client.get("/api/categories")
            assert cats_res.status_code == 200
            assert cats_res.json() == {
                "source_site": "jobsdb",
                "total": 1,
                "categories": fake_categories,
            }

            cat_res = client.get("/api/categories/6281")
            assert cat_res.status_code == 200
            assert cat_res.json() == fake_categories[0]

            proxy_res = client.get("/api/settings/proxy-policy")
            assert proxy_res.status_code == 200
            proxy_body = proxy_res.json()
            assert "sources" in proxy_body and "offertoday" in proxy_body["sources"]

            ot_csv = client.get("/api/offertoday-keyword-packs/csv")
            assert ot_csv.status_code == 200
            assert "text/csv" in ot_csv.headers["content-type"]

            li_csv = client.get("/api/linkedin-keyword-packs/csv")
            assert li_csv.status_code == 200
            assert "text/csv" in li_csv.headers["content-type"]
    finally:
        app.dependency_overrides.clear()
        health.reset_health_cache()
        engine.dispose()
