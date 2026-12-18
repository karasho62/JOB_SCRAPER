"""Regression tests for Issue #385 typed OpenAPI schemas across ai, companies, and settings."""

from __future__ import annotations

from app.main import app


_TYPED_OPERATIONS: tuple[tuple[str, str], ...] = (
    ("post", "/api/ai/enrich"),
    ("post", "/api/ai/jobs/{job_id}/enrich"),
    ("get", "/api/ai/status/{task_id}"),
    ("get", "/api/ai/overview"),
    ("get", "/api/ai/pending/filter-options"),
    ("post", "/api/ai/pending/preview"),
    ("post", "/api/ai/runs"),
    ("get", "/api/ai/runs"),
    ("get", "/api/ai/runs/{run_id}"),
    ("get", "/api/ai/runs/{run_id}/items"),
    ("post", "/api/ai/runs/{run_id}/retry-failed"),
    ("post", "/api/ai/runs/{run_id}/stop"),
    ("get", "/api/ai/stats"),
    ("post", "/api/companies/enrichment-runs"),
    ("post", "/api/companies/enrichment-runs/{run_id}/retry-failed"),
    ("get", "/api/companies/enrichment-runs/current"),
    ("get", "/api/companies/enrichment-runs/{run_id}"),
    ("get", "/api/companies/enrichment-runs/{run_id}/items"),
    ("post", "/api/companies/{company_id}/enrich-description"),
    ("get", "/api/settings/ai"),
    ("put", "/api/settings/ai"),
    ("post", "/api/settings/ai/test"),
)


def test_ai_companies_settings_endpoints_emit_non_empty_openapi_schemas():
    spec = app.openapi()
    paths = spec["paths"]
    for method, path in _TYPED_OPERATIONS:
        assert path in paths, f"Missing path {path} in OpenAPI schema"
        operation = paths[path][method]
        schema = (
            operation["responses"]["200"]["content"]["application/json"]["schema"]
        )
        assert schema, f"{method.upper()} {path} still emits empty OpenAPI schema {{}}"
        assert "$ref" in schema or "anyOf" in schema or "properties" in schema
