"""Wave 13F edge-case coverage for API input bounds, pagination/export caps, CORS, and monitoring middleware."""

from __future__ import annotations

from datetime import date
import logging
from typing import Any
from unittest.mock import MagicMock
from uuid import uuid4

from fastapi import FastAPI
from fastapi.exceptions import RequestValidationError
from fastapi.testclient import TestClient
from pydantic import ValidationError
import pytest
from sqlalchemy.orm import Session

import app.main as main_module
from app.api import (
    ai as ai_api,
    companies as companies_api,
    crawl_control as crawl_control_api,
    crawl_jobs as crawl_jobs_api,
    jobs as jobs_api,
    leads as leads_api,
    recommendations as recommendations_api,
    skills as skills_api,
)
from app.api.jobs_routes.export import _csv_export_response, _validate_export_row_limit
from app.api.query_limits import (
    POSTGRESQL_MAX_LIMIT,
    page_offset,
    query_page_offset,
)
from app.database import get_db
from app.request_monitoring import (
    CORS_EXPOSED_HEADERS,
    EXCLUDED_REQUEST_SUMMARY_PATHS,
    REQUEST_ID_HEADER,
    SLOW_REQUEST_THRESHOLD_MS,
    RequestMonitoringMiddleware,
    build_monitoring_log_event,
    ensure_request_id_header,
    format_monitoring_log_value,
    install_request_monitoring,
    should_log_request_summary,
)
from app.schemas.job_search import JobSearchFiltersSchema, JobSearchRequestSchema
from app.search.csv_export import (
    EXPORT_ROW_COUNT_HEADER,
    JOB_SEARCH_EXPORT_FILENAME,
    JOB_SEARCH_EXPORT_MAX_ROWS,
    JobSearchCsvExport,
)


def _dummy_db_override():
    yield MagicMock(spec=Session)


def _build_api_client() -> TestClient:
    api_app = FastAPI()
    api_app.include_router(jobs_api.router, prefix="/api")
    api_app.include_router(companies_api.router, prefix="/api")
    api_app.include_router(crawl_control_api.router, prefix="/api")
    api_app.include_router(crawl_jobs_api.router, prefix="/api")
    api_app.include_router(ai_api.router)
    api_app.include_router(leads_api.router, prefix="/api")
    api_app.include_router(recommendations_api.router, prefix="/api")
    api_app.include_router(skills_api.router, prefix="/api")
    api_app.dependency_overrides[get_db] = _dummy_db_override
    return TestClient(api_app)


def test_request_monitoring_middleware_headers_logging_and_cors_wiring(caplog):
    assert format_monitoring_log_value("ok") == "ok"
    assert format_monitoring_log_value("") == '""'
    assert format_monitoring_log_value('bad "line\n\r\t\\') == '"bad \\"line\\n\\r\\t\\\\"'
    assert (
        build_monitoring_log_event("EVT", a="x y", b=None, c=12)
        == 'EVT a="x y" c=12'
    )

    assert should_log_request_summary(path="/api/jobs/search", status_code=200, duration_ms=10) is False
    assert should_log_request_summary(path="/api/jobs/search", status_code=500, duration_ms=1) is True
    assert (
        should_log_request_summary(
            path="/api/jobs/search",
            status_code=200,
            duration_ms=SLOW_REQUEST_THRESHOLD_MS,
        )
        is True
    )
    assert should_log_request_summary(path="/api/crawl-jobs/tasks", status_code=200, duration_ms=5) is True
    for excluded in EXCLUDED_REQUEST_SUMMARY_PATHS:
        assert should_log_request_summary(path=excluded, status_code=500, duration_ms=9999) is False

    # ensure_request_id_header replaces case-insensitive duplicates cleanly.
    updated = ensure_request_id_header(
        {"type": "http.response.start", "headers": [(b"x-request-id", b"old"), (b"content-type", b"text/plain")]},
        "req-new",
    )
    assert updated["headers"] == [(b"content-type", b"text/plain"), (b"x-request-id", b"req-new")]

    mini = FastAPI()

    @mini.get("/api/crawl-jobs/ping")
    def _ping():
        return {"ok": True}

    @mini.get("/boom")
    def _boom():
        raise RuntimeError("boom")

    monitored = install_request_monitoring(mini)
    client = TestClient(monitored, raise_server_exceptions=False)

    with caplog.at_level(logging.INFO, logger="app.request_monitoring"):
        r_generated = client.get("/api/crawl-jobs/ping", headers={REQUEST_ID_HEADER: "   "})
        assert r_generated.status_code == 200
        assert r_generated.headers[REQUEST_ID_HEADER].startswith("req-")

        r_preserved = client.get("/api/crawl-jobs/ping", headers={REQUEST_ID_HEADER: "trace-abc-123"})
        assert r_preserved.status_code == 200
        assert r_preserved.headers[REQUEST_ID_HEADER] == "trace-abc-123"

        r_boom = client.get("/boom", headers={REQUEST_ID_HEADER: "trace-err-1"})
        assert r_boom.status_code == 500

    assert any('request_id=trace-abc-123 method=GET path=/api/crawl-jobs/ping status=200' in rec.message for rec in caplog.records)
    assert any("API_REQUEST_EXCEPTION" in rec.message and "request_id=trace-err-1" in rec.message for rec in caplog.records)

    # Non-HTTP ASGI scopes pass straight through RequestMonitoringMiddleware without touching headers.
    seen_scopes: list[str] = []

    async def _passthrough_asgi(scope: Any, _receive: Any, _send: Any) -> None:
        seen_scopes.append(str(scope["type"]))

    import asyncio

    async def _noop_receive() -> dict[str, Any]:
        return {}

    async def _noop_send(_msg: Any) -> None:
        return None

    asyncio.run(
        RequestMonitoringMiddleware(_passthrough_asgi)(
            {"type": "lifespan"},
            _noop_receive,
            _noop_send,
        )
    )
    assert seen_scopes == ["lifespan"]

    # Live app.main.asgi_app exposes CORS_EXPOSED_HEADERS and restricts origins to allowlist.
    live_client = TestClient(main_module.asgi_app)
    allowed = live_client.get(
        "/",
        headers={"Origin": "http://localhost:5173", REQUEST_ID_HEADER: "cors-check-1"},
    )
    assert allowed.status_code == 200
    assert allowed.headers.get("access-control-allow-origin") == "http://localhost:5173"
    assert allowed.headers.get("access-control-allow-credentials") == "true"
    exposed = {
        h.strip().lower()
        for h in str(allowed.headers.get("access-control-expose-headers") or "").split(",")
        if h.strip()
    }
    for header_name in CORS_EXPOSED_HEADERS:
        assert header_name.lower() in exposed
    assert allowed.headers[REQUEST_ID_HEADER] == "cors-check-1"

    disallowed = live_client.get("/", headers={"Origin": "https://evil.example"})
    assert disallowed.status_code == 200
    assert "access-control-allow-origin" not in disallowed.headers

    preflight = live_client.options(
        "/",
        headers={
            "Origin": "http://127.0.0.1:5174",
            "Access-Control-Request-Method": "POST",
            "Access-Control-Request-Headers": "Idempotency-Key",
        },
    )
    assert preflight.status_code == 200
    assert preflight.headers.get("access-control-allow-origin") == "http://127.0.0.1:5174"


def test_pagination_offset_and_export_row_limit_boundaries():
    for size in (1, 20, 100):
        legal_page = POSTGRESQL_MAX_LIMIT // size + 1
        assert page_offset(legal_page, size) == (legal_page - 1) * size
        assert query_page_offset(legal_page, size) == (legal_page - 1) * size

        with pytest.raises(ValueError, match="page exceeds the supported offset"):
            page_offset(legal_page + 1, size)
        with pytest.raises(RequestValidationError) as exc_info:
            query_page_offset(legal_page + 1, size)
        assert exc_info.value.errors()[0]["loc"] == ("query", "page")

    client = _build_api_client()
    for path, size in (
        ("/api/jobs/search", 20),
        ("/api/companies", 25),
        ("/api/crawl-jobs/tasks", 10),
        ("/api/ai/runs/test-run/items", 50),
    ):
        overflow_page = POSTGRESQL_MAX_LIMIT // size + 2
        resp = client.get(path, params={"page": overflow_page, "page_size": size})
        assert resp.status_code == 422, f"Expected 422 for {path}: {resp.text}"
        locs = {tuple(err.get("loc") or ()) for err in resp.json()["detail"]}
        assert ("query", "page") in locs

    # Export row cap exact 10,000 allowed vs 10,001 -> 422 job_search_export_too_large.
    _validate_export_row_limit(JOB_SEARCH_EXPORT_MAX_ROWS)
    ok_resp = _csv_export_response(
        JobSearchCsvExport(content="job_id\nj1\n", row_count=JOB_SEARCH_EXPORT_MAX_ROWS)
    )
    assert ok_resp.status_code == 200
    assert ok_resp.headers["Content-Disposition"] == f'attachment; filename="{JOB_SEARCH_EXPORT_FILENAME}"'
    assert ok_resp.headers[EXPORT_ROW_COUNT_HEADER] == str(JOB_SEARCH_EXPORT_MAX_ROWS)

    with pytest.raises(Exception) as export_exc:
        _csv_export_response(
            JobSearchCsvExport(content="x", row_count=JOB_SEARCH_EXPORT_MAX_ROWS + 1)
        )
    assert getattr(export_exc.value, "status_code", None) == 422
    assert export_exc.value.detail["code"] == "job_search_export_too_large"  # type: ignore[attr-defined]
    assert export_exc.value.detail["details"] == {  # type: ignore[attr-defined]
        "max_rows": JOB_SEARCH_EXPORT_MAX_ROWS,
        "total": JOB_SEARCH_EXPORT_MAX_ROWS + 1,
    }


def test_job_search_and_manual_job_endpoint_input_bounds():
    with pytest.raises(ValidationError, match="posted_date_from"):
        JobSearchFiltersSchema(
            posted_date_from=date(2026, 5, 10),
            posted_date_to=date(2026, 5, 1),
        )
    with pytest.raises(ValidationError, match="experience_years_from"):
        JobSearchFiltersSchema(experience_years_from=5, experience_years_to=2)
    with pytest.raises(ValidationError, match="salary_min"):
        JobSearchFiltersSchema(salary_min=40000, salary_max=30000)

    with pytest.raises(ValidationError, match="page exceeds"):
        JobSearchRequestSchema.model_validate(
            {
                "scope": {"layers": []},
                "page": POSTGRESQL_MAX_LIMIT // 100 + 2,
                "page_size": 100,
            }
        )

    client = _build_api_client()

    # Legacy search bounds
    assert client.get("/api/jobs", params={"skip": -1}).status_code == 422
    assert client.get("/api/jobs", params={"skip": POSTGRESQL_MAX_LIMIT + 1}).status_code == 422
    assert client.get("/api/jobs", params={"limit": 0}).status_code == 422
    assert client.get("/api/jobs", params={"limit": 101}).status_code == 422
    assert client.get("/api/jobs/search", params={"page": 0}).status_code == 422
    assert client.get("/api/jobs/search", params={"page_size": 101}).status_code == 422
    assert client.get("/api/jobs/search", params={"experience_years_from": -1}).status_code == 422
    assert client.get("/api/jobs/search", params={"salary_min": -1}).status_code == 422

    # Retired POST /api/jobs returns 410 even on well-formed JobCreateSchema payload.
    retired = client.post(
        "/api/jobs",
        json={
            "job_id": "retired-1",
            "title": "Engineer",
            "company_id": str(uuid4()),
            "description": "Test",
        },
    )
    assert retired.status_code == 410
    assert retired.json()["detail"]["code"] == "COLLECTED_JOB_CREATE_RETIRED"

    manual_payload = {
        "company": {"mode": "new", "name": "Acme Ltd"},
        "title": "Staff Engineer",
    }
    # Missing / empty / oversized Idempotency-Key header rejected at boundary with 422.
    assert client.post("/api/jobs/manual", json=manual_payload).status_code == 422
    assert (
        client.post(
            "/api/jobs/manual",
            json=manual_payload,
            headers={"Idempotency-Key": ""},
        ).status_code
        == 422
    )
    assert (
        client.post(
            "/api/jobs/manual",
            json=manual_payload,
            headers={"Idempotency-Key": "k" * 256},
        ).status_code
        == 422
    )
    assert (
        client.patch(
            f"/api/jobs/manual/{uuid4()}",
            json=manual_payload,
            headers={"Idempotency-Key": "k" * 256},
        ).status_code
        == 422
    )


def test_ai_companies_crawl_control_leads_recommendations_and_skills_bounds():
    # AI request caps & acknowledgement invariants
    assert ai_api.EnrichRequest(limit=ai_api.MAX_PENDING_RUN_LIMIT, all_pending_acknowledged=True).limit == 10000
    with pytest.raises(ValidationError):
        ai_api.EnrichRequest(limit=ai_api.MAX_PENDING_RUN_LIMIT + 1, all_pending_acknowledged=True)
    with pytest.raises(ValidationError):
        ai_api.EnrichRequest(limit=0, all_pending_acknowledged=True)
    with pytest.raises(ValidationError, match="all_pending_acknowledged"):
        ai_api.EnrichRequest(limit=10)
    with pytest.raises(ValidationError, match="Select at least one filter"):
        ai_api.PendingSelectionRequest(limit=10)

    client = _build_api_client()

    # AI runs pagination/limit bounds
    assert client.get("/api/ai/runs", params={"limit": -1}).status_code == 422
    assert client.get("/api/ai/runs", params={"limit": POSTGRESQL_MAX_LIMIT + 1}).status_code == 422
    assert client.get("/api/ai/runs/run-1/items", params={"page_size": 101}).status_code == 422

    # Companies bounds (POST batch max 50, GET run items max 100, list status enum)
    assert (
        client.post(
            "/api/companies/enrich-descriptions",
            json={"company_ids": [str(uuid4()) for _ in range(51)]},
        ).status_code
        == 422
    )
    assert (
        client.post(
            "/api/companies/enrich-descriptions",
            json={"company_ids": []},
        ).status_code
        == 422
    )
    assert (
        client.get(
            "/api/companies/enrichment-runs/run-1/items",
            params={"company_ids": [str(uuid4()) for _ in range(101)]},
        ).status_code
        == 422
    )
    assert client.get("/api/companies", params={"status": "bogus"}).status_code == 422

    # Crawl control & crawl jobs bounds
    assert client.get("/api/automations", params={"offset": -1}).status_code == 422
    assert client.get("/api/automations", params={"limit": 101}).status_code == 422
    assert client.get("/api/automations", params={"source_site": "unknown_board"}).status_code == 422
    assert client.get("/api/task-control-board", params={"run_limit": 101}).status_code == 422
    assert client.get("/api/crawl-jobs/listing-batches", params={"limit": 101}).status_code == 422
    assert client.get("/api/crawl-jobs/c1/events", params={"limit": 1001}).status_code == 422

    # Recommendations & skills bounds
    assert client.get(f"/api/jobs/{uuid4()}/similar", params={"limit": 21}).status_code == 422
    assert client.get("/api/recommendations/jobs", params={"job_id": str(uuid4()), "limit": 0}).status_code == 422
    assert client.get("/api/skills/search", params={"q": "python", "limit": -1}).status_code == 422
    assert (
        client.get(
            "/api/skills/search",
            params={"q": "python", "limit": POSTGRESQL_MAX_LIMIT + 1},
        ).status_code
        == 422
    )

    # Leads bounds
    assert client.get("/api/leads", params={"min_confidence": 1.01}).status_code == 422
    assert client.get("/api/leads", params={"min_confidence": -0.01}).status_code == 422
    assert client.get("/api/leads", params={"page_size": 101}).status_code == 422
    assert client.get("/api/leads/capture-runs", params={"limit": 51}).status_code == 422
    assert (
        client.post(
            "/api/leads/ingest-posts",
            json={
                "posts": [
                    {"post_url": "manual://pasted-hiring-post", "raw_text": "Hiring"}
                    for _ in range(51)
                ]
            },
        ).status_code
        == 422
    )
