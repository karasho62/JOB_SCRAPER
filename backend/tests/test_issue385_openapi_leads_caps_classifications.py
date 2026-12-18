from __future__ import annotations

from types import SimpleNamespace

from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.api import leads as leads_api
from app.database import Base, get_db
from app.main import app
from app.models.canonical_employer import CanonicalEmployer
from app.models.company import Company
from app.models.job import Job
from app.models.social_hiring import SOCIAL_HIRING_TABLES
from app.models.source_classification import (
    SOURCE_CLASSIFICATION_TABLES,
    SourceClassification,
)
from app.services import runtime_capabilities_service


def _resolve_schema(spec: dict, schema: dict) -> dict:
    if "$ref" in schema:
        name = schema["$ref"].rsplit("/", 1)[-1]
        return spec["components"]["schemas"][name]
    return schema


def test_openapi_200_schemas_non_empty_for_leads_capabilities_and_classifications() -> None:
    spec = app.openapi()
    targets = [
        ("get", "/api/leads/providers"),
        ("get", "/api/leads/discovery-status"),
        ("post", "/api/leads/triage"),
        ("post", "/api/leads/ingest-posts"),
        ("get", "/api/source-classifications/{source_site}"),
        ("get", "/api/capabilities"),
    ]
    for method, path in targets:
        operation = spec["paths"][path][method]
        raw_schema = operation["responses"]["200"]["content"]["application/json"]["schema"]
        assert raw_schema, f"{method.upper()} {path} emitted empty OpenAPI 200 schema"
        assert raw_schema != {"additionalProperties": True}, (
            f"{method.upper()} {path} emitted untyped dict[str, Any] schema"
        )
        if "anyOf" in raw_schema:
            variants = [_resolve_schema(spec, item) for item in raw_schema["anyOf"]]
            assert all(variant.get("properties") for variant in variants), (
                f"{method.upper()} {path} union variant missing typed properties: {variants}"
            )
        else:
            resolved = _resolve_schema(spec, raw_schema)
            assert resolved.get("properties"), (
                f"{method.upper()} {path} resolved schema missing properties: {resolved}"
            )


def test_leads_capabilities_and_classifications_runtime_payloads_preserved(
    monkeypatch,
) -> None:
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
            CanonicalEmployer.__table__,
            *SOCIAL_HIRING_TABLES,
            *SOURCE_CLASSIFICATION_TABLES,
        ],
    )
    SessionFactory = sessionmaker(bind=engine, autocommit=False, autoflush=False)

    with SessionFactory() as seed_db:
        seed_db.add(
            SourceClassification(
                source_site="jobsdb",
                classification_id="jobsdb:it",
                native_id="it",
                label="Information Technology",
                depth=0,
                is_top_level=True,
                is_active=True,
            )
        )
        seed_db.commit()

    def override_get_db():
        db = SessionFactory()
        try:
            yield db
        finally:
            db.close()

    monkeypatch.setattr(
        leads_api,
        "probe_linkedin_social_browser_status",
        lambda: SimpleNamespace(
            to_dict=lambda: {
                "status": "browser_closed",
                "available": False,
                "ready_for_capture": False,
                "browser_profile_path": None,
                "browser_channel": "chromium",
                "debug_port": None,
                "active_url": None,
                "active_title": None,
                "message": "Closed",
            },
            ready_for_capture=False,
            status="browser_closed",
        ),
    )
    monkeypatch.setattr(leads_api, "resolve_linkedin_social_browser_profile_path", lambda: None)

    monkeypatch.setattr(
        runtime_capabilities_service,
        "_probe_meilisearch_health",
        lambda: {
            "available": False,
            "configured": False,
            "vector_support": False,
            "reason": "meilisearch_not_configured",
        },
    )
    monkeypatch.setattr(
        runtime_capabilities_service,
        "_runtime_status",
        lambda scope: {
            "available": False,
            "is_ready": False,
            "is_degraded": False,
            "requires_test": False,
            "provider": None,
            "model": None,
            "active_fingerprint": None,
            "last_tested_fingerprint": None,
            "reason": "profile_not_configured",
            "last_tested_at": None,
            **(
                {
                    "web_search": {
                        "available": False,
                        "reason": "untested",
                        "last_test_status": "untested",
                        "last_tested_at": None,
                        "last_test_error": None,
                        "last_test_latency_ms": None,
                        "last_test_fingerprint": None,
                    }
                }
                if scope == "companies"
                else {}
            ),
        },
    )
    monkeypatch.setattr(
        runtime_capabilities_service,
        "get_prefect_runtime_status",
        lambda: {
            "engine": "prefect",
            "enabled": False,
            "available": False,
            "running": False,
            "status": "disabled",
            "api_url": "",
            "ui_url": "",
            "work_pools": {},
            "reason": "prefect_disabled",
        },
    )
    monkeypatch.setattr(runtime_capabilities_service, "SessionLocal", SessionFactory)

    async def fake_triage_flow(**_kwargs):
        return {
            "posts_processed": 1,
            "leads_created": 0,
            "auto_promoted_count": 0,
            "results": [
                {
                    "post_id": "00000000-0000-0000-0000-000000000001",
                    "triage_status": "dismissed_non_hiring",
                    "reason": "job_seeker_post",
                    "leads_created": 0,
                    "auto_promoted_count": 0,
                }
            ],
        }

    monkeypatch.setattr(leads_api, "linkedin_hiring_posts_triage_flow", fake_triage_flow)

    class _DisabledOrchestrator:
        enabled = False

    monkeypatch.setattr(leads_api, "PrefectOrchestrator", _DisabledOrchestrator)

    runtime_capabilities_service.reset_capabilities_cache()
    app.dependency_overrides[get_db] = override_get_db
    try:
        with TestClient(app) as client:
            prov_resp = client.get("/api/leads/providers")
            assert prov_resp.status_code == 200
            prov_body = prov_resp.json()
            assert "status" not in prov_body["providers"]["serper"]
            assert prov_body["providers"]["linkedin_cdp"]["status"] == "browser_closed"

            disc_resp = client.get("/api/leads/discovery-status")
            assert disc_resp.status_code == 200
            assert disc_resp.json() == prov_body

            triage_resp = client.post("/api/leads/triage", json={"include_pending": True})
            assert triage_resp.status_code == 200
            triage_body = triage_resp.json()
            assert triage_body["status"] == "completed"
            assert triage_body["execution"] == "inline"
            assert triage_body["posts_processed"] == 1
            assert triage_body["results"][0]["reason"] == "job_seeker_post"

            ingest_resp = client.post(
                "/api/leads/ingest-posts",
                json={
                    "posts": [
                        {
                            "post_url": "https://www.linkedin.com/posts/hiring-activity-9999002-Aa",
                            "raw_text": "#OpenToWork seeking backend role",
                        }
                    ],
                    "run_triage": True,
                },
            )
            assert ingest_resp.status_code == 200
            ingest_body = ingest_resp.json()
            assert ingest_body["ingested_count"] == 1
            assert ingest_body["triage_results"][0]["triage_status"] == "dismissed_non_hiring"

            cls_resp = client.get("/api/source-classifications/jobsdb")
            assert cls_resp.status_code == 200
            assert cls_resp.json() == {
                "source_site": "jobsdb",
                "classifications": [
                    {
                        "id": "jobsdb:it",
                        "label": "Information Technology",
                        "native_id": "it",
                        "active": True,
                    }
                ],
            }

            caps_resp = client.get("/api/capabilities")
            assert caps_resp.status_code == 200
            caps_body = caps_resp.json()
            assert caps_body == runtime_capabilities_service.build_runtime_capabilities(use_cache=False)
            assert len(caps_body["sources"]) == 30
    finally:
        app.dependency_overrides.clear()
        runtime_capabilities_service.reset_capabilities_cache()
        engine.dispose()
