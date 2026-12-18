from __future__ import annotations

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any, Iterator, cast
from uuid import uuid4

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from pydantic import ValidationError
from sqlalchemy import create_engine, event
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from app.api import ai as ai_api
from app.api import crawl_control as crawl_control_api
from app.api import crawl_jobs as crawl_jobs_api
from app.api import leads as leads_api
from app.api.query_limits import POSTGRESQL_MAX_LIMIT
from app.database import Base, get_db
from app.models.social_hiring import SocialHiringLead, SocialHiringPost


def _make_sqlite_factory() -> tuple[Any, sessionmaker[Session]]:
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )

    @event.listens_for(engine, "connect")
    def _enable_fk(dbapi_connection: Any, _record: Any) -> None:
        cursor = dbapi_connection.cursor()
        cursor.execute("PRAGMA foreign_keys=ON")
        cursor.close()

    Base.metadata.create_all(
        engine,
        tables=[
            table
            for table in Base.metadata.sorted_tables
            if not table.name.startswith("governance_")
        ],
    )
    return engine, sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)


def test_leads_router_offset_overflow_filter_and_sqlite_pagination(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    engine, factory = _make_sqlite_factory()
    try:
        with factory() as db:
            now = datetime(2026, 12, 19, 5, 0, 0, tzinfo=UTC)
            post1 = SocialHiringPost(
                activity_urn="urn:li:activity:1001",
                provider="manual_url",
                post_url="https://www.linkedin.com/feed/update/urn:li:activity:1001/",
                author_name="Alice",
                raw_text="Hiring backend engineer in HK",
                discovered_at=now - timedelta(minutes=2),
            )
            post2 = SocialHiringPost(
                activity_urn="urn:li:activity:1002",
                provider="manual_url",
                post_url="https://www.linkedin.com/feed/update/urn:li:activity:1002/",
                author_name="Bob",
                raw_text="Hiring ML engineer in SG",
                discovered_at=now - timedelta(minutes=1),
            )
            db.add_all([post1, post2])
            db.flush()

            lead_hk = SocialHiringLead(
                post_id=post1.id,
                role_index=0,
                title="Backend Engineer",
                country_code="HK",
                confidence=cast(Any, 0.92),
                status="pending_review",
                created_at=now - timedelta(minutes=2),
            )
            lead_sg = SocialHiringLead(
                post_id=post2.id,
                role_index=0,
                title="ML Engineer",
                country_code="SG",
                confidence=cast(Any, 0.65),
                status="promoted",
                created_at=now - timedelta(minutes=1),
            )
            db.add_all([lead_hk, lead_sg])
            db.commit()

            app = FastAPI()
            app.include_router(leads_api.router, prefix="/api")

            def _override_db() -> Iterator[Session]:
                yield db

            app.dependency_overrides[get_db] = _override_db
            monkeypatch.setattr(leads_api, "_build_outbound_job_lookup", lambda *_a, **_kw: {})
            client = TestClient(app)

            # query_page_offset rejects page*page_size overflowing POSTGRESQL_MAX_LIMIT with 422.
            overflow_page = (POSTGRESQL_MAX_LIMIT // 100) + 2
            overflow_resp = client.get(
                "/api/leads",
                params={"page": overflow_page, "page_size": 100},
            )
            assert overflow_resp.status_code == 422
            assert overflow_resp.json()["detail"][0]["loc"] == ["query", "page"]

            # Invalid status enum, page=0, page_size=0, and capture-runs limit=0 rejected with 422.
            assert client.get("/api/leads", params={"status": "archived"}).status_code == 422
            assert client.get("/api/leads", params={"page": 0}).status_code == 422
            assert client.get("/api/leads", params={"page_size": 0}).status_code == 422
            assert client.get("/api/leads/capture-runs", params={"limit": 0}).status_code == 422

            # Country filter trims + uppercases and combines cleanly with min_confidence,
            # while global counts_by_status still reflects all leads.
            filtered = client.get(
                "/api/leads",
                params={"country_code": " hk ", "min_confidence": 0.9, "page": 1, "page_size": 10},
            )
            assert filtered.status_code == 200
            body = filtered.json()
            assert body["total"] == 1
            assert [item["title"] for item in body["items"]] == ["Backend Engineer"]
            assert body["counts_by_status"] == {
                "pending_review": 1,
                "promoted": 1,
                "dismissed": 0,
            }

            # Capture runs endpoint on empty DB succeeds cleanly at legal minimum limit=1.
            runs_resp = client.get("/api/leads/capture-runs", params={"limit": 1})
            assert runs_resp.status_code == 200
            assert runs_resp.json()["items"] == []
    finally:
        engine.dispose()


def test_crawl_control_automations_offset_source_lifecycle_and_board_bounds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()
    app.include_router(crawl_control_api.router, prefix="/api/crawl-control")

    def _override_db() -> Iterator[Any]:
        yield SimpleNamespace()

    app.dependency_overrides[get_db] = _override_db
    client = TestClient(app)

    # list_automations offset/limit bounds (including le=POSTGRESQL_MAX_LIMIT) & invalid enum/source 422s.
    assert client.get("/api/crawl-control/automations", params={"offset": -1}).status_code == 422
    overflow_offset = client.get(
        "/api/crawl-control/automations",
        params={"offset": POSTGRESQL_MAX_LIMIT + 1},
    )
    assert overflow_offset.status_code == 422
    assert (
        client.get("/api/crawl-control/automations", params={"limit": 0}).status_code == 422
    )
    assert (
        client.get("/api/crawl-control/automations", params={"limit": 101}).status_code == 422
    )
    assert (
        client.get(
            "/api/crawl-control/automations", params={"lifecycle_state": "broken"}
        ).status_code
        == 422
    )

    bad_src = client.get(
        "/api/crawl-control/automations", params={"source_site": "   "}
    )
    assert bad_src.status_code == 422
    assert bad_src.json()["detail"]["code"] == "SOURCE_SITE_UNSUPPORTED"

    captured_list_calls: list[dict[str, Any]] = []

    class _FakeAutomationService:
        def __init__(self, _db: Any) -> None:
            pass

        def list(self, **kw: Any) -> tuple[list[Any], int]:
            captured_list_calls.append(kw)
            return [], 0

    monkeypatch.setattr(crawl_control_api, "AutomationService", _FakeAutomationService)
    ok_list = client.get(
        "/api/crawl-control/automations",
        params={"source_site": " JobsDB ", "lifecycle_state": "active", "offset": 5, "limit": 20},
    )
    assert ok_list.status_code == 200
    assert captured_list_calls == [
        {"source_site": "jobsdb", "lifecycle_state": "active", "offset": 5, "limit": 20}
    ]

    # get_task_control_board run_limit bounds & unsupported source_site.
    assert (
        client.get("/api/crawl-control/task-control-board", params={"run_limit": 0}).status_code
        == 422
    )
    assert (
        client.get("/api/crawl-control/task-control-board", params={"run_limit": 101}).status_code
        == 422
    )
    bad_board_src = client.get(
        "/api/crawl-control/task-control-board", params={"source_site": "unknown_site"}
    )
    assert bad_board_src.status_code == 422
    assert bad_board_src.json()["detail"]["code"] == "SOURCE_SITE_UNSUPPORTED"


def test_ai_and_crawl_jobs_routers_pagination_short_circuit_and_filter_contracts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()
    app.include_router(ai_api.router)
    app.include_router(crawl_jobs_api.router, prefix="/api")

    def _override_db() -> Iterator[Any]:
        yield SimpleNamespace()

    app.dependency_overrides[get_db] = _override_db
    client = TestClient(app)

    # /api/ai/runs with limit=0 and monitor=False short-circuits without hitting EnrichmentRunService.
    monkeypatch.setattr(
        ai_api,
        "EnrichmentRunService",
        lambda _db: (_ for _ in ()).throw(AssertionError("should short-circuit on limit=0")),
    )
    runs_zero = client.get("/api/ai/runs", params={"limit": 0, "monitor": "false"})
    assert runs_zero.status_code == 200
    assert runs_zero.json() == {"runs": []}

    # /api/ai/runs/{run_id}/items: 404 when run missing (both unpaged & paged) and 422 on overflow/page=0.
    class _MissingRunService:
        def __init__(self, _db: Any) -> None:
            pass

        def get_run(self, _run_id: str, **_kw: Any) -> None:
            return None

        def list_run_item_page_or_none(self, *_a: Any, **_kw: Any) -> None:
            return None

        def list_run_items_or_none(self, *_a: Any, **_kw: Any) -> None:
            return None

    monkeypatch.setattr(ai_api, "EnrichmentRunService", _MissingRunService)
    assert client.get("/api/ai/runs/does-not-exist").status_code == 404
    assert client.get("/api/ai/runs/does-not-exist/items").status_code == 404
    assert client.get("/api/ai/runs/does-not-exist/items", params={"page": 1}).status_code == 404
    assert client.get("/api/ai/runs/r1/items", params={"page": 0}).status_code == 422
    assert client.get("/api/ai/runs/r1/items", params={"page_size": 0}).status_code == 422
    ai_overflow_page = (POSTGRESQL_MAX_LIMIT // 50) + 2
    assert (
        client.get("/api/ai/runs/r1/items", params={"page": ai_overflow_page, "page_size": 50})
        .status_code
        == 422
    )

    # PendingSelectionRequest rejects unconstrained empty scope unless acknowledged.
    with pytest.raises(ValidationError, match="Select at least one filter"):
        ai_api.PendingSelectionRequest()
    ack = ai_api.PendingSelectionRequest(all_pending_acknowledged=True, limit=1)
    assert ack.limit == 1

    # /api/crawl-jobs routes: listing-batches, tasks filters/pagination, events limit/404.
    assert client.get("/api/crawl-jobs/listing-batches", params={"limit": 0}).status_code == 422
    bad_batch_src = client.get(
        "/api/crawl-jobs/listing-batches", params={"source_site": "invalid_src"}
    )
    assert bad_batch_src.status_code == 400
    assert bad_batch_src.json()["detail"] == "Unsupported source_site"

    assert (
        client.get("/api/crawl-jobs/tasks", params={"time_range": "90d"}).status_code == 422
    )
    assert (
        client.get("/api/crawl-jobs/tasks", params={"crawl_mode": "stealth_invalid"}).status_code
        == 422
    )
    assert client.get("/api/crawl-jobs/tasks", params={"page": 0}).status_code == 422
    assert client.get("/api/crawl-jobs/tasks", params={"page_size": 0}).status_code == 422
    assert client.get("/api/crawl-jobs/tasks", params={"page_size": 101}).status_code == 422

    assert client.get(f"/api/crawl-jobs/{uuid4()}/events", params={"limit": 0}).status_code == 422
    monkeypatch.setattr(
        crawl_jobs_api,
        "crawl_job_repository",
        cast(Any, SimpleNamespace(event_total_for_job=lambda *_a, **_kw: None)),
    )
    assert client.get(f"/api/crawl-jobs/{uuid4()}/events").status_code == 404
