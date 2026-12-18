from __future__ import annotations

from collections.abc import Iterator
from datetime import timedelta
from types import SimpleNamespace
from typing import Any, cast

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest
from sqlalchemy import create_engine, event
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from app.api import ai as ai_api
from app.api import stats as stats_api
from app.database import Base, get_db
from app.models import (
    CanonicalEmployer,
    Company,
    CompanyIndustry,
    CrawlJob,
    CrawlJobEvent,
    EnrichmentRun,
    EnrichmentRunItem,
    Job,
    ManualJobEvidence,
)
from app.models.related_jobs_snapshot import JobRelatedJobsSnapshot
from app.models.social_hiring import SocialHiringPost, SocialPostJobEvidence
from app.models.source_job_attributes import JobSourceAttributeProjection
from app.utils.time import utc_now
from app.workers.event_types import INGEST_ITEM_SETTLED_EVENT_TYPE


def _make_sqlite_factory():
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(
        engine,
        tables=[
            CompanyIndustry.__table__,
            CanonicalEmployer.__table__,
            Company.__table__,
            CrawlJob.__table__,
            CrawlJobEvent.__table__,
            Job.__table__,
            ManualJobEvidence.__table__,
            SocialHiringPost.__table__,
            SocialPostJobEvidence.__table__,
            JobSourceAttributeProjection.__table__,
            JobRelatedJobsSnapshot.__table__,
            EnrichmentRun.__table__,
            EnrichmentRunItem.__table__,
        ],
    )
    return engine, sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)


def _count_sql_statements(engine: Any) -> tuple[list[str], Any]:
    statements: list[str] = []

    def _listener(_conn: Any, _cursor: Any, statement: str, *_args: Any) -> None:
        statements.append(statement)

    event.listen(engine, "before_cursor_execute", _listener)
    return statements, _listener


def _seed_pending_crawl_auto_run(db: Session, idx: int) -> str:
    now = utc_now()
    crawl_job = CrawlJob(
        source_site="jobsdb",
        trigger_type="manual",
        status="completed",
        queued_at=now - timedelta(minutes=10 - idx),
        request_payload={},
        metrics={"items_emitted": 10, "ingest_items_seen": 2},
    )
    db.add(crawl_job)
    db.flush()
    assert crawl_job.id is not None

    for seq in (1, 2):
        db.add(
            CrawlJobEvent(
                crawl_job_id=crawl_job.id,
                sequence_no=seq,
                event_type=INGEST_ITEM_SETTLED_EVENT_TYPE,
                payload={"idx": seq},
            )
        )

    run_id = f"run-pending-gate-{idx}"
    db.add(
        EnrichmentRun(
            id=run_id,
            source_type="crawl_auto",
            trigger_crawl_job_id=cast(Any, crawl_job.id),
            status="waiting" if idx % 2 == 0 else "pending",
            total_items=2,
            pending_items=2,
            excluded_items=0,
            job_ids=[],
        )
    )
    return run_id


def test_ai_runs_serializes_pending_gates_in_constant_sql_queries(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    runtime_metadata_calls = 0

    def _fake_metadata(_self: Any, _scope: str) -> SimpleNamespace:
        nonlocal runtime_metadata_calls
        runtime_metadata_calls += 1
        return SimpleNamespace(is_ready=True)

    monkeypatch.setattr(
        "app.services.enrichment_run_service.AIRuntimeSettingsService.get_profile_runtime_metadata",
        _fake_metadata,
    )

    engine, SessionFactory = _make_sqlite_factory()
    app = FastAPI()
    app.include_router(ai_api.router)

    def _override_get_db() -> Iterator[Session]:
        with SessionFactory() as db:
            yield db

    app.dependency_overrides[get_db] = _override_get_db

    try:
        with SessionFactory() as db:
            _seed_pending_crawl_auto_run(db, 1)
            db.commit()

        client = TestClient(app)

        runtime_metadata_calls = 0
        sql_one, listener_one = _count_sql_statements(engine)
        try:
            res_one = client.get("/api/ai/runs", params={"include_job_ids": False})
        finally:
            event.remove(engine, "before_cursor_execute", listener_one)
        assert res_one.status_code == 200
        assert runtime_metadata_calls == 1
        assert len(res_one.json()["runs"]) == 1

        with SessionFactory() as db:
            for idx in range(2, 9):
                _seed_pending_crawl_auto_run(db, idx)
            db.commit()

        runtime_metadata_calls = 0
        sql_eight, listener_eight = _count_sql_statements(engine)
        try:
            res_eight = client.get("/api/ai/runs", params={"include_job_ids": False})
        finally:
            event.remove(engine, "before_cursor_execute", listener_eight)
        assert res_eight.status_code == 200
        runs_eight = res_eight.json()["runs"]
        assert len(runs_eight) == 8
        assert runtime_metadata_calls == 1
        assert len(sql_eight) == len(sql_one), (
            f"Expected constant query count regardless of N runs; 1 run={len(sql_one)}, 8 runs={len(sql_eight)}"
        )
        assert all(
            run["pending_gate_reason"] == "waiting_for_ingest_settle"
            and run["pending_gate_progress"] == {"emitted_items": 10, "settled_items": 2}
            for run in runs_eight
        )
    finally:
        engine.dispose()


def test_ai_runs_short_circuits_empty_limit_zero_and_skips_redundant_excluded_path_query() -> None:
    engine, SessionFactory = _make_sqlite_factory()
    app = FastAPI()
    app.include_router(ai_api.router)

    def _override_get_db() -> Iterator[Session]:
        with SessionFactory() as db:
            yield db

    app.dependency_overrides[get_db] = _override_get_db

    try:
        with SessionFactory() as db:
            db.add(
                EnrichmentRun(
                    id="run-no-excluded",
                    source_type="manual_pending",
                    status="completed",
                    total_items=1,
                    completed_items=1,
                    pending_items=0,
                    excluded_items=0,
                    job_ids=[],
                )
            )
            db.commit()

        client = TestClient(app)
        sql_zero, listener_zero = _count_sql_statements(engine)
        try:
            res_zero = client.get("/api/ai/runs", params={"limit": 0})
        finally:
            event.remove(engine, "before_cursor_execute", listener_zero)
        assert res_zero.status_code == 200
        assert res_zero.json() == {"runs": []}
        assert sql_zero == []

        with SessionFactory() as db:
            sql_excl, listener_excl = _count_sql_statements(engine)
            try:
                details = ai_api._derive_excluded_details(db, ["run-no-excluded"])
            finally:
                event.remove(engine, "before_cursor_execute", listener_excl)
        assert details == {}
        assert len(sql_excl) == 1
    finally:
        engine.dispose()


def test_stats_overview_runs_single_aggregate_query() -> None:
    engine, SessionFactory = _make_sqlite_factory()
    app = FastAPI()
    app.include_router(stats_api.router)

    def _override_get_db() -> Iterator[Session]:
        with SessionFactory() as db:
            yield db

    app.dependency_overrides[get_db] = _override_get_db

    try:
        client = TestClient(app)
        sql_stats, listener_stats = _count_sql_statements(engine)
        try:
            res = client.get("/api/stats/overview")
        finally:
            event.remove(engine, "before_cursor_execute", listener_stats)
        assert res.status_code == 200
        assert res.json()["total_jobs"] == 0
        # 1 schema check (cached per session) + 1 aggregate queue counts query
        assert len(sql_stats) <= 2
    finally:
        engine.dispose()
