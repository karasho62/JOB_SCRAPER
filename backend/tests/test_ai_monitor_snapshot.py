"""PostgreSQL two-slot Monitor selection at concurrent lifecycle boundaries."""
from datetime import datetime, timedelta
import os

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest
from sqlalchemy import create_engine, event, inspect, update
from sqlalchemy.engine import make_url
from sqlalchemy.exc import InvalidRequestError
from sqlalchemy.orm import sessionmaker

from app.api import ai as ai_api
from app.database import Base, get_db
from app.models import EnrichmentRun
from app.services.enrichment_run_service import EnrichmentRunService
from tests.db_test_helpers import bootstrap_database
from tests.test_salary_search_ranges import snapshot

pytestmark = pytest.mark.integration


@pytest.fixture
def monitor_database():
    database_url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not database_url:
        pytest.skip("JOB_INTELLIGENCE_TEST_DATABASE_URL is not configured")
    if not (make_url(database_url).database or "").endswith("_test"):
        pytest.fail("Monitor snapshot tests require a dedicated *_test database")
    engine = create_engine(database_url)
    bootstrap_database(db_engine=engine)
    try:
        yield sessionmaker(bind=engine, expire_on_commit=False)
    finally:
        Base.metadata.drop_all(engine)
        engine.dispose()


def add_run(db, identity, status, *, created_at=None, completed_at=None):
    run = EnrichmentRun(id=identity, status=status, source_type="manual",
                        job_ids=[], total_items=0, pending_items=0,
                        created_at=created_at or datetime(2026, 10, 10, 10),
                        completed_at=completed_at)
    db.add(run)
    db.flush()
    return run


@pytest.mark.parametrize("inverse", [False, True])
@pytest.mark.parametrize("public_http", [False, True])
def test_concurrent_transition_keeps_unique_precommit_slots_then_next_read(
    monitor_database, inverse, public_http
):
    with monitor_database() as seed:
        add_run(seed, "moving", "completed" if inverse else "running",
                completed_at=datetime(2026, 10, 10, 12) if inverse else None)
        add_run(seed, "previous", "completed", completed_at=datetime(2026, 10, 10, 11))
        seed.commit()

    committed = []
    engine = monitor_database.kw["bind"]

    def transition(_conn, _cursor, statement, _params, _context, _many):
        if committed or not statement.lstrip().startswith(("SELECT", "WITH")) or "enrichment_runs" not in statement:
            return
        committed.append(True)  # Guard before the independent writer statement.
        with engine.begin() as writer:
            writer.execute(update(EnrichmentRun).where(EnrichmentRun.id == "moving").values(
                status="running" if inverse else "completed",
                completed_at=None if inverse else datetime(2026, 10, 10, 12),
            ))

    def selected():
        if public_http:
            app = FastAPI()
            app.include_router(ai_api.router)

            def session():
                with monitor_database() as db:
                    yield db

            app.dependency_overrides[get_db] = session
            with TestClient(app) as client:
                response = client.get("/api/ai/runs?monitor=true&include_excluded_job_ids=false")
                assert response.status_code == 200, response.text
                return [(run["id"], run["status"]) for run in response.json()["runs"]]
        with monitor_database() as db:
            return [(run.id, run.status) for run in EnrichmentRunService(db).list_runs_for_monitor(include_job_ids=False)]

    event.listen(engine, "after_cursor_execute", transition)
    try:
        before = selected()
    finally:
        event.remove(engine, "after_cursor_execute", transition)
    assert committed == [True]
    assert before == [("moving", "completed" if inverse else "running"), ("previous", "completed")]
    assert selected() == [("moving", "running" if inverse else "completed"), ("previous", "completed")]


@pytest.mark.parametrize("statuses", [(), ("waiting",), ("unknown",), ("pending",),
                                    ("running",), ("stopping",), ("completed",),
                                    ("completed_with_failures",), ("completed_with_exclusions",),
                                    ("failed",), ("cancelled",)])
def test_empty_and_lifecycle_slots_are_one_read_and_nonmutating(monitor_database, statuses):
    with monitor_database() as db:
        for status in statuses:
            add_run(db, status, status)
        db.commit()
        db.expunge_all()
        before = snapshot(db)
        statements = []
        connection = db.connection()

        def capture(_conn, _cursor, statement, _params, _context, _many):
            statements.append(statement)

        event.listen(connection, "before_cursor_execute", capture)
        try:
            runs = EnrichmentRunService(db).list_runs_for_monitor(include_job_ids=False)
        finally:
            event.remove(connection, "before_cursor_execute", capture)
        expected = [] if not statuses or statuses[0] in ("waiting", "unknown") else list(statuses)
        assert [run.id for run in runs] == expected
        assert len(statements) == 1
        assert snapshot(db) == before


def test_tied_order_oldest_active_and_membership_round_trip(monitor_database):
    time = datetime(2026, 10, 10, 10)
    with monitor_database() as db:
        add_run(db, "active-b", "pending")
        add_run(db, "active-a", "stopping")
        add_run(db, "active-newer", "running", created_at=time + timedelta(hours=1))
        for identity in ("terminal-a", "terminal-b", "terminal-c"):
            add_run(db, identity, "completed", completed_at=time)
        add_run(db, "waiting", "waiting", created_at=time - timedelta(days=1))
        db.commit()
        db.expunge_all()
        before = snapshot(db)
        service = EnrichmentRunService(db)
        compact = service.list_runs_for_monitor(include_job_ids=False)
        assert [run.id for run in compact] == ["active-a", "terminal-c"]
        assert all("job_ids" in inspect(run).unloaded for run in compact)
        for run in compact:
            with pytest.raises(InvalidRequestError, match="raiseload"):
                _ = run.job_ids
        full = service.list_runs_for_monitor()
        assert all(a is b for a, b in zip(compact, full, strict=True))
        assert all(run.job_ids == [] for run in full)
        assert all("job_ids" not in inspect(run).unloaded for run in service.list_runs_for_monitor(include_job_ids=False))
        assert snapshot(db) == before
        # Once all active statuses end, preserve the latest two terminal order.
        db.execute(update(EnrichmentRun).where(EnrichmentRun.status.in_(("pending", "running", "stopping"))).values(status="cancelled", completed_at=time - timedelta(days=1)))
        db.commit()
        db.expunge_all()
        assert [run.id for run in service.list_runs_for_monitor()] == ["terminal-c", "terminal-b"]
