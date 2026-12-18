"""Real PostgreSQL overview snapshot, current failure and loading contracts."""

from datetime import datetime, timedelta
import os

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest
from sqlalchemy import create_engine, event, inspect, update
from sqlalchemy.engine import make_url
from sqlalchemy.exc import InvalidRequestError

from app.api import ai as ai_api
from app.database import Base, build_application_session_factory, get_db
from app.models import EnrichmentRun, EnrichmentRunItem
from app.services.enrichment_run_service import EnrichmentRunService
from tests.db_test_helpers import bootstrap_database
from tests.test_ai_origin_filter_options import add_source
from tests.test_salary_search_ranges import snapshot

pytestmark = pytest.mark.integration


@pytest.fixture
def overview_database():
    database_url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not database_url:
        pytest.skip("JOB_INTELLIGENCE_TEST_DATABASE_URL is not configured")
    if not (make_url(database_url).database or "").endswith("_test"):
        pytest.fail("Overview snapshot tests require a dedicated *_test database")
    engine = create_engine(database_url)
    bootstrap_database(db_engine=engine)
    try:
        yield build_application_session_factory(engine, autoflush=True, expire_on_commit=False)
    finally:
        Base.metadata.drop_all(engine)
        engine.dispose()


def add_run(db, *, status="completed", jobs=(), completed_at=None):
    run = EnrichmentRun(
        source_type="manual", status=status, job_ids=[str(job.id) for job in jobs],
        total_items=len(jobs), pending_items=len(jobs) if status == "running" else 0,
        completed_at=completed_at,
    )
    db.add(run)
    db.flush()
    return run


def test_empty_overview_uses_one_statement_and_truthful_zero_null(overview_database):
    with overview_database() as db:
        before = snapshot(db)
        statements = []
        connection = db.connection()

        def capture(_conn, _cursor, statement, _parameters, _context, _many):
            statements.append(statement)

        event.listen(connection, "before_cursor_execute", capture)
        try:
            result = EnrichmentRunService(db).get_overview(include_job_ids=False)
        finally:
            event.remove(connection, "before_cursor_execute", capture)
        assert result == {
            "total_jobs": 0, "enriched_jobs": 0, "eligible_enriched_jobs": 0,
            "ai_eligible_jobs": 0, "ineligible_jobs": 0, "pending_jobs": 0,
            "manual_pending_jobs": 0, "needs_job_description": 0,
            "running_runs": 0, "active_runs": 0, "failed_jobs": 0,
            "failed_items": 0, "last_completed_run": None,
        }
        assert len(statements) == 1
        assert snapshot(db) == before


def test_overview_latest_completed_run_uses_id_tie_break(overview_database):
    timestamp = datetime(2026, 10, 10, 10)
    lower_id = "00000000-0000-0000-0000-000000000001"
    higher_id = "00000000-0000-0000-0000-000000000002"
    with overview_database() as db:
        db.add_all(
            [
                EnrichmentRun(
                    id=lower_id,
                    source_type="manual",
                    status="completed",
                    job_ids=[],
                    total_items=0,
                    pending_items=0,
                    completed_at=timestamp,
                    created_at=timestamp,
                ),
                EnrichmentRun(
                    id=higher_id,
                    source_type="manual",
                    status="completed_with_failures",
                    job_ids=[],
                    total_items=0,
                    pending_items=0,
                    completed_at=timestamp,
                    created_at=timestamp,
                ),
            ]
        )
        db.commit()
        statements = []

        def capture(_conn, _cursor, statement, _parameters, _context, _many):
            statements.append(statement)

        connection = db.connection()
        event.listen(connection, "before_cursor_execute", capture)
        try:
            overview = EnrichmentRunService(db).get_overview(include_job_ids=False)
        finally:
            event.remove(connection, "before_cursor_execute", capture)

    assert overview["last_completed_run"].id == higher_id
    assert len(statements) == 1


@pytest.mark.parametrize("barrier", ["first-statement", "run-counters"])
def test_concurrent_completion_keeps_old_snapshot_then_next_read_observes_commit(
    overview_database, barrier
):
    with overview_database() as seed:
        job = add_source(seed, "jobsdb")
        run = add_run(seed, status="running", jobs=[job])
        item = EnrichmentRunItem(run_id=run.id, job_id=job.id, position=0, status="running")
        seed.add(item)
        seed.commit()
        run_id, item_id = run.id, item.id

    committed = []
    with overview_database() as reader:
        connection = reader.connection()
        assert connection.get_isolation_level() == "READ COMMITTED"

        def complete_after_read(_conn, _cursor, statement, _parameters, _context, _many):
            if committed:
                return
            if barrier == "run-counters" and "sum(CASE WHEN (enrichment_runs.status" not in statement:
                return
            with reader.bind.begin() as writer:
                writer.execute(update(EnrichmentRun).where(EnrichmentRun.id == run_id).values(
                    status="completed_with_failures", pending_items=0, failed_items=1,
                    completed_at=datetime(2026, 10, 10, 12),
                ))
                writer.execute(update(EnrichmentRunItem).where(EnrichmentRunItem.id == item_id).values(
                    status="failed", completed_at=datetime(2026, 10, 10, 12),
                ))
            committed.append(True)

        event.listen(connection, "after_cursor_execute", complete_after_read)
        try:
            old = EnrichmentRunService(reader).get_overview(include_job_ids=False)
        finally:
            event.remove(connection, "after_cursor_execute", complete_after_read)
        assert committed == [True]
        assert (old["pending_jobs"], old["running_runs"], old["active_runs"],
                old["failed_jobs"], old["failed_items"], old["last_completed_run"]) == (
                    0, 1, 1, 0, 0, None,
                )
        # A fresh normal read must see the independently committed transition.
        new = EnrichmentRunService(reader).get_overview(include_job_ids=False)
        assert (new["pending_jobs"], new["running_runs"], new["active_runs"],
                new["failed_jobs"], new["failed_items"]) == (1, 0, 0, 1, 1)
        assert new["last_completed_run"].id == run_id
        assert new["last_completed_run"].status == "completed_with_failures"


@pytest.mark.parametrize("include_job_ids", [True, False])
def test_failure_populations_latest_run_projection_and_http_stay_compatible(
    overview_database, include_job_ids
):
    timestamp = datetime(2026, 10, 10, 10)
    with overview_database() as db:
        jobs = [add_source(db, "jobsdb") for _ in range(7)]
        jobs[2].ai_enriched_at = timestamp
        jobs[3].is_deleted = True
        old_run = add_run(db, jobs=jobs, completed_at=timestamp)
        latest_run = add_run(db, status="completed_with_failures", jobs=jobs,
                             completed_at=timestamp + timedelta(hours=1))
        # Failed attempts are historical; latest attempts, enrichment and deletion
        # exclude all but two Jobs from current failures. ID breaks timestamp ties.
        attempts = [
            (0, "failed", "a", 0), (1, "failed", "b", 0), (1, "pending", "c", 1),
            (2, "failed", "d", 0), (3, "failed", "e", 0), (4, "failed", "f", 0),
            (4, "completed", "z", 0), (5, "failed", "g", 0), (5, "failed", "h", 1),
        ]
        for position, (index, status, identity, offset) in enumerate(attempts):
            db.add(EnrichmentRunItem(
                id=identity, run_id=old_run.id, job_id=jobs[index].id,
                position=position, status=status, created_at=timestamp + timedelta(seconds=offset),
            ))
        latest_id = latest_run.id
        expected_ids = [str(job.id) for job in jobs]
        db.commit()
        db.expunge_all()
        before = snapshot(db)
        overview = EnrichmentRunService(db).get_overview(include_job_ids=include_job_ids)
        assert overview["failed_items"] == 7
        assert overview["failed_jobs"] == 2
        assert overview["total_jobs"] == 6
        assert overview["enriched_jobs"] == 1
        assert overview["eligible_enriched_jobs"] == 1
        assert overview["ai_eligible_jobs"] == 6
        assert overview["pending_jobs"] == 6
        assert overview["running_runs"] == overview["active_runs"] == 0
        selected = overview["last_completed_run"]
        assert selected.id == latest_id
        if not include_job_ids:
            assert "job_ids" in inspect(selected).unloaded
            with pytest.raises(InvalidRequestError, match="raiseload"):
                _ = selected.job_ids
        full = EnrichmentRunService(db).get_overview()["last_completed_run"]
        assert full is selected and full.job_ids == expected_ids
        compact_after_full = EnrichmentRunService(db).get_overview(
            include_job_ids=False
        )["last_completed_run"]
        assert compact_after_full is full
        assert "job_ids" not in inspect(compact_after_full).unloaded
        assert compact_after_full.job_ids == expected_ids
        assert snapshot(db) == before

        app = FastAPI()
        app.include_router(ai_api.router)

        def session():
            with overview_database() as request_db:
                yield request_db

        app.dependency_overrides[get_db] = session
        with TestClient(app) as client:
            for query in ("", "?include_excluded_job_ids=false"):
                response = client.get("/api/ai/overview" + query)
                assert response.status_code == 200, response.text
                payload = response.json()
                assert {key: value for key, value in payload.items() if key != "last_completed_run"} == {
                    key: value for key, value in overview.items() if key != "last_completed_run"
                }
                assert payload["last_completed_run"]["id"] == latest_id
                assert "job_ids" not in payload["last_completed_run"]
        assert snapshot(db) == before
