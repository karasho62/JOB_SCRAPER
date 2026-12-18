"""Actual PostgreSQL Crawl reads retain contracts without blocking the API loop."""

import asyncio
from datetime import UTC, datetime, timedelta
import os
from threading import Event, get_ident
from uuid import UUID

from fastapi import FastAPI
from fastapi.testclient import TestClient
import httpx
import pytest
from sqlalchemy import create_engine, event, update
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker

from app.api.crawl_jobs import router
from app.api.crawl_control import router as control_router
from app.crawl_control.dispatch_plan_service import DispatchPlanService
from app.database import Base, get_db
from app.models.crawl_job import CrawlJob, CrawlJobEvent
from app.models.crawl_job_execution import CrawlJobExecution
from app.models.crawl_job_listing import CrawlJobListing
from app.models.crawl_run import CrawlRun
from app.repositories.crawl_job_repository import CrawlJobRepository
from app.repositories.crawl_job_execution_repository import CrawlJobExecutionRepository
from tests.db_test_helpers import bootstrap_database
from tests.test_dispatch_plan_service import _classification_fixture, _listing_content, _ready

pytestmark = pytest.mark.integration


TASK_ID = str(UUID(int=12))
MISSING_ID = str(UUID(int=9999))
READ_PATHS = (
    "/api/crawl-jobs/tasks?page=1&page_size=2&source_site=jobsdb",
    f"/api/crawl-jobs/tasks/{TASK_ID}",
    f"/api/crawl-jobs/{TASK_ID}",
    f"/api/crawl-jobs/{TASK_ID}/events?limit=2",
    "/api/crawl-jobs/listing-batches?limit=2",
)


def seed_crawl_reads(db):
    """Prepare/consume ordinary plans without dispatching a worker or outbox."""
    now = datetime(2026, 10, 9, 8, tzinfo=UTC)
    content = _listing_content(_classification_fixture())
    for index in range(12):
        queued = now + timedelta(seconds=index)
        service = DispatchPlanService(db, clock=lambda ts=queued: ts)
        preparation = service.prepare(
            content, readiness=_ready(queued), prepared_by="owned-read-fixture"
        )
        job = CrawlJobRepository().create_crawl_job(
            db,
            crawl_job_id=UUID(int=index + 1),
            source_site="jobsdb",
            trigger_type="manual",
            status="completed",
            request_payload={"crawl_phase": "listing", "crawl_mode": "headless"},
            dispatch_plan_id=preparation.plan.plan_id,
            dispatch_plan_fingerprint=preparation.plan.plan_fingerprint,
        )
        service.consume(
            preparation.plan.plan_id,
            crawl_job_id=job.id,
            confirmation_token=preparation.confirmation_token,
            expected_plan_fingerprint=preparation.plan.plan_fingerprint,
        )
        job.prefect_flow_run_id = f"run-{index + 1}"
        job.queued_at = job.created_at = queued
        job.started_at = queued + timedelta(seconds=1)
        job.completed_at = job.updated_at = queued + timedelta(seconds=2)
        job.metrics = {"listings_staged": 3, "pages_processed": 1}
        db.add_all(
            CrawlJobEvent(
                crawl_job_id=job.id,
                sequence_no=sequence,
                event_type="crawl.completed" if sequence == 6 else "crawl.log",
                payload={"message": f"Read fixture event {sequence}"},
                emitted_by="owned-read-fixture",
                created_at=job.completed_at,
            )
            for sequence in range(1, 7)
        )
        db.add_all(
            CrawlJobListing(
                crawl_job_id=job.id,
                source_site="jobsdb",
                source_job_id=f"read-{index}-{status}",
                source_url=f"https://example.test/read/{index}/{status}",
                listing_payload={"title": f"Read fixture {index}"},
                detail_status=status,
                created_at=queued,
                updated_at=queued,
            )
            for status in ("pending", "completed", "failed")
        )
        db.commit()


def crawl_read_state(db):
    from tests.e2e.job_detail_evidence_smoke_api import evidence_snapshot

    return evidence_snapshot(
        db,
        (
            "crawl_jobs",
            "crawl_job_events",
            "crawl_job_listings",
            "crawl_dispatch_plans",
            "crawl_dispatch_plan_targets",
            "crawl_dispatch_plan_target_rows",
            "crawl_job_executions",
            "crawl_runs",
            "source_classifications",
            "scrape_schedules",
            "schedule_executions",
        ),
    )


def seed_crawl_issue_examples(db):
    """Owned projection fixtures; retain the ordinary consumed plan authority."""
    examples = (
        (11, "completed", "Retained detail write failure", "crawl.completed", {"message": "Normal completion notice"}),
        (10, "failed", "Database connection interrupted", "crawl.failed", {"message": "Terminal failure notice"}),
        (9, "cancelled", "Stopped by operator", "crawl.cancelled", {"message": "Cancellation acknowledged"}),
        (8, "running", None, "waf.challenge_cleared", {"message": "WAF verification completed in the browser window."}),
        (7, "completed", None, "crawl.completed", {"error": "Explicit detail failure", "message": "Normal completion notice"}),
    )
    originals = []
    for number, status, error, event_type, payload in examples:
        job = db.get(CrawlJob, UUID(int=number))
        latest = db.query(CrawlJobEvent).filter_by(crawl_job_id=job.id, sequence_no=6).one()
        originals.append((
            job.id,
            {"status": job.status, "error_message": job.error_message, "updated_at": job.updated_at},
            latest.id,
            {"event_type": latest.event_type, "payload": dict(latest.payload)},
        ))
        db.execute(update(CrawlJob).where(CrawlJob.id == job.id).values(
            status=status, error_message=error, updated_at=job.updated_at,
        ))
        db.execute(update(CrawlJobEvent).where(CrawlJobEvent.id == latest.id).values(
            event_type=event_type, payload=payload,
        ))
    db.commit()
    return originals


@pytest.fixture(scope="module")
def database():
    database_url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not database_url:
        pytest.skip("JOB_INTELLIGENCE_TEST_DATABASE_URL is not configured")
    if not (make_url(database_url).database or "").endswith("_test"):
        pytest.fail("Crawl reads require a dedicated *_test database")
    engine = create_engine(database_url)
    bootstrap_database(db_engine=engine)
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    try:
        with factory() as db:
            seed_crawl_reads(db)
        yield factory
    finally:
        Base.metadata.drop_all(engine)
        engine.dispose()


@pytest.fixture
def client(database):
    app = FastAPI()
    app.include_router(router, prefix="/api")
    app.include_router(control_router, prefix="/api")

    def session():
        with database() as db:
            yield db

    app.dependency_overrides[get_db] = session

    @app.get("/health")
    async def health():
        return {"status": "healthy"}

    with TestClient(app, raise_server_exceptions=False) as http:
        yield http


@pytest.mark.asyncio
@pytest.mark.parametrize("path", READ_PATHS)
async def test_held_crawl_sql_does_not_block_unrelated_health(client, database, path):
    baseline = client.get(path)
    assert baseline.status_code == 200, baseline.text
    with database() as db:
        before = crawl_read_state(db)
    started, release, expired = Event(), Event(), Event()
    loop_thread = get_ident()
    sql_threads = []

    def hold_sql(_connection, _cursor, statement, *_args):
        if statement.lstrip().upper().startswith("SELECT"):
            sql_threads.append(get_ident())
            if len(sql_threads) == 1:
                started.set()
                if not release.wait(timeout=5.0):
                    expired.set()

    engine = database.kw["bind"]
    event.listen(engine, "before_cursor_execute", hold_sql)
    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=client.app), base_url="http://test"
        ) as http:
            read = asyncio.create_task(http.get(path))
            try:
                assert await asyncio.to_thread(started.wait, 5.0)
                probe = await http.get("/health")
                assert probe.json() == {"status": "healthy"}
                print(
                    {
                        "path": path,
                        "sql_on_loop": loop_thread in sql_threads,
                        "hold_expired": expired.is_set(),
                        "read_pending": not read.done(),
                    }
                )
                assert not expired.is_set(), (
                    "Crawl SQL blocked health until hold expiry"
                )
                assert not read.done()
                assert all(thread != loop_thread for thread in sql_threads)
            finally:
                release.set()
                response = await read
    finally:
        event.remove(engine, "before_cursor_execute", hold_sql)
    assert response.status_code == 200
    expected, actual = baseline.json(), response.json()
    if path.startswith("/api/crawl-jobs/tasks?"):
        expected.pop("refreshed_at")
        actual.pop("refreshed_at")
    assert actual == expected
    assert all(thread != loop_thread for thread in sql_threads)
    with database() as db:
        assert crawl_read_state(db) == before


def test_crawl_read_contracts_and_empty_filters(client, database):
    with database() as db:
        before = crawl_read_state(db)
    first = client.get("/api/crawl-jobs/tasks?page=1&page_size=10").json()
    last = client.get("/api/crawl-jobs/tasks?page=2&page_size=10").json()
    assert first["total"] == last["total"] == 12
    assert [row["crawl_job_id"] for row in first["items"]] == [
        str(UUID(int=value)) for value in range(12, 2, -1)
    ]
    assert [row["crawl_job_id"] for row in last["items"]] == [
        str(UUID(int=2)),
        str(UUID(int=1)),
    ]
    assert all(
        row["authority"]["authority_kind"] == "dispatch_plan"
        and row["authority"]["plan_state"] == "consumed"
        for row in first["items"]
    )
    empty = client.get("/api/crawl-jobs/tasks?source_site=ctgoodjobs").json()
    assert empty["items"] == [] and empty["total"] == 0
    detail = client.get(f"/api/crawl-jobs/tasks/{TASK_ID}").json()
    assert detail["run"]["crawl_job_id"] == TASK_ID
    assert detail["run"]["authority"] == first["items"][0]["authority"]
    assert "request_payload" not in detail and "request_payload" not in detail["run"]
    job = client.get(f"/api/crawl-jobs/{TASK_ID}").json()
    assert job["id"] == TASK_ID and job["status"] == "completed"
    assert first["items"][0]["latest_event_sequence"] == detail["latest_event_sequence"] == 6
    assert detail["prefect_flow_run_id"] == job["prefect_flow_run_id"] == "run-12"
    assert detail["prefect_ui_url"] == job["prefect_ui_url"]
    assert job["crawl_phase"] == "listing" and job["crawl_mode"] == "headless"
    events = client.get(f"/api/crawl-jobs/{TASK_ID}/events?limit=2").json()
    assert events["total"] == 6
    assert [row["sequence_no"] for row in events["events"]] == [5, 6]
    batches = client.get("/api/crawl-jobs/listing-batches?limit=2").json()["batches"]
    assert len(batches) == 2 and batches[0]["crawl_job_id"] == TASK_ID
    assert all(
        row["listings_staged"] == 3
        and row["detail_pending"] == 1
        and row["detail_completed"] == 1
        and row["detail_failed"] == 1
        for row in batches
    )
    assert client.get(
        "/api/crawl-jobs/listing-batches?source_site=ctgoodjobs"
    ).json() == {"batches": []}
    with database() as db:
        assert crawl_read_state(db) == before


def test_task_snapshot_does_not_materialize_page_history(database, monkeypatch):
    from app.api.crawl_jobs import list_crawl_tasks

    current, legacy = UUID(int=12), UUID(int=11)
    with database() as db:
        db.get(CrawlJob, current).metrics = {"listing_pages_requested": 7, "pages_processed": 7}
        for job_id in (current, legacy):
            for sequence, page in enumerate((
                {"category_id": 1, "current_page": 1},
                {"category_id": 1, "current_page": 1},  # replay
                {"category_id": 2, "current_page": 1},
                {"category_id": "2", "current_page": 1},
                {"current_page": 2},
                {"category_id": None, "current_page": 2},
                {"category_id": 1},
                {"category_id": 1, "current_page": None},
                {"category_id": 1},
            ), start=7):
                db.add(CrawlJobEvent(
                    crawl_job_id=job_id, sequence_no=sequence, event_type="crawl.page_processed",
                    payload={**page, "published_ids": ["private"] * 100},
                ))
            db.add(CrawlJobEvent(
                crawl_job_id=job_id, sequence_no=16, event_type="crawl.completed", payload={},
            ))
        db.flush()
        db.expunge_all()

        loaded_pages = []
        counted = []
        original = CrawlJobRepository.processed_page_counts

        def grouped_counts(session, job_ids):
            counted.append(list(job_ids))
            return original(session, job_ids)

        monkeypatch.setattr(CrawlJobRepository, "processed_page_counts", staticmethod(grouped_counts))

        @event.listens_for(db, "loaded_as_persistent")
        def track_pages(_session, instance):
            if isinstance(instance, CrawlJobEvent) and instance.event_type == "crawl.page_processed":
                loaded_pages.append(instance.sequence_no)

        result = list_crawl_tasks(page=1, page_size=2, time_range="all", db=db)
        assert [row.listing_workload.pages_requested for row in result.items] == [7, 7]
        assert [row.latest_event_sequence for row in result.items] == [16, 16]
        assert counted == [[legacy]]
        assert loaded_pages == []
        assert not db.dirty
        assert not db.new


def test_latest_event_lookup_keeps_input_order_and_skips_missing_jobs(database):
    with database() as db:
        first, second = UUID(int=11), UUID(int=1)
        result = CrawlJobRepository().list_latest_events_for_jobs(
            db, crawl_job_ids=[first, UUID(MISSING_ID), second, first],
        )
        assert list(result) == [first, second]
        assert [ev.sequence_no for ev in result.values()] == [6, 6]


def test_recent_and_status_crawl_reads_are_stable_under_timestamp_ties(database):
    timestamp = datetime(2030, 1, 1, tzinfo=UTC)
    with database() as db:
        recent_jobs = [
            CrawlJob(
                id=UUID(int=3100 + index),
                source_site="jobsdb",
                trigger_type="manual",
                status="completed",
                request_payload={"crawl_phase": "listing"},
                queued_at=timestamp,
                created_at=timestamp,
                updated_at=timestamp,
            )
            for index in range(1, 5)
        ]
        queued_jobs = [
            CrawlJob(
                id=UUID(int=3200 + index),
                source_site="offertoday",
                trigger_type="manual",
                status="queued",
                request_payload={"crawl_phase": "listing"},
                queued_at=timestamp,
                created_at=timestamp,
                updated_at=timestamp,
            )
            for index in range(1, 5)
        ]
        db.add_all([*recent_jobs, *queued_jobs])
        db.flush()

        repository = CrawlJobRepository()
        recent = repository.list_recent_crawl_jobs(
            db, limit=3, statuses={"completed"}
        )
        queued = repository.list_crawl_jobs_by_statuses(
            db, statuses={"queued"}, limit=3
        )

    assert [job.id.int for job in recent] == [3104, 3103, 3102]
    assert [job.id.int for job in queued] == [3204, 3203, 3202]


def test_crawl_runtime_history_reads_are_stable_under_timestamp_ties(database):
    timestamp = datetime(2030, 1, 2, tzinfo=UTC)
    with database() as db:
        crawl_job = db.get(CrawlJob, UUID(int=1))
        executions = [
            CrawlJobExecution(
                id=UUID(int=4100 + index),
                crawl_job_id=crawl_job.id,
                generation=UUID(int=5100 + index),
                launcher_instance_id="tie-fixture",
                status="running",
                command=["fixture"],
                created_at=timestamp,
            )
            for index in range(1, 5)
        ]
        stop_requested = [
            CrawlJobExecution(
                id=UUID(int=4200 + index),
                crawl_job_id=crawl_job.id,
                generation=UUID(int=5200 + index),
                launcher_instance_id="tie-fixture",
                status="stop_requested",
                command=["fixture"],
                created_at=timestamp,
                stop_requested_at=timestamp,
            )
            for index in range(1, 5)
        ]
        runs = [
            CrawlRun(
                id=UUID(int=4300 + index),
                crawl_job_id=crawl_job.id,
                source_site="jobsdb",
                scrapyd_spider="fixture",
                status="completed",
                created_at=timestamp,
            )
            for index in range(1, 5)
        ]
        db.add_all([*executions, *stop_requested, *runs])
        db.flush()

        execution_repository = CrawlJobExecutionRepository()
        latest = execution_repository.get_latest_active_for_job(db, crawl_job.id)
        active = execution_repository.list_active(db)
        stopped = execution_repository.list_stop_requested(db)

    assert latest.id.int == 4204
    assert [execution.id.int for execution in active] == [4101, 4102, 4103, 4104, 4201, 4202, 4203, 4204]
    assert [execution.id.int for execution in stopped] == [4201, 4202, 4203, 4204]


def test_crawl_issue_reads_keep_retained_faults_and_informational_audit(client, database):
    with database() as db:
        original_state = crawl_read_state(db)
        originals = seed_crawl_issue_examples(db)
        before_reads = crawl_read_state(db)
        expected_audit = {
            str(item.crawl_job_id): (item.event_type, dict(item.payload))
            for item in db.query(CrawlJobEvent).filter_by(sequence_no=6).all()
        }
    expected = {
        12: None, 11: "Retained detail write failure", 10: "Database connection interrupted",
        9: "Stopped by operator", 8: None, 7: "Explicit detail failure",
    }
    try:
        response = client.get("/api/crawl-jobs/tasks?page_size=100&source_site=jobsdb")
        assert response.status_code == 200, response.text
        rows = {row["crawl_job_id"]: row for row in response.json()["items"]}
        for number, error in expected.items():
            job_id = str(UUID(int=number))
            row = rows[job_id]
            assert row["latest_issue_text"] == error
            detail = client.get(f"/api/crawl-jobs/tasks/{job_id}").json()
            assert detail["run"]["authority"] == row["authority"]
            assert detail["run"]["status"] == row["status"]
            if error is None:
                assert row["issue_class"] is None and detail["issue"] is None
            else:
                assert row["issue_class"] == "infrastructure_failure"
                assert detail["issue"]["summary"] == error
            audit = client.get(f"/api/crawl-jobs/{job_id}/events?limit=1").json()
            assert audit["total"] == 6
            assert audit["events"][0]["sequence_no"] == 6
            assert (audit["events"][0]["event_type"], audit["events"][0]["payload"]) == expected_audit[job_id]
        response = client.get("/api/task-control-board?source_site=jobsdb")
        assert response.status_code == 200, response.text
        board = response.json()
        attention = [item for item in board["needs_attention"] if item["entity_kind"] == "run"]
        assert [item["entity_id"] for item in attention] == [str(UUID(int=10))]
        assert attention[0]["summary"] == expected[10]
        recovered = next(item for item in board["active_runs"] if item["run"]["crawl_job_id"] == str(UUID(int=8)))
        assert recovered["issue"] is None
        with database() as db:
            assert crawl_read_state(db) == before_reads
    finally:
        with database() as db:
            for job_id, job_values, event_id, event_values in originals:
                db.execute(update(CrawlJob).where(CrawlJob.id == job_id).values(**job_values))
                db.execute(update(CrawlJobEvent).where(CrawlJobEvent.id == event_id).values(**event_values))
            db.commit()
            assert crawl_read_state(db) == original_state


@pytest.mark.parametrize(
    "suffix", [f"tasks/{MISSING_ID}", MISSING_ID, f"{MISSING_ID}/events"]
)
def test_crawl_missing_reads_keep_their_existing_error_shape(client, suffix):
    response = client.get(f"/api/crawl-jobs/{suffix}")
    assert response.status_code == 404
    expected = (
        {
            "code": "CRAWL_TASK_NOT_FOUND",
            "message": "Crawl task not found",
            "context": {"crawl_job_id": MISSING_ID},
        }
        if suffix.startswith("tasks/")
        else "Crawl job not found"
    )
    assert response.json() == {"detail": expected}


@pytest.mark.parametrize(
    "suffix",
    ["tasks?page=0", "listing-batches?limit=0", f"{TASK_ID}/events?limit=1001", f"{TASK_ID}/events?view=unknown"],
)
def test_crawl_invalid_query_keeps_validation_shape(client, suffix):
    response = client.get(f"/api/crawl-jobs/{suffix}")
    assert response.status_code == 422
    assert response.json()["detail"][0]["loc"][0] == "query"
