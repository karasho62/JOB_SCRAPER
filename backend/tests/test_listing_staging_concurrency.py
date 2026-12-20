"""Regression checks for simultaneous listing pages in isolated browser workers."""

from concurrent.futures import ThreadPoolExecutor
import os
from threading import Barrier
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, event, select
from sqlalchemy.engine import make_url
from sqlalchemy.exc import StatementError
from sqlalchemy.orm import sessionmaker

from app.database import Base
from app.models import CrawlJob, CrawlJobListing
from app.services.crawl_job_runtime import CrawlJobRuntime
from tests.db_test_helpers import bootstrap_database

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def listing_factory():
    url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not url:
        pytest.skip("Requires a dedicated PostgreSQL database")
    if not (make_url(url).database or "").endswith("_test"):
        pytest.fail("Listing staging requires a dedicated *_test database")
    engine = create_engine(url)
    bootstrap_database(db_engine=engine)
    try:
        yield sessionmaker(engine, autoflush=False)
    finally:
        Base.metadata.drop_all(engine)
        engine.dispose()


def _create_job(factory, source):
    job_id = uuid4()
    with factory.begin() as db:
        db.add(CrawlJob(id=job_id, source_site=source, trigger_type="manual",
                        request_payload={}, status="running"))
    return job_id


def _cards(keys):
    return [{
        "source_job_id": key,
        "source_url": f"https://example.org/jobs/{key}",
        "listing_page": 1,
        "listing_payload": {"jobId": key, "encryptJobId": f"encrypted-{key}"},
    } for key in keys]


@pytest.mark.parametrize("source", ["jobsdb", "ctgoodjobs", "offertoday"])
def test_parallel_listing_pages_preserve_ranks_and_counters(listing_factory, source):
    job_id = _create_job(listing_factory, source)
    runtime = CrawlJobRuntime(db_session_factory=listing_factory)
    start = Barrier(4)
    keys = [str(uuid4().int)[:16] for _ in range(70)]

    def stage(slot):
        batch = keys[:30] + keys[30 + slot * 10:40 + slot * 10]
        start.wait(timeout=10)
        return runtime.stage_listing_batch(
            crawl_job_id=job_id, source_site=source, payloads=_cards(batch), skip_existing=True,
        )

    with ThreadPoolExecutor(max_workers=4) as pool:
        results = list(pool.map(stage, range(4), timeout=30))
    assert sum(result.rows_created for result in results) == 70
    assert set().union(*(r.created_source_job_ids for r in results)) == set(keys)
    with listing_factory() as db:
        rows = db.scalars(select(CrawlJobListing).filter_by(crawl_job_id=job_id)).all()
        assert len(rows) == len({row.listing_rank for row in rows}) == 70
        metrics = db.get(CrawlJob, job_id).metrics
        assert metrics["raw_job_ids_collected"] == 160
        assert metrics["listings_staged"] == metrics["detail_pending"] == 70


def test_staging_is_bounded_atomic_and_preserves_completed_details(listing_factory):
    job_id = _create_job(listing_factory, "jobsdb")
    runtime = CrawlJobRuntime(db_session_factory=listing_factory)
    keys = [f"{job_id}-{i:03d}" for i in range(501)]

    def stage(cards):
        return runtime.stage_listing_batch(
            crawl_job_id=job_id, source_site="jobsdb", payloads=cards, skip_existing=True
        )

    engine = listing_factory.kw["bind"]
    statements = []

    def capture(_conn, _cursor, statement, *_):
        statements.append(statement.lower())

    event.listen(engine, "before_cursor_execute", capture)
    try:
        outcome = stage(_cards(keys))
    finally:
        event.remove(engine, "before_cursor_execute", capture)
    assert sum("insert into crawl_job_listings" in stmt for stmt in statements) == 3
    assert len(statements) <= 22
    assert all("jobs.raw_data" not in stmt.lower() for stmt in statements)
    assert outcome.created_source_job_ids == tuple(keys)
    with listing_factory.begin() as db:
        row = db.query(CrawlJobListing).filter_by(source_job_id=keys[0]).one()
        row.detail_status = "completed"
        row.detail_attempts = 2
        row.detail_payload = {"title": "Keep me"}
        first = row.id
    duplicates = _cards([keys[0], keys[0]])
    duplicates[1]["listing_page"] = 2
    assert stage(duplicates).rows_created == 0
    with listing_factory() as db:
        row = db.get(CrawlJobListing, first)
        assert row.listing_page == 2
        assert (row.detail_status, row.detail_attempts) == ("completed", 2)
        assert row.detail_payload == {"title": "Keep me"}
    broken = _cards([f"rollback-{key}" for key in keys])
    broken[-1]["listing_payload"]["invalid_json"] = object()

    with pytest.raises(StatementError):
        stage(broken)
    with listing_factory() as db:
        assert db.query(CrawlJobListing).filter_by(crawl_job_id=job_id).count() == 501
        assert db.get(CrawlJob, job_id).metrics["raw_job_ids_collected"] == 503


def test_batch_parameters_keep_later_optional_columns_and_never_import_detail_state(listing_factory):
    from app.repositories.crawl_job_listing_repository import CrawlJobListingRepository

    job_id = _create_job(listing_factory, "hkstp")
    keys = [f"mixed-{i:03d}" for i in range(253)]
    cards = _cards(keys)
    for i, card in enumerate(cards):
        if i % 2:
            card.update(listing_rank=i, source_classification_name="中文", source_classification_id="hk:it")
        card.update(detail_status="completed", detail_payload={"ignored": True})
    repository = CrawlJobListingRepository()
    with listing_factory.begin() as db:
        inserted = repository.upsert_listing_page(db, crawl_job_id=job_id, source_site="hkstp", cards=cards)
        assert inserted.created_source_ids == set(keys)
    with listing_factory.begin() as db:
        rows = db.query(CrawlJobListing).filter_by(crawl_job_id=job_id).order_by(CrawlJobListing.source_job_id).all()
        assert len(rows) == len(keys)
        for i, row in enumerate(rows):
            assert row.id == inserted.listing_ids[keys[i]]
            assert row.listing_rank == (i if i % 2 else None)
            assert row.source_classification_name == ("中文" if i % 2 else None)
            assert row.source_classification_id == ("hk:it" if i % 2 else None)
            assert row.detail_status == "pending" and row.detail_payload is None
            assert row.created_at is not None and row.updated_at is not None
        updated = repository.upsert_listing_page(
            db, crawl_job_id=job_id, source_site="hkstp", cards=list(reversed(cards)),
        )
        assert not updated.created_source_ids and updated.listing_ids == inserted.listing_ids


def test_progress_write_does_not_read_back_the_page_it_just_stored(listing_factory):
    from app.models.crawl_job import CrawlJobEvent

    job_id = _create_job(listing_factory, "offertoday")
    runtime = CrawlJobRuntime(db_session_factory=listing_factory)
    engine = listing_factory.kw["bind"]
    reads = []

    def record(_connection, _cursor, statement, *_):
        if statement.lstrip().lower().startswith("select"):
            reads.append(statement)

    event.listen(engine, "before_cursor_execute", record)
    try:
        for page in (1, 2):
            runtime.write_progress_event(
                crawl_job_id=job_id, event_type="crawl.listing_page_attempt",
                payload={"page": page, "audit": "x" * 200000}, emitted_by="offertoday-crawl",
            )
    finally:
        event.remove(engine, "before_cursor_execute", record)
    assert not any("crawl_job_events.payload" in sql for sql in reads)
    with listing_factory() as db:
        events = db.query(CrawlJobEvent).filter_by(crawl_job_id=job_id).order_by(CrawlJobEvent.sequence_no).all()
        assert [(row.sequence_no, row.payload["page"]) for row in events] == [(1, 1), (2, 2)]
        assert all(len(row.payload["audit"]) == 200000 for row in events)


@pytest.mark.parametrize("phase", ["completed", "running", "paused", "replaced", "cancelled"])
def test_deferring_identity_conflicts_respects_current_details_and_owner(listing_factory, phase):
    from sqlalchemy import text, update

    from app.crawl_cancellation import CrawlCancellationRequested, crawl_flow_owner
    from app.models.crawl_job import CrawlJobEvent

    job_id = _create_job(listing_factory, "offertoday")
    other_id = _create_job(listing_factory, "offertoday")
    keys = [str(uuid4()) for _ in range(2)]
    with listing_factory.begin() as db:
        job = db.get(CrawlJob, job_id)
        job.prefect_flow_run_id = "previous" if phase == "replaced" else "owner"
        if phase in ("paused", "cancelled"):
            job.status = "manual_action_required" if phase == "paused" else "cancelled"
        for batch in (job_id, other_id):
            for card in _cards(keys):
                db.add(CrawlJobListing(crawl_job_id=batch, source_site="offertoday", **card))

    engine = listing_factory.kw["bind"]
    runtime = CrawlJobRuntime(db_session_factory=listing_factory)
    late = phase in ("completed", "running")
    reads = []
    updates = []

    def interleave(conn, _cursor, sql, *_):
        if sql.startswith("SELECT") and "crawl_job_listings.listing_payload" in sql:
            reads.append(sql)
        if not sql.startswith("UPDATE crawl_job_listings") or updates:
            return
        updates.append(sql)
        if late:
            with engine.begin() as worker:
                worker.execute(text("SET LOCAL lock_timeout TO '1s'"))
                worker.execute(update(CrawlJobListing).where(
                    CrawlJobListing.crawl_job_id == other_id, CrawlJobListing.source_job_id == keys[0],
                ).values(detail_status=phase, detail_payload={"value": "preserve"}))

    def defer():
        return runtime.defer_listing_identity_conflict(
            crawl_job_id=job_id, source_job_ids=keys, encrypted_job_ids=["route"], reason="route collision",
        )

    event.listen(engine, "before_cursor_execute", interleave)
    try:
        with crawl_flow_owner(job_id, "owner"):
            if late:
                assert defer() == 3
            else:
                with pytest.raises(CrawlCancellationRequested):
                    defer()
    finally:
        event.remove(engine, "before_cursor_execute", interleave)
    with listing_factory() as db:
        rows = db.query(CrawlJobListing).filter(CrawlJobListing.source_job_id.in_(keys)).all()
        audit = db.query(CrawlJobEvent).filter_by(crawl_job_id=job_id).all()
        if late:
            row = next(r for r in rows if r.crawl_job_id == other_id and r.source_job_id == keys[0])
            assert row.detail_status == phase and row.detail_payload == {"value": "preserve"}
            assert row.detail_error_message is None
            assert sum(r.detail_status == "identity_conflict" for r in rows) == 3
            assert db.get(CrawlJob, job_id).metrics["detail_identity_conflict"] == 2
            assert db.get(CrawlJob, other_id).metrics["detail_identity_conflict"] == 1
            assert db.get(CrawlJob, other_id).metrics[f"detail_{phase}"] == 1
            assert updates and not reads and audit[0].payload["rows_deferred"] == 3
        else:
            assert not audit and all(row.detail_status == "pending" for row in rows)


def test_worker_heartbeat_is_bounded_without_caching_cancellation(listing_factory, monkeypatch):
    from app.models.crawl_job_execution import CrawlJobExecution
    from app.services.crawl_cancellation_token import CrawlCancellationRequested, CrawlCancellationToken

    job = _create_job(listing_factory, "jobsdb")
    generation = uuid4()
    with listing_factory.begin() as db:
        db.add(CrawlJobExecution(
            crawl_job_id=job, generation=generation, launcher_instance_id="test", status="running",
        ))
    clock = [100.0]
    monkeypatch.setattr("app.services.crawl_cancellation_token.monotonic", lambda: clock[0])
    token = CrawlCancellationToken(
        crawl_job_id=str(job), execution_generation=str(generation), session_factory=listing_factory
    )
    engine = listing_factory.kw["bind"]
    statements = []

    def capture(_connection, _cursor, sql, *_args):
        statements.append(sql.split()[0].upper())

    event.listen(engine, "before_cursor_execute", capture)
    try:
        start = Barrier(4)

        def check(_worker):
            start.wait(timeout=5)
            token.raise_if_cancelled()

        with ThreadPoolExecutor(max_workers=4) as pool:
            list(pool.map(check, range(4), timeout=15))
        assert sorted(statements) == ["SELECT", "SELECT", "SELECT", "UPDATE"]
        with listing_factory.begin() as db:
            db.get(CrawlJob, job).status = "cancelling"
        statements.clear()
        with pytest.raises(CrawlCancellationRequested):
            token.raise_if_cancelled()
        assert statements == ["SELECT"]
        clock[0] += 1
        with pytest.raises(CrawlCancellationRequested):
            token.raise_if_cancelled()
        assert statements == ["SELECT", "UPDATE"]
    finally:
        event.remove(engine, "before_cursor_execute", capture)


@pytest.mark.parametrize("mismatch", ["job", "terminal"])
def test_foreign_or_terminal_generation_never_receives_heartbeat(listing_factory, mismatch):
    from app.models.crawl_job_execution import CrawlJobExecution
    from app.services.crawl_cancellation_token import CrawlCancellationRequested, CrawlCancellationToken

    job = _create_job(listing_factory, "jobsdb")
    owner = job if mismatch == "terminal" else _create_job(listing_factory, "jobsdb")
    generation = uuid4()
    with listing_factory.begin() as db:
        db.add(CrawlJobExecution(
            crawl_job_id=owner, generation=generation, launcher_instance_id="test",
            status="exited" if mismatch == "terminal" else "running",
        ))
        db.get(CrawlJob, job).status = "cancelled"
    token = CrawlCancellationToken(
        crawl_job_id=job, execution_generation=str(generation), session_factory=listing_factory
    )
    with pytest.raises(CrawlCancellationRequested):
        token.raise_if_cancelled()
    with listing_factory() as db:
        execution = db.scalar(select(CrawlJobExecution).filter_by(generation=generation))
        assert execution is not None and execution.heartbeat_at is None


def test_detail_progress_counts_the_worker_that_commits_while_waiting(listing_factory):
    """The last writer must aggregate *after* obtaining the progress lock."""
    from threading import Event

    job_id = _create_job(listing_factory, "jobsdb")
    detail_id = _create_job(listing_factory, "jobsdb")
    runtime = CrawlJobRuntime(db_session_factory=listing_factory)
    runtime.stage_listing_batch(
        crawl_job_id=job_id, source_site="jobsdb",
        payloads=_cards([str(uuid4()), str(uuid4())]), skip_existing=False,
    )
    waiting = Event()

    def finish_second(listing_id):
        with listing_factory.begin() as db:
            # A prior read in the same transaction must not win over a newer patch.
            prior = db.get(CrawlJob, job_id)
            assert prior.metrics["detail_pending"] == 2

            def capture(_connection, _cursor, sql, *_args):
                if "FROM crawl_jobs " in sql and "FOR " in sql and "UPDATE" in sql:
                    waiting.set()

            event.listen(db.connection(), "before_cursor_execute", capture)
            runtime.transition_detail_completed(
                db, listing_ids=[listing_id], detail_crawl_job_id=detail_id, detail_payload={},
            )

    with ThreadPoolExecutor(max_workers=1) as pool:
        with listing_factory.begin() as db:
            first, second = db.scalars(
                select(CrawlJobListing.id).filter_by(crawl_job_id=job_id)
            )
            runtime.transition_detail_completed(
                db, listing_ids=[first], detail_crawl_job_id=detail_id, detail_payload={},
            )
            runtime.crawl_job_repository.increment_metrics(
                db, crawl_job_id=job_id, metrics_delta={"raw_job_ids_collected": 1},
                auto_commit=False,
            )
            future = pool.submit(finish_second, second)
            assert waiting.wait(timeout=10)
        future.result(timeout=15)

    with listing_factory() as db:
        metrics = db.get(CrawlJob, job_id).metrics
        assert metrics["detail_completed"] == 2
        assert metrics["detail_pending"] == 0
        assert metrics["raw_job_ids_collected"] == 3
        assert db.get(CrawlJob, detail_id).metrics["detail_run_completed"] == 2



@pytest.mark.parametrize("width", [1, 80])
def test_group_transitions_batch_locks_and_refresh_only_the_latest_schedule(listing_factory, width):
    from datetime import timedelta
    from sqlalchemy.exc import NoResultFound

    from app.models.schedule import ScheduleExecution
    from app.utils.time import utc_now

    detail_id = _create_job(listing_factory, "jobsdb")
    runtime = CrawlJobRuntime(db_session_factory=listing_factory)
    job_ids = [uuid4() for _ in range(width)]
    members = [uuid4() for _ in job_ids]
    now = utc_now()
    with listing_factory.begin() as db:
        db.get(CrawlJob, detail_id).metrics = {"items_emitted": 9}
        for batch_id, member_id in zip(job_ids, members, strict=True):
            db.add(CrawlJob(
                id=batch_id, source_site="jobsdb", trigger_type="manual", request_payload={},
                status="completed", metrics={"raw_job_ids_collected": 7, "items_emitted": 4},
            ))
            db.add(CrawlJobListing(
                id=member_id, crawl_job_id=batch_id, source_site="jobsdb",
                source_job_id="repeated", source_url="https://example.org/repeated",
                listing_payload={"a": True},
            ))
        db.flush()
        db.add_all([
            ScheduleExecution(crawl_job_id=job_ids[0], started_at=now - timedelta(minutes=2)),
            ScheduleExecution(crawl_job_id=job_ids[0], started_at=now),
            ScheduleExecution(crawl_job_id=detail_id, started_at=now - timedelta(minutes=1)),
            ScheduleExecution(crawl_job_id=detail_id, started_at=now),
        ])

    def transition(ids):
        statements = []
        with listing_factory.begin() as db:
            event.listen(
                db.connection(), "before_cursor_execute",
                lambda _connection, _cursor, sql, *_: statements.append(sql),
            )
            result = runtime.transition_detail_running(
                db, listing_ids=ids, detail_crawl_job_id=detail_id,
            )
            if len(ids) == 1:
                assert result.id == ids[0]
            else:
                assert [row.id for row in result] == ids
        return statements

    with pytest.raises(NoResultFound):
        transition([*members, uuid4()])
    sql = transition(list(reversed(members)))
    # The number of reads should be independent of the sibling count within a chunk.
    assert sum(statement.lstrip().startswith("SELECT") for statement in sql) <= 10
    schedule_reads = [s for s in sql if "schedule_executions" in s and s.startswith("SELECT")]
    assert len(schedule_reads) == 1
    assert "request_payload_snapshot" not in schedule_reads[0]
    assert "automation_snapshot" not in schedule_reads[0]
    assert sum("crawl_job_listings" in s and "GROUP BY" in s for s in sql) == 1
    assert sum(statement.startswith("UPDATE crawl_job_listings SET") for statement in sql) == 1
    with listing_factory() as db:
        jobs = db.scalars(select(CrawlJob).filter(CrawlJob.id.in_(job_ids))).all()
        for job in jobs:
            assert job.metrics["detail_running"] == 1
            assert job.metrics["raw_job_ids_collected"] == 7
        assert db.get(CrawlJobListing, members[0]).detail_attempts == 1
        oldest, latest = db.scalars(
            select(ScheduleExecution).filter_by(crawl_job_id=job_ids[0])
            .order_by(ScheduleExecution.started_at)
        )
        assert oldest.jobs_scraped == 0
        assert latest.jobs_scraped == 4
        old_detail, latest_detail = db.scalars(
            select(ScheduleExecution).filter_by(crawl_job_id=detail_id)
            .order_by(ScheduleExecution.started_at)
        )
        assert old_detail.jobs_scraped == 0
        assert latest_detail.jobs_scraped == 9

    runtime.mark_detail_completed(
        listing_ids=members, detail_crawl_job_id=detail_id, detail_payload={"done": True},
    )
    with listing_factory() as db:
        assert db.get(CrawlJob, detail_id).metrics["detail_run_completed"] == len(members)
        assert db.get(CrawlJob, job_ids[-1]).metrics["detail_completed"] == 1


def test_transition_counts_other_batches_and_other_runs_independently(listing_factory):
    """The affected listing and the publishing run overlap but have different scopes."""
    runtime = CrawlJobRuntime(db_session_factory=listing_factory)
    first_batch, last_batch, first_run, last_run = (
        _create_job(listing_factory, "ctgoodjobs") for _ in range(4)
    )
    for batch_id, run_id in (
        (first_batch, last_run),
        (first_batch, last_run),
        (last_batch, first_run),
        (last_batch, last_run),
        (last_batch, last_run),
    ):
        key = str(uuid4())
        runtime.stage_listing_batch(
            crawl_job_id=batch_id, source_site="ctgoodjobs", payloads=_cards([key]),
            skip_existing=False,
        )
        with listing_factory.begin() as db:
            member = db.scalar(select(CrawlJobListing.id).filter_by(source_job_id=key))
            runtime.transition_detail_completed(
                db, listing_ids=[member], detail_crawl_job_id=run_id, detail_payload={},
            )
    with listing_factory() as db:
        assert db.get(CrawlJob, first_batch).metrics["detail_completed"] == 2
        assert db.get(CrawlJob, last_batch).metrics["detail_completed"] == 3
        assert db.get(CrawlJob, first_run).metrics["detail_run_completed"] == 1
        assert db.get(CrawlJob, last_run).metrics["detail_run_completed"] == 4


def test_combined_job_keeps_both_roles_on_the_same_progress_row(listing_factory):
    key = _create_job(listing_factory, "jobsdb")
    runtime = CrawlJobRuntime(db_session_factory=listing_factory)
    runtime.stage_listing_batch(
        crawl_job_id=key, source_site="jobsdb",
        payloads=_cards([str(uuid4()), str(uuid4())]), skip_existing=False,
    )
    with listing_factory.begin() as db:
        member = db.scalar(select(CrawlJobListing.id).filter_by(crawl_job_id=key))
        runtime.transition_detail_completed(
            db, listing_ids=[member], detail_crawl_job_id=key, detail_payload={},
        )
    with listing_factory() as db:
        metrics = db.get(CrawlJob, key).metrics
        assert metrics["detail_pending"] == 1
        assert metrics["detail_completed"] == metrics["detail_run_completed"] == 1


async def test_browser_budget_serializes_eight_competitors_and_drains_queue(listing_factory):
    import asyncio

    from app.scraper.browser_worker_budget import GlobalBrowserWorkerBudgetCoordinator
    from app.services.scraper_pacing_settings_service import ScraperPacingSettingsService

    with listing_factory.begin() as db:
        ScraperPacingSettingsService(db).set_global_browser_worker_budget(2)
    # Separate coordinator instances simulate independent crawl processes.
    budgets = [
        GlobalBrowserWorkerBudgetCoordinator(session_factory=listing_factory, poll_interval_seconds=0.03)
        for _ in range(8)
    ]
    active = set()
    acquired = []
    peak = 0
    drain = asyncio.Event()

    async def compete(index):
        nonlocal peak
        async with budgets[index].acquire_slot(
            source_site="jobsdb" if index % 2 else "ctgoodjobs",
            crawl_job_id=f"capacity-{index}", worker_index=index + 1,
        ):
            active.add(index)
            acquired.append(index)
            peak = max(peak, len(active))
            await drain.wait()
            await asyncio.sleep(0.02)
            active.remove(index)

    tasks = [asyncio.create_task(compete(i)) for i in range(8)]
    try:
        async with asyncio.timeout(5):
            while True:
                stats = await asyncio.to_thread(budgets[0].snapshot_sync)
                if stats["queued_browser_workers"] == 6 and len(active) == 2:
                    break
                await asyncio.sleep(0.01)
            assert stats["active_browser_workers"] == 2
    finally:
        drain.set()
        await asyncio.wait_for(asyncio.gather(*tasks), timeout=6)
    assert peak == 2 and sorted(acquired) == list(range(8))
    assert await asyncio.to_thread(budgets[0].snapshot_sync) == {
        "global_browser_worker_budget": 2,
        "active_browser_workers": 0,
        "queued_browser_workers": 0,
    }


def test_queue_poll_has_bounded_queries_and_does_not_resurrect_expired_slots(listing_factory):
    from datetime import datetime, timedelta

    from app.models.browser_worker_slot_lease import BrowserWorkerSlotLease
    from app.scraper.browser_worker_budget import GlobalBrowserWorkerBudgetCoordinator
    from app.services.scraper_pacing_settings_service import ScraperPacingSettingsService

    now = [datetime(2026, 12, 1)]
    budget = GlobalBrowserWorkerBudgetCoordinator(
        session_factory=listing_factory, clock=lambda: now[0], lease_ttl_seconds=60,
    )
    with listing_factory.begin() as db:
        ScraperPacingSettingsService(db).set_global_browser_worker_budget(1)

    def poll(key):
        return budget._try_acquire_or_enqueue_sync(
            lease_id=key, crawl_job_id="qa", source_site="jobsdb", worker_index=1,
        )

    assert poll("owner") == (True, 1, 1, True)
    assert poll("waiting") == (False, 1, 1, True)
    assert budget._heartbeat_sync("waiting") is False
    original = now[0]
    now[0] += timedelta(seconds=5)
    engine = listing_factory.kw["bind"]
    statements = []

    def capture(_connection, _cursor, sql, *_args):
        statements.append(sql)

    event.listen(engine, "before_cursor_execute", capture)
    try:
        assert poll("waiting") == (False, 1, 1, True)
    finally:
        event.remove(engine, "before_cursor_execute", capture)
    assert len(statements) <= 4
    with listing_factory() as db:
        assert db.get(BrowserWorkerSlotLease, "waiting").heartbeat_at == original
    now[0] += timedelta(seconds=16)
    assert poll("waiting") == (False, 1, 1, True)
    with listing_factory() as db:
        assert db.get(BrowserWorkerSlotLease, "waiting").heartbeat_at == now[0]
    now[0] = original + timedelta(seconds=60)
    assert budget._heartbeat_sync("owner") is False
    assert poll("waiting") == (True, 1, 1, True)
    assert budget.release_all_for_crawl_job_sync("qa") == 1
    assert budget._heartbeat_sync("waiting") is False


async def test_missing_postgres_lease_table_never_grants_browser_capacity(listing_factory):
    from sqlalchemy.exc import ProgrammingError
    from app.scraper.browser_worker_budget import GlobalBrowserWorkerBudgetCoordinator

    engine = create_engine(
        listing_factory.kw["bind"].url, connect_args={"options": "-csearch_path=pg_temp"},
    )
    budget = GlobalBrowserWorkerBudgetCoordinator(session_factory=sessionmaker(engine))
    try:
        with pytest.raises(ProgrammingError):
            async with budget.acquire_slot(source_site="jobsdb", crawl_job_id="unmigrated"):
                pytest.fail("Missing PostgreSQL lease table cannot bypass global capacity")
    finally:
        engine.dispose()


def _published_candidates(factory, *, count: int, duplicates: int = 0, source: str = "jobsdb"):
    from app.models import Company, Job

    first, second, detail = (_create_job(factory, source) for _ in range(3))
    keys = [f"{first}-{index}" for index in range(count)]
    with factory.begin() as db:
        company = Company(
            company_id=str(first), source_site=source, source_company_id=str(first), name="Test",
        )
        db.add(company)
        db.flush()
        for index, card in enumerate(_cards(keys)):
            key = card["source_job_id"]
            db.add(Job(
                job_id=key, source_site=source, source_job_id=key, company_id=company.id,
                title="Published", description="Details" * 512, raw_data={"original_id": key},
            ))
            db.add(CrawlJobListing(crawl_job_id=first, source_site=source, **card))
            if index < duplicates:
                db.add(CrawlJobListing(crawl_job_id=second, source_site=source,
                                       detail_status="failed", detail_attempts=2, **card))
    return first, second, detail, keys


@pytest.mark.parametrize("source", ["jobsdb", "jobstreet_sg", "ctgoodjobs", "offertoday"])
def test_retry_queue_and_running_transition_leave_the_prior_response_in_storage(listing_factory, source):
    listing = _create_job(listing_factory, source)
    detail = _create_job(listing_factory, source)
    runtime = CrawlJobRuntime(db_session_factory=listing_factory)
    key = str(uuid4())
    row_id = uuid4()
    previous = {"diagnostic": "old response" * 4096}
    with listing_factory.begin() as db:
        db.add(CrawlJobListing(
            id=row_id, crawl_job_id=listing, source_site=source, detail_status="failed",
            detail_payload=previous, **_cards([key])[0],
        ))

    statements = []
    engine = listing_factory.kw["bind"]

    def capture(_connection, _cursor, sql, *_args):
        if sql.lstrip().lower().startswith("select"):
            statements.append(sql)

    event.listen(engine, "before_cursor_execute", capture)
    try:
        loaded = runtime.load_detail_targets(
            source_site=source, request_payload={"source_job_ids": [key]}, detail_crawl_job_id=detail,
        )
        target, = loaded.targets
        assert target["listing_payload"]["jobId"] == key
        assert "detail_payload" not in target
        runtime.mark_detail_running(listing_ids=target["listing_ids"], detail_crawl_job_id=detail)
    finally:
        event.remove(engine, "before_cursor_execute", capture)

    assert not any("crawl_job_listings.detail_payload" in sql for sql in statements)
    with listing_factory() as db:
        row = db.get(CrawlJobListing, row_id)
        assert row.detail_status == "running" and row.detail_attempts == 1
        assert row.detail_payload == previous


def test_reconciliation_batches_published_duplicates_and_refreshes_each_listing(listing_factory):
    first, second, detail, keys = _published_candidates(listing_factory, count=501, duplicates=12)
    runtime = CrawlJobRuntime(db_session_factory=listing_factory)
    engine = listing_factory.kw["bind"]
    statements = []

    def capture(_conn, _cursor, sql, _params, _context, many):
        statements.append((sql.lower(), many))

    event.listen(engine, "before_cursor_execute", capture)
    try:
        result = runtime.load_detail_targets(
            source_site="jobsdb", request_payload={"source_job_ids": keys}, detail_crawl_job_id=detail,
        )
    finally:
        event.remove(engine, "before_cursor_execute", capture)
    updates = [(sql, many) for sql, many in statements if sql.startswith("update crawl_job_listings ")]
    assert len(updates) == 2 and not any(many for _, many in updates)
    assert len(statements) < 28
    assert not any(
        "jobs.raw_data" in sql or "jobs.description" in sql
        for sql, _ in statements if sql.startswith("select")
    )
    assert result.target_rows == 0 and result.duplicate_rows == 12
    assert result.reconciled_rows == len(result.reconciliation_records) == 513
    assert {rec["before_status"] for rec in result.reconciliation_records} == {"pending", "failed"}
    with listing_factory() as db:
        for batch, expected in ((first, 501), (second, 12)):
            job = db.get(CrawlJob, batch)
            assert job.metrics["detail_completed"] == expected
            assert job.metrics["detail_pending"] == job.metrics["detail_failed"] == 0
        rows = db.scalars(select(CrawlJobListing).filter_by(last_detail_crawl_job_id=detail)).all()
        assert len(rows) == 513
        assert all(row.detail_payload == {"original_id": row.source_job_id} for row in rows)
        assert all(row.published_job_id and row.detail_completed_at for row in rows)
        assert {row.detail_attempts for row in rows if row.crawl_job_id == second} == {2}
        assert db.get(CrawlJob, detail).metrics["detail_run_completed"] == 513


@pytest.mark.parametrize("change", ["claimed", "cancelled", "unpublished"])
def test_reconciliation_cannot_overwrite_newer_work(listing_factory, monkeypatch, change):
    from sqlalchemy.orm.exc import StaleDataError

    from app.models import Job
    from app.services.crawl_cancellation_token import CrawlCancellationRequested

    batch, other_job, detail, keys = _published_candidates(listing_factory, count=2)
    runtime = CrawlJobRuntime(db_session_factory=listing_factory)
    original = runtime.job_repository.list_existing_jobs_by_source_ids

    def change_after_lookup(*args, **kwargs):
        matches = original(*args, **kwargs)
        with listing_factory.begin() as concurrent:
            if change == "claimed":
                row = concurrent.query(CrawlJobListing).filter_by(source_job_id=keys[0]).one()
                row.detail_status = "running"
                row.last_detail_crawl_job_id = other_job
            elif change == "unpublished":
                concurrent.query(Job).filter_by(source_job_id=keys[0]).one().is_deleted = True
            else:
                concurrent.get(CrawlJob, detail).status = "cancelling"
        return matches

    monkeypatch.setattr(runtime.job_repository, "list_existing_jobs_by_source_ids", change_after_lookup)
    with pytest.raises(CrawlCancellationRequested if change == "cancelled" else StaleDataError):
        runtime.load_detail_targets(
            source_site="jobsdb", request_payload={"source_job_ids": keys}, detail_crawl_job_id=detail,
        )
    with listing_factory() as db:
        rows = db.query(CrawlJobListing).filter_by(crawl_job_id=batch).all()
        assert all(not row.published_job_id and row.detail_status != "completed" for row in rows)
        assert all(row.last_detail_crawl_job_id != detail for row in rows)
        assert not db.get(CrawlJob, detail).events
        if change == "claimed":
            assert any(row.detail_status == "running" and row.last_detail_crawl_job_id == other_job
                       for row in rows)


def test_offertoday_identity_scope_matches_full_audit_with_reverse_peers(listing_factory):
    from app.repositories.crawl_job_listing_repository import CrawlJobListingRepository
    from app.repositories.crawl_job_repository import CrawlJobRepository
    from app.services.crawl_runtime.detail_executor import (
        audit_offertoday_detail_identities, build_identity_conflict_evidence, group_detail_rows,
    )

    current, history, detail = (_create_job(listing_factory, "offertoday") for _ in range(3))
    repo = CrawlJobListingRepository()
    jobs = CrawlJobRepository()
    prefix = str(current)
    selected = {
        "event-peer": {"encryptJobId": "one-route"},
        "nested-peer": {"raw_data": {"encryptJobId": "nested-route"}},
        "peer-upgraded": {"encryptJobId": "fallback-peer"},
        "peer-invalidated": {"encryptJobId": "bad-peer-route"},
        "upgraded": {},
        "invalidated": {"encryptJobId": "old-route"},
        "bad": {"encryptJobId": 42},
        "fallback": {},
        "missing": {"jobId": ""},
    }

    def add_row(db, batch, key, hints):
        db.add(CrawlJobListing(
            crawl_job_id=batch, source_site="offertoday", source_job_id=key,
            source_url=f"https://example.test/listing/{key}",
            listing_payload={"jobId": key, **hints},
            detail_payload={"untouched": True},
        ))

    def observation(key, route):
        return {
            "source_job_id": key, "job_id": key,
            "encrypted_job_id": route, "encrypted_job_id_source": "encryptJobId",
        }

    with listing_factory.begin() as db:
        for key, fields in selected.items():
            add_row(db, current, key, fields)
        add_row(db, history, "nested-other", {"raw_data": {"encryptJobId": " \tnested-route\u3000"}})
        add_row(db, history, "fallback-peer", {})
        add_row(db, history, "bad-peer", {"encryptJobId": "bad-peer-route"})
        add_row(db, history, "reverse-fallback", {"encrypted_job_id": "fallback"})
        add_row(db, history, "irrelevant", {"encryptJobId": prefix})
        jobs.append_event(db, crawl_job_id=history, event_type="crawl.listing_observed",
                          payload={"observations": [
                              observation("event-only", "one-route"),
                              observation("fallback-peer", "new-route"),
                              observation("bad-peer", "inconsistent"),
                              observation("upgraded", "now-explicit"),
                              observation("invalidated", "mismatched"),
                              observation("irrelevant-obs", prefix),
                              {"source_job_id": "invalidated", "job_id": "invalidated"},
                              "malformed",
                          ]}, auto_commit=False)
        jobs.append_event(db, crawl_job_id=history, event_type="crawl.listing_observed",
                          payload={"observations": "malformed"}, auto_commit=False)
    with listing_factory() as db:
        rows = db.query(CrawlJobListing).filter_by(crawl_job_id=current).all()
        groups = group_detail_rows(rows)
        full = repo.list_offertoday_identity_history(db), jobs.list_offertoday_listing_identity_observations(db)
        scoped = repo.detail_identity_evidence(db, source_job_ids=groups.keys(), crawl_jobs=jobs)
        assert "irrelevant" not in {row.source_job_id for row in scoped[0]}
        assert "irrelevant-obs" not in {item["source_job_id"] for item in scoped[1]}

        def audit(data):
            resolved, authority, explicit, peers, conflicts, upgrades = audit_offertoday_detail_identities(
                selected_rows=rows, groups=groups, identity_history=data[0],
                identity_observations=data[1],
            )
            evidence = build_identity_conflict_evidence(
                conflict_reason_by_job=conflicts, explicit_ids_by_job=explicit,
                authoritative_identity_by_job=authority, route_to_job_ids=peers,
            )
            return resolved, {key: authority.get(key) for key in groups}, conflicts, evidence, upgrades

        assert audit(full) == audit(scoped)
    result = CrawlJobRuntime(db_session_factory=listing_factory).load_detail_targets(
        source_site="offertoday", detail_crawl_job_id=detail,
        request_payload={"source_listing_crawl_job_id": str(current), "detail_scope": "listing_batch"},
    )
    assert set(result.identity_conflict_ids) == {
        "event-peer", "nested-peer", "bad", "invalidated", "fallback", "missing",
    }
    assert set(result.fetch_cohort_source_job_ids) == {"upgraded", "peer-upgraded", "peer-invalidated"}
    with listing_factory() as db:
        assert db.get(CrawlJob, current).metrics["detail_identity_conflict"] == 6
        assert db.get(CrawlJob, current).metrics["detail_pending"] == 3
        assert not db.get(CrawlJob, history).metrics
        failed = db.query(CrawlJobListing).filter_by(crawl_job_id=current, detail_status="identity_conflict").all()
        assert all(row.detail_payload == {"untouched": True} for row in failed)
        assert db.query(CrawlJobListing).filter_by(
            crawl_job_id=history, detail_status="identity_conflict",
        ).count() == 0


async def test_page_event_and_staging_rollback_together(listing_factory, monkeypatch):
    from app.services.crawl_runtime.listing_pages import ListingPageProgress

    job = _create_job(listing_factory, "jobsdb")
    runtime = CrawlJobRuntime(db_session_factory=listing_factory)
    progress = ListingPageProgress("jobsdb")
    append = runtime.crawl_job_repository.append_event

    def fail_on_event(db, **kwargs):
        assert kwargs["event_type"] == "crawl.page_processed"
        append(db, **kwargs)
        raise RuntimeError("event write failed")

    params = dict(crawl_job_id=job, category_id=1200, page=1, total_pages=2,
                  payloads=_cards([f"job-{job}"]), skip_existing=True)
    with monkeypatch.context() as patch:
        patch.setattr(runtime.crawl_job_repository, "append_event", fail_on_event)
        with pytest.raises(RuntimeError, match="event write failed"):
            await progress.stage(runtime, **params)
    assert not progress.completed and progress.totals["pages_processed"] == 0
    with listing_factory() as db:
        assert db.query(CrawlJobListing).filter_by(crawl_job_id=job).count() == 0
        assert not db.get(CrawlJob, job).metrics and not db.get(CrawlJob, job).events
    await progress.stage(runtime, **params)
    with listing_factory() as db:
        persisted = db.get(CrawlJob, job)
        assert persisted.metrics["listings_staged"] == persisted.metrics["pages_processed"] == 1
        assert len(persisted.events) == 1


@pytest.mark.parametrize("source", ["jobsdb", "jobstreet_sg"])
async def test_seek_sparse_reverse_resume_retains_counts_and_only_fetches_gaps(listing_factory, monkeypatch, source):
    from contextlib import nullcontext
    from types import SimpleNamespace

    from app.scraper.category_scraper import CategoryListScraper
    from app.services.crawl_runtime.listing_pages import ListingPageProgress
    from scripts import jobsdb_standalone_crawl as jobsdb
    from tests.test_listing_runtime import _runtime_plan

    _, _, job, published = _published_candidates(listing_factory, count=1, source=source)
    runtime = CrawlJobRuntime(db_session_factory=listing_factory)
    progress = ListingPageProgress(source)
    previous = f"saved-{job}"
    for page in (4, 1):
        await progress.stage(
            runtime, crawl_job_id=job, category_id=1200, page=page, total_pages=4,
            payloads=_cards([previous, published[0]]), skip_existing=True,
        )
    requests = []

    async def no_sleep(_seconds):
        pass

    class LocalScraper(CategoryListScraper):
        def _open_listing_client(self):
            return nullcontext(None)

        async def fetch_page(self, _category, page=1, client=None):
            requests.append(page)
            return {
                "totalCount": 128,
                "data": [{"id": published[0]}, {"id": previous}, {"id": f"job-{job}-{page}"}],
            }

    monkeypatch.setattr(jobsdb, "CategoryListScraper", LocalScraper)
    args = SimpleNamespace(crawl_job_id=str(job))
    jobsdb._apply_listing_runtime_plan(
        args, _runtime_plan(source, (f"{source}:1200",), page_depth=4),
    )
    args.is_resume = True
    args.cancellation_token = SimpleNamespace(raise_if_cancelled=lambda: None, sleep=no_sleep)
    args.listing_concurrency = 1
    args.listing_pacing = {"interval_min_seconds": 1, "interval_max_seconds": 1}
    result = await jobsdb.run_listing_phase(args, runtime)
    assert requests == [2, 3]
    assert result.rows_created == 3 and result.job_ids_seen == 4
    assert result.raw_job_ids_seen == 10 and result.skipped_existing == 1
    assert result.published_source_job_ids == tuple(published)
    again = await jobsdb.run_listing_phase(args, runtime)
    assert requests == [2, 3] and again.rows_created == 3
    with listing_factory() as db:
        persisted = db.get(CrawlJob, job)
        assert [ev.payload["current_page"] for ev in persisted.events] == [4, 1, 3, 2]
        assert [ev.payload["pages_processed"] for ev in persisted.events] == [1, 2, 3, 4]
        assert persisted.metrics["listing_pages_requested"] == 4
        assert persisted.metrics["raw_job_ids_collected"] == 10
        assert persisted.metrics["jobs_skipped_existing"] == 1


async def test_ctgoodjobs_resume_skips_terminal_empty_category_and_committed_prefix(listing_factory, monkeypatch):
    from types import SimpleNamespace

    from app.services.crawl_runtime.listing_pages import ListingPageProgress
    from scripts import ctgoodjobs_standalone_crawl as ct
    from tests.test_listing_runtime import _runtime_plan

    job = _create_job(listing_factory, "ctgoodjobs")
    runtime = CrawlJobRuntime(db_session_factory=listing_factory)
    progress = ListingPageProgress("ctgoodjobs")
    for key, empty in (("ctgoodjobs:021", True), ("ctgoodjobs:001", False)):
        await progress.stage(
            runtime, crawl_job_id=job, category_id=key, page=1, total_pages=2,
            payloads=[] if empty else _cards([f"existing-{job}"]), skip_existing=True,
            category_finished=empty,
        )
    requests = []

    async def fetch(url, **kwargs):
        requests.append(url)
        return "<html></html>"

    monkeypatch.setattr(ct, "parse_category_page", lambda *_a, **_kw: {"job_ids": [f"new-{job}"]})
    args = SimpleNamespace(crawl_job_id=str(job))
    ct._apply_listing_runtime_plan(
        args, _runtime_plan("ctgoodjobs", ("ctgoodjobs:021", "ctgoodjobs:001"), page_depth=2),
    )
    args.is_resume = True
    browser = SimpleNamespace(fetch_page_html=fetch)
    totals = await ct._run_listing_phase(args, runtime, browser)
    assert requests == ["https://jobs.ctgoodjobs.hk/jobs/jobs-in-accounting-auditing?page=2"]
    assert totals == {"pages_processed": 3, "job_ids_collected": 2, "raw_job_ids_collected": 2,
                      "listings_staged": 2, "jobs_skipped_existing": 0}
    assert await ct._run_listing_phase(args, runtime, browser) == totals
    assert len(requests) == 1
    with listing_factory() as db:
        persisted = db.get(CrawlJob, job)
        assert persisted.metrics["pages_processed"] == 3
        assert sum(event.event_type == "crawl.page_processed" for event in persisted.events) == 3


@pytest.mark.asyncio
@pytest.mark.parametrize("initial_ids", [set(), {3}])
async def test_jobsdb_empty_positive_probe_cannot_become_a_successful_resume(listing_factory, monkeypatch, initial_ids):
    from contextlib import nullcontext
    from types import SimpleNamespace

    from app.scraper.category_scraper import CategoryListScraper, JobsDBListingPaginationInconsistentError
    from app.services.crawl_runtime.listing_pages import ListingPageProgress
    from scripts import jobsdb_standalone_crawl as jobsdb
    from tests.test_listing_runtime import _runtime_plan

    job = _create_job(listing_factory, "jobsdb")
    runtime = CrawlJobRuntime(db_session_factory=listing_factory)
    calls = []
    valid = set(initial_ids)

    async def no_sleep(_seconds):
        pass

    class Local(CategoryListScraper):
        def _open_listing_client(self):
            return nullcontext(None)

        async def fetch_page(self, _category, page=1, client=None):
            calls.append(page)
            return {"totalCount": 96, "data": [{"id": f"{job}-{page}"}] if page in valid else []}

    monkeypatch.setattr(jobsdb, "CategoryListScraper", Local)
    args = SimpleNamespace(crawl_job_id=str(job))
    jobsdb._apply_listing_runtime_plan(args, _runtime_plan("jobsdb", ("jobsdb:1200",), page_depth=3))
    args.cancellation_token = SimpleNamespace(raise_if_cancelled=lambda: None, sleep=no_sleep)
    args.listing_concurrency = 1
    args.listing_pacing = {"interval_min_seconds": 1, "interval_max_seconds": 1}
    with pytest.raises(JobsDBListingPaginationInconsistentError):
        await jobsdb.run_listing_phase(args, runtime)
    previous = ListingPageProgress("jobsdb")
    previous.restore(runtime, crawl_job_id=job, categories=[1200], depth=3, budget=None)
    assert previous.pending_start(1200, 3) == 1
    assert calls == [1, 3, 2]
    valid.update({1, 2, 3})
    calls.clear()
    args.is_resume = True
    result = await jobsdb.run_listing_phase(args, runtime)
    assert calls == ([1, 2] if initial_ids else [1, 3, 2])
    assert result.rows_created == 3
    calls.clear()
    await jobsdb.run_listing_phase(args, runtime)
    assert calls == []



@pytest.mark.asyncio
async def test_jobsdb_drifted_tail_continues_only_below_corrected_limit(listing_factory, monkeypatch):
    from contextlib import nullcontext
    from types import SimpleNamespace

    from app.scraper.category_scraper import CategoryListScraper
    from app.services.crawl_runtime.listing_pages import ListingPageProgress
    from scripts import jobsdb_standalone_crawl as jobsdb
    from tests.test_listing_runtime import _runtime_plan

    job = _create_job(listing_factory, "jobsdb")
    runtime = CrawlJobRuntime(db_session_factory=listing_factory)
    calls = []

    async def no_sleep(_seconds):
        pass

    class Local(CategoryListScraper):
        def _open_listing_client(self):
            return nullcontext(None)

        async def fetch_page(self, _category, page=1, client=None):
            calls.append(page)
            return {
                "totalCount": (8 if page == 1 else 4) * 32,
                "data": [{"id": f"{job}-{page}"}] if page <= 4 else [],
            }

    monkeypatch.setattr(jobsdb, "CategoryListScraper", Local)
    args = SimpleNamespace(crawl_job_id=str(job))
    jobsdb._apply_listing_runtime_plan(args, _runtime_plan("jobsdb", ("jobsdb:1200",), page_depth=8))
    args.cancellation_token = SimpleNamespace(raise_if_cancelled=lambda: None, sleep=no_sleep)
    args.listing_concurrency = 1
    args.listing_pacing = {"interval_min_seconds": 1, "interval_max_seconds": 1}
    result = await jobsdb.run_listing_phase(args, runtime)
    assert calls == [1, 8, 7, 2, 4, 3]
    assert result.rows_created == 4
    progress = ListingPageProgress("jobsdb")
    progress.restore(runtime, crawl_job_id=job, categories=[1200], depth=8, budget=None)
    assert progress.pending_start(1200, 8) is None
    assert progress.totals["pages_processed"] == 6
    calls.clear()
    args.is_resume = True
    second = await jobsdb.run_listing_phase(args, runtime)
    assert calls == [] and second.rows_created == 4



def test_wrong_source_cannot_stage_or_defer_another_sites_listings(listing_factory):
    from app.models.crawl_job import CrawlJobEvent

    first = _create_job(listing_factory, "jobsdb")
    second = _create_job(listing_factory, "offertoday")
    runtime = CrawlJobRuntime(db_session_factory=listing_factory)
    key = str(uuid4())
    runtime.stage_listing_batch(
        crawl_job_id=second, source_site="offertoday", payloads=_cards([key]), skip_existing=False,
    )
    with pytest.raises(ValueError, match="Listing source"):
        runtime.stage_listing_batch(
            crawl_job_id=first, source_site="offertoday", payloads=_cards([key]), skip_existing=False,
        )
    with pytest.raises(ValueError, match="Listing source"):
        runtime.defer_listing_identity_conflict(
            crawl_job_id=first, source_job_ids=[key], encrypted_job_ids=[f"encrypted-{key}"],
            reason="invalid cross-source caller",
        )
    with listing_factory() as db:
        assert db.query(CrawlJobListing).filter_by(crawl_job_id=second).one().detail_status == "pending"
        assert db.query(CrawlJobListing).filter_by(crawl_job_id=first).count() == 0
        assert db.query(CrawlJobEvent).filter_by(crawl_job_id=first).count() == 0
        assert not db.get(CrawlJob, first).metrics


@pytest.mark.parametrize("end", ["cancelling", "cancelled", "completed", "failed", "manual_action_required"])
def test_late_listing_rolls_back_rows_event_and_counters(listing_factory, monkeypatch, end):
    from app.models.crawl_job import CrawlJobEvent
    from app.services.crawl_cancellation_token import CrawlCancellationRequested

    job = _create_job(listing_factory, "jobsdb")
    runtime = CrawlJobRuntime(db_session_factory=listing_factory)
    repo = runtime.crawl_job_listing_repository
    save = repo.upsert_listing_page

    def interrupt(*args, **kwargs):
        result = save(*args, **kwargs)
        # Actual concurrent transaction while this page is still uncommitted.
        with listing_factory.begin() as db:
            db.get(CrawlJob, job).status = end
        return result

    monkeypatch.setattr(repo, "upsert_listing_page", interrupt)
    with pytest.raises(CrawlCancellationRequested):
        runtime.stage_listing_batch(
            crawl_job_id=job, source_site="jobsdb", payloads=_cards([str(uuid4())]),
            skip_existing=False, page_event=lambda result: {
                "pages_processed": 1, "job_ids_collected": 1, "jobs_skipped_existing": 0,
            },
        )
    with listing_factory() as db:
        current = db.get(CrawlJob, job)
        assert current.status == end and not current.metrics
        assert db.query(CrawlJobListing).filter_by(crawl_job_id=job).count() == 0
        assert db.query(CrawlJobEvent).filter_by(crawl_job_id=job).count() == 0


@pytest.mark.parametrize("change", ["stop_requested", "exited", "replaced", "replacement_exited", "missing"])
def test_heartbeat_throttle_does_not_hide_execution_changes(listing_factory, monkeypatch, change):
    from app.models.crawl_job_execution import CrawlJobExecution
    from app.services.crawl_cancellation_token import CrawlCancellationRequested, CrawlCancellationToken

    job = _create_job(listing_factory, "jobsdb")
    generation = uuid4()
    with listing_factory.begin() as db:
        db.add(CrawlJobExecution(
            crawl_job_id=job, generation=generation, launcher_instance_id="first", status="running",
        ))
    clock = [20.0]
    monkeypatch.setattr("app.services.crawl_cancellation_token.monotonic", lambda: clock[0])
    token = CrawlCancellationToken(
        crawl_job_id=job, execution_generation=str(generation), session_factory=listing_factory
    )
    token.raise_if_cancelled()
    with listing_factory.begin() as db:
        run = db.query(CrawlJobExecution).filter_by(generation=generation).one()
        first_heartbeat = run.heartbeat_at
        assert first_heartbeat is not None
        if change in {"replaced", "replacement_exited"}:
            db.add(CrawlJobExecution(
                crawl_job_id=job, generation=uuid4(), launcher_instance_id="second",
                status="exited" if change == "replacement_exited" else "launching",
            ))
        elif change == "missing":
            db.delete(run)
        else:
            run.status = change

    for step in (0.1, 1.1):
        clock[0] += step
        with pytest.raises(CrawlCancellationRequested):
            token.raise_if_cancelled()
    with listing_factory() as db:
        if change != "missing":
            run = db.query(CrawlJobExecution).filter_by(generation=generation).one()
            assert run.heartbeat_at == first_heartbeat
        assert db.get(CrawlJob, job).status == "running"


@pytest.mark.parametrize("previous", ["pending", "failed", "manual_action_required"])
@pytest.mark.parametrize("path", ["runtime", "connector", "inline"])
def test_fresh_attempts_allow_reclaim_of_retryable_rows(listing_factory, previous, path):
    from app.utils.time import utc_now
    from app.workflows.detail_backlog import apply_listing_status

    listing = _create_job(listing_factory, "jobsdb")
    detail = _create_job(listing_factory, "jobsdb")
    target = uuid4()
    with listing_factory.begin() as db:
        db.add(CrawlJobListing(
            id=target, crawl_job_id=listing, source_site="jobsdb",
            detail_status=previous, last_detail_crawl_job_id=uuid4(), detail_attempts=1,
            **_cards([str(uuid4())])[0],
        ))

    started = utc_now()
    with listing_factory.begin() as db:
        if path == "runtime":
            CrawlJobRuntime(listing_factory).transition_detail_running(
                db, listing_id=target, detail_crawl_job_id=detail,
            )
        else:
            apply_listing_status(
                db, listing_ids=[target], crawl_job_uuid=detail,
                status="completed" if path == "inline" else "running",
                attempt_started_at=started.replace(tzinfo=None) if path == "inline" else None,
            )

    with listing_factory() as db:
        row = db.get(CrawlJobListing, target)
        assert row.last_detail_crawl_job_id == detail
        assert row.detail_status == ("completed" if path == "inline" else "running")
        assert row.detail_attempts == 2


@pytest.mark.parametrize("connector", [True, False])
@pytest.mark.parametrize("change", [
    "cancelling", "cancelled", "claimed", "settled", "failed", "manual_action_required",
])
def test_stale_detail_worker_cannot_partially_mutate_siblings(listing_factory, connector, change):
    from sqlalchemy.orm.exc import StaleDataError

    from app.services.crawl_cancellation_token import CrawlCancellationRequested
    from app.workflows.detail_backlog import apply_listing_status

    job = _create_job(listing_factory, "jobsdb")
    detail = _create_job(listing_factory, "jobsdb")
    replacement = _create_job(listing_factory, "jobsdb")
    runtime = CrawlJobRuntime(db_session_factory=listing_factory)
    runtime.stage_listing_batch(
        crawl_job_id=job, source_site="jobsdb", payloads=_cards([str(uuid4()), str(uuid4())]), skip_existing=False,
    )
    with listing_factory.begin() as db:
        first, second = db.scalars(select(CrawlJobListing).filter_by(crawl_job_id=job))
        ids = [first.id, second.id]
        if change in ("claimed", "settled", "failed", "manual_action_required"):
            second.detail_status = {"claimed": "running", "settled": "completed"}.get(change, change)
            second.last_detail_crawl_job_id = replacement
            expected = StaleDataError
        else:
            db.get(CrawlJob, detail).status = change
            expected = CrawlCancellationRequested

    with pytest.raises(expected), listing_factory.begin() as db:
        if connector:
            apply_listing_status(db, listing_ids=ids, crawl_job_uuid=detail, status="completed")
        else:
            runtime.transition_detail_completed(
                db, listing_ids=ids, detail_crawl_job_id=detail, detail_payload={"state": "late"},
            )
    with listing_factory() as db:
        row = db.get(CrawlJobListing, ids[0])
        assert row.detail_status == "pending" and not row.detail_attempts
        assert db.get(CrawlJobListing, ids[1]).last_detail_crawl_job_id != detail
        assert not db.get(CrawlJob, detail).metrics



@pytest.mark.parametrize("source", ["jobsdb", "jobstreet_sg", "ctgoodjobs"])
@pytest.mark.parametrize("failure", ["cancelled", "sql", "changed_identity"])
def test_standalone_job_projection_and_sibling_settlement_share_transaction(
    listing_factory, monkeypatch, source, failure,
):
    from app.crawl_control.errors import DetailPersistenceError
    from app.models import Job
    from app.models.source_job_attributes import JobSourceAttributeProjection
    from app.services.crawl_cancellation_token import CrawlCancellationRequested
    from app.services.crawl_job_runtime import DetailPublication
    from app.workflows.ingest_service import InvalidIngestPayloadError
    from scripts import ctgoodjobs_standalone_crawl as ct
    from scripts import jobsdb_standalone_crawl as jobsdb
    from tests.test_source_salary_currency import canonical

    payload = canonical(source)
    source_id = str(uuid4())
    payload["source_job_id"] = source_id
    detail = _create_job(listing_factory, source)
    runtime = CrawlJobRuntime(db_session_factory=listing_factory)
    ids = []
    for _ in range(2):
        listing = _create_job(listing_factory, source)
        with listing_factory.begin() as db:
            row = CrawlJobListing(
                id=uuid4(), crawl_job_id=listing, source_site=source, source_job_id=source_id,
                source_url=f"https://example.test/{source_id}", listing_payload={},
                detail_status="running", last_detail_crawl_job_id=detail,
            )
            ids.append(row.id)
            db.add(row)

    publication = DetailPublication(runtime, ids, detail, payload["raw_data"])
    indexed = []

    def sync(db, job_id):
        # Read the publication on a different connection. Sync cannot precede commit.
        with listing_factory() as checked:
            assert checked.get(Job, job_id) is not None
            assert checked.get(JobSourceAttributeProjection, job_id) is not None
            for listing_id in ids:
                row = checked.get(CrawlJobListing, listing_id)
                assert row.detail_status == "completed" and row.published_job_id == job_id
            assert checked.get(CrawlJob, detail).metrics["detail_run_completed"] == 2
        indexed.append(job_id)

    monkeypatch.setattr(jobsdb, "sync_job_id_best_effort", sync)
    monkeypatch.setattr(ct, "sync_job_id_best_effort", sync)

    def persist():
        if source == "ctgoodjobs":
            return ct._persist_ctgoodjobs_job_sync(canonical_job=payload, publication=publication)
        return jobsdb._persist_seek_detail_job(
            source_site=source, source_job_id=source_id, canonical=payload, publication=publication,
        )

    complete = runtime.transition_detail_completed
    hit = []

    def interrupt(db, **kwargs):
        hit.append(True)
        if failure == "cancelled":
            with listing_factory.begin() as other:
                other.get(CrawlJob, detail).status = "cancelling"
        elif failure == "changed_identity":
            with listing_factory.begin() as other:
                other.get(CrawlJobListing, ids[1]).source_job_id = "redirected"
        complete(db, **kwargs)
        raise RuntimeError("injected failure after staging the transition")

    monkeypatch.setattr(runtime, "transition_detail_completed", interrupt)
    with pytest.raises({
        "cancelled": CrawlCancellationRequested, "sql": DetailPersistenceError,
        "changed_identity": InvalidIngestPayloadError,
    }[failure]):
        persist()
    assert hit and not indexed
    with listing_factory.begin() as db:
        assert not db.query(Job).filter_by(source_site=source, source_job_id=source_id).count()
        for listing_id in ids:
            current = db.get(CrawlJobListing, listing_id)
            assert current.detail_status == "running" and current.published_job_id is None
        assert not db.get(CrawlJob, detail).metrics
        db.get(CrawlJob, detail).status = "running"
        db.get(CrawlJobListing, ids[1]).source_job_id = source_id
    monkeypatch.setattr(runtime, "transition_detail_completed", complete)
    published = persist()
    assert indexed == [published]



def test_superseded_process_cannot_acknowledge_the_new_owners_stop(listing_factory, monkeypatch):
    from datetime import timedelta
    from types import SimpleNamespace

    from app.models.crawl_job import CrawlJobEvent
    from app.models.crawl_job_execution import CrawlJobExecution
    from app.services.crawl_job_cancellation_service import CrawlJobCancellationService
    from app.utils.time import utc_now

    job_id = _create_job(listing_factory, "jobsdb")
    old, current = uuid4(), uuid4()
    released = []

    def release(key):
        assert listing_factory.kw["bind"].pool.checkedout() == 0
        released.append(key)

    monkeypatch.setattr(
        "app.scraper.browser_worker_budget.get_browser_worker_budget_coordinator",
        lambda: SimpleNamespace(release_all_for_crawl_job_sync=release),
    )
    with listing_factory.begin() as db:
        db.get(CrawlJob, job_id).status = "cancelling"
        db.add_all([
            CrawlJobExecution(
                crawl_job_id=job_id, generation=old, launcher_instance_id="old", status="running",
                created_at=utc_now() - timedelta(minutes=1),
            ),
            CrawlJobExecution(
                crawl_job_id=job_id, generation=current, launcher_instance_id="new", status="stop_requested",
            ),
        ])
    service = CrawlJobCancellationService(session_factory=listing_factory)
    for wrong in (old, uuid4()):
        assert not service.acknowledge_cancelled(crawl_job_id=job_id, execution_generation=str(wrong))
    with listing_factory() as db:
        assert db.get(CrawlJob, job_id).status == "cancelling"
        assert not db.query(CrawlJobEvent).filter_by(crawl_job_id=job_id).count()
    assert not released
    assert service.acknowledge_cancelled(crawl_job_id=job_id, execution_generation=str(current))
    assert released == [str(job_id)]

@pytest.mark.parametrize("limit", [1, 2])
async def test_superseded_crawl_cannot_release_replacement_browser_slots(listing_factory, monkeypatch, limit):
    import asyncio

    from app.models.browser_worker_slot_lease import BrowserWorkerSlotLease
    from app.scraper import browser_worker_budget as slots
    from app.services.scraper_pacing_settings_service import ScraperPacingSettingsService

    key = str(uuid4())
    with listing_factory.begin() as db:
        ScraperPacingSettingsService(db).set_global_browser_worker_budget(limit)
    budget = slots.GlobalBrowserWorkerBudgetCoordinator(session_factory=listing_factory)
    monkeypatch.setattr(slots, "get_browser_worker_budget_coordinator", lambda: budget)

    def leases():
        with listing_factory() as db:
            return dict(db.query(BrowserWorkerSlotLease.lease_id, BrowserWorkerSlotLease.status)
                        .filter_by(crawl_job_id=key).all())

    with slots.browser_worker_scope(key) as new:
        async with budget.acquire_slot(source_site="jobsdb", crawl_job_id=key, worker_index=1) as lease:
            assert new in lease
            with pytest.raises(RuntimeError, match="old worker stopped"), slots.browser_worker_scope(key) as old:
                old_id = f"r{old}:w1:interrupted"
                acquired, *_ = await asyncio.to_thread(
                    budget._try_acquire_or_enqueue_sync,
                    lease_id=old_id, crawl_job_id=key, source_site="jobsdb", worker_index=1,
                )
                assert acquired == (limit == 2)
                assert leases() == {lease: "active", old_id: "active" if acquired else "queued"}
                raise RuntimeError("old worker stopped")
            assert leases() == {lease: "active"}
    assert leases() == {}


def test_offertoday_published_projection_matches_full_evidence(listing_factory):
    from app.models import Company, Job
    from app.repositories.job_repository import JobRepository
    from app.sources.offertoday.completeness import is_complete_offertoday_job
    from app.sources.offertoday.detail_identity import OfferTodayIdentityError, resolve_offertoday_listing_identity

    def resolve(payload):
        try:
            return resolve_offertoday_listing_identity(payload)
        except OfferTodayIdentityError as exc:
            return exc.classification

    seed = str(uuid4())
    values = [None, "", "\u3000\t\n\xa0", "\u2003" * 128 + "字", "  有效描述", "Data" * 4096]
    with listing_factory.begin() as db:
        company = Company(company_id=seed, source_site="offertoday", source_company_id=seed, name="Test")
        db.add(company)
        db.flush()
        jobs = []
        for pos in range(33):
            key = f"{seed}-{pos}"
            raw = {
                "job_id": key,
                "raw_data": {"jobId": key, "encryptJobId": f"enc-{key}", "unneeded": "x" * 8192},
                "unneeded": "y" * 8192,
            }
            if pos < 6:
                raw.update([
                    {"jobId": "different"}, {"encryptJobId": "different"}, {"encrypted_job_id_source": None},
                    {"encrypted_job_id_source": "jobId_fallback"}, {"encrypted_job_id": 42},
                    {"encrypted_job_id_source": "encryptJobId"},
                ][pos])
            job = Job(
                job_id=key, source_site="offertoday", source_job_id=key,
                title="Developer" if pos != 9 else "\t\n", company_id=company.id,
                description=values[pos % len(values)], raw_data=raw, is_deleted=pos == 32,
            )
            jobs.append(job)
            db.add(job)
        ids = [job.source_job_id for job in jobs]
        expected = {
            job.source_job_id: (resolve(job.raw_data), is_complete_offertoday_job(job))
            for job in jobs if not job.is_deleted
        }
    with listing_factory() as db:
        evidence = JobRepository().offertoday_listing_evidence(db, ids)
        assert not db.identity_map
        assert {k: (resolve(v.identity), v.complete) for k, v in evidence.items()} == expected
        assert all("unneeded" not in str(item.identity) for item in evidence.values())


def test_offertoday_late_conflict_across_history_chunks_stops_whole_page(listing_factory):
    from app.services.crawl_job_runtime import OfferTodayListingIdentityConflictError

    current = _create_job(listing_factory, "offertoday")
    source_id = str(uuid4())
    with listing_factory.begin() as db:
        for index in range(72):
            crawl_id = uuid4()
            db.add(CrawlJob(id=crawl_id, source_site="offertoday", status="completed",
                            trigger_type="manual", request_payload={}))
            item = _cards([source_id])[0]
            if index == 67:
                item["listing_payload"]["encryptJobId"] = "changed"
            db.add(CrawlJobListing(crawl_job_id=crawl_id, source_site="offertoday", **item))
    runtime = CrawlJobRuntime(db_session_factory=listing_factory)
    with pytest.raises(OfferTodayListingIdentityConflictError) as raised:
        runtime.stage_listing_batch(
            crawl_job_id=current, source_site="offertoday",
            payloads=_cards([str(uuid4()), source_id]), skip_existing=True,
        )
    assert raised.value.source_job_ids == (source_id,)
    assert raised.value.evidence[0]["reason"] == "multiple_explicit_encrypted_ids"
    with listing_factory() as db:
        assert db.query(CrawlJobListing).filter_by(crawl_job_id=current).count() == 0
        assert not db.get(CrawlJob, current).events


@pytest.mark.parametrize("source", ["offertoday", "linkedin"])
def test_keyword_evidence_is_bounded_isolated_and_ignores_stale_replays(listing_factory, source):
    from datetime import UTC, datetime, timedelta

    from app.models.linkedin_coverage import LinkedInKeywordEntry
    from app.models.offertoday_coverage import OfferTodayKeywordEntry
    from app.models.source_classification import SourceClassification
    from app.services.keyword_evidence import KeywordEvidence, record_keyword_evidence
    from app.services.linkedin_keyword_catalog import LinkedInKeywordCatalog
    from app.services.offertoday_keyword_catalog import OfferTodayKeywordCatalog

    entry, catalog = (
        (OfferTodayKeywordEntry, OfferTodayKeywordCatalog)
        if source == "offertoday" else (LinkedInKeywordEntry, LinkedInKeywordCatalog)
    )
    label = f"{source}:evidence"
    with listing_factory.begin() as db:
        owner = SourceClassification(
            source_site=source, classification_id=label, native_id="evidence",
            label="QA", depth=0, is_top_level=True, is_active=True, query_metadata={},
        )
        db.add(owner)
        db.flush()
        owner_id = owner.id
        db.add_all([
            entry(
                source_classification_id=owner_id, keyword=f"Term {i}", normalized_keyword=f"term {i}",
                enabled=True, notes="keep", created_by="qa", updated_by="qa",
            ) for i in range(127)
        ])

    engine = listing_factory.kw["bind"]
    now = datetime.now(UTC)
    older, newer = now - timedelta(seconds=1), now + timedelta(seconds=1)
    updates = [KeywordEvidence(label, f"term {i}", i, i / 126, now) for i in range(127)]
    statements = []

    def capture(_conn, _cursor, sql, _parameters, _ctx, many):
        statements.append((sql[:10], many))

    with listing_factory.begin() as db:
        service = catalog(db)
        cutoff = service.catalog_updated_at()
        fingerprint = service.catalog_fingerprint()
        loaded = db.scalar(select(entry).where(
            entry.source_classification_id == owner_id, entry.normalized_keyword == "term 23",
        ))
        event.listen(engine, "before_cursor_execute", capture)
        try:
            assert service.record_completed_targets([
                *updates, KeywordEvidence(label, "term 23", 999, 1, older),
                KeywordEvidence(label, "missing", 5, 0, now),
                KeywordEvidence(f"{source}:other", "term 3", 9, 0, now),
            ]) == 127
        finally:
            event.remove(engine, "before_cursor_execute", capture)
        assert len(statements) == 1 and not statements[0][1]
        assert loaded.last_new_job_ids == 23 and loaded.last_run_at == now
        assert loaded.notes == "keep"
        assert service.catalog_updated_at() == cutoff
        assert service.catalog_fingerprint() == fingerprint

    barrier = Barrier(2)

    def publish(at, value):
        with listing_factory.begin() as db:
            pending = [KeywordEvidence(label, f"term {i}", value, 0.5, at) for i in range(127)]
            barrier.wait(timeout=10)
            return record_keyword_evidence(
                db, source_site=source, updates=pending if value == 301 else pending[::-1],
            )

    with ThreadPoolExecutor(max_workers=2) as pool:
        future1 = pool.submit(publish, newer, 301)
        future2 = pool.submit(publish, now, 100)
        assert future1.result(timeout=15) == 127
        assert future2.result(timeout=15) in (0, 127)

    with listing_factory.begin() as db:
        assert catalog(db).record_completed_targets(updates) == 0
        rows = db.scalars(select(entry).where(entry.source_classification_id == owner_id)).all()
        assert len(rows) == 127
        assert {(row.last_new_job_ids, row.last_run_at) for row in rows} == {(301, newer)}
        assert catalog(db).catalog_updated_at() == cutoff


@pytest.mark.asyncio
@pytest.mark.parametrize("pause_at", [None, "search", "detail"])
async def test_linkedin_keyword_counts_and_stall_limit_survive_verification(
    listing_factory, monkeypatch, pause_at,
):
    from uuid import UUID

    from app.crawl_control.dispatch_plan_contracts import ExecutionResumeContextV1
    from app.models.crawl_job import CrawlJobEvent
    from app.models.linkedin_coverage import LinkedInKeywordEntry
    from app.models.source_classification import SourceClassification
    from app.scraper.access_block import PublicAccessEvidence
    from app.scraper.manual_action import ManualActionRequiredError
    from app.sources.linkedin.request import LinkedInAccessBlockedError
    from app.utils.time import utc_now
    from app.workflows import linkedin_flows as flows

    job_id = _create_job(listing_factory, "linkedin")
    label = f"linkedin:resume-{pause_at or 'normal'}"
    with listing_factory.begin() as db:
        owner = SourceClassification(
            source_site="linkedin", classification_id=label, native_id=label.split(":")[1],
            label="QA", depth=0, is_top_level=True, is_active=True, query_metadata={},
        )
        db.add(owner)
        db.flush()
        owner_id = owner.id
        db.add_all([
            LinkedInKeywordEntry(
                source_classification_id=owner_id, keyword=key, normalized_keyword=key,
                enabled=True, created_by="qa", updated_by="qa",
            ) for key in ("first", "second")
        ])
    calls, details, ingested = [], [], []
    block = pause_at

    def pause():
        nonlocal block
        block = None
        raise LinkedInAccessBlockedError(
            PublicAccessEvidence("waf_challenge", 403, None, "verify"), attempts=1,
        )

    async def search(*, keyword, start, **kwargs):
        calls.append((keyword, start))
        if keyword == "first":
            keys = ["11", "22", "11"] if start == 0 else []
        else:
            if block == "search" and start == 75:
                pause()
            keys = ["22", "33", "44"]
        return {"cards": [{"source_job_id": key} for key in keys]}

    async def detail(key, **kwargs):
        details.append(key)
        if block == "detail" and key == "44":
            pause()
        return {"detail": {"source_job_id": key}}

    def ingest(payload, *, listing_id, **kwargs):
        with listing_factory.begin() as db:
            db.get(CrawlJobListing, UUID(listing_id)).detail_status = "completed"
        ingested.append(payload["source_job_id"])
        return {"job_id": str(uuid4()), "action": "created"}

    monkeypatch.setattr(flows, "fetch_linkedin_search_page_task", search)
    monkeypatch.setattr(flows, "fetch_linkedin_job_detail_task", detail)
    monkeypatch.setattr(flows, "_ingest_and_queue_search", ingest)
    kwargs = dict(
        query_targets=[
            {"function_code": "it", "classification_id": label, "keyword": key}
            for key in ("first", "second")
        ],
        crawl_job_id=str(job_id), session_factory=listing_factory, listing_concurrency=1,
        max_pages=10, fetch_details=True, skip_existing=False, sync_meilisearch=False,
        enforce_pacing=False,
    )

    if pause_at:
        with pytest.raises(ManualActionRequiredError) as exc:
            await flows.linkedin_jobs_crawl_flow.fn(**kwargs)
        context = exc.value.resume_context
        saved = context["listing_checkpoint"]
        assert saved["active"] == {"1": 4 if pause_at == "search" else 1}
        assert "first_target" not in saved and "linkedin_progress" not in saved
        with listing_factory.begin() as db:
            seq = saved["linkedin_progress_sequence"]
            evidence = db.query(CrawlJobEvent).filter_by(crawl_job_id=job_id, sequence_no=seq).one()
            assert evidence.event_type == "crawl.linkedin_listing_progress"
            assert evidence.payload["trackers"]["1"]["stalls"] == (2 if pause_at == "search" else 0)
            assert evidence.payload["trackers"]["1"]["ids"] == (
                ["22", "33", "44"] if pause_at == "search" else []
            )
            db.add(CrawlJobEvent(
                crawl_job_id=job_id, sequence_no=seq + 1, event_type="crawl.manual_action_required",
                payload={"source_site": "linkedin", "crawl_phase": "listing",
                         "manual_action": {"resume_context": context}},
            ))
        kwargs["resume_context"] = ExecutionResumeContextV1(
            manual_action_event_sequence=seq + 1, requested_at=utc_now(), resume_strategy="fresh_profile",
        )
    result = await flows.linkedin_jobs_crawl_flow.fn(**kwargs)
    assert result["pages_fetched"] == result["page_requests"] == 6
    assert result["cards_seen"] == 15 and result["listings_staged"] == 4
    assert result["stalled_targets"][0]["stopped_at_offset"] == 75
    assert len(calls) == 6 + int(bool(pause_at)) and calls[-1] == ("second", 75)
    assert details == ["11", "22", "33", "44"] + (["44"] if pause_at == "detail" else [])
    assert ingested == ["11", "22", "33", "44"]
    with listing_factory() as db:
        entries = {
            row.normalized_keyword: row for row in db.query(LinkedInKeywordEntry)
            .filter_by(source_classification_id=owner_id)
        }
        assert entries["first"].last_new_job_ids == entries["second"].last_new_job_ids == 2
        assert entries["first"].last_duplicate_rate == pytest.approx(1 / 3)
        assert entries["second"].last_duplicate_rate == pytest.approx(10 / 12)


@pytest.mark.parametrize("source", ["linkedin", "hkstp"])
@pytest.mark.parametrize("change", [
    "redirect", "sibling", "other_site", "missing_primary", "owner_site", "none", "inline_retry", "late_retry",
])
def test_ingest_checks_all_listing_identities_and_publishes_once(listing_factory, source, change):
    from app.models import Company, Job
    from app.models.crawl_job import CrawlJobEvent
    from app.workflows.ingest_service import InvalidIngestPayloadError, JobIngestService
    from tests.test_source_salary_currency import canonical

    from datetime import timedelta
    from app.utils.time import utc_now

    from sqlalchemy.orm.exc import StaleDataError

    started = utc_now() - timedelta(minutes=1) if change in {"inline_retry", "late_retry"} else None
    payload = canonical(source)
    key = str(uuid4().int)[:14]
    payload["source_job_id"] = "999" + key if change == "redirect" else key
    payload["company_name"] = "Company " + key
    payload["raw_data"] = {"company_id": key, "source_company_id": key}
    owner = _create_job(listing_factory, "jobsdb" if change == "owner_site" else source)
    ids = []
    for index in range(2):
        listing_job = _create_job(listing_factory, source)
        with listing_factory.begin() as db:
            row = CrawlJobListing(
                id=uuid4(), crawl_job_id=listing_job,
                source_site="jobsdb" if change == "other_site" and index else source,
                source_job_id=(
                    "other" if change == "sibling" and index
                    else f"\u3000{key}\t" if started and index else key
                ),
                source_url=f"https://example.test/{key}", listing_payload={},
                detail_status="running", last_detail_crawl_job_id=owner,
                detail_attempts=index,
            )
            if index and change == "late_retry":
                row.last_detail_crawl_job_id = uuid4()
                row.detail_status = "failed"
            ids.append(row.id)
            db.add(row)

    engine = listing_factory.kw["bind"]
    statements = []

    def capture(_connection, _cursor, sql, *_args):
        statements.append(sql.lower().strip())

    def publish():
        with listing_factory.begin() as db:
            return JobIngestService(session_factory=listing_factory).ingest_canonical_job(
                db, payload, crawl_job_id=owner, listing_id=ids[0], sync_meilisearch=False,
                complete_listing_ids=ids[1:] if change == "missing_primary" else ids,
                detail_payload={"id": key}, attempt_started_at=started,
            )

    event.listen(engine, "before_cursor_execute", capture)
    try:
        if change in {"none", "inline_retry"}:
            result = publish()
        elif change == "late_retry":
            with pytest.raises(StaleDataError):
                publish()
        else:
            with pytest.raises(InvalidIngestPayloadError, match="source|primary|job ID"):
                publish()
    finally:
        event.remove(engine, "before_cursor_execute", capture)
    with listing_factory() as db:
        listings = [db.get(CrawlJobListing, index) for index in ids]
        job = db.query(Job).filter_by(source_site=source, source_job_id=payload["source_job_id"]).one_or_none()
        history = db.query(CrawlJobEvent).filter_by(crawl_job_id=owner).count()
        metrics = db.get(CrawlJob, owner).metrics
        if change in {"none", "inline_retry"}:
            assert job and str(job.id) == result.job_id
            assert all(row.published_job_id == job.id and row.detail_status == "completed" for row in listings)
            assert all(row.detail_payload == {"id": key} for row in listings)
            if started:
                assert [row.detail_attempts for row in listings] == [1, 2]
                assert all(row.detail_started_at == started for row in listings)
            else:
                assert all(row.detail_attempts == 1 for row in listings)
            assert all(row.detail_started_at <= row.detail_completed_at for row in listings)
            assert history == metrics["ingest_jobs_created"] == 1
            assert sum(sql.startswith("update crawl_job_listings ") for sql in statements) == 1
            job_lock = next(i for i, sql in enumerate(statements) if "from crawl_jobs " in sql and "for no key update" in sql)
            rows_lock = next(i for i, sql in enumerate(statements) if "from crawl_job_listings " in sql and "for update" in sql)
            assert job_lock < rows_lock
        else:
            assert not job and not history and not metrics
            assert not db.query(Company).filter_by(name=payload["company_name"]).count()
            assert all(not row.published_job_id for row in listings)
            assert [row.detail_status for row in listings] == [
                "running", "failed" if change == "late_retry" else "running",
            ]


@pytest.mark.parametrize("invalid", [False, True])
def test_rejected_ingest_cannot_charge_different_source(listing_factory, invalid):
    from app.models.crawl_job import CrawlJobEvent
    from app.workflows.ingest_service import JobIngestService
    from tests.test_source_salary_currency import canonical

    service = JobIngestService(session_factory=listing_factory)
    owner = _create_job(listing_factory, "hkstp")
    job = canonical("linkedin")
    if invalid:
        del job["source_job_id"]
    payload = {"crawl_job_id": str(owner), "job": job}
    assert service.ingest_payload(payload, sync_meilisearch=False) is None
    with listing_factory() as db:
        assert not db.get(CrawlJob, owner).metrics
        assert not db.query(CrawlJobEvent).filter_by(crawl_job_id=owner).count()


def test_ingest_charges_invalid_job_to_its_own_source_once(listing_factory):
    from app.models.crawl_job import CrawlJobEvent
    from app.workflows.ingest_service import JobIngestService

    service = JobIngestService(session_factory=listing_factory)
    owner = _create_job(listing_factory, "linkedin")
    payload = {"crawl_job_id": str(owner), "job": {"source_site": "linkedin"}}
    assert service.ingest_payload(payload, sync_meilisearch=False) is None
    with listing_factory() as db:
        metrics = db.get(CrawlJob, owner).metrics
        assert metrics["ingest_items_failed"] == metrics["ingest_items_settled"] == 1
        assert metrics["ingest_failure_missing_source_job_id"] == 1
        assert db.query(CrawlJobEvent).filter_by(crawl_job_id=owner).one().payload["source_site"] == "linkedin"


@pytest.mark.parametrize("skip", [True, False, None])
def test_ingest_policy_does_not_load_crawl_snapshot_or_runs(listing_factory, skip):
    from app.repositories.crawl_job_repository import CrawlJobRepository

    job_id = _create_job(listing_factory, "linkedin")
    with listing_factory.begin() as db:
        payload = {"query_targets": ["a" * 1024] * 128}
        if skip is not None:
            payload["skip_existing"] = skip
        db.get(CrawlJob, job_id).request_payload = payload

    engine = listing_factory.kw["bind"]
    statements = []

    def record(_connection, _cursor, sql, *_args):
        statements.append(sql)

    event.listen(engine, "before_cursor_execute", record)
    try:
        with listing_factory() as db:
            assert CrawlJobRepository.get_ingest_policy(db, job_id) == ("linkedin", bool(skip))
            assert not db.identity_map
        assert len(statements) == 1
        assert "request_payload ->" in statements[0] and "crawl_runs" not in statements[0]
    finally:
        event.remove(engine, "before_cursor_execute", record)


@pytest.mark.asyncio
@pytest.mark.parametrize("phase", ["listing", "detail"])
async def test_linkedin_rejects_wrong_posting_without_publication_or_retry(
    listing_factory, monkeypatch, phase,
):
    from types import SimpleNamespace

    from app.workflows import linkedin_flows as flows
    from app.sources.linkedin.parsers import LinkedInDetailIdentityError

    owner = _create_job(listing_factory, "linkedin")
    key = str(uuid4().int)[:15]
    attempted = []

    async def search(**kwargs):
        return {"cards": [{"source_job_id": key, "title": "Original job"}]}

    async def failed(job_id, **kwargs):
        attempted.append(job_id)
        raise LinkedInDetailIdentityError("Wrong posting")

    def never_ingest(*args, **kwargs):
        pytest.fail("Mismatched response reached the ingest task")

    monkeypatch.setattr(flows, "fetch_linkedin_search_page_task", search)
    monkeypatch.setattr(flows, "fetch_linkedin_job_detail_task", failed)
    monkeypatch.setattr(flows, "_ingest_and_queue_search", never_ingest)
    plan = None
    if phase == "detail":
        listing_job = _create_job(listing_factory, "linkedin")
        row_id = uuid4()
        with listing_factory.begin() as db:
            db.add(CrawlJobListing(
                id=row_id, crawl_job_id=listing_job, source_site="linkedin", source_job_id=key,
                source_url=f"https://example.test/{key}", listing_payload={}, detail_status="pending",
            ))

        plan = SimpleNamespace(
            source_site="linkedin", crawl_job_id=owner, complete_run_cap=1,
            targets=(SimpleNamespace(source_job_id=key, listing_ids=(row_id,)),),
        )

    result = await flows.linkedin_jobs_crawl_flow.fn(
        crawl_job_id=str(owner), session_factory=listing_factory, max_pages=1,
        fetch_details=True, skip_existing=False, sync_meilisearch=False,
        enforce_pacing=False, crawl_phase=phase, listing_concurrency=1, detail_concurrency=1,
        detail_runtime_plan=plan,
    )
    assert attempted == [key]
    assert result["failed_items"] == [{
        "source_job_id": key, "error_type": "LinkedInDetailIdentityError", "reason": "Wrong posting",
    }]
    with listing_factory() as db:
        row = db.query(CrawlJobListing).filter_by(source_job_id=key).one()
        assert row.detail_status == "failed"
        assert row.detail_attempts == 1
        assert row.last_detail_crawl_job_id == owner
        assert row.published_job_id is None


def test_concurrent_discovery_reuses_one_shared_classification_and_preserves_job_writes(listing_factory):
    from app.models.source_classification import SourceClassification
    from app.services.source_classification_registry import (
        ObservedSourceClassification, SourceClassificationRegistry,
    )

    source = "jobsdb"
    token = uuid4().hex
    root, child = f"{source}:{token}", f"{source}:{token}-child"
    workers = 6
    owners = [uuid4() for _ in range(workers)]
    engine = listing_factory.kw["bind"]
    barrier = Barrier(workers)

    def synchronize_insert(_connection, _cursor, sql, *_args):
        if sql.lower().startswith("insert into source_classifications "):
            barrier.wait(timeout=10)

    def observe(index):
        with listing_factory.begin() as db:
            db.add(CrawlJob(
                id=owners[index], source_site=source, request_payload={}, trigger_type="manual", status="running",
            ))
            observations = [
                ObservedSourceClassification(
                    root, token, "Engineering", 0, query_metadata={f"worker_{index}": True},
                ),
                ObservedSourceClassification(child, f"{token}-child", "Software", 1, root),
            ]
            if index % 2:
                observations.reverse()
            result = SourceClassificationRegistry(db).observe_path(index, source, observations)
            return result.created_count

    event.listen(engine, "before_cursor_execute", synchronize_insert)
    try:
        with ThreadPoolExecutor(max_workers=workers) as pool:
            created = list(pool.map(observe, range(workers)))
    finally:
        event.remove(engine, "before_cursor_execute", synchronize_insert)

    assert sorted(created) == [0] * (workers - 1) + [2]
    with listing_factory() as db:
        assert db.query(CrawlJob).filter(CrawlJob.id.in_(owners)).count() == workers
        rows = {row.classification_id: row for row in db.scalars(
            select(SourceClassification).where(SourceClassification.classification_id.in_([root, child]))
        )}
        assert rows[child].parent_id == rows[root].id
        assert rows[root].query_metadata == {f"worker_{i}": True for i in range(workers)}


def test_ingest_multiple_source_paths_only_loads_observed_nodes(listing_factory):
    from app.models.source_classification import SourceClassification
    from app.services.source_classification_registry import (
        ObservedSourceClassification, SourceClassificationRegistry,
    )

    engine = listing_factory.kw["bind"]
    prefix = uuid4().hex
    root = f"ctgoodjobs:{prefix}"
    paths = [(
        ObservedSourceClassification(root, prefix, "Logistics", 0),
        ObservedSourceClassification(f"{root}-{i}", f"{prefix}-{i}", f"Child {i}", 1, root),
    ) for i in range(3)]
    with listing_factory.begin() as db:
        registry = SourceClassificationRegistry(db)
        registry.observe_paths("seed", "ctgoodjobs", paths)
        registry.observe_path("unrelated", "ctgoodjobs", [
            ObservedSourceClassification(f"{root}-other-{i}", f"{prefix}-other-{i}", f"Other {i}", 0)
            for i in range(80)
        ])

    loaded, reads = [], []

    def capture(_target, _context):
        loaded.append(_target.classification_id)

    def query(_connection, _cursor, sql, *_args):
        if "FROM source_classifications" in sql:
            reads.append(sql)

    event.listen(SourceClassification, "load", capture)
    event.listen(engine, "before_cursor_execute", query)
    try:
        with listing_factory.begin() as db:
            SourceClassificationRegistry(db).observe_paths("observed", "ctgoodjobs", reversed(paths))
    finally:
        event.remove(SourceClassification, "load", capture)
        event.remove(engine, "before_cursor_execute", query)

    assert len(reads) == 1
    assert sorted(loaded) == [root, f"{root}-0", f"{root}-1", f"{root}-2"]


def test_ingest_evidence_and_runtime_events_share_one_sequence_across_rollbacks(listing_factory):
    from app.models.crawl_job import CrawlJobEvent
    from app.repositories.crawl_job_repository import CrawlJobRepository
    from app.workers.event_types import INGEST_ITEM_SETTLED_EVENT_TYPE

    job_id = _create_job(listing_factory, "hkstp")
    barrier = Barrier(8)
    repo = CrawlJobRepository()

    def submit(worker):
        with listing_factory() as db:
            statements = []
            event.listen(db.connection(), "before_cursor_execute", lambda c, cur, s, *a: statements.append(s))
            barrier.wait(timeout=10)
            if worker % 2:
                repo.increment_metrics(
                    db, crawl_job_id=job_id, metrics_delta={"ingest_items_settled": 1},
                    settled_item={"worker": worker}, emitted_by="test", auto_commit=False,
                )
                locks = [s for s in statements if "FROM crawl_jobs " in s and "FOR NO KEY UPDATE" in s]
                assert len(locks) == 1
                assert not any(s.startswith("SELECT coalesce(max(crawl_job_events.") for s in statements)
            else:
                repo.append_event(
                    db, crawl_job_id=job_id, event_type="crawl.progress", payload={"worker": worker},
                    auto_commit=False, worker_update=True,
                )
            if worker == 3:
                db.rollback()
            else:
                db.commit()

    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(submit, range(8)))
    with listing_factory.begin() as db:
        last = repo.append_event(
            db, crawl_job_id=job_id, event_type="crawl.progress", payload={"worker": 8}, auto_commit=False,
        )
        assert last.sequence_no == 8
        events = db.query(CrawlJobEvent).filter_by(crawl_job_id=job_id).order_by(CrawlJobEvent.sequence_no).all()
        assert [item.sequence_no for item in events] == list(range(1, 9))
        assert sorted(item.payload["worker"] for item in events) == [0, 1, 2, 4, 5, 6, 7, 8]
        settled = [item for item in events if item.event_type == INGEST_ITEM_SETTLED_EVENT_TYPE]
        assert len(settled) == db.get(CrawlJob, job_id).metrics["ingest_items_settled"] == 3


async def test_linkedin_inline_detail_resumes_transient_errors_without_refetching_expired_jobs(
    listing_factory, monkeypatch,
):
    import httpx

    from app.scraper.access_block import PublicAccessEvidence
    from app.scraper.manual_action import ManualActionRequiredError
    from app.workflows import linkedin_flows as flows

    owner = _create_job(listing_factory, "linkedin")
    calls = []
    ids = [str(uuid4().int)[:15] for _ in range(4)]
    http_status = dict(zip(ids[:3], (404, 410, 500), strict=True))

    async def search(**kwargs):
        return {"cards": [{"source_job_id": key, "title": "Test"} for key in ids]}

    async def detail(key, **kwargs):
        calls.append(key)
        if key == ids[3] and calls.count(key) == 1:
            raise flows.LinkedInAccessBlockedError(
                PublicAccessEvidence("waf_challenge", 403, None, "Review needed"), attempts=1,
            )
        request = httpx.Request("GET", f"https://example.test/{key}?token=private")
        httpx.Response(http_status.get(key, 410), request=request).raise_for_status()

    monkeypatch.setattr(flows, "fetch_linkedin_search_page_task", search)
    monkeypatch.setattr(flows, "fetch_linkedin_job_detail_task", detail)
    args = dict(
        crawl_job_id=str(owner), session_factory=listing_factory, max_pages=1,
        query_targets=[{"function_code": "it"}], fetch_details=True, skip_existing=False,
        sync_meilisearch=False, enforce_pacing=False, emit_manual_action_on_block=True,
    )

    def snapshot():
        with listing_factory() as db:
            rows = db.query(CrawlJobListing).filter_by(crawl_job_id=owner).order_by(
                CrawlJobListing.listing_rank,
            ).all()
            assert [row.source_job_id for row in rows] == ids
            assert all(row.detail_started_at <= row.detail_completed_at for row in rows)
            assert all("private" not in row.detail_error_message for row in rows)
            return [(row.detail_status, row.detail_attempts) for row in rows]

    with pytest.raises(ManualActionRequiredError) as pause:
        await flows.linkedin_jobs_crawl_flow.fn(**args)
    assert calls == ids
    assert snapshot() == [
        ("terminal_unavailable", 1), ("terminal_unavailable", 1),
        ("failed", 1), ("manual_action_required", 1),
    ]
    await flows.linkedin_jobs_crawl_flow.fn(**args, resume_context=pause.value.resume_context)
    assert calls == [*ids, *ids[2:]]
    assert snapshot() == [
        ("terminal_unavailable", 1), ("terminal_unavailable", 1),
        ("failed", 2), ("terminal_unavailable", 2),
    ]


def test_inserted_sequence_survives_session_close_without_extra_read(listing_factory):
    from app.repositories.crawl_job_repository import CrawlJobRepository

    job_id = _create_job(listing_factory, "hkstp")
    repo = CrawlJobRepository()
    statements = []
    with listing_factory(expire_on_commit=False) as db, db.begin():
        event.listen(
            db.connection(), "before_cursor_execute",
            lambda conn, cur, sql, *args: statements.append(sql),
        )
        repo.record_runtime_event(
            db, crawl_job_id=job_id, event_type="crawl.progress",
            payload={"attempt": 1}, status="running", auto_commit=False,
        )
        written = repo.append_event(
            db, crawl_job_id=job_id, event_type="crawl.progress",
            payload={"attempt": 2}, auto_commit=False, worker_update=True,
        )
    assert written.sequence_no == 2
    assert sum("FROM crawl_jobs " in sql and "FOR NO KEY UPDATE" in sql for sql in statements) == 2
    assert not any(
        sql.startswith("SELECT ") and "FROM crawl_job_events" in sql for sql in statements
    )


@pytest.mark.asyncio
async def test_ctgoodjobs_page_repeat_across_restart_distinguishes_category_overlap(listing_factory):
    from app.services.crawl_runtime.listing_pages import ListingPageProgress

    job_id = _create_job(listing_factory, "ctgoodjobs")
    runtime = CrawlJobRuntime(db_session_factory=listing_factory)
    ids = [str(uuid4().int)[:16] for _ in range(3)]
    first, second = ("ctgoodjobs:001", "ctgoodjobs:021")
    progress = ListingPageProgress("ctgoodjobs")
    kwargs = {"crawl_job_id": job_id, "total_pages": 3, "skip_existing": True}
    await progress.stage(runtime, category_id=first, page=1, payloads=_cards(ids), **kwargs)
    restarted = ListingPageProgress("ctgoodjobs")
    restarted.restore(runtime, crawl_job_id=job_id, categories=[first, second], depth=3, budget=None)
    with pytest.raises(ValueError, match="repeated"):
        await restarted.stage(runtime, category_id=first, page=2, payloads=_cards(ids[::-1]), **kwargs)
    assert restarted.pending_start(first, 3) == 2
    await restarted.stage(runtime, category_id=second, page=1, payloads=_cards(ids), **kwargs)
    assert restarted.pending_start(second, 3) == 2
    assert restarted.totals["pages_processed"] == 2
    with listing_factory() as db:
        assert db.query(CrawlJobListing).filter_by(crawl_job_id=job_id).count() == 3


@pytest.mark.asyncio
@pytest.mark.parametrize("source", ["hkstp", "linkedin"])
async def test_repeated_process_loss_during_manual_resume_keeps_committed_pages(
    listing_factory, source, monkeypatch,
):
    import asyncio
    from uuid import UUID

    from app.crawl_control.dispatch_plan_contracts import ExecutionResumeContextV1
    from app.models.crawl_job import CrawlJobEvent
    from app.repositories.crawl_job_repository import CrawlJobRepository
    from app.services.source_verification import current_hold, retain_interrupted_resume, start_recovery
    from app.sources.connectors.base import ListingCard, ListingPageResult
    from app.utils.time import utc_now
    from app.workflows import linkedin_flows
    from app.workflows.generic_source_flows import generic_source_crawl_flow
    from app.workflows.listing_checkpoint import ListingCheckpoint
    from tests.test_stage9_registry_and_generic_runtime import _FakeFeedHydratedConnector

    job_id = _create_job(listing_factory, source)
    with listing_factory() as db:
        db.get(CrawlJob, job_id).request_payload = {"crawl_phase": "listing"}
        CrawlJobRepository().record_runtime_event(
            db, crawl_job_id=job_id, status="manual_action_required",
            event_type="crawl.manual_action_required", payload={
                "source_site": source, "crawl_phase": "listing",
                "manual_action": {
                    "source_site": source, "stage": "listing", "classification": "waf_challenge",
                    "action_type": "human_verification",
                    "resume_context": {"listing_checkpoint": ListingCheckpoint().snapshot()},
                },
            },
        )
    calls, published = [], []
    interrupted = asyncio.Event()
    stop_page = 2

    async def enter(page):
        calls.append(page)
        if page == stop_page:
            interrupted.set()
            await asyncio.Event().wait()

    class Connector(_FakeFeedHydratedConnector):
        async def fetch_listing_page(self, client, target, page, **kwargs):
            await enter(page)
            return ListingPageResult(
                cards=[ListingCard(source_job_id=str(page), source_url=f"https://example.org/{page}",
                                   title="Retained position")],
                has_more=True,
            )

    async def search(*, start, **kwargs):
        page = start // 25 + 1
        await enter(page)
        return {"cards": [{"source_job_id": str(page)}]}

    async def detail(key, **kwargs):
        return {"detail": {"source_job_id": key}}

    def ingest(payload, *, listing_id, **kwargs):
        with listing_factory.begin() as db:
            db.get(CrawlJobListing, UUID(listing_id)).detail_status = "completed"
        published.append(payload["source_job_id"])
        return {"job_id": str(uuid4()), "action": "created"}

    monkeypatch.setattr(linkedin_flows, "fetch_linkedin_search_page_task", search)
    monkeypatch.setattr(linkedin_flows, "fetch_linkedin_job_detail_task", detail)
    monkeypatch.setattr(linkedin_flows, "_ingest_and_queue_search", ingest)

    async def resume():
        with listing_factory.begin() as db:
            job = db.get(CrawlJob, job_id)
            hold = current_hold(db, source)
            assert hold.phase == "paused"
            seq = hold.event_sequence
            start_recovery(db, job, seq)
            job.resume_context = {"manual_action_event_sequence": seq}
            job.status = "running"
        options = dict(
            session_factory=listing_factory, max_pages=3, run_page_cap=3,
            crawl_job_id=str(job_id), sync_meilisearch=False,
            resume_context=ExecutionResumeContextV1(
                manual_action_event_sequence=seq, requested_at=utc_now(), resume_strategy="fresh_profile",
            ),
        )
        if source == "linkedin":
            return await linkedin_flows.linkedin_jobs_crawl_flow.fn(
                query_targets=[{"function_code": "it", "keyword": "engineer"}],
                listing_concurrency=1, enforce_pacing=False, fetch_details=True, skip_existing=False, **options,
            )
        return await generic_source_crawl_flow.fn(
            source_site=source, query_targets=[{"native_id": "all"}],
            connector=Connector(), concurrency=1, enable_pacing=False, **options,
        )

    for stop_page in (2, 3):
        interrupted.clear()
        pending = asyncio.create_task(resume())
        try:
            await asyncio.wait_for(interrupted.wait(), 5)
            assert calls[-1] == stop_page
        finally:
            if not pending.done():
                pending.cancel()
            with pytest.raises(asyncio.CancelledError):
                await pending
        with listing_factory() as db:
            assert retain_interrupted_resume(db, db.get(CrawlJob, job_id))
            assert current_hold(db, source).phase == "paused"
    stop_page = -1
    result = await resume()
    assert calls == [1, 2, 2, 3, 3]
    assert result["pages_fetched"] == result["page_requests"] == result["cards_seen"] == 3
    assert published == (["1", "2", "3"] if source == "linkedin" else [])
    with listing_factory() as db:
        assert db.query(CrawlJobListing).filter_by(crawl_job_id=job_id).count() == 3
        assert db.query(CrawlJobEvent).filter_by(
            crawl_job_id=job_id, event_type="crawl.resumed_listing_page",
        ).count() == 3


def test_committed_journal_bounds_parallel_targets_and_refuses_gaps(listing_factory):
    from app.workflows.listing_checkpoint import ListingCheckpoint, SettledPage

    key = _create_job(listing_factory, "hkstp")
    # An older session and a later session both have evidence outside the
    # authorized interval. Neither is part of this resume.
    for target, page, skipped in [(0, 2, False), (1, 1, False), (2, 1, True), (0, 3, False)]:
        SettledPage(source="hkstp", target=target, page=page, unavailable=skipped).save(
            listing_factory, key,
        )

    def replay(end, *, cap=4, source="hkstp"):
        checkpoint = ListingCheckpoint()

        def settle(delta, at):
            assert at.tzinfo
            if delta.unavailable:
                checkpoint.skip_target(delta.target)
            else:
                checkpoint.complete_page(delta.target, delta.page, len(delta.ids), finished=True)

        checkpoint.replay(
            listing_factory, key, {"_listing_recovery_origin": 1, "manual_action_event_sequence": end},
            source=source, targets=3, depth=3, cap=cap, settle=settle,
        )
        return checkpoint

    cursor = replay(4)
    assert cursor.active == {0: 1} and list(cursor.remaining(3)) == [0]
    assert cursor.pages_completed == cursor.pages_skipped == 1
    with pytest.raises(ValueError, match="out of sequence"):
        replay(5)
    with pytest.raises(ValueError, match="outside the frozen plan"):
        replay(4, cap=1)
    with pytest.raises(ValueError, match="outside the frozen plan"):
        replay(4, source="linkedin")


def test_generic_resumed_page_and_position_roll_back_together(listing_factory, monkeypatch):
    from app.workflows.listing_checkpoint import SettledPage, stage_listing_page

    key = _create_job(listing_factory, "hkstp")

    def fail(*_args):
        raise RuntimeError("interrupted before cursor commit")

    monkeypatch.setattr(SettledPage, "append", fail)
    with pytest.raises(RuntimeError, match="before cursor commit"):
        stage_listing_page(
            listing_factory, crawl_job_uuid=key, source_site="hkstp",
            rows=_cards(["fixture1"]), known_ids=set(), pages_processed=1, cards_seen=1,
            settled=SettledPage(source="hkstp", target=0, page=1, ids=["fixture1"]),
        )
    with listing_factory() as db:
        assert db.query(CrawlJobListing).filter_by(crawl_job_id=key).count() == 0
        assert not (db.get(CrawlJob, key).metrics or {}).get("pages_processed")
