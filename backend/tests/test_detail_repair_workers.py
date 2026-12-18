"""Offline repair workers use a bounded browser and never pin SQL during browser I/O."""

import asyncio
from datetime import timedelta
import os
from threading import get_ident
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, event
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker

from app.database import Base
from app.models import Job
from app.models.crawl_job_listing import CrawlJobListing
from app.scraper.browser_worker_budget import GlobalBrowserWorkerBudgetCoordinator
from app.scraper.manual_action import ManualActionRequiredError
from app.scraper.offertoday_browser_detail_scraper import OfferTodayBrowserDetailScraper
from app.services.jobsdb_detail_repair_service import JobsDBDetailRepairService
from app.services.offertoday_job_repair_service import OfferTodayJobRepairService
from app.sources.offertoday.detail_identity import OfferTodayDetailIdentity
from app.sources.offertoday.parsers import parse_offertoday_listing_rows
from app.sources.offertoday.response_policy import classify_offertoday_response
from app.workflows.ingest_service import JobIngestService
from scripts import backfill_jobsdb_details as jobsdb
from scripts import ctgoodjobs_standalone_crawl as ctgoodjobs
from scripts import repair_offertoday_jobs as ot
from tests.db_test_helpers import bootstrap_database
from tests.test_source_salary_currency import canonical

pytestmark = pytest.mark.integration


@pytest.fixture
def factory():
    url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not url:
        pytest.skip("Requires a dedicated PostgreSQL database")
    if not (make_url(url).database or "").endswith("_test"):
        pytest.fail("Repair worker tests require a dedicated *_test database")
    engine = create_engine(url, pool_size=1, max_overflow=0, pool_timeout=1)
    bootstrap_database(db_engine=engine)
    try:
        yield sessionmaker(engine, autoflush=False)
    finally:
        Base.metadata.drop_all(engine)
        engine.dispose()


@pytest.fixture
def search_sync(monkeypatch):
    synced = []

    def record(db, batch, **kwargs):
        synced.extend(batch)
        return {"synced_ids": list(batch)}

    monkeypatch.setattr("app.search.meilisearch_service.sync_job_ids_best_effort", record)
    monkeypatch.setattr(
        "app.search.meilisearch_service.get_meilisearch_service",
        lambda: SimpleNamespace(is_available=lambda: True),
    )
    monkeypatch.setattr("app.search.meilisearch_service.sync_company_jobs_best_effort", lambda *a, **k: {})
    return synced


def _jobsdb_payload(native_id, *, description="short"):
    payload = canonical("jobsdb")
    payload.update(
        description=description, source_job_id=native_id,
        salary_range="HK$30,000 - HK$40,000 per month",
    )
    payload["source_attribute_evidence"]["classification_paths"][0]["nodes"].append({
        "source_position": 1, "native_depth": 1,
        "source_classification_id": "jobsdb:it-child", "native_id": "it-child", "label": "Backend",
    })
    return payload


def _seed(factory, payload):
    JobIngestService(session_factory=factory).ingest_payload({"job": payload}, sync_meilisearch=False)
    with factory() as db:
        return db.query(Job.id).filter_by(source_job_id=payload["source_job_id"]).scalar()


def _jobsdb_detail(**changes):
    return {
        "description_html": "Full description " * 22,
        "source_attribute_evidence": _jobsdb_payload("0")["source_attribute_evidence"],
        **changes,
    }


def test_selection_checks_projected_paths_before_limit_and_avoids_raw_data(factory):
    degraded = _seed(factory, _jobsdb_payload("1001", description="\u3000" * 300 + "short"))
    healthy = _seed(factory, _jobsdb_payload("1002", description="A" * 250))
    sql = []
    with factory() as db:
        service = JobsDBDetailRepairService(db)
        row = db.get(Job, healthy)
        assert not row.source_subclassification_name
        assert not service.is_degraded_job(row)
        assert service.is_degraded_job(db.get(Job, degraded))
        assert [j.id for j in service.iter_repair_candidates(limit=1)] == [degraded]
        event.listen(db.connection(), "before_cursor_execute", lambda *args: sql.append(args[2]))
        targets = service.list_repair_targets(limit=1)
    assert [t.job_id for t in targets] == [degraded]
    assert all("raw_data" not in query for query in sql)


@pytest.mark.parametrize("updates,expected", [
    ({}, ("HKD", "monthly", 30000, 40000)),
    ({"salary": "US$120,000 - US$240,000 per year"}, ("USD", "annual", 10000, 20000)),
    ({"salary": "Negotiable"}, (None, None, None, None)),
    ({"salary": None}, (None, None, None, None)),
])
def test_repaired_salary_and_monthly_projection_agree(factory, updates, expected):
    job_id = _seed(factory, _jobsdb_payload("1001"))
    with factory() as db:
        service = JobsDBDetailRepairService(db)
        target, = service.list_repair_targets()
        assert service.apply_if_current(target, _jobsdb_detail(**updates))
        db.flush()
        job = db.get(Job, job_id)
        assert (job.effective_salary_currency, job.salary_period, job.normalized_monthly_salary_min,
                job.normalized_monthly_salary_max) == expected
        assert job.location == "Hong Kong"
        assert not service.is_degraded_job(job)
        db.rollback()
        assert db.get(Job, job_id).description == "short"


def _install_browser(factory, monkeypatch, module, class_name, fetch):
    engine = factory.kw["bind"]
    budget = GlobalBrowserWorkerBudgetCoordinator(session_factory=factory)
    calls = []
    monkeypatch.setattr(module, "SessionLocal", factory)
    monkeypatch.setattr(module, "get_browser_worker_budget_coordinator", lambda: budget)

    class Browser:
        def __init__(self, **kwargs):
            calls.append(("browser", kwargs))

        async def __aenter__(self):
            assert engine.pool.checkedout() == 0
            return self

        async def __aexit__(self, *args):
            assert engine.pool.checkedout() == 0
            calls.append("closed")

        async def fetch_job_detail(self, native_id, **kwargs):
            assert engine.pool.checkedout() == 0
            calls.append(native_id)
            return fetch(native_id, **kwargs)

    monkeypatch.setattr(module, class_name, Browser)
    return calls


def _jobsdb_browser(factory, monkeypatch, fetch):
    calls = _install_browser(factory, monkeypatch, jobsdb, "JobsDBBrowserDetailScraper", fetch)

    async def before_attempt(_controller):
        calls.append("pace")

    monkeypatch.setattr(jobsdb.DetailPacingController, "before_attempt", before_attempt)
    return calls


def test_backfill_no_browser_without_candidates(factory, monkeypatch, search_sync):
    _seed(factory, _jobsdb_payload("1002", description="A" * 250))
    calls = _jobsdb_browser(factory, monkeypatch, pytest.fail)
    assert asyncio.run(jobsdb.repair_jobs()) == {"repaired": 0, "failed": 0, "skipped": 0}
    assert not calls and not search_sync


def test_backfill_serializes_only_after_network_and_rejects_stale_results(factory, monkeypatch, search_sync):
    job_id, unavailable, stale = (_seed(factory, _jobsdb_payload(str(n))) for n in range(1001, 1004))
    main_thread = get_ident()
    sql_threads = []
    event.listen(factory.kw["bind"], "before_cursor_execute", lambda *_: sql_threads.append(get_ident()))

    def fetch(native_id):
        if native_id == "1002":
            raise jobsdb.SeekDetailTerminalUnavailableError(source_site="jobsdb", source_job_id=native_id)
        if native_id == "1003":
            with factory.begin() as db:
                job = db.get(Job, stale)
                job.description = "Edited meanwhile"
                job.updated_at += timedelta(seconds=1)
            sql_threads.clear()
        return _jobsdb_detail()

    calls = _jobsdb_browser(factory, monkeypatch, fetch)
    assert asyncio.run(jobsdb.repair_jobs()) == {"repaired": 1, "failed": 1, "skipped": 1}
    assert calls[1:] == ["pace", "1003", "pace", "1002", "pace", "1001", "closed"]
    assert main_thread not in sql_threads
    assert search_sync == [job_id]
    with factory() as db:
        assert db.get(Job, unavailable).description == "short"
        assert db.get(Job, stale).description == "Edited meanwhile"
        assert db.get(Job, job_id).description.startswith("Full description")


def test_jobsdb_cancellation_preserves_committed_work_and_drains_sync(factory, monkeypatch, search_sync):
    unprocessed = _seed(factory, _jobsdb_payload("1001"))
    completed = _seed(factory, _jobsdb_payload("1002"))

    def fetch(native_id):
        if native_id == "1001":
            raise asyncio.CancelledError()
        return _jobsdb_detail()

    calls = _jobsdb_browser(factory, monkeypatch, fetch)
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(jobsdb.repair_jobs())
    assert calls[-1] == "closed"
    assert search_sync == [completed]
    with factory() as db:
        assert db.get(Job, completed).description.startswith("Full description")
        assert db.get(Job, unprocessed).description == "short"


def test_ctgoodjobs_long_location_uses_the_existing_connection(factory):
    with factory.begin() as db:
        db.connection()
        ctgoodjobs._validate_ctgoodjobs_storage_contract(db, {"location": "x" * 256})


def _ot_payload(key):
    return {
        "jobId": key, "encryptJobId": f"enc-{key}", "jobName": "Platform Engineer",
        "companyName": "Owned Company", "brandId": "offertoday-co-1", "locationDesc": "Hong Kong",
        "salaryDesc": "HK$30,000 - HK$40,000 per month",
    }


def _detail(key, *, description="Live job description", code=0, **kwargs):
    identity = OfferTodayDetailIdentity(key, f"enc-{key}")
    if kwargs:
        assert kwargs == {"encrypted_job_id": identity.encrypted_job_id, "encrypted_job_id_source": "encryptJobId"}
    classification = classify_offertoday_response(
        {"code": code, "data": {**_ot_payload(key), "jobDesc": description}},
        operation="detail", expected_job_id=key,
    )
    return OfferTodayBrowserDetailScraper()._build_fetch_result(identity, classification)


def _seed_ot(factory, key, *, cached=False, status="pending", route=None):
    job_id = _seed(factory, {**canonical("offertoday"), "source_job_id": key})
    with factory.begin() as db:
        job = db.get(Job, job_id)
        job.description = " \t\u3000\n"
        payload = _ot_payload(key)
        if route:
            payload["encryptJobId"] = route
        listing = CrawlJobListing(
            id=uuid4(), crawl_job_id=uuid4(), source_site="offertoday",
            source_job_id=key, source_url=f"https://example.test/{key}",
            listing_payload=parse_offertoday_listing_rows([payload])[0],
            detail_status="completed" if cached else status,
            detail_payload=_detail(key, description="Stored description").canonical_detail if cached else None,
        )
        db.add(listing)
        return job_id, listing.id


def _ot_browser(factory, monkeypatch, fetch):
    calls = _install_browser(factory, monkeypatch, ot, "OfferTodayBrowserDetailScraper", fetch)

    async def before_attempt(controller):
        assert factory.kw["bind"].pool.checkedout() == 0
        assert controller.config.burst_size > 0
        calls.append("pace")

    monkeypatch.setattr(ot.DetailPacingController, "before_attempt", before_attempt)
    return calls


@pytest.mark.parametrize("execute", [True, False])
def test_ot_cached_and_live_repair_preserve_dry_run(factory, monkeypatch, search_sync, execute):
    live_id, listing_id = _seed_ot(factory, "live")
    cached_id, saved_id = _seed_ot(factory, "saved", cached=True)
    _seed_ot(factory, "active", status="running")
    _seed_ot(factory, "unavailable", status="terminal_unavailable")
    calls = _ot_browser(factory, monkeypatch, _detail)
    sql_threads = []
    event.listen(factory.kw["bind"], "before_cursor_execute", lambda *_: sql_threads.append(get_ident()))
    counts = asyncio.run(ot.repair_jobs(execute=execute, headed=True, manual_verification_timeout_seconds=12))
    assert get_ident() not in sql_threads
    assert counts["scanned_jobs"] == counts["repaired_descriptions"] == counts["attached_listings"] == 2
    assert counts["cached_repaired_descriptions"] == counts["live_repaired_descriptions"] == 1
    assert counts["remaining_missing_descriptions"] == counts["skipped_changed_jobs"] == 0
    assert counts["committed"] == int(execute)
    assert calls[0][1]["headed"] and calls[0][1]["manual_verification_timeout_seconds"] == 12
    assert calls[1:] == ["pace", "live", "closed"]
    assert set(search_sync) == ({live_id, cached_id} if execute else set())
    with factory() as db:
        assert db.get(Job, live_id).description.strip() == ("Live job description" if execute else "")
        assert db.get(Job, cached_id).description.strip() == ("Stored description" if execute else "")
        assert db.get(CrawlJobListing, listing_id).detail_status == ("completed" if execute else "pending")
        assert db.get(CrawlJobListing, saved_id).published_job_id == (cached_id if execute else None)


def test_ot_skip_live_uses_cache_without_browser_and_stays_idempotent(factory, monkeypatch, search_sync):
    live_id, _ = _seed_ot(factory, "live")
    cached_id, _ = _seed_ot(factory, "cached", cached=True)
    calls = _ot_browser(factory, monkeypatch, pytest.fail)
    first = asyncio.run(ot.repair_jobs(execute=True, live_fetch_missing=False))
    assert first["repaired_descriptions"] == 1
    assert first["remaining_missing_descriptions"] == 1
    with factory() as db:
        raw = db.get(Job, live_id).raw_data
        assert db.get(Job, cached_id).description == "Stored description"
    second = asyncio.run(ot.repair_jobs(execute=True, live_fetch_missing=False))
    assert second["scanned_jobs"] == 1
    assert second["updated_jobs"] == 0
    assert not calls
    with factory() as db:
        assert raw == db.get(Job, live_id).raw_data


@pytest.mark.parametrize("error", [
    ManualActionRequiredError("offertoday", "detail", "https://example.test/blocked", "Please verify"),
    asyncio.CancelledError(),
])
def test_ot_interrupt_rolls_back_whole_batch_and_releases_resources(factory, monkeypatch, search_sync, error):
    blocked, _ = _seed_ot(factory, "blocked")
    live, listing = _seed_ot(factory, "live")
    cached, _ = _seed_ot(factory, "cached", cached=True)

    def fetch(native_id, **kwargs):
        if native_id == "blocked":
            raise error
        return _detail(native_id, **kwargs)

    calls = _ot_browser(factory, monkeypatch, fetch)
    with pytest.raises(type(error)):
        asyncio.run(ot.repair_jobs(execute=True))
    assert calls[1:] == ["pace", "live", "pace", "blocked", "closed"]
    assert not search_sync
    with factory() as db:
        assert all(not db.get(Job, key).description.strip() for key in (blocked, live, cached))
        assert db.get(CrawlJobListing, listing).detail_status == "pending"


@pytest.mark.parametrize("changed", ["listing", "job", "claim"])
def test_ot_late_fetch_cannot_overwrite_a_newer_writer(factory, monkeypatch, search_sync, changed):
    job_id, listing_id = _seed_ot(factory, "fresh")

    def fetch(native_id, **kwargs):
        with factory.begin() as db:
            if changed == "job":
                db.get(Job, job_id).title = "Changed before return"
            else:
                db.get(CrawlJobListing, listing_id).detail_status = "running" if changed == "claim" else "failed"
        return _detail(native_id, **kwargs)

    _ot_browser(factory, monkeypatch, fetch)
    counts = asyncio.run(ot.repair_jobs(execute=True))
    assert counts["skipped_changed_jobs"] == 1 and counts["updated_jobs"] == 0
    assert not search_sync
    with factory() as db:
        assert not db.get(Job, job_id).description.strip()
        assert db.get(CrawlJobListing, listing_id).published_job_id is None


def test_ot_terminal_and_ip_block_stop_live_requests(factory, monkeypatch, search_sync):
    _, last = _seed_ot(factory, "last")
    _, blocked = _seed_ot(factory, "blocked")
    _, removed = _seed_ot(factory, "removed")

    def fetch(native_id, **kwargs):
        return _detail(native_id, code={"blocked": -1000035, "removed": 2520}[native_id], **kwargs)

    calls = _ot_browser(factory, monkeypatch, fetch)
    counts = asyncio.run(ot.repair_jobs(execute=True))
    assert counts["live_ip_blocked_job_id"] == "blocked"
    assert counts["live_terminal_unavailable"] == counts["live_ip_blocked"] == 1
    assert calls[1:] == ["pace", "removed", "pace", "blocked", "closed"]
    with factory() as db:
        assert db.get(CrawlJobListing, removed).detail_status == "terminal_unavailable"
        assert db.get(CrawlJobListing, blocked).detail_status == "failed"
        assert db.get(CrawlJobListing, last).detail_status == "pending"


def test_ot_duplicate_routes_outside_limit_never_repair_wrong_owner(factory, monkeypatch, search_sync):
    _seed_ot(factory, "other", route="enc-first")
    _, listing = _seed_ot(factory, "first")
    calls = _ot_browser(factory, monkeypatch, pytest.fail)
    counts = asyncio.run(ot.repair_jobs(execute=True, limit=1))
    assert counts["identity_conflicts"] == counts["scanned_jobs"] == 1
    assert not search_sync and not calls
    with factory() as db:
        assert db.get(CrawlJobListing, listing).published_job_id is None


def test_ot_preview_has_bounded_queries_and_reads_completed_history(factory):
    for i in range(12):
        _seed_ot(factory, f"job-{i}", cached=True)
    sql = []
    with factory() as db:
        event.listen(db.connection(), "before_cursor_execute", lambda *args: sql.append(args[2]))
        service = OfferTodayJobRepairService(db)
        targets = service.list_repair_targets()
        assert len(targets) == 12
        assert "raw_data" not in sql[0]
        snapshots = [service.cached_snapshot(job)[0] for job in service.current_jobs(targets)]
        assert len(snapshots) == 12 and all(job.description == "Stored description" for job in snapshots)
    assert len(sql) <= 6, sql


def test_ingest_caller_controls_sync_and_outer_transaction(factory, search_sync):
    service = JobIngestService(session_factory=factory)
    silent_id = _seed(factory, _jobsdb_payload("silent"))
    assert silent_id and not search_sync
    payload = {"job": _jobsdb_payload("once")}
    with factory() as db:
        service.ingest_payload(payload, db=db)
        assert not search_sync
        db.rollback()
        assert not search_sync
        result = service.ingest_payload(payload, db=db)
        assert not search_sync
        db.commit()
        assert list(map(str, search_sync)) == [result.job_id]
    search_sync.clear()
    owned = service.ingest_payload({"job": _jobsdb_payload("owned")})
    assert list(map(str, search_sync)) == [owned.job_id]
