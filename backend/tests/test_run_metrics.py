from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
import os
from threading import Barrier
from uuid import uuid4

import pytest
from sqlalchemy import create_engine
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker

from app.models.unattended import RunMeasurement
from app.utils.run_metrics import (
    increment, measure_run, measured_worker, timed, timed_async,
)


@pytest.fixture
def db():
    engine = create_engine("sqlite://")
    RunMeasurement.__table__.create(engine)
    yield sessionmaker(engine)
    engine.dispose()


@pytest.mark.asyncio
async def test_measurements_survive_pauses_and_isolate_concurrent_flows(db):
    first, second = str(uuid4()), str(uuid4())

    @timed_async("listing")
    async def execute():
        await asyncio.sleep(0)
        increment("http_attempts")
        with timed("ready"):
            raise TimeoutError("sensitive text should never be saved")

    async def run(key):
        with pytest.raises(TimeoutError), measure_run("crawl", key, db) as totals:
            with ThreadPoolExecutor(max_workers=1) as executor:
                executor.submit(measured_worker(increment), "retries", 3).result()
                executor.submit(increment, "retries", 19).result()
            totals.increment("sensitive", 4)
            await execute()

    await asyncio.gather(run(first), run(second))
    with measure_run("crawl", first, db):
        with timed("listing"):
            increment("http_attempts")
    with db() as session:
        for key, segments in ((first, 2), (second, 1)):
            result = session.get(RunMeasurement, ("crawl", key))
            assert result
            values = result.counters
            assert values["active_calls"] == values["listing_calls"] == values["http_attempts"] == segments
            assert values["active_errors"] == values["listing_errors"] == values["ready_errors"] == 1
            assert values["retries"] == 3
            assert values["active_us"] >= values["listing_us"]
            assert "sensitive" not in str(values)


def test_metrics_fault_never_replaces_worker_outcome(caplog):
    def faulty():
        raise RuntimeError("private database details")

    with measure_run("crawl", str(uuid4()), faulty):
        pass
    with pytest.raises(ValueError, match="worker"), measure_run("crawl", str(uuid4()), faulty):
        raise ValueError("worker")
    assert "private database" not in caplog.text


@pytest.mark.integration
def test_postgres_first_write_race_preserves_both_segments():
    url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not url:
        pytest.skip("Requires a test database")
    assert (make_url(url).database or "").endswith("_test")
    schema = "metrics_" + uuid4().hex
    engine = create_engine(url, execution_options={"schema_translate_map": {None: schema}})
    factory = sessionmaker(engine)
    key = str(uuid4())
    barrier = Barrier(2, timeout=5)

    def add(n):
        with measure_run("crawl", key, factory):
            increment("http_attempts", n)
            barrier.wait()

    try:
        with engine.begin() as conn:
            conn.exec_driver_sql(f"CREATE SCHEMA {schema}")
            RunMeasurement.__table__.create(conn)
        with ThreadPoolExecutor(max_workers=2) as workers:
            list(workers.map(add, (1, 10)))
        with factory() as session:
            result = session.get(RunMeasurement, ("crawl", key))
            assert result and result.counters["http_attempts"] == 11
    finally:
        with engine.begin() as conn:
            conn.exec_driver_sql(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        engine.dispose()


def test_standalone_counters_require_matching_owner_and_do_not_double_active(db, monkeypatch):
    from app import database
    from app.crawl_cancellation import PREFECT_CRAWL_OWNER_ENV
    from app.utils.run_metrics import measure_crawl_subprocess

    key = str(uuid4())
    monkeypatch.setattr(database, "SessionLocal", db)
    monkeypatch.setenv(PREFECT_CRAWL_OWNER_ENV, f"{key}:{uuid4()}")
    for args in ([], ["--help"], ["--crawl-job-id", str(uuid4())]):
        with measure_crawl_subprocess(args):
            increment("retries")
    with db() as session:
        assert session.query(RunMeasurement).count() == 0
    with measure_crawl_subprocess(["--crawl-job-id", key]):
        with timed("navigate"):
            pass
    with measure_run("crawl", key, db):
        pass
    with db() as session:
        row = session.get(RunMeasurement, ("crawl", key))
        assert row
        assert row.counters["navigate_calls"] == row.counters["subprocess_calls"] == row.counters["active_calls"] == 1
        assert "retries" not in row.counters


@pytest.mark.parametrize("source", ["jobsdb", "ctgoodjobs"])
def test_priority_cli_does_not_start_unrelated_prefect_tasks(source):
    import subprocess
    import sys

    check = (
        f"import sys; import scripts.{source}_standalone_crawl; "
        "assert 'app.sources.offertoday.listing.condition_executor' not in sys.modules; "
        "assert 'prefect' not in sys.modules"
    )
    subprocess.run([sys.executable, "-c", check], check=True, timeout=60)


def test_peak_rss_uses_maximum_across_resumes_and_cpu_is_additive(db, monkeypatch):
    from app.utils import run_metrics as metrics

    key = str(uuid4())
    clock = iter((0, 12000, 90000, 110000, 130000, 140000, 210000, 250000))
    high_water = iter((80000, 65000, 40000, 90000))
    monkeypatch.setattr(metrics, "process_time_ns", lambda: next(clock))
    monkeypatch.setattr(metrics, "_peak_rss_kib", lambda: next(high_water))
    for _ in range(2):
        with measure_run("crawl", key, db):
            pass
    for _ in range(2):
        child = metrics.Totals()
        with metrics.measure_process(child, standalone=True):
            pass
        metrics.save_totals("crawl", key, db, child)
    with db() as session:
        values = session.get(RunMeasurement, ("crawl", key)).counters
        assert values["worker_peak_rss_kib"] == 80000
        assert values["subprocess_peak_rss_kib"] == 90000
        assert values["worker_cpu_us"] == 32
        assert values["subprocess_cpu_us"] == 50


def test_process_metrics_preserve_errors_without_platform_peak(db, monkeypatch):
    from app.utils import run_metrics as metrics

    key = str(uuid4())
    monkeypatch.setattr(metrics, "_peak_rss_kib", lambda: None)
    with pytest.raises(TimeoutError), measure_run("crawl", key, db):
        raise TimeoutError
    with db() as session:
        values = session.get(RunMeasurement, ("crawl", key)).counters
        assert values["worker_cpu_us"] >= 0 and values["active_errors"] == 1
        assert "worker_peak_rss_kib" not in values
