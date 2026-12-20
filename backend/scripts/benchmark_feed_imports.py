"""Measure fresh and repeated synthetic full-feed imports against an empty, isolated PostgreSQL.

Requires an explicit JOB_SCRAPER_ISOLATED_REPLAY=1 and DATABASE_URL with the empty
loopback database nas695_test inside a disposable network namespace. The script
creates its test schema and leaves it in place. It cannot reset an existing one.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import resource
import time
from typing import Any

import httpx
from sqlalchemy import event, func, inspect, select, text


def setup_replay() -> None:
    import app.models  # noqa: F401
    from app.database import Base, engine
    from app.job_intelligence.source_attributes import reconcile_employment_type_registry

    if (
        os.getenv("JOB_SCRAPER_ISOLATED_REPLAY") != "1"
        or engine.url.host != "127.0.0.1"
        or engine.url.database != "nas695_test"
        or engine.dialect.name != "postgresql"
        or bool(engine.url.query)
    ):
        raise SystemExit("Only an explicitly isolated loopback benchmark database is supported")
    with engine.begin() as conn:
        if inspect(conn).get_table_names() or conn.scalar(text("select current_database()")) != "nas695_test":
            raise SystemExit("Expected an empty disposable database")
        conn.execute(text("CREATE EXTENSION IF NOT EXISTS vector"))
        conn.execute(text("CREATE EXTENSION IF NOT EXISTS pg_trgm"))
        Base.metadata.create_all(conn)
        reconcile_employment_type_registry(conn, allow_unknown_codes=False)


def sample(site: str, offset: int, count: int) -> tuple[Any, list[str]]:
    if site == "hkstp":
        return [
            {
                "Job_Ref_No": f"REF-{i}",
                "Company_Name": f"Synthetic Park Tenant {i % 4}",
                "Job_Position": f"Lab Engineer {i}",
                "Job_Industry": "Energy" if i % 2 else "Education / Training",
                "Post_Start_Date": "2026-11-01",
                "Post_End_Date": "2027-11-01",
                "Work_Location": "Hong Kong",
                "Employment_Type": "Full-time",
                "Salary": "HKD 20000 monthly",
            }
            for i in range(offset, offset + count)
        ], ["all", "energy_resources", "education_training"]
    return {
        "totalCount": count,
        "vacancies": [
            {
                "jobid": i + 40000,
                "jobname": f"Programmer {i}",
                "deptnamejve": "Synthetic Department",
                "iscs": "Y" if i % 2 else "N",
                "pubdate": "2026-11-01",
                "enddate": "2027-11-01" if i % 2 else "2099-12-31",
                "duties": "Develop and test applications in Hong Kong.",
                "entreq": "Bachelor's degree in science.",
            }
            for i in range(offset, offset + count)
        ],
    }, ["all", "civil_service", "non_civil_service"]


async def exercise(site: str, trial: int, repeat: bool, count: int = 24) -> None:
    from app.database import SessionLocal, engine
    from app.models import CrawlJob, Job
    from app.workflows.generic_source_flows import generic_source_crawl_flow

    payload, targets = sample(site, trial * count, count)
    body = json.dumps(payload).encode()
    calls = statements = 0
    fetch_seconds = 0.0

    def query(*args):
        nonlocal statements
        statements += 1

    def serve(request: httpx.Request) -> httpx.Response:
        nonlocal calls, fetch_seconds
        t = time.perf_counter()
        calls += 1
        response = httpx.Response(200, content=body, headers={"Content-Type": "application/json"})
        fetch_seconds += time.perf_counter() - t
        return response

    with SessionLocal.begin() as db:
        crawl = CrawlJob(
            source_site=site, trigger_type="manual", status="running",
            request_payload={"crawl_phase": "listing"},
        )
        db.add(crawl)
        db.flush()
        job = str(crawl.id)

    common: dict[str, Any] = dict(
        source_site=site, session_factory=SessionLocal, crawl_job_id=job, concurrency=1,
        sync_meilisearch=False, enable_pacing=False,
        client_factory=lambda: httpx.AsyncClient(transport=httpx.MockTransport(serve), trust_env=False),
    )
    event.listen(engine, "before_cursor_execute", query)
    cpu = time.process_time()
    started = time.perf_counter()
    first = await generic_source_crawl_flow.fn(
        **common, query_targets=[{"native_id": t} for t in targets], max_pages=1
    )
    middle = time.perf_counter()
    stage_calls, stage_sql = calls, statements
    detail = await generic_source_crawl_flow.fn(**common, crawl_phase="detail", detail_run_cap=count)
    end = time.perf_counter()
    cpu_ms = round((time.process_time() - cpu) * 1000, 1)
    event.remove(engine, "before_cursor_execute", query)
    with SessionLocal() as db:
        valid = db.scalar(select(func.count()).select_from(Job).where(
            Job.source_site == site, Job.company_id.is_not(None), Job.title != "",
            Job.description.is_not(None), Job.description != "",
        ))
    data = dict(
        site=site, trial=trial, repeated=repeat, list_calls=stage_calls,
        bytes=stage_calls * len(body), detail_calls=calls - stage_calls,
        mock_serve_ms=round(1000 * fetch_seconds, 3), listing_ms=round(1000 * (middle - started), 1),
        import_ms=round(1000 * (end - middle), 1), cpu_ms=cpu_ms, stage_sql=stage_sql,
        import_sql=statements-stage_sql, cards=first["cards_seen"], unique=first["listings_staged"],
        created=detail["jobs_created"], skipped=detail["jobs_skipped"], failed=detail["jobs_failed"],
        total_valid=valid, rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
    )
    print(json.dumps(data), flush=True)
    assert first["listings_staged"] == count
    assert detail["jobs_failed"] == 0 and calls == stage_calls
    assert valid == (trial + 1) * count
    assert detail["jobs_created"] == (0 if repeat else count)


async def main() -> None:
    logging.disable(logging.WARNING)
    setup_replay()
    for site in ["hkstp", "gov_csb"]:
        for trial in range(3):
            for repeat in (False, True):
                await exercise(site, trial, repeat)


if __name__ == "__main__":
    asyncio.run(main())
