"""Recovery segments for generic and LinkedIn workers never retain an open reader."""

import asyncio
from dataclasses import replace
import threading
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, event
from sqlalchemy.orm import sessionmaker

from app.crawl_control.detail_runtime import (
    DetailRuntimePlan,
    DetailRuntimeTarget,
    detail_row_eligibility_fingerprint,
    detail_row_runtime_identity_fingerprint,
)
from app.crawl_control.errors import DispatchPlanStaleError
from app.models import CrawlJob, CrawlJobExecution, CrawlJobListing
from app.utils.time import utc_now
from app.workflows import detail_backlog, generic_source_flows, linkedin_flows


@pytest.fixture
def factory(tmp_path, monkeypatch):
    engine = create_engine(
        f"sqlite:///{tmp_path / 'details.sqlite'}", pool_size=1, max_overflow=0, pool_timeout=0.25,
    )
    for model in (CrawlJob, CrawlJobExecution, CrawlJobListing):
        model.__table__.create(engine)
    monkeypatch.setattr(detail_backlog, "_DETAIL_SEGMENT_SIZE", 2)
    try:
        yield sessionmaker(engine, autoflush=False)
    finally:
        engine.dispose()


def _plan(factory, source):
    run_id, batch_id = uuid4(), uuid4()
    with factory.begin() as db:
        db.add(CrawlJob(id=run_id, source_site=source, request_payload={}, trigger_type="manual", status="running"))
        rows = []
        for index in range(8):
            row = CrawlJobListing(
                crawl_job_id=batch_id, source_site=source, source_job_id=str(index),
                source_url=f"https://example.invalid/{index}", listing_rank=index + 1,
                listing_payload={"title": f"Job {index}", "country_code": "SG"},
                detail_payload={"previous": "x" * 1024},
                detail_status="completed" if index in (2, 3) else "pending",
            )
            db.add(row)
            rows.append(row)
        db.flush()
        db.expire_all()
        targets = tuple(
            DetailRuntimeTarget(
                source_job_id=row.source_job_id, selection_order=index + 1, listing_ids=(row.id,),
                eligibility_statuses=(row.detail_status,),
                eligibility_fingerprints=(detail_row_eligibility_fingerprint(row),),
                runtime_identity_fingerprints=(detail_row_runtime_identity_fingerprint(row),),
            )
            for index, row in enumerate(rows)
        )
    return DetailRuntimePlan(
        crawl_job_id=run_id, dispatch_plan_id=uuid4(), dispatch_plan_fingerprint="a" * 64,
        source_site=source, crawl_mode="headless", backlog_scope_kind="source_backlog",
        source_listing_crawl_job_id=None, classification_ids=(), snapshot_cutoff_at=utc_now(),
        eligible_target_count=8, selected_target_count=8, selected_row_count=8,
        complete_run_cap=8, membership_fingerprint="b" * 64, targets=targets,
    )


def _queue(factory, plan, *, standalone=False):
    authority = None if standalone else plan
    if plan.source_site == "linkedin":
        return linkedin_flows._linkedin_detail_candidates(
            factory, plan.crawl_job_id, authority, {"source_job_id": "6"},
        )
    return generic_source_flows._load_detail_backlog_items(
        factory, source_site=plan.source_site, detail_runtime_plan=authority,
        detail_run_cap=5, crawl_job_uuid=plan.crawl_job_id,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("source", ["hkstp", "linkedin"])
async def test_concurrent_workers_drain_segments_once_without_holding_connections(factory, source):
    plan = _plan(factory, source)
    engine = factory.kw["bind"]
    reads = []

    def capture(_conn, _cursor, sql, _params, *_args):
        if "FROM crawl_job_listings" in sql:
            reads.append((sql, threading.get_ident()))

    event.listen(engine, "before_cursor_execute", capture)
    work = _queue(factory, plan)
    assert not reads
    first = await work.take()
    assert first["source_job_id"] == "0"
    assert len(reads) == 1
    assert engine.pool.checkedout() == 0
    assert work.loaded_count == 2
    rest = await asyncio.gather(*(work.take() for _ in range(12)))
    assert [x["source_job_id"] for x in rest if x] == ["1", "4", "5", "6", "7"]
    assert work.loaded_count == 6 and work.target_count == 8
    assert engine.pool.checkedout() == 0
    assert len(reads) == 4
    assert all("detail_payload" not in sql and tid != threading.get_ident() for sql, tid in reads)


@pytest.mark.asyncio
@pytest.mark.parametrize("source", ["hkstp", "linkedin"])
@pytest.mark.parametrize("change", ["inputs", "missing", "owner"])
async def test_late_change_stops_next_segment_before_request(factory, source, change):
    plan = _plan(factory, source)
    work = _queue(factory, plan)
    for expected in ("0", "1"):
        assert (await work.take())["source_job_id"] == expected
    with factory.begin() as db:
        member = db.get(CrawlJobListing, plan.targets[5].listing_ids[0])
        if change == "inputs":
            member.listing_payload = {"title": "Replaced after initial requests"}
        elif change == "missing":
            db.delete(member)
        else:
            member.detail_status = "running"
            member.last_detail_crawl_job_id = uuid4()
    results = await asyncio.gather(*(work.take() for _ in range(3)), return_exceptions=True)
    assert isinstance(results[0], DispatchPlanStaleError)
    assert results[1:] == [None, None]
    assert work.loaded_count == 2
    assert factory.kw["bind"].pool.checkedout() == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("source", ["hkstp", "linkedin"])
async def test_standalone_backlog_does_not_expand_or_shift_when_eligibility_changes(factory, source):
    plan = _plan(factory, source)
    work = _queue(factory, plan, standalone=True)
    first = (await work.take())["source_job_id"]
    assert first == ("6" if source == "linkedin" else "0")
    with factory.begin() as db:
        db.get(CrawlJobListing, plan.targets[2].listing_ids[0]).detail_status = "pending"
        db.get(CrawlJobListing, plan.targets[5].listing_ids[0]).detail_status = "completed"
    remaining = []
    while item := await work.take():
        remaining.append(item["source_job_id"])
    assert remaining == (["0", "1", "4", "7"] if source == "linkedin" else ["1", "4", "6"])


@pytest.mark.asyncio
async def test_cancel_during_segment_load_joins_reader_and_stops_waiters(factory, monkeypatch):
    from app.repositories.crawl_job_listing_repository import CrawlJobListingRepository

    entered, release = threading.Event(), threading.Event()
    load = CrawlJobListingRepository.list_by_ids

    def blocking_read(self, db, **kwargs):
        rows = load(self, db, **kwargs)
        entered.set()
        assert release.wait(5)
        return rows

    monkeypatch.setattr(CrawlJobListingRepository, "list_by_ids", blocking_read)
    plan = _plan(factory, "hkstp")
    work = _queue(factory, replace(plan, complete_run_cap=100))
    worker = asyncio.create_task(work.take())
    assert await asyncio.to_thread(entered.wait, 3)
    waiting = asyncio.create_task(work.take())
    worker.cancel()
    await asyncio.sleep(0)
    worker.cancel()
    assert not worker.done()
    release.set()
    with pytest.raises(asyncio.CancelledError):
        await worker
    assert await waiting is None
    assert factory.kw["bind"].pool.checkedout() == 0

@pytest.mark.parametrize("source", ["linkedin", "hkstp"])
async def test_normalized_id_matches_frozen_siblings_but_raw_edits_still_fail(factory, source):
    plan = _plan(factory, source)
    first, second = plan.targets[:2]
    ids = (*first.listing_ids, *second.listing_ids)
    with factory.begin() as db:
        rows = [db.get(CrawlJobListing, lid) for lid in ids]
        rows[0].source_job_id = "\u3000123\t"
        rows[0].listing_payload = {"source_job_id": "\t123 "}
        rows[1].source_job_id = "123"
        db.flush()
        db.expire_all()
        target = replace(
            first, source_job_id="123", listing_ids=ids,
            eligibility_statuses=tuple(row.detail_status for row in rows),
            eligibility_fingerprints=tuple(detail_row_eligibility_fingerprint(row) for row in rows),
            runtime_identity_fingerprints=tuple(
                detail_row_runtime_identity_fingerprint(row) for row in rows
            ),
        )
    plan = replace(plan, targets=(target,), selected_target_count=1, selected_row_count=2)
    queue = _queue(factory, plan)
    item = await queue.take()
    assert item["source_job_id"] == "123"
    assert tuple(item["listing_ids"]) == tuple(map(str, ids))
    if source == "hkstp":
        assert item["payload"]["source_job_id"] == "123"
    assert await queue.take() is None
    with factory.begin() as db:
        db.get(CrawlJobListing, ids[0]).source_job_id = "123 "
    with pytest.raises(DispatchPlanStaleError, match="inputs changed"):
        await _queue(factory, plan).take()
