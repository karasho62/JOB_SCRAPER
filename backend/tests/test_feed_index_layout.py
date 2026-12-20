"""Moving HKSTP listing ranks must not reshuffle intact encoder calls."""

import asyncio
from dataclasses import replace
from itertools import batched
import os
from uuid import UUID, uuid4

import pytest
from sqlalchemy import create_engine, inspect, select
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker

from app.crawl_control.detail_runtime import (
    DetailRuntimePlan, DetailRuntimeTarget,
    detail_row_eligibility_fingerprint, detail_row_runtime_identity_fingerprint,
)
from app.database import Base
from app.models import CrawlJob, CrawlJobExecution, CrawlJobListing, Job
from app.utils.time import utc_now
from app.workflows import feed_index, generic_source_flows as flow
from app.workflows.detail_backlog import DetailWorkQueue
from tests.db_test_helpers import bootstrap_database

KEYS = tuple(str(i) for i in range(1, 79))
MOVED = KEYS[1:52] + KEYS[:1] + KEYS[52:-1]


def _plan(keys):
    return DetailRuntimePlan(
        crawl_job_id=uuid4(), dispatch_plan_id=uuid4(), dispatch_plan_fingerprint="a" * 64,
        source_site="hkstp", crawl_mode="headless", backlog_scope_kind="listing_batch",
        source_listing_crawl_job_id=uuid4(), classification_ids=(), snapshot_cutoff_at=utc_now(),
        eligible_target_count=len(keys), selected_target_count=len(keys), selected_row_count=len(keys),
        complete_run_cap=len(keys), membership_fingerprint="b" * 64,
        targets=tuple(
            DetailRuntimeTarget(key, i, (uuid4(),), ("pending",), ("a" * 64,), ("b" * 64,))
            for i, key in enumerate(keys, 1)
        ),
    )


@pytest.fixture
def factory(tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path / 'feed.sqlite'}")
    for model in (CrawlJob, CrawlJobExecution, CrawlJobListing):
        model.__table__.create(engine)
    try:
        yield sessionmaker(engine, autoflush=False)
    finally:
        engine.dispose()


def _save(factory, plan, hint):
    with factory.begin() as db:
        db.add(CrawlJob(
            id=plan.crawl_job_id, source_site=plan.source_site, request_payload={"crawl_phase": "detail"},
            status="completed", completed_at=utc_now(), trigger_type="manual", metrics=hint,
        ))
        for target in plan.targets:
            db.add(CrawlJobListing(
                id=target.listing_ids[0], crawl_job_id=plan.source_listing_crawl_job_id,
                source_site=plan.source_site, source_job_id=target.source_job_id,
                source_url="https://example.invalid", listing_payload={}, detail_status="completed",
                last_detail_crawl_job_id=plan.crawl_job_id, published_job_id=uuid4(),
            ))


@pytest.mark.parametrize("corruption", ["digest", "count", "duplicate", "bool", "site", "incomplete"])
def test_invalid_hint_falls_back_to_current_order(factory, corruption):
    plan = _plan(KEYS)
    hint = feed_index._layout(KEYS, (), 25).metrics()
    record = hint[feed_index._LAYOUT]
    if corruption == "digest":
        record["digest"] = "x"
    elif corruption == "count":
        record["order"].pop()
    elif corruption == "bool":
        record["order"][0] = False
    elif corruption == "duplicate":
        record["order"][0] = record["order"][1]
    elif corruption == "site":
        plan = replace(plan, source_site="gov_csb")
    _save(factory, plan, hint)
    if corruption == "incomplete":
        with factory.begin() as db:
            db.get(CrawlJobListing, plan.targets[0].listing_ids[0]).detail_status = "failed"
    layout = feed_index.feed_index_layout(factory, _plan(MOVED), 25)
    assert layout.order == MOVED and not layout.positions


def test_only_fresh_complete_small_feeds_and_bounded_movements():
    plan = _plan(MOVED)
    for unsupported in (
        replace(plan, resume_context=object()), replace(plan, eligible_target_count=len(MOVED)+1),
        replace(plan, source_site="gov_csb"), replace(plan, source_listing_crawl_job_id=None),
        _plan(KEYS[:25]), _plan(KEYS + KEYS), _plan(KEYS * 3),
        replace(plan, targets=(replace(plan.targets[0], eligibility_statuses=("failed",)), *plan.targets[1:])),
    ):
        assert feed_index.feed_index_layout(None, unsupported, 25) is None
    assert not feed_index._layout(KEYS[1:] + KEYS[:1], KEYS, 25).positions
    # A missing row in the middle does not poison the other intact groups.
    changed = KEYS[:26] + KEYS[27:] + ("new",)
    layout = feed_index._layout(changed, KEYS, 25)
    assert layout.order == KEYS[:25] + KEYS[50:75] + KEYS[25:26] + KEYS[27:50] + KEYS[75:] + ("new",)


@pytest.mark.asyncio
@pytest.mark.parametrize("stop", [None, "cancel", "verification", "unconfirmed"])
async def test_group_only_index_ids_and_drain_partial_buffers(factory, monkeypatch, stop):
    _save(factory, _plan(KEYS), feed_index._layout(KEYS, (), 25).metrics())
    plan = _plan(MOVED)
    submitted = []
    seen = []
    saved = {}
    committed = []
    monkeypatch.setattr(flow.settings, "embedding_backend", "onnx")
    monkeypatch.setattr(flow.settings, "onnx_reuse_indexed_vectors", True)

    def page(start, end):
        return [dict(listing_id=str(uuid4()), source_job_id=k, payload={
            "source_job_id": k, "title": "Engineer", "description": "Full job",
        }) for k in MOVED[start:end]]

    queue = DetailWorkQueue(len(MOVED), page)
    take = queue.take

    async def read():
        item = await take()
        if item:
            seen.append(item["source_job_id"])
        return item

    def ingest(*, detail, sync_buffer, **_):
        key = detail.source_job_id
        if key == "32":
            if stop == "cancel":
                raise flow.CrawlCancellationRequested("operator requested stop")
            if stop == "verification":
                raise flow.SourceBlockedError("verification", source_site="hkstp")
        committed.append(int(key))
        sync_buffer.add(UUID(int=int(key)))
        return {"action": "skipped"}

    def sync(ids, **_):
        submitted.append({UUID(k).int for k in ids})
        return {"synced_count": 0 if stop == "unconfirmed" else len(ids)}

    monkeypatch.setattr(queue, "take", read)
    monkeypatch.setattr(flow, "_load_detail_backlog_items", lambda *_a, **_kw: queue)
    monkeypatch.setattr(flow, "_ingest_generic_detail", ingest)
    monkeypatch.setattr(flow, "sync_meilisearch_task", sync)
    monkeypatch.setattr(flow, "record_detail_progress", lambda *a, **kw: saved.update(kw["metrics_patch"]))
    monkeypatch.setattr(flow, "detail_snapshot_metrics_for_plan", lambda *_: {})
    task = flow.generic_source_crawl_flow.fn(
        source_site="hkstp", crawl_phase="detail", session_factory=factory, concurrency=4,
        crawl_job_id=str(plan.crawl_job_id), detail_runtime_plan=plan, enable_pacing=False,
        pacing=flow.get_polite_pacing("hkstp").model_dump(),
    )
    if stop == "verification":
        with pytest.raises(flow.ManualActionRequiredError):
            await asyncio.wait_for(task, 10)
    else:
        result = await asyncio.wait_for(task, 10)
        assert result["status"] == ("cancelled" if stop == "cancel" else "completed")
        assert feed_index._LAYOUT not in result
    assert tuple(seen) == MOVED[:len(seen)]
    assert {i for group in submitted for i in group} == set(committed)
    if stop:
        assert feed_index._LAYOUT not in saved
        if stop == "unconfirmed":
            assert saved["meilisearch_synced"] == 0 and len(submitted) == 7
        else:
            assert 32 not in committed
    else:
        assert len(committed) == len(seen) == len(MOVED)
        assert sorted(map(sorted, submitted)) == list(map(list, batched(range(1, 78), 25)))
        _save(factory, plan, saved)
        again = feed_index.feed_index_layout(factory, _plan(tuple(reversed(MOVED))), 25)
        assert again.order[:75] == KEYS[:75]
        assert set(again.order) == set(MOVED)
    assert factory.kw["bind"].pool.checkedout() == 0


@pytest.mark.integration
@pytest.mark.asyncio
async def test_postgres_frozen_feed_preserves_groups_after_a_restart(monkeypatch):
    url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not url:
        pytest.skip("requires isolated PostgreSQL")
    assert (make_url(url).database or "").endswith("_test")
    engine = create_engine(url)
    assert not inspect(engine).get_table_names()
    new_session = sessionmaker(engine, autoflush=False)
    bootstrap_database(db_engine=engine)
    batches = []

    def sync(ids, **_):
        with new_session() as db:
            keys = db.scalars(select(Job.source_job_id).where(Job.id.in_([UUID(k) for k in ids])))
            batches.append(sorted(int(k) for k in keys))
        return {"synced_count": len(ids)}

    monkeypatch.setattr(flow.settings, "embedding_backend", "onnx")
    monkeypatch.setattr(flow.settings, "onnx_reuse_indexed_vectors", True)
    monkeypatch.setattr(flow, "sync_meilisearch_task", sync)
    try:
        for i, keys in enumerate((KEYS[:28], KEYS[1:27] + KEYS[:1], tuple(reversed(KEYS[:27])))):
            batches.clear()
            plan = _plan(keys)
            with new_session.begin() as db:
                db.add(CrawlJob(
                    id=plan.crawl_job_id, source_site="hkstp", trigger_type="manual",
                    request_payload={"crawl_phase": "detail"}, status="running",
                ))
                rows = []
                for target in plan.targets:
                    key = target.source_job_id
                    row = CrawlJobListing(
                        id=target.listing_ids[0], crawl_job_id=plan.source_listing_crawl_job_id,
                        source_site="hkstp", source_job_id=key, source_url=f"https://example.invalid/{key}",
                        listing_rank=target.selection_order, listing_payload={
                            "source_job_id": key, "title": f"Engineer {key}", "description": "Full job duties",
                            "company_name": f"Tenant {key}", "has_full_detail": True,
                        },
                    )
                    db.add(row)
                    rows.append(row)
                db.flush()
                db.expire_all()
                plan = replace(plan, targets=tuple(
                    replace(t, eligibility_fingerprints=(detail_row_eligibility_fingerprint(row),),
                            runtime_identity_fingerprints=(detail_row_runtime_identity_fingerprint(row),))
                    for t, row in zip(plan.targets, rows, strict=True)
                ))
            result = await flow.generic_source_crawl_flow.fn(
                source_site="hkstp", crawl_phase="detail", session_factory=new_session, concurrency=4,
                crawl_job_id=str(plan.crawl_job_id), detail_runtime_plan=plan, enable_pacing=False,
                pacing=flow.get_polite_pacing("hkstp").model_dump(),
            )
            assert result["detail_run_completed"] == result["meilisearch_synced"] == len(keys)
            assert result["jobs_created"] == (0 if i else 28)
            assert result["detail_fetched_count"] == result["jobs_failed"] == 0
            assert sorted(batches) == [list(range(1, 26)), list(range(26, len(keys) + 1))]
            with new_session.begin() as db:
                job = db.get(CrawlJob, plan.crawl_job_id)
                assert feed_index._LAYOUT in job.metrics
                job.status, job.completed_at = "completed", utc_now()
            assert engine.pool.checkedout() == 0
            engine.dispose()
    finally:
        Base.metadata.drop_all(engine)
        engine.dispose()
