"""Concurrency and terminal drain of index batches for feed-only jobs."""

import asyncio
from threading import Event
from uuid import UUID

import pytest

from app.search.meilisearch_service import BatchedMeilisearchSyncBuffer
from app.workflows import generic_source_flows as flow
from app.workflows.detail_backlog import DetailWorkQueue
from app.workflows.feed_index import FeedIndexWindow


def _items(start, end):
    return [
        {
            "listing_id": str(UUID(int=i)),
            "source_job_id": str(i),
            "payload": {"source_job_id": str(i), "title": "Engineer", "description": "Full job"},
        }
        for i in range(start + 1, end + 1)
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("site", ["hkstp", "gov_csb"])
async def test_delayed_first_commit_preserves_feed_groups_and_overlaps_next_group(monkeypatch, site):
    queue = DetailWorkQueue(53, _items)
    batches = []
    second_group_ready = Event()
    other_items_done = Event()
    unblock_first = Event()
    unblock_index = Event()
    loop = asyncio.get_running_loop()
    first_index = asyncio.Event()
    monkeypatch.setattr(flow.settings, "embedding_backend", "onnx")
    monkeypatch.setattr(flow.settings, "onnx_reuse_indexed_vectors", True)
    monkeypatch.setattr(flow, "_load_detail_backlog_items", lambda *_a, **_kw: queue)

    def ingest(*, detail, sync_buffer, **_):
        i = int(detail.source_job_id)
        if i == 1:
            assert unblock_first.wait(10)
        if i == 26:
            second_group_ready.set()
        sync_buffer.add(UUID(int=i))
        if sync_buffer.pending_count == 24:
            other_items_done.set()
        return {"action": "skipped"}

    def sync(ids, **_):
        batches.append(sorted(UUID(i).int for i in ids))
        if len(batches) == 1:
            loop.call_soon_threadsafe(first_index.set)
            assert unblock_index.wait(10)
        return {"synced_count": len(ids)}

    monkeypatch.setattr(flow, "_ingest_generic_detail", ingest)
    monkeypatch.setattr(flow, "sync_meilisearch_task", sync)
    run = asyncio.create_task(
        flow.generic_source_crawl_flow.fn(
            source_site=site, crawl_phase="detail", concurrency=4, enable_pacing=False,
            pacing=flow.get_polite_pacing(site).model_dump(),
        )
    )
    try:
        assert await asyncio.to_thread(other_items_done.wait, 5)
        assert not second_group_ready.is_set()
        unblock_first.set()
        await asyncio.wait_for(first_index.wait(), timeout=5)
        assert await asyncio.to_thread(second_group_ready.wait, 5)
    finally:
        unblock_first.set()
        unblock_index.set()
        result = await asyncio.wait_for(run, timeout=10)
    assert result["meilisearch_synced"] == result["jobs_skipped"] == 53
    assert result["detail_fetched_count"] == result["jobs_failed"] == 0
    assert batches == [list(range(1, 26)), list(range(26, 51)), [51, 52, 53]]


@pytest.mark.asyncio
@pytest.mark.parametrize("action", ["cancel", "verification"])
async def test_terminal_signal_drains_only_committed_rows_while_next_group_waits(
    monkeypatch, action,
):
    queue = DetailWorkQueue(53, _items)
    drained = []
    others_saved = Event()
    monkeypatch.setattr(flow.settings, "embedding_backend", "onnx")
    monkeypatch.setattr(flow.settings, "onnx_reuse_indexed_vectors", True)
    monkeypatch.setattr(flow, "_load_detail_backlog_items", lambda *_a, **_kw: queue)

    def ingest(*, detail, sync_buffer, **_):
        i = int(detail.source_job_id)
        if i == 1:
            assert others_saved.wait(5)
            if action == "cancel":
                raise flow.CrawlCancellationRequested("operator stopped run")
            raise flow.SourceBlockedError("verification", source_site="gov_csb")
        sync_buffer.add(UUID(int=i))
        if sync_buffer.pending_count == 24:
            others_saved.set()
        return {"action": "created"}

    def sync(ids, **_):
        drained.append(sorted(UUID(i).int for i in ids))
        return {"synced_count": len(ids)}

    monkeypatch.setattr(flow, "_ingest_generic_detail", ingest)
    monkeypatch.setattr(flow, "sync_meilisearch_task", sync)
    run = flow.generic_source_crawl_flow.fn(
        source_site="gov_csb", crawl_phase="detail", concurrency=4, enable_pacing=False,
        pacing=flow.get_polite_pacing("gov_csb").model_dump(),
    )
    if action == "cancel":
        assert (await asyncio.wait_for(run, timeout=10))["status"] == "cancelled"
    else:
        with pytest.raises(flow.ManualActionRequiredError):
            await asyncio.wait_for(run, timeout=10)
    assert drained == [list(range(2, 26))]


@pytest.mark.asyncio
async def test_unconfirmed_index_retry_does_not_consume_new_batch_slots():
    calls = []
    window = FeedIndexWindow()

    def sync(_db, ids):
        window.batch_started()
        calls.append([i.int for i in ids])
        if len(calls) == 1:
            raise OSError("temporary index failure")
        return {"synced_count": len(ids)}

    buffer = BatchedMeilisearchSyncBuffer(
        batch_size=2, sync_fn=sync, manages_own_session=True,
    )
    for value in (1, 2, None, 3, 3, 4, 5):
        await asyncio.wait_for(window.acquire(buffer), timeout=1)
        try:
            if value is not None:
                await asyncio.to_thread(buffer.add, UUID(int=value))
        finally:
            window.release()
    assert buffer.pending_count == 3
    assert await asyncio.to_thread(buffer.flush) == 3
    assert calls == [[1, 2], [3, 4], [1, 2], [5]]
    assert buffer.total_flushed == 5 and buffer.pending_count == 0


@pytest.mark.asyncio
async def test_cancelled_waiter_leaves_next_worker_and_partial_drain_available():
    window = FeedIndexWindow()
    buffer = BatchedMeilisearchSyncBuffer(
        batch_size=2, sync_fn=lambda _db, ids: {"synced_count": len(ids)}, manages_own_session=True,
    )
    buffer.add(UUID(int=1))
    await window.acquire(buffer)
    blocked = asyncio.create_task(window.acquire(buffer))
    await asyncio.sleep(0)
    assert not blocked.done()
    blocked.cancel()
    with pytest.raises(asyncio.CancelledError):
        await blocked
    window.release()
    await asyncio.wait_for(window.acquire(buffer), timeout=1)
    window.release()
    assert buffer.flush() == 1 and buffer.pending_count == 0
