"""Wave 19A regression tests for BatchedMeilisearchSyncBuffer, partial-flush recovery, and sync guards (Refs #652)."""

from __future__ import annotations

from asyncio import CancelledError
from collections.abc import Callable
from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID, uuid4

import pytest

from app.search import meilisearch_service as search_mod
from app.search.meilisearch_service import (
    BatchedMeilisearchSyncBuffer,
    _finish_search_sync,
    delete_job_id_best_effort,
)


def test_sync_buffer_rejects_bool_and_non_finite_batch_size() -> None:
    for bad_size in (True, False, 1.5, float("nan"), float("inf")):
        with pytest.raises(ValueError, match="batch_size"):
            BatchedMeilisearchSyncBuffer(batch_size=cast(Any, bad_size))


def test_sync_buffer_empty_batch_short_circuits_and_guards_malformed_outcomes() -> None:
    calls: list[list[UUID]] = []

    def _recording(_db: Any, batch: Any) -> dict[str, Any]:
        calls.append(list(batch))
        return {"indexed": len(batch), "deleted": 0}

    buf = BatchedMeilisearchSyncBuffer(batch_size=2, sync_fn=_recording, manages_own_session=True)
    assert buf._flush_batch([]) == 0
    assert buf.flush_calls == 0
    assert calls == []

    # Scalar string synced_ids, bool synced_count, and invalid indexed string must not confirm items.
    def _make_sync(payload: dict[str, Any]) -> Callable[[Any, Any], dict[str, Any]]:
        def _sync(_db: Any, _batch: Any) -> dict[str, Any]:
            return payload

        return _sync

    for bad_outcome in (
        {"synced_ids": "0123456789abcdef"},
        {"synced_count": True},
        {"indexed": "corrupt", "deleted": 0},
    ):
        uid = uuid4()
        buf_case = BatchedMeilisearchSyncBuffer(
            batch_size=1,
            sync_fn=_make_sync(bad_outcome),
            manages_own_session=True,
        )
        assert buf_case.add(uid) == 0
        assert buf_case.total_flushed == 0
        assert buf_case.pending_count == 1
        assert buf_case.flush_calls == 1


def test_sync_buffer_restores_interrupted_and_remaining_batches_on_base_exception() -> None:
    ids = [uuid4() for _ in range(5)]
    attempted: list[list[UUID]] = []

    def _interrupt_second(_db: Any, batch: Any) -> dict[str, Any]:
        attempted.append(list(batch))
        if len(attempted) == 2:
            raise CancelledError("pool cancelled mid-flush")
        return {"indexed": len(batch), "deleted": 0}

    buf = BatchedMeilisearchSyncBuffer(
        batch_size=2,
        sync_fn=_interrupt_second,
        manages_own_session=True,
    )
    # Seed 5 items directly into _pending so flush() processes 3 batches ([0:2], [2:4], [4:5]).
    with buf._lock:
        for uid in ids:
            buf._pending[uid] = None

    with pytest.raises(CancelledError):
        buf.flush()

    assert buf.total_flushed == 2
    assert buf.pending_count == 3
    with buf._lock:
        assert list(buf._retry) == ids[2:]

    # Recovery flush sends only the 3 remaining IDs without duplicating ids[0:2].
    recovered: list[list[UUID]] = []

    def _succeed(_db: Any, batch: Any) -> dict[str, Any]:
        recovered.append(list(batch))
        return {"indexed": len(batch), "deleted": 0}

    buf._sync_fn = _succeed
    assert buf.flush() == 3
    assert buf.pending_count == 0
    assert buf.total_flushed == 5
    assert [uid for batch in recovered for uid in batch] == ids[2:]


def test_delete_job_id_best_effort_short_circuits_blank_and_finish_sync_catches_value_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    delete_calls: list[str] = []
    mock_svc = SimpleNamespace(delete_job_id=lambda jid, wait=False: delete_calls.append(jid))

    assert delete_job_id_best_effort("", service=cast(Any, mock_svc)) is False
    assert delete_job_id_best_effort("   ", service=cast(Any, mock_svc)) is False
    assert delete_job_id_best_effort(cast(Any, None), service=cast(Any, mock_svc)) is False
    assert delete_calls == []

    class _DummyTx:
        parent: Any = None

    tx = _DummyTx()
    job_id = uuid4()
    fake_db = SimpleNamespace(
        info={
            search_mod._POST_COMMIT_READY_KEY: tx,
            search_mod._POST_COMMIT_JOB_IDS_KEY: {tx: {job_id: None}},
        }
    )
    monkeypatch.setattr(
        search_mod,
        "get_meilisearch_service",
        lambda: (_ for _ in ()).throw(ValueError("invalid MEILISEARCH_URL")),
    )
    _finish_search_sync(cast(Any, fake_db), cast(Any, tx))
    assert search_mod._POST_COMMIT_READY_KEY not in fake_db.info
