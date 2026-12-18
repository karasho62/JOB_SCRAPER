"""Unit tests for Wave 8AE workflow orchestration helpers and edge cases."""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any, cast
from uuid import uuid4

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.crawl_control.errors import DispatchPlanStaleError
from app.database import Base
from app.models.crawl_job import CrawlJob, CrawlJobEvent
from app.workflows import detail_backlog
from app.workflows.generic_listing_progress import (
    STALLED_CONSECUTIVE_PAGES,
    GenericListingProgress,
)
from app.workflows.ingest_service import _strip_nul_bytes, _truncate_column_text
from app.workflows.listing_checkpoint import (
    ListingCheckpoint,
    _active_pages,
    _checkpoint_int,
    load_resume_state,
)
from app.workflows.schedule_sync import compute_next_run_at, validate_cron_expression


def _crawl_event_session_factory() -> sessionmaker[Any]:
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(engine, tables=[CrawlJob.__table__, CrawlJobEvent.__table__])
    return sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)


def test_strip_nul_bytes_and_truncate_column_text_edge_cases() -> None:
    nested = {
        "a\x00key": ["val\x001", ("tuple\x002", 42, None)],
        "clean": True,
    }
    assert _strip_nul_bytes(nested) == {
        "akey": ["val1", ("tuple2", 42, None)],
        "clean": True,
    }
    assert _truncate_column_text(None, 10) is None
    assert _truncate_column_text("\x00 \x00 ", 10) is None
    assert _truncate_column_text("  abc \x00def  ", 7) == "abc def"
    assert _truncate_column_text("alpha beta   gamma", 11) == "alpha beta"


def test_detail_work_queue_poisons_remaining_offset_when_segment_load_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[tuple[int, int]] = []

    def failing_load(start: int, end: int) -> list[dict[str, Any]]:
        calls.append((start, end))
        raise RuntimeError("segment read failed")

    async def _fast_worker_io(fn: Any, *args: Any, **kwargs: Any) -> Any:
        return fn(*args, **kwargs)

    monkeypatch.setattr(detail_backlog, "run_worker_io", _fast_worker_io)
    queue = detail_backlog.DetailWorkQueue(target_count=4, load=failing_load)

    with pytest.raises(RuntimeError, match="segment read failed"):
        asyncio.run(queue.take())

    # Sibling workers waiting after a failed segment load must drain immediately.
    assert asyncio.run(queue.take()) is None
    assert len(calls) == 1


def test_frozen_detail_queue_rejects_mismatched_plan_source_or_crawl_job() -> None:
    job_id = uuid4()
    other_job_id = uuid4()
    factory = _crawl_event_session_factory()

    with pytest.raises(DispatchPlanStaleError):
        detail_backlog.frozen_detail_queue(
            factory,
            source_site="linkedin",
            plan=SimpleNamespace(source_site="jobsdb", crawl_job_id=job_id),
            crawl_job_uuid=job_id,
            to_item=lambda row, ids: {"id": row.id, "ids": ids},
        )

    with pytest.raises(DispatchPlanStaleError):
        detail_backlog.frozen_detail_queue(
            factory,
            source_site="linkedin",
            plan=SimpleNamespace(source_site="linkedin", crawl_job_id=other_job_id),
            crawl_job_uuid=job_id,
            to_item=lambda row, ids: {"id": row.id, "ids": ids},
        )


def test_listing_checkpoint_guards_invalid_counts_and_keys() -> None:
    assert _checkpoint_int(0) == 0
    for invalid in (True, False, -1, 1.5, "1", 2**63):
        with pytest.raises(ValueError, match="Invalid listing checkpoint count"):
            _checkpoint_int(invalid)

    for bad_key in ("01", "-1", "abc"):
        with pytest.raises(ValueError, match="Invalid target index"):
            _active_pages({bad_key: 1})

    with pytest.raises(ValueError, match="Duplicate target index"):
        _active_pages({0: 1, "0": 2})

    assert _active_pages({"2": 4}) == {2: 4}


def test_load_resume_state_ignores_mismatched_events_and_filters_unsafe_fields() -> None:
    factory = _crawl_event_session_factory()
    job_id = uuid4()
    with factory() as db, db.begin():
        db.add(
            CrawlJob(
                id=cast(Any, job_id),
                source_site="jobsdb",
                trigger_type="manual",
                status="manual_action_required",
                request_payload={},
            )
        )
        db.add(
            CrawlJobEvent(
                crawl_job_id=cast(Any, job_id),
                sequence_no=1,
                event_type="crawl.manual_action_required",
                payload={
                    "source_site": "ctgoodjobs",
                    "crawl_phase": "listing",
                    "manual_action": {"resume_context": {"page": 9}},
                },
            )
        )
        db.add(
            CrawlJobEvent(
                crawl_job_id=cast(Any, job_id),
                sequence_no=2,
                event_type="crawl.manual_action_required",
                payload={
                    "source_site": "jobsdb",
                    "crawl_phase": "listing",
                    "manual_action": {
                        "resume_context": {
                            "page": 5,
                            "target_index": 3,
                            "browser_profile_path": "/tmp/stale-profile",
                            "strategy": "legacy",
                        }
                    },
                },
            )
        )

    mismatched = load_resume_state(
        factory,
        job_id,
        {"manual_action_event_sequence": 1, "page": None},
        "jobsdb",
        "listing",
    )
    assert mismatched["page"] is None

    loaded = load_resume_state(
        factory,
        job_id,
        {"manual_action_event_sequence": 2, "target_index": 1, "page": None},
        "jobsdb",
        "listing",
    )
    assert loaded["target_index"] == 1
    assert loaded["page"] == 5
    assert "browser_profile_path" not in loaded
    assert "strategy" not in loaded


def test_generic_listing_progress_stall_threshold_and_restore_validation() -> None:
    progress = GenericListingProgress()
    assert progress.settle(0, {"a", "b"}, has_more=True) is False
    assert progress.settle(0, {"a"}, has_more=True) is False
    assert progress.settle(0, {"b"}, has_more=True) is False
    assert STALLED_CONSECUTIVE_PAGES == 3
    assert progress.settle(0, {"a", "b"}, has_more=True) is True
    assert progress.stalled == [0]

    # A newly discovered ID resets the consecutive-stall streak for another target.
    assert progress.settle(1, {"x"}, has_more=True) is False
    assert progress.settle(1, {"x"}, has_more=True) is False
    assert progress.settle(1, {"x", "y"}, has_more=True) is False
    assert progress.streaks[1] == 0

    checkpoint = ListingCheckpoint(next_target=1, active={0: 2}, pages_completed=1, cards_seen=1)
    progress_with_more_ids = GenericListingProgress(seen={0: {"a", "b"}}, streaks={0: 1})
    saved = progress_with_more_ids.save(None, None, checkpoint, "jobsdb")
    with pytest.raises(ValueError, match="Generic listing progress does not match"):
        GenericListingProgress.restore(None, None, checkpoint, "jobsdb", saved)

    with pytest.raises(ValueError, match="Generic listing progress does not match"):
        GenericListingProgress.restore(None, None, checkpoint, "ctgoodjobs", saved)


def test_schedule_sync_cron_and_timezone_validation() -> None:
    tz = validate_cron_expression("15 9 * * *", "Asia/Hong_Kong")
    assert tz.key == "Asia/Hong_Kong"

    for bad_cron in ("* * * *", "* * * * * *", "61 0 * * *"):
        with pytest.raises(ValueError):
            validate_cron_expression(bad_cron, "UTC")

    for bad_tz in ("", "Mars/Olympus"):
        with pytest.raises(ValueError, match="Invalid timezone"):
            validate_cron_expression("0 8 * * *", bad_tz)

    naive_utc = datetime(2026, 12, 18, 0, 30, 0)
    next_run = compute_next_run_at("0 9 * * *", "Asia/Hong_Kong", now=naive_utc)
    assert next_run == datetime(2026, 12, 18, 9, 0, 0, tzinfo=tz)
    assert next_run.astimezone(timezone.utc) == datetime(2026, 12, 18, 1, 0, 0, tzinfo=timezone.utc)
