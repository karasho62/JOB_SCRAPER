"""Wave 13I edge-case tests for workflow ingest, listing checkpoint, and detail backlog (Issue #578)."""

from __future__ import annotations

import asyncio
import logging
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel
from sqlalchemy import create_engine
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.crawl_cancellation import CrawlCancellationRequested
from app.database import Base
from app.models.crawl_job import CrawlJob, CrawlJobEvent
from app.models.crawl_job_listing import CrawlJobListing
from app.workflows import detail_backlog
from app.workflows.ingest_service import InvalidIngestPayloadError, JobIngestService
from app.workflows.listing_checkpoint import ListingCheckpoint, load_resume_state


@compiles(PG_UUID, "sqlite")
def _compile_pg_uuid_sqlite(_type: Any, _compiler: Any, **_kwargs: Any) -> str:
    return "CHAR(32)"


def _event_session_factory() -> sessionmaker[Any]:
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(
        engine,
        tables=[CrawlJob.__table__, CrawlJobEvent.__table__, CrawlJobListing.__table__],
    )
    return sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)


class _ContextModel(BaseModel):
    page: int | None = None
    target_index: int = 2
    manual_action_event_sequence: int | None = None


def test_listing_checkpoint_restore_bounds_transitions_and_progress_roundtrip() -> None:
    for bad_state in (
        {"listing_checkpoint": "not-a-mapping"},
        {"listing_checkpoint": {"next_target": 5, "active": {}, "pages_completed": 0, "cards_seen": 0}},
        {"listing_checkpoint": {"next_target": 2, "active": {"2": 1}, "pages_completed": 0, "cards_seen": 0}},
        {"listing_checkpoint": {"next_target": 2, "active": {"0": 4}, "pages_completed": 0, "cards_seen": 0}},
        {"listing_checkpoint": {"next_target": 1, "active": {}, "pages_completed": 4, "cards_seen": 0}},
        {
            "listing_checkpoint": {
                "next_target": 1,
                "active": {},
                "pages_completed": 0,
                "pages_skipped": 2,
                "cards_seen": 0,
            }
        },
    ):
        with pytest.raises(ValueError, match="checkpoint"):
            ListingCheckpoint.restore(bad_state, targets=3, depth=3, concurrency=1)

    # Concurrent legacy manual_action_event_sequence resets cleanly so earlier targets are not skipped.
    concurrent_reset = ListingCheckpoint.restore(
        {"manual_action_event_sequence": 1, "target_index": 2, "page": 2},
        targets=4,
        depth=3,
        concurrency=2,
    )
    assert concurrent_reset == ListingCheckpoint()

    # Out-of-bounds legacy index/page safely falls back to a fresh checkpoint.
    assert (
        ListingCheckpoint.restore({"target_index": 5, "page": 1}, targets=3, depth=3, concurrency=1)
        == ListingCheckpoint()
    )
    assert (
        ListingCheckpoint.restore({"target_index": 1, "page": 9}, targets=3, depth=3, concurrency=1)
        == ListingCheckpoint()
    )

    cp = ListingCheckpoint()
    assert list(cp.remaining(3)) == [0, 1, 2]
    assert cp.claim(0) == 1
    assert cp.claim(1) == 1
    cp.complete_page(0, page=1, cards=12, finished=False)
    assert cp.active[0] == 2
    assert list(cp.remaining(3)) == [0, 1, 2]
    cp.skip_target(1)
    assert cp.pages_skipped == 1
    assert list(cp.remaining(3)) == [0, 2]
    cp.complete_page(0, page=2, cards=8, finished=True)
    assert cp.cards_seen == 20
    assert cp.requests_settled == 3

    saved_inline = cp.save_progress(None, None, "generic", {"seen": {"0": ["j1"]}})
    restored_cp = ListingCheckpoint.restore(
        {"listing_checkpoint": saved_inline}, targets=3, depth=3, concurrency=1
    )
    assert restored_cp == cp
    loaded_inline = restored_cp.load_progress(None, None, "generic", saved_inline)
    assert loaded_inline is not None and loaded_inline["seen"] == {"0": ["j1"]}

    with pytest.raises(ValueError, match="requires a matching crawl job"):
        restored_cp.load_progress(None, uuid4(), "generic", saved_inline)

    factory = _event_session_factory()
    job_id = uuid4()
    with factory() as db, db.begin():
        db.add(
            CrawlJob(
                id=cast(Any, job_id),
                source_site="jobsdb",
                trigger_type="manual",
                status="running",
                request_payload={},
            )
        )
        db.add(
            CrawlJobEvent(
                crawl_job_id=cast(Any, job_id),
                sequence_no=1,
                event_type="crawl.manual_action_required",
                payload={
                    "source_site": "jobsdb",
                    "crawl_phase": "detail",
                    "manual_action": {"resume_context": {"page": 99}},
                },
            )
        )

    # crawl_phase mismatch must be ignored even when source_site matches.
    phase_state = load_resume_state(
        factory,
        job_id,
        _ContextModel(page=None, target_index=2, manual_action_event_sequence=1),
        "jobsdb",
        "listing",
    )
    assert phase_state["target_index"] == 2
    assert phase_state["page"] is None

    db_saved = restored_cp.save_progress(factory, job_id, "linkedin", {"seen": {"0": ["a"]}})
    loaded_db = restored_cp.load_progress(factory, job_id, "linkedin", db_saved)
    assert loaded_db is not None and loaded_db["seen"] == {"0": ["a"]}

    with pytest.raises(ValueError, match="Invalid listing progress sequence"):
        restored_cp.load_progress(factory, job_id, "linkedin", {"linkedin_progress_sequence": 0})

    restored_cp.cards_seen += 1
    with pytest.raises(ValueError, match="does not match this listing checkpoint"):
        restored_cp.load_progress(factory, job_id, "linkedin", db_saved)


def test_detail_work_queue_multi_segment_concurrency_and_progress_resilience(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    segment_calls: list[tuple[int, int]] = []
    total_items = 300

    def _load_segment(start: int, end: int) -> list[dict[str, Any]]:
        segment_calls.append((start, end))
        return [{"idx": i} for i in range(start, end)]

    async def _fast_worker_io(fn: Any, *args: Any, **kwargs: Any) -> Any:
        return fn(*args, **kwargs)

    monkeypatch.setattr(detail_backlog, "run_worker_io", _fast_worker_io)
    queue = detail_backlog.DetailWorkQueue(target_count=total_items, load=_load_segment)

    async def _drain_with_four_workers() -> list[int]:
        collected: list[int] = []

        async def _worker() -> None:
            while (item := await queue.take()) is not None:
                collected.append(int(item["idx"]))
                await asyncio.sleep(0)

        await asyncio.gather(*(_worker() for _ in range(4)))
        return collected

    seen = asyncio.run(_drain_with_four_workers())
    assert sorted(seen) == list(range(total_items))
    assert queue.loaded_count == total_items
    assert segment_calls == [(0, 256), (256, 300)]

    # record_detail_progress resilience: None job, CrawlCancellationRequested, and SQLAlchemyError.
    detail_backlog.record_detail_progress(None, crawl_job_uuid=None, metrics_patch={"a": 1})

    factory = _event_session_factory()
    job_id = uuid4()

    class _CancelRepo:
        def merge_metrics(self, *_args: Any, **_kwargs: Any) -> None:
            raise CrawlCancellationRequested("paused")

    monkeypatch.setattr(detail_backlog, "CrawlJobRepository", lambda: _CancelRepo())
    detail_backlog.record_detail_progress(factory, crawl_job_uuid=job_id, metrics_patch={"a": 1})

    class _DbErrorRepo:
        def merge_metrics(self, *_args: Any, **_kwargs: Any) -> None:
            raise OperationalError("UPDATE", {}, Exception("lock timeout"))

    monkeypatch.setattr(detail_backlog, "CrawlJobRepository", lambda: _DbErrorRepo())
    with caplog.at_level(logging.WARNING):
        detail_backlog.record_detail_progress(factory, crawl_job_uuid=job_id, metrics_patch={"a": 1})
    assert "Crawl progress update failed" in caplog.text
    assert "OperationalError" in caplog.text

    # apply_listing_status early-return on empty IDs and truncation to 1000 chars.
    captured_updates: list[dict[str, Any]] = []

    class _ActiveWorkerRepo:
        @staticmethod
        def lock_active_worker(_db: Any, _jid: UUID) -> SimpleNamespace:
            return SimpleNamespace(id=_jid)

    monkeypatch.setattr(detail_backlog, "CrawlJobRepository", _ActiveWorkerRepo)
    monkeypatch.setattr(
        detail_backlog.CrawlJobListingRepository,
        "update_owned_detail_rows",
        staticmethod(lambda _db, **kw: captured_updates.append(kw["updates"])),
    )

    detail_backlog.apply_listing_status(
        SimpleNamespace(),
        listing_ids=[],
        status="failed",
    )
    assert captured_updates == []

    pub_id = str(uuid4())
    detail_backlog.apply_listing_status(
        SimpleNamespace(),
        listing_ids=[str(uuid4())],
        status="failed",
        crawl_job_uuid=job_id,
        error_message="x" * 1500,
    )
    detail_backlog.apply_listing_status(
        SimpleNamespace(),
        listing_ids=[str(uuid4())],
        status="completed",
        crawl_job_uuid=job_id,
        published_job_id=pub_id,
    )
    assert len(captured_updates[0]["detail_error_message"]) == 1000
    assert captured_updates[1]["detail_error_message"] is None
    assert captured_updates[1]["published_job_id"] == UUID(pub_id)


def test_ingest_service_validation_company_identity_salary_and_datetime_edges() -> None:
    svc = JobIngestService()

    nested_job, cid, lid = svc._extract_canonical_job_payload(
        {"source_site": "ctgoodjobs", "crawl_job_id": "cj-1", "listing_id": "li-1", "job": {"title": "Dev"}}
    )
    assert nested_job == {"title": "Dev", "source_site": "ctgoodjobs"}
    assert cid == "cj-1" and lid == "li-1"

    for bad_payload, expected_reason in (
        ({"source_job_id": "1", "title": "Eng"}, "missing_source_site"),
        ({"source_site": "jobsdb", "title": "Eng"}, "missing_source_job_id"),
        ({"source_site": "jobsdb", "source_job_id": "1"}, "missing_job_content"),
        (
            {
                "source_site": "jobsdb",
                "source_job_id": "1",
                "title": "Eng",
                "raw_data": {"errors": ["missing_job_content"]},
            },
            "missing_job_content",
        ),
    ):
        with pytest.raises(InvalidIngestPayloadError) as exc_info:
            svc._validate_canonical_job(bad_payload)
        assert exc_info.value.reason == expected_reason

    with pytest.raises(InvalidIngestPayloadError, match="Missing source company id"):
        svc._build_company_data({"source_site": "jobsdb", "source_job_id": "1"})

    confidential = svc._build_company_data(
        {"source_site": "jobsdb", "source_job_id": "1", "raw_data": {"company_id": "999"}}
    )
    assert confidential["name"] == "Confidential Employer"
    assert confidential["source_company_id"] == "999"

    agency = svc._build_company_data(
        {
            "source_site": "hays",
            "source_job_id": "h-1",
            "company_name": "Client Override",
            "raw_data": {"company_id": "client-123"},
        }
    )
    assert agency["source_company_id"] == "agency"
    assert agency["name"] == "Hays"

    assert svc._normalize_salary_range("  ") is None
    assert svc._normalize_salary_range({"display": " HKD 40k "}) == "HKD 40k"
    assert svc._normalize_salary_range(123) is None

    fixed_dt = datetime(2026, 12, 18, 8, 0, tzinfo=UTC)
    assert svc._parse_optional_datetime(None) is None
    assert svc._parse_optional_datetime(fixed_dt) == fixed_dt
    assert svc._parse_optional_datetime("2026-12-18T08:00:00+00:00") == fixed_dt
    assert svc._parse_optional_datetime("not-a-date") is None
