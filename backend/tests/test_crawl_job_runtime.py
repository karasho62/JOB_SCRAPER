from __future__ import annotations

from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any, cast
from uuid import uuid4

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.database import Base
from app.models.crawl_job import CrawlJob
from app.models.crawl_job_listing import CrawlJobListing
from app.repositories.crawl_job_listing_repository import CrawlJobListingRepository
from app.repositories.crawl_job_repository import CrawlJobRepository
from app.repositories.job_repository import JobRepository
from app.services.crawl_cancellation_token import CrawlCancellationToken
from app.services.crawl_job_cancellation_service import CrawlJobCancellationService
from app.services.crawl_job_dispatch_service import CrawlJobDispatchService
from app.services.crawl_job_runtime import CrawlJobRuntime
from app.services.crawl_runtime.detail_executor import CrawlDetailExecutor
from app.services.crawl_runtime.progress_reporter import CrawlProgressReporter


class _Db:
    def commit(self) -> None:
        return None

    def refresh(self, _row) -> None:
        return None

    def expire_all(self) -> None:
        return None


class _CrawlRepository:
    def __init__(self, job) -> None:
        self.job = job
        self.events: list[dict] = []

    def get_crawl_job_by_id_for_update(self, _db, _crawl_job_id):
        return self.job

    def get_crawl_job_by_id(self, _db, _crawl_job_id):
        return self.job

    def append_event(self, _db, **kwargs) -> None:
        self.events.append(kwargs)

    def record_runtime_event(self, _db, **kwargs):
        self.events.append(kwargs)
        return self.job


class _ExecutionRepository:
    @staticmethod
    def live_worker_jobs(_db, _ids, **_kwargs):
        return set()

    @staticmethod
    def get_latest_active_for_job(_db, _crawl_job_id, *, for_update=False):
        return None


class _CancellationService:
    @staticmethod
    def release_running_detail_rows(_db, **_kwargs):
        return []


class _PrefectOrchestrator:
    def __init__(self) -> None:
        self.cancel_requests = 0

    def cancel_flow_run(self, _flow_run_id, *, message: str = "") -> bool:
        self.cancel_requests += 1
        return False


def _service(job):
    repository = _CrawlRepository(job)
    orchestrator = _PrefectOrchestrator()
    service = CrawlJobDispatchService(
        crawl_job_repository=repository,
        prefect_orchestrator=orchestrator,
        cancellation_service=_CancellationService(),
    )
    service.execution_repository = _ExecutionRepository()
    return service, repository, orchestrator


def test_queued_cancel_without_execution_is_acknowledged_immediately() -> None:
    job = SimpleNamespace(
        id="job-id",
        status="queued",
        trigger_type="manual",
        schedule_id=None,
        completed_at=None,
        error_message=None,
        source_site="jobsdb",
        metrics=None,
        request_payload={"crawl_phase": "detail", "crawl_mode": "headed"},
    )
    service, repository, orchestrator = _service(job)

    result = service.cancel_crawl_job(_Db(), crawl_job_id=job.id)

    assert result.status == "cancelled"
    assert orchestrator.cancel_requests == 1
    assert [event["event_type"] for event in repository.events] == [
        "crawl.cancel_requested",
        "crawl.cancelled",
    ]


def test_repeated_cancel_recovers_cancelling_job_without_execution() -> None:
    job = SimpleNamespace(
        id="job-id",
        status="cancelling",
        trigger_type="manual",
        schedule_id=None,
        source_site="jobsdb",
        metrics=None,
        request_payload={"crawl_phase": "detail"},
        error_message="operator cancelled",
    )
    service, repository, orchestrator = _service(job)

    result = service.cancel_crawl_job(_Db(), crawl_job_id=job.id)

    assert result.status == "cancelled"
    assert orchestrator.cancel_requests == 1
    assert [event["event_type"] for event in repository.events] == [
        "crawl.cancelled",
    ]


def test_schedule_backed_task_is_not_cancellable() -> None:
    job = SimpleNamespace(
        id="job-id",
        status="running",
        trigger_type="schedule",
        schedule_id="schedule-id",
    )
    service, _repository, _orchestrator = _service(job)

    with pytest.raises(RuntimeError, match="cannot be cancelled"):
        service.cancel_crawl_job(_Db(), crawl_job_id=job.id)


@pytest.mark.asyncio
async def test_cancellation_sleep_checks_in_at_most_one_second_slices(
    monkeypatch,
) -> None:
    token = CrawlCancellationToken(crawl_job_id=None)
    checks: list[None] = []
    sleeps: list[float] = []
    setattr(token, "raise_if_cancelled", lambda: checks.append(None))

    async def fake_sleep(seconds: float) -> None:
        sleeps.append(seconds)

    monkeypatch.setattr(
        "app.services.crawl_cancellation_token.asyncio.sleep", fake_sleep
    )

    await token.sleep(2.4)

    assert sleeps == [1.0, 1.0, pytest.approx(0.4)]
    assert len(checks) == 4


def test_acknowledgement_preserves_metrics_marks_listing_partial_and_orders_events() -> (
    None
):
    job = SimpleNamespace(
        id="job-id",
        status="cancelling",
        source_site="jobsdb",
        request_payload={"crawl_phase": "listing"},
        metrics={"job_ids_collected": 42},
        completed_at=None,
        error_message=None,
    )
    repository = _CrawlRepository(job)
    service = CrawlJobCancellationService(
        session_factory=lambda: _CancellationDb(),
        crawl_job_repository=cast(Any, repository),
    )
    setattr(
        service,
        "_release_running_detail_rows",
        lambda *_args, **_kwargs: [
            {"listing_id": "listing-id", "after_status": "pending"}
        ],
    )

    assert service.acknowledge_cancelled(
        crawl_job_id=job.id,
        execution_generation="generation-id",
    )

    assert job.status == "cancelled"
    assert job.metrics == {
        "job_ids_collected": 42,
        "listing_completed": False,
        "listing_partial": True,
    }
    assert [event["event_type"] for event in repository.events] == [
        "crawl.cancelled",
        "crawl.detail_cancelled_recovered",
    ]


class _CancellationDb:
    def scalar(self, _statement):
        return "generation-id"

    def commit(self) -> None:
        return None

    def rollback(self) -> None:
        return None

    def close(self) -> None:
        return None


def test_failed_detail_run_releases_owned_rows_and_records_recovery() -> None:
    job = SimpleNamespace(id="job-id", dispatch_plan_id="plan-id")
    repository = _CrawlRepository(job)
    db = _CancellationDb()
    runtime = CrawlJobRuntime(
        db_session_factory=lambda: db,
        crawl_job_repository=cast(Any, repository),
    )
    def release_rows(*_args, **kwargs):
        return [
            {
                "listing_id": "listing-id",
                "after_status": "pending",
                "outcome": kwargs["outcome"],
            }
        ]

    setattr(runtime.cancellation_service, "release_running_detail_rows", release_rows)

    runtime.mark_detail_run_failed(
        crawl_job_id=job.id,
        source_site="jobsdb",
        error_message="deterministic interface drift",
        payload={"crawl_phase": "detail"},
    )

    assert [event["event_type"] for event in repository.events] == [
        "crawl.failed",
        "crawl.detail_failed_recovered",
    ]
    assert repository.events[0]["payload"]["released_detail_rows"] == 1
    assert repository.events[1]["payload"]["records"][0]["outcome"] == (
        "failed_retryable"
    )


def _build_sqlite_listing_session_factory():
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    sqlite_safe_tables = [
        table
        for table in Base.metadata.sorted_tables
        if not any("~" in str(getattr(c, "sqltext", "")) for c in table.constraints)
    ]
    Base.metadata.create_all(bind=engine, tables=sqlite_safe_tables)
    factory = sessionmaker(bind=engine, autocommit=False, autoflush=False)
    return engine, factory


def test_revert_detail_running_to_pending_delegates_to_crawl_job_listing_repository() -> (
    None
):
    engine, factory = _build_sqlite_listing_session_factory()
    try:
        listing_job_id = uuid4()
        detail_job_id = uuid4()
        other_detail_job_id = uuid4()
        listing_1_id = uuid4()
        listing_2_id = uuid4()
        listing_other_id = uuid4()
        now = datetime.now(UTC)

        with factory() as db:
            db.add_all(
                [
                    CrawlJob(
                        id=cast(Any, listing_job_id),
                        source_site="jobsdb",
                        status="completed",
                        trigger_type="manual",
                        request_payload={},
                    ),
                    CrawlJob(
                        id=cast(Any, detail_job_id),
                        source_site="jobsdb",
                        status="running",
                        trigger_type="manual",
                        request_payload={},
                    ),
                    CrawlJob(
                        id=cast(Any, other_detail_job_id),
                        source_site="jobsdb",
                        status="running",
                        trigger_type="manual",
                        request_payload={},
                    ),
                ]
            )
            db.flush()
            db.add_all(
                [
                    CrawlJobListing(
                        id=cast(Any, listing_1_id),
                        crawl_job_id=cast(Any, listing_job_id),
                        source_site="jobsdb",
                        source_job_id="job-1",
                        source_url="https://hk.jobsdb.com/job/job-1",
                        listing_payload={"id": "job-1"},
                        detail_status="running",
                        last_detail_crawl_job_id=cast(Any, detail_job_id),
                        detail_started_at=now,
                        detail_error_message="transient error",
                    ),
                    CrawlJobListing(
                        id=cast(Any, listing_2_id),
                        crawl_job_id=cast(Any, listing_job_id),
                        source_site="jobsdb",
                        source_job_id="job-2",
                        source_url="https://hk.jobsdb.com/job/job-2",
                        listing_payload={"id": "job-2"},
                        detail_status="running",
                        last_detail_crawl_job_id=cast(Any, detail_job_id),
                        detail_started_at=now,
                        detail_error_message="another transient error",
                    ),
                    CrawlJobListing(
                        id=cast(Any, listing_other_id),
                        crawl_job_id=cast(Any, listing_job_id),
                        source_site="jobsdb",
                        source_job_id="job-other",
                        source_url="https://hk.jobsdb.com/job/job-other",
                        listing_payload={"id": "job-other"},
                        detail_status="running",
                        last_detail_crawl_job_id=cast(Any, other_detail_job_id),
                        detail_started_at=now,
                        detail_error_message="owned by another detail run",
                    ),
                ]
            )
            db.commit()

        # 1) Direct unmocked call on CrawlDetailExecutor
        crawl_job_repo = CrawlJobRepository()
        listing_repo = CrawlJobListingRepository()
        executor = CrawlDetailExecutor(
            factory,
            crawl_job_repository=crawl_job_repo,
            crawl_job_listing_repository=listing_repo,
            job_repository=JobRepository(),
            progress_reporter=CrawlProgressReporter(
                factory,
                crawl_job_repository=crawl_job_repo,
                crawl_job_listing_repository=listing_repo,
            ),
        )
        executor.revert_detail_running_to_pending(
            listing_ids=[listing_1_id, listing_other_id],
            detail_crawl_job_id=detail_job_id,
        )

        with factory() as db:
            row_1 = db.get(CrawlJobListing, listing_1_id)
            row_other = db.get(CrawlJobListing, listing_other_id)
            assert row_1 is not None
            assert row_1.detail_status == "pending"
            assert row_1.detail_started_at is None
            assert row_1.detail_completed_at is None
            assert row_1.detail_error_message is None
            assert row_other is not None
            assert row_other.detail_status == "running"

        # 2) Unmocked call routed through CrawlJobRuntime -> CrawlDetailExecutor
        runtime = CrawlJobRuntime(db_session_factory=factory)
        runtime.revert_detail_running_to_pending(
            listing_id=listing_2_id,
            detail_crawl_job_id=detail_job_id,
        )

        with factory() as db:
            row_2 = db.get(CrawlJobListing, listing_2_id)
            assert row_2 is not None
            assert row_2.detail_status == "pending"
            assert row_2.detail_started_at is None
            assert row_2.detail_completed_at is None
            assert row_2.detail_error_message is None
    finally:
        engine.dispose()
