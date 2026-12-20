from __future__ import annotations

import asyncio
import os
from threading import Lock
from time import monotonic
from uuid import UUID

from sqlalchemy import select, update

from app.crawl_cancellation import (
    CANCELLATION_PROTECTED_STATUSES,
    TERMINAL_CRAWL_JOB_STATUSES,
    CrawlCancellationRequested,
    expected_flow_owner,
    require_active_worker,
)
from app.database import SessionLocal
from app.models.crawl_job import CrawlJob
from app.models.crawl_job_execution import CrawlJobExecution
from app.repositories.crawl_job_execution_repository import latest_execution_generation
from app.services.source_verification import PAUSED, worker_status
from app.utils.async_work import run_sync_step
from app.utils.time import utc_now


EXECUTION_GENERATION_ENV = "CRAWL_JOB_EXECUTION_GENERATION"


class NoopCrawlCancellationToken:
    def raise_if_cancelled(self) -> None:
        return None

    async def sleep(self, seconds: float) -> None:
        await asyncio.sleep(max(float(seconds), 0.0))


def resolve_cancellation_token(
    owner,
) -> CrawlCancellationToken | NoopCrawlCancellationToken:
    token = getattr(owner, "cancellation_token", None)
    return token if token is not None else NoopCrawlCancellationToken()


class CrawlCancellationToken:
    """Persisted cooperative cancellation gate used immediately before I/O."""

    def __init__(
        self,
        *,
        crawl_job_id,
        execution_generation: str | None = None,
        session_factory=SessionLocal,
    ) -> None:
        self.crawl_job_id = crawl_job_id
        self.execution_generation = (
            execution_generation or os.getenv(EXECUTION_GENERATION_ENV) or None
        )
        self.session_factory = session_factory
        self._heartbeat_lock = Lock()
        self._next_heartbeat = 0.0

    def _claim_heartbeat(self) -> bool:
        # Sibling browsers share this token. Reserve at most one heartbeat per
        # second without holding the Python lock while waiting for PostgreSQL.
        with self._heartbeat_lock:
            now = monotonic()
            if now < self._next_heartbeat:
                return False
            self._next_heartbeat = now + 1.0
            return True

    def raise_if_cancelled(self) -> None:
        if not self.crawl_job_id:
            return
        db = self.session_factory()
        try:
            job_id = UUID(str(self.crawl_job_id))
            status_query = select(worker_status(db)).where(CrawlJob.id == job_id)
            owner = expected_flow_owner(job_id)
            if owner:
                status_query = status_query.where(CrawlJob.prefect_flow_run_id == owner)
            if self.execution_generation:
                generation = UUID(str(self.execution_generation))
                latest = latest_execution_generation(job_id).scalar_subquery()
                current = (
                    CrawlJobExecution.crawl_job_id == job_id,
                    CrawlJobExecution.generation == generation,
                    CrawlJobExecution.generation == latest,
                    CrawlJobExecution.status.in_(("launching", "running")),
                )
                if self._claim_heartbeat():
                    # Never renew a superseded launch. Return the job status
                    # in the same statement as the occasional heartbeat.
                    status = db.scalar(
                        update(CrawlJobExecution)
                        .where(
                            *current,
                            status_query.scalar_subquery().not_in(
                                CANCELLATION_PROTECTED_STATUSES | TERMINAL_CRAWL_JOB_STATUSES
                            ),
                        )
                        .values(heartbeat_at=utc_now())
                        .returning(status_query.scalar_subquery())
                        .execution_options(synchronize_session=False)
                    )
                    db.commit()
                else:
                    status = db.scalar(status_query.where(select(1).where(*current).exists()))
            else:
                status = db.scalar(status_query)
            if status == PAUSED:
                raise CrawlCancellationRequested("Source waiting for operator verification")
            if status is None:
                raise CrawlCancellationRequested(
                    f"Crawl job {job_id} or its active execution no longer exists"
                )
            require_active_worker(status, job_id, allow_manual_wait=True)
        finally:
            db.close()

    async def sleep(self, seconds: float) -> None:
        remaining = max(float(seconds), 0.0)
        while remaining > 0:
            await run_sync_step(self.raise_if_cancelled)
            slice_seconds = min(remaining, 1.0)
            await asyncio.sleep(slice_seconds)
            remaining -= slice_seconds
        await run_sync_step(self.raise_if_cancelled)
