from __future__ import annotations

from collections.abc import Sequence
from datetime import timedelta
from typing import Any, cast
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.crawl_cancellation import ACTIVE_EXECUTION_STATUSES
from app.database import runtime_table_names
from app.models.browser_worker_slot_lease import BrowserWorkerSlotLease
from app.models.crawl_job_execution import CrawlJobExecution
from app.utils.time import utc_now


def latest_execution_generation(crawl_job_id):
    """The last launch owns the run even after it exits. Older processes stay fenced."""
    return (
        select(CrawlJobExecution.generation)
        .where(CrawlJobExecution.crawl_job_id == crawl_job_id)
        .order_by(CrawlJobExecution.created_at.desc(), CrawlJobExecution.id.desc())
        .limit(1)
        .correlate(None)
    )


class CrawlJobExecutionRepository:
    @staticmethod
    def live_worker_jobs(
        db: Session,
        job_ids: Sequence[UUID],
        *,
        include_all_executions: bool = False,
    ) -> set[UUID]:
        """Keep active browser leases and local execution heartbeats out of orphan cleanup."""
        if not job_ids:
            return set()
        tables = runtime_table_names(db)
        now = utc_now()
        active: set[UUID] = set()
        if BrowserWorkerSlotLease.__tablename__ in tables:
            by_key = {str(key): key for key in job_ids}
            leases = db.scalars(select(BrowserWorkerSlotLease.crawl_job_id).where(
                BrowserWorkerSlotLease.crawl_job_id.in_(by_key.keys()),
                BrowserWorkerSlotLease.expires_at > now.replace(tzinfo=None),
            ))
            active.update(
                by_key[str(key)]
                for key in leases
                if key is not None and str(key) in by_key
            )
        if CrawlJobExecution.__tablename__ in tables:
            executions = select(CrawlJobExecution.crawl_job_id).where(
                CrawlJobExecution.crawl_job_id.in_(job_ids),
                CrawlJobExecution.status.in_(ACTIVE_EXECUTION_STATUSES),
            )
            if not include_all_executions:
                executions = executions.where(CrawlJobExecution.heartbeat_at >= now - timedelta(seconds=60))
            active.update(db.scalars(executions))
        return active

    def create_launch(
        self,
        db: Session,
        *,
        crawl_job_id,
        generation,
        launcher_instance_id: str,
        command: list[str],
    ) -> CrawlJobExecution:
        execution = CrawlJobExecution(
            crawl_job_id=crawl_job_id,
            generation=cast(Any, self._generation_uuid(generation)),
            launcher_instance_id=launcher_instance_id,
            status="launching",
            command=list(command),
        )
        db.add(execution)
        db.flush()
        return execution

    def get_by_generation(
        self,
        db: Session,
        generation,
        *,
        for_update: bool = False,
    ) -> CrawlJobExecution | None:
        query = db.query(CrawlJobExecution).filter(
            CrawlJobExecution.generation == self._generation_uuid(generation)
        )
        if for_update:
            query = query.populate_existing().with_for_update()
        return query.one_or_none()

    def get_latest_active_for_job(
        self,
        db: Session,
        crawl_job_id,
        *,
        for_update: bool = False,
    ) -> CrawlJobExecution | None:
        query = (
            db.query(CrawlJobExecution)
            .filter(
                CrawlJobExecution.crawl_job_id == crawl_job_id,
                CrawlJobExecution.status.in_(list(ACTIVE_EXECUTION_STATUSES)),
            )
            .order_by(
                CrawlJobExecution.created_at.desc(),
                CrawlJobExecution.id.desc(),
            )
        )
        if for_update:
            query = query.populate_existing().with_for_update()
        return query.first()

    def list_stop_requested(self, db: Session) -> list[CrawlJobExecution]:
        return (
            db.query(CrawlJobExecution)
            .filter(CrawlJobExecution.status == "stop_requested")
            .order_by(
                CrawlJobExecution.stop_requested_at.asc(),
                CrawlJobExecution.id.asc(),
            )
            .all()
        )

    def list_active(self, db: Session) -> list[CrawlJobExecution]:
        return (
            db.query(CrawlJobExecution)
            .filter(CrawlJobExecution.status.in_(list(ACTIVE_EXECUTION_STATUSES)))
            .order_by(
                CrawlJobExecution.created_at.asc(),
                CrawlJobExecution.id.asc(),
            )
            .all()
        )

    def mark_running(
        self,
        execution: CrawlJobExecution,
        *,
        pid: int,
        process_create_time: float,
    ) -> None:
        timestamp = utc_now()
        execution.status = "running"
        execution.pid = int(pid)
        execution.process_create_time = cast(Any, float(process_create_time))
        execution.launched_at = execution.launched_at or timestamp
        execution.heartbeat_at = timestamp

    def request_stop(self, execution: CrawlJobExecution) -> None:
        execution.status = "stop_requested"
        execution.stop_requested_at = execution.stop_requested_at or utc_now()

    def heartbeat(self, execution: CrawlJobExecution) -> None:
        execution.heartbeat_at = utc_now()

    def mark_exit(
        self,
        execution: CrawlJobExecution,
        *,
        status: str,
        exit_code: int | None,
    ) -> None:
        execution.status = status
        execution.exit_code = exit_code
        execution.exited_at = execution.exited_at or utc_now()

    @staticmethod
    def snapshot(execution: CrawlJobExecution) -> dict[str, Any]:
        now = utc_now()
        heartbeat_at = execution.heartbeat_at
        if heartbeat_at is not None and heartbeat_at.tzinfo is None:
            heartbeat_at = heartbeat_at.replace(tzinfo=now.tzinfo)
        return {
            "generation": execution.generation,
            "crawl_job_id": execution.crawl_job_id,
            "status": execution.status,
            "pid": execution.pid,
            "process_create_time": execution.process_create_time,
            "command": list(execution.command or []),
            "heartbeat_at": heartbeat_at,
            "heartbeat_age_seconds": (
                max((now - heartbeat_at).total_seconds(), 0.0)
                if heartbeat_at is not None
                else None
            ),
            "stop_requested_at": execution.stop_requested_at,
        }

    @staticmethod
    def _generation_uuid(generation) -> UUID:
        return generation if isinstance(generation, UUID) else UUID(str(generation))
