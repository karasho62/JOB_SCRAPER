from __future__ import annotations

from typing import Any

from app.crawl_cancellation import runtime_transition_allowed
from app.repositories.crawl_job_repository import CrawlJobRepository
from app.services.crawl_job_cancellation_service import CrawlJobCancellationService
from app.utils.time import utc_now


class CrawlCancellationGuard:
    """Coordinates cancellation/failure row-release semantics for active detail runs."""

    def __init__(
        self,
        session_factory,
        *,
        crawl_job_repository: CrawlJobRepository,
        cancellation_service: CrawlJobCancellationService,
    ) -> None:
        self.session_factory = session_factory
        self.crawl_job_repository = crawl_job_repository
        self.cancellation_service = cancellation_service

    def release_running_detail_rows(
        self,
        db,
        *,
        crawl_job_id,
        dispatch_plan_id=None,
        timestamp=None,
        outcome: str = "failed_retryable",
    ) -> list[dict[str, Any]]:
        return self.cancellation_service.release_running_detail_rows(
            db,
            crawl_job_id=crawl_job_id,
            dispatch_plan_id=dispatch_plan_id,
            timestamp=timestamp or utc_now(),
            outcome=outcome,
        )

    def mark_detail_run_failed(
        self,
        *,
        crawl_job_id,
        source_site: str,
        error_message: str,
        payload: dict[str, Any] | None = None,
        metrics: dict[str, Any] | None = None,
        emitted_by: str | None = None,
    ) -> None:
        db = self.session_factory()
        try:
            crawl_job = self.crawl_job_repository.get_crawl_job_by_id_for_update(
                db,
                crawl_job_id,
            )
            if crawl_job is None:
                raise ValueError(f"Crawl job not found: {crawl_job_id}")
            if not runtime_transition_allowed(
                current_status=str(getattr(crawl_job, "status", None) or ""),
                next_status="failed",
            ):
                return
            timestamp = utc_now()
            recovered_records = self.release_running_detail_rows(
                db,
                crawl_job_id=crawl_job_id,
                dispatch_plan_id=getattr(crawl_job, "dispatch_plan_id", None),
                timestamp=timestamp,
                outcome="failed_retryable",
            )
            failure_payload = dict(payload or {})
            failure_payload.setdefault("error", error_message)
            failure_payload["released_detail_rows"] = len(recovered_records)
            self.crawl_job_repository.record_runtime_event(
                db,
                crawl_job_id=crawl_job_id,
                status="failed",
                event_type="crawl.failed",
                payload=failure_payload,
                emitted_by=emitted_by or f"{source_site}-crawl",
                completed_at=timestamp,
                error_message=error_message,
                metrics=metrics or {},
                auto_commit=False,
            )
            if recovered_records:
                self.crawl_job_repository.append_event(
                    db,
                    crawl_job_id=crawl_job_id,
                    event_type="crawl.detail_failed_recovered",
                    payload={"records": recovered_records},
                    emitted_by=emitted_by or f"{source_site}-crawl",
                    auto_commit=False,
                )
            db.commit()
        except Exception:
            db.rollback()
            raise
        finally:
            db.close()
