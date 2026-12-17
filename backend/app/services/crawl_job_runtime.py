from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from uuid import UUID
from typing import Any

from app.crawl_control.detail_runtime import DetailRuntimePlan, DetailRuntimeTarget
from app.database import SessionLocal
from app.repositories.crawl_job_listing_repository import CrawlJobListingRepository
from app.repositories.crawl_job_repository import (
    _UNSET as CRAWL_JOB_REPOSITORY_UNSET,
)
from app.repositories.crawl_job_repository import (
    CrawlJobRepository,
)
from app.repositories.job_repository import JobRepository
from app.services.crawl_job_cancellation_service import CrawlJobCancellationService
from app.services.crawl_runtime.cancellation_guard import CrawlCancellationGuard
from app.services.crawl_runtime.detail_executor import (
    CrawlDetailExecutor,
    DetailTargetLoadResult,
    normalize_transition_listing_ids,
    validated_runtime_target_subset,
)
from app.services.crawl_runtime.detail_executor import (
    audit_offertoday_detail_identities as _audit_offertoday_detail_identities,
)
from app.services.crawl_runtime.detail_executor import (
    build_identity_conflict_evidence as _build_identity_conflict_evidence,
)
from app.services.crawl_runtime.detail_executor import (
    canonical_id_hash as _canonical_id_hash,
)
from app.services.crawl_runtime.detail_executor import (
    group_detail_rows as _group_detail_rows,
)
from app.services.crawl_runtime.listing_executor import (
    CrawlListingExecutor,
    ListingBatchPersistResult,
    OfferTodayListingIdentityConflictError,
    distinct_source_job_ids,
    listing_observation_payload,
    optional_int,
    optional_str,
    ordered_distinct_source_job_ids,
    ordered_distinct_values,
)
from app.services.crawl_runtime.progress_reporter import (
    CrawlProgressReporter,
    count_live_future_eligible,
    count_runtime_plan_remaining,
    runtime_plan_status_counts,
)

_UNSET = CRAWL_JOB_REPOSITORY_UNSET

__all__ = [
    "_UNSET",
    "CrawlJobRuntime",
    "DetailPublication",
    "DetailTargetLoadResult",
    "ListingBatchPersistResult",
    "OfferTodayListingIdentityConflictError",
    "_audit_offertoday_detail_identities",
    "_build_identity_conflict_evidence",
    "_canonical_id_hash",
    "_group_detail_rows",
]


@dataclass(frozen=True)
class DetailPublication:
    """Bind one fetched detail to its frozen rows in the source writer's transaction."""

    runtime: CrawlJobRuntime
    listing_ids: Sequence[UUID | str]
    detail_crawl_job_id: UUID | str
    detail_payload: dict[str, Any]

    def complete(
        self, db, published_job_id, *, published_identity: tuple[str, str] | None = None,
    ) -> None:
        self.runtime.transition_detail_completed(
            db, listing_ids=self.listing_ids, detail_crawl_job_id=self.detail_crawl_job_id,
            detail_payload=self.detail_payload, published_job_id=published_job_id,
            published_identity=published_identity,
        )


class CrawlJobRuntime:
    """Facade composing progress, cancellation, listing, and detail runtime executors."""

    def __init__(
        self,
        db_session_factory=SessionLocal,
        *,
        crawl_job_repository: CrawlJobRepository | None = None,
        crawl_job_listing_repository: CrawlJobListingRepository | None = None,
        job_repository: JobRepository | None = None,
        cancellation_service: CrawlJobCancellationService | None = None,
    ) -> None:
        self.session_factory = db_session_factory
        self.crawl_job_repository = crawl_job_repository or CrawlJobRepository()
        self.crawl_job_listing_repository = (
            crawl_job_listing_repository or CrawlJobListingRepository()
        )
        self.job_repository = job_repository or JobRepository()
        self.cancellation_service = cancellation_service or CrawlJobCancellationService(
            session_factory=db_session_factory,
            crawl_job_repository=self.crawl_job_repository,
        )
        self.progress_reporter = CrawlProgressReporter(
            self.session_factory,
            crawl_job_repository=self.crawl_job_repository,
            crawl_job_listing_repository=self.crawl_job_listing_repository,
        )
        self.cancellation_guard = CrawlCancellationGuard(
            self.session_factory,
            crawl_job_repository=self.crawl_job_repository,
            cancellation_service=self.cancellation_service,
        )
        self.listing_executor = CrawlListingExecutor(
            self.session_factory,
            crawl_job_repository=self.crawl_job_repository,
            crawl_job_listing_repository=self.crawl_job_listing_repository,
            job_repository=self.job_repository,
            progress_reporter=self.progress_reporter,
        )
        self.detail_executor = CrawlDetailExecutor(
            self.session_factory,
            crawl_job_repository=self.crawl_job_repository,
            crawl_job_listing_repository=self.crawl_job_listing_repository,
            job_repository=self.job_repository,
            progress_reporter=self.progress_reporter,
        )

    def write_progress_event(
        self,
        *,
        crawl_job_id,
        event_type: str,
        payload: dict[str, Any],
        emitted_by: str,
    ) -> None:
        self.progress_reporter.write_progress_event(
            crawl_job_id=crawl_job_id,
            event_type=event_type,
            payload=payload,
            emitted_by=emitted_by,
        )

    def merge_metrics(
        self,
        *,
        crawl_job_id,
        metrics_patch: dict[str, Any],
    ) -> None:
        self.progress_reporter.merge_metrics(
            crawl_job_id=crawl_job_id,
            metrics_patch=metrics_patch,
        )

    def mark_started(
        self,
        *,
        crawl_job_id,
        source_site: str,
        payload: dict[str, Any] | None = None,
        metrics: dict[str, Any] | None = None,
        emitted_by: str | None = None,
    ) -> None:
        self.progress_reporter.mark_started(
            crawl_job_id=crawl_job_id,
            source_site=source_site,
            payload=payload,
            metrics=metrics,
            emitted_by=emitted_by,
        )

    def mark_completed(
        self,
        *,
        crawl_job_id,
        source_site: str,
        payload: dict[str, Any] | None = None,
        metrics: dict[str, Any] | None = None,
        emitted_by: str | None = None,
        error_message: str | None = None,
    ) -> None:
        self.progress_reporter.mark_completed(
            crawl_job_id=crawl_job_id,
            source_site=source_site,
            payload=payload,
            metrics=metrics,
            emitted_by=emitted_by,
            error_message=error_message,
        )

    def mark_failed(
        self,
        *,
        crawl_job_id,
        source_site: str,
        error_message: str,
        payload: dict[str, Any] | None = None,
        metrics: dict[str, Any] | None = None,
        emitted_by: str | None = None,
    ) -> None:
        self.progress_reporter.mark_failed(
            crawl_job_id=crawl_job_id,
            source_site=source_site,
            error_message=error_message,
            payload=payload,
            metrics=metrics,
            emitted_by=emitted_by,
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
        self.cancellation_guard.mark_detail_run_failed(
            crawl_job_id=crawl_job_id,
            source_site=source_site,
            error_message=error_message,
            payload=payload,
            metrics=metrics,
            emitted_by=emitted_by,
        )

    def stage_listing_batch(
        self,
        *,
        crawl_job_id,
        source_site: str,
        payloads: list[dict[str, Any]],
        skip_existing: bool,
        page_event: Callable[[ListingBatchPersistResult], dict[str, Any]] | None = None,
    ) -> ListingBatchPersistResult:
        return self.listing_executor.stage_listing_batch(
            crawl_job_id=crawl_job_id,
            source_site=source_site,
            payloads=payloads,
            skip_existing=skip_existing,
            page_event=page_event,
        )

    def load_detail_targets(
        self,
        *,
        source_site: str,
        request_payload: dict[str, Any],
        detail_crawl_job_id,
        detail_runtime_plan: DetailRuntimePlan | None = None,
        runtime_targets: tuple[DetailRuntimeTarget, ...] | None = None,
    ) -> DetailTargetLoadResult:
        return self.detail_executor.load_detail_targets(
            source_site=source_site,
            request_payload=request_payload,
            detail_crawl_job_id=detail_crawl_job_id,
            detail_runtime_plan=detail_runtime_plan,
            runtime_targets=runtime_targets,
        )

    @staticmethod
    def _validated_runtime_target_subset(
        detail_runtime_plan: DetailRuntimePlan,
        runtime_targets: tuple[DetailRuntimeTarget, ...],
    ) -> tuple[DetailRuntimeTarget, ...]:
        return validated_runtime_target_subset(detail_runtime_plan, runtime_targets)

    def _load_runtime_plan_rows(
        self,
        db,
        *,
        detail_runtime_plan: DetailRuntimePlan,
        runtime_targets: tuple[DetailRuntimeTarget, ...],
        detail_crawl_job_id,
    ) -> list[Any]:
        return self.detail_executor.load_runtime_plan_rows(
            db,
            detail_runtime_plan=detail_runtime_plan,
            runtime_targets=runtime_targets,
            detail_crawl_job_id=detail_crawl_job_id,
        )

    def _count_runtime_plan_remaining(
        self,
        db,
        *,
        detail_runtime_plan: DetailRuntimePlan,
        detail_crawl_job_id,
    ) -> int:
        return count_runtime_plan_remaining(
            self.crawl_job_listing_repository,
            db,
            detail_runtime_plan=detail_runtime_plan,
            detail_crawl_job_id=detail_crawl_job_id,
        )

    def _runtime_plan_status_counts(
        self,
        db,
        *,
        detail_runtime_plan: DetailRuntimePlan,
        detail_crawl_job_id,
    ) -> dict[str, int]:
        return runtime_plan_status_counts(
            self.crawl_job_listing_repository,
            db,
            detail_runtime_plan=detail_runtime_plan,
            detail_crawl_job_id=detail_crawl_job_id,
        )

    def _count_live_future_eligible(
        self,
        db,
        *,
        detail_runtime_plan: DetailRuntimePlan,
    ) -> int:
        return count_live_future_eligible(
            self.crawl_job_listing_repository,
            db,
            detail_runtime_plan=detail_runtime_plan,
        )

    def defer_listing_identity_conflict(
        self,
        *,
        crawl_job_id,
        source_job_ids: list[str] | tuple[str, ...],
        encrypted_job_ids: list[str] | tuple[str, ...],
        reason: str,
    ) -> int:
        return self.listing_executor.defer_listing_identity_conflict(
            crawl_job_id=crawl_job_id,
            source_job_ids=source_job_ids,
            encrypted_job_ids=encrypted_job_ids,
            reason=reason,
        )

    def transition_detail_running(
        self,
        db,
        *,
        listing_id=None,
        listing_ids=None,
        detail_crawl_job_id,
    ):
        return self.detail_executor.transition_detail_running(
            db,
            listing_id=listing_id,
            listing_ids=listing_ids,
            detail_crawl_job_id=detail_crawl_job_id,
        )

    def transition_detail_completed(
        self,
        db,
        *,
        listing_ids,
        detail_crawl_job_id,
        detail_payload: dict[str, Any],
        published_job_id=None,
        published_identity: tuple[str, str] | None = None,
    ):
        return self.detail_executor.transition_detail_completed(
            db,
            listing_ids=listing_ids,
            detail_crawl_job_id=detail_crawl_job_id,
            detail_payload=detail_payload,
            published_job_id=published_job_id,
            published_identity=published_identity,
        )

    def transition_detail_outcome(
        self,
        db,
        *,
        listing_ids,
        detail_crawl_job_id,
        status: str | None = None,
        error_message: str,
        detail_payload: dict[str, Any] | None = None,
        detail_status: str | None = None,
    ):
        return self.detail_executor.transition_detail_outcome(
            db,
            listing_ids=listing_ids,
            detail_crawl_job_id=detail_crawl_job_id,
            status=status,
            error_message=error_message,
            detail_payload=detail_payload,
            detail_status=detail_status,
        )

    def record_detail_persisted(
        self,
        db,
        *,
        detail_crawl_job_id,
        source_job_id: str,
        encrypted_job_id: str,
        encrypted_job_id_source: str,
        listing_ids,
        published_job_id,
        response_identity_hash: str,
    ):
        return self.progress_reporter.record_detail_persisted(
            db,
            detail_crawl_job_id=detail_crawl_job_id,
            source_job_id=source_job_id,
            encrypted_job_id=encrypted_job_id,
            encrypted_job_id_source=encrypted_job_id_source,
            listing_ids=listing_ids,
            published_job_id=published_job_id,
            response_identity_hash=response_identity_hash,
        )

    def mark_detail_running(
        self,
        *,
        listing_id=None,
        listing_ids=None,
        detail_crawl_job_id,
    ) -> None:
        self.detail_executor.mark_detail_running(
            listing_id=listing_id,
            listing_ids=listing_ids,
            detail_crawl_job_id=detail_crawl_job_id,
        )

    def mark_detail_completed(
        self,
        *,
        listing_id=None,
        listing_ids=None,
        detail_crawl_job_id,
        detail_payload: dict[str, Any],
        published_job_id=None,
    ) -> None:
        self.detail_executor.mark_detail_completed(
            listing_id=listing_id,
            listing_ids=listing_ids,
            detail_crawl_job_id=detail_crawl_job_id,
            detail_payload=detail_payload,
            published_job_id=published_job_id,
        )

    def mark_detail_failed(
        self,
        *,
        listing_id=None,
        listing_ids=None,
        detail_crawl_job_id,
        error_message: str,
    ) -> None:
        self.detail_executor.mark_detail_failed(
            listing_id=listing_id,
            listing_ids=listing_ids,
            detail_crawl_job_id=detail_crawl_job_id,
            error_message=error_message,
        )

    def mark_detail_manual_action_required(
        self,
        *,
        listing_id=None,
        listing_ids=None,
        detail_crawl_job_id,
        error_message: str,
    ) -> None:
        self.detail_executor.mark_detail_manual_action_required(
            listing_id=listing_id,
            listing_ids=listing_ids,
            detail_crawl_job_id=detail_crawl_job_id,
            error_message=error_message,
        )

    def mark_detail_terminal_unavailable(
        self,
        *,
        listing_id=None,
        listing_ids=None,
        detail_crawl_job_id,
        error_message: str,
    ) -> None:
        self.detail_executor.mark_detail_terminal_unavailable(
            listing_id=listing_id,
            listing_ids=listing_ids,
            detail_crawl_job_id=detail_crawl_job_id,
            error_message=error_message,
        )

    def revert_detail_running_to_pending(
        self,
        *,
        listing_id=None,
        listing_ids=None,
        detail_crawl_job_id=None,
    ) -> None:
        self.detail_executor.revert_detail_running_to_pending(
            listing_id=listing_id,
            listing_ids=listing_ids,
            detail_crawl_job_id=detail_crawl_job_id,
        )

    def mark_manual_action_required(
        self,
        *,
        crawl_job_id,
        source_site: str,
        request_payload: dict[str, Any],
        payload: dict[str, Any],
        error_message: str,
    ) -> None:
        self.progress_reporter.mark_manual_action_required(
            crawl_job_id=crawl_job_id,
            source_site=source_site,
            request_payload=request_payload,
            payload=payload,
            error_message=error_message,
        )

    def _record_runtime_event(
        self,
        *,
        crawl_job_id,
        status: str,
        event_type: str,
        payload: dict[str, Any],
        emitted_by: str,
        started_at=_UNSET,
        completed_at=_UNSET,
        error_message=_UNSET,
        metrics: dict[str, Any] | None = None,
    ) -> None:
        self.progress_reporter.record_runtime_event(
            crawl_job_id=crawl_job_id,
            status=status,
            event_type=event_type,
            payload=payload,
            emitted_by=emitted_by,
            started_at=started_at,
            completed_at=completed_at,
            error_message=error_message,
            metrics=metrics,
        )

    def _sync_detail_transition_metrics(self, db, *, listing, detail_crawl_job_id) -> None:
        self.progress_reporter.sync_detail_transition_metrics(
            db,
            listing=listing,
            detail_crawl_job_id=detail_crawl_job_id,
        )

    def _sync_detail_group_transition_metrics(
        self,
        db,
        *,
        listings,
        detail_crawl_job_id,
    ) -> None:
        self.progress_reporter.sync_detail_group_transition_metrics(
            db,
            listings=listings,
            detail_crawl_job_id=detail_crawl_job_id,
        )

    def _sync_listing_metrics(
        self,
        db,
        *,
        crawl_job_id,
        source_site: str,
        skipped_existing_delta: int,
        raw_job_ids_delta: int = 0,
    ) -> None:
        self.progress_reporter.sync_listing_metrics(
            db,
            crawl_job_id=crawl_job_id,
            source_site=source_site,
            skipped_existing_delta=skipped_existing_delta,
            raw_job_ids_delta=raw_job_ids_delta,
        )

    def _sync_detail_run_metrics(
        self,
        db,
        *,
        detail_crawl_job_id,
        source_site: str,
        selected_rows: int | None = None,
        skipped_existing_rows: int | None = None,
        target_rows: int | None = None,
        distinct_selected_ids: int | None = None,
        reconciled_rows: int | None = None,
        duplicate_rows: int | None = None,
        snapshot_target_count: int | None = None,
        snapshot_remaining_target_count: int | None = None,
        live_future_eligible_target_count: int | None = None,
        snapshot_cutoff_at: str | None = None,
    ) -> None:
        self.progress_reporter.sync_detail_run_metrics(
            db,
            detail_crawl_job_id=detail_crawl_job_id,
            source_site=source_site,
            selected_rows=selected_rows,
            skipped_existing_rows=skipped_existing_rows,
            target_rows=target_rows,
            distinct_selected_ids=distinct_selected_ids,
            reconciled_rows=reconciled_rows,
            duplicate_rows=duplicate_rows,
            snapshot_target_count=snapshot_target_count,
            snapshot_remaining_target_count=snapshot_remaining_target_count,
            live_future_eligible_target_count=live_future_eligible_target_count,
            snapshot_cutoff_at=snapshot_cutoff_at,
        )

    @staticmethod
    def _normalize_transition_listing_ids(
        *,
        listing_id=None,
        listing_ids=None,
    ) -> tuple[Any, ...]:
        return normalize_transition_listing_ids(
            listing_id=listing_id,
            listing_ids=listing_ids,
        )

    @staticmethod
    def _distinct_source_job_ids(payloads: list[dict[str, Any]]) -> set[str]:
        return distinct_source_job_ids(payloads)

    @staticmethod
    def _ordered_distinct_source_job_ids(
        payloads: list[dict[str, Any]],
    ) -> list[str]:
        return ordered_distinct_source_job_ids(payloads)

    @staticmethod
    def _ordered_distinct_values(
        values,
        *,
        max_length: int | None = None,
    ) -> list[str]:
        return ordered_distinct_values(values, max_length=max_length)

    @staticmethod
    def _listing_observation_payload(
        *,
        source_job_id: str,
        classification: str,
        payload: dict[str, Any],
    ) -> dict[str, Any]:
        return listing_observation_payload(
            source_job_id=source_job_id,
            classification=classification,
            payload=payload,
        )

    @staticmethod
    def _optional_int(value: Any) -> int | None:
        return optional_int(value)

    @staticmethod
    def _optional_str(value: Any) -> str | None:
        return optional_str(value)
