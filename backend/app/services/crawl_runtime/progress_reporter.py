from __future__ import annotations

from collections.abc import Iterable
from itertools import batched
from typing import Any
from uuid import UUID

from app.crawl_cancellation import require_active_worker
from app.crawl_control.detail_runtime import (
    DetailRuntimePlan,
    build_detail_runtime_plan,
)
from app.crawl_control.dispatch_plan_repository import DispatchPlanRepository
from app.crawl_control.dispatch_plan_service import DispatchPlanService
from app.models.crawl_job import CrawlJob
from app.repositories.crawl_job_listing_repository import CrawlJobListingRepository
from app.repositories.crawl_job_repository import (
    _UNSET as CRAWL_JOB_REPOSITORY_UNSET,
)
from app.repositories.crawl_job_repository import (
    CrawlJobRepository,
)
from app.utils.time import utc_now

_UNSET = CRAWL_JOB_REPOSITORY_UNSET


def runtime_plan_status_counts(
    crawl_job_listing_repository: CrawlJobListingRepository,
    db,
    *,
    detail_runtime_plan: DetailRuntimePlan,
    detail_crawl_job_id,
) -> dict[str, int]:
    grouped = crawl_job_listing_repository.grouped_snapshot_statuses(
        db, dispatch_plan_id=detail_runtime_plan.dispatch_plan_id,
        detail_crawl_job_id=detail_crawl_job_id,
    )
    return _primary_status_counts(grouped)


def _primary_status_counts(grouped: Iterable[tuple[str, bool | None, int]]) -> dict[str, int]:
    counts = {
        "completed": 0,
        "failed": 0,
        "manual_action_required": 0,
        "terminal_unavailable": 0,
        "identity_conflict": 0,
        "remaining": 0,
    }
    for status, owned, total in grouped:
        if status in {"pending", "running", "manual_action_required"} or (
            status == "failed" and not owned
        ):
            counts["remaining"] += total
        if owned and status in counts and status != "remaining":
            counts[status] += total
    return counts


def count_runtime_plan_remaining(
    crawl_job_listing_repository: CrawlJobListingRepository,
    db,
    *,
    detail_runtime_plan: DetailRuntimePlan,
    detail_crawl_job_id,
) -> int:
    return runtime_plan_status_counts(
        crawl_job_listing_repository,
        db,
        detail_runtime_plan=detail_runtime_plan,
        detail_crawl_job_id=detail_crawl_job_id,
    )["remaining"]


def count_live_future_eligible(
    crawl_job_listing_repository: CrawlJobListingRepository,
    db,
    *,
    detail_runtime_plan: DetailRuntimePlan,
) -> int:
    detail_scope = None
    source_listing_crawl_job_id = None
    if detail_runtime_plan.backlog_scope_kind == "source_backlog":
        if detail_runtime_plan.source_site == "offertoday":
            detail_scope = "global"
    elif detail_runtime_plan.backlog_scope_kind == "listing_batch":
        source_listing_crawl_job_id = detail_runtime_plan.source_listing_crawl_job_id
        if detail_runtime_plan.source_site == "offertoday":
            detail_scope = "listing_batch"
    return crawl_job_listing_repository.count_future_detail_targets(
        db,
        source_site=detail_runtime_plan.source_site,
        source_listing_crawl_job_id=source_listing_crawl_job_id,
        detail_scope=detail_scope,
        category_ids=detail_runtime_plan.classification_ids,
        dispatch_plan_id=detail_runtime_plan.dispatch_plan_id,
    )


def _locked_job_id(job: CrawlJob) -> UUID:
    # ORM defaults are optional until flush. Only persisted jobs can be locked.
    assert isinstance(job.id, UUID)
    return job.id


class CrawlProgressReporter:
    """Persists crawl lifecycle events and synchronizes listing/detail run metrics."""

    def __init__(
        self,
        session_factory,
        *,
        crawl_job_repository: CrawlJobRepository,
        crawl_job_listing_repository: CrawlJobListingRepository,
    ) -> None:
        self.session_factory = session_factory
        self.crawl_job_repository = crawl_job_repository
        self.crawl_job_listing_repository = crawl_job_listing_repository
        self._validated_progress_plan: tuple[tuple, DetailRuntimePlan] | None = None

    def _progress_plan(
        self, db, crawl_job: CrawlJob, source_site: str, version: tuple | None,
    ) -> DetailRuntimePlan:
        # The job row is locked and refreshed before this call. Only reuse an
        # immutable projection within this runtime. Live status counts never cache.
        cached = self._validated_progress_plan
        if version is not None and cached is not None and cached[0] == version:
            plan = cached[1]
            if (
                plan.crawl_job_id == crawl_job.id
                and plan.dispatch_plan_id == crawl_job.dispatch_plan_id
                and plan.dispatch_plan_fingerprint == crawl_job.dispatch_plan_fingerprint
                and plan.source_site == crawl_job.source_site == source_site
            ):
                return plan
        assert isinstance(crawl_job.id, UUID)
        authority = DispatchPlanService(db).load_execution_authority(crawl_job.id)
        assert authority is not None
        plan = build_detail_runtime_plan(authority, expected_source_site=source_site)
        self._validated_progress_plan = (version, plan) if version is not None else None
        return plan

    def write_progress_event(
        self,
        *,
        crawl_job_id,
        event_type: str,
        payload: dict[str, Any],
        emitted_by: str,
    ) -> None:
        db = self.session_factory()
        try:
            self.crawl_job_repository.append_event(
                db,
                crawl_job_id=crawl_job_id,
                event_type=event_type,
                payload=dict(payload or {}),
                emitted_by=emitted_by,
                worker_update=True,
                auto_commit=False,
            )
            # The caller only needs durability. Refreshing the ORM event
            # would fetch and decode the full page a second time.
            db.commit()
        finally:
            db.close()

    def merge_metrics(
        self,
        *,
        crawl_job_id,
        metrics_patch: dict[str, Any],
    ) -> None:
        db = self.session_factory()
        try:
            self.crawl_job_repository.merge_metrics(
                db,
                crawl_job_id=crawl_job_id,
                metrics_patch=dict(metrics_patch or {}),
                worker_update=True,
                auto_commit=False,
            )
            db.commit()
        except Exception:
            db.rollback()
            raise
        finally:
            db.close()

    def mark_started(
        self,
        *,
        crawl_job_id,
        source_site: str,
        payload: dict[str, Any] | None = None,
        metrics: dict[str, Any] | None = None,
        emitted_by: str | None = None,
    ) -> None:
        self.record_runtime_event(
            crawl_job_id=crawl_job_id,
            status="running",
            event_type="crawl.started",
            payload={
                "source_site": str(source_site).strip().lower(),
                **dict(payload or {}),
            },
            emitted_by=emitted_by or f"{source_site}-crawl",
            started_at=utc_now(),
            completed_at=None,
            error_message=None,
            metrics=metrics or {},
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
        self.record_runtime_event(
            crawl_job_id=crawl_job_id,
            status="completed",
            event_type="crawl.completed",
            payload=dict(payload or {}),
            emitted_by=emitted_by or f"{source_site}-crawl",
            completed_at=utc_now(),
            error_message=error_message,
            metrics=metrics or {},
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
        failure_payload = dict(payload or {})
        failure_payload.setdefault("error", error_message)
        self.record_runtime_event(
            crawl_job_id=crawl_job_id,
            status="failed",
            event_type="crawl.failed",
            payload=failure_payload,
            emitted_by=emitted_by or f"{source_site}-crawl",
            completed_at=utc_now(),
            error_message=error_message,
            metrics=metrics or {},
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
        self.record_runtime_event(
            crawl_job_id=crawl_job_id,
            status="manual_action_required",
            event_type="crawl.manual_action_required",
            payload={
                "source_site": str(source_site).strip().lower(),
                "request_payload": dict(request_payload or {}),
                "manual_action": dict(payload or {}),
                "error": error_message,
            },
            emitted_by=f"{source_site}-crawl",
            completed_at=utc_now(),
            error_message=error_message,
        )

    def record_runtime_event(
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
        db = self.session_factory()
        try:
            self.crawl_job_repository.record_runtime_event(
                db,
                crawl_job_id=crawl_job_id,
                status=status,
                event_type=event_type,
                payload=dict(payload or {}),
                emitted_by=emitted_by,
                started_at=started_at,
                completed_at=completed_at,
                error_message=error_message,
                metrics=metrics,
                auto_commit=True,
            )
        finally:
            db.close()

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
        return self.crawl_job_repository.append_event(
            db,
            crawl_job_id=detail_crawl_job_id,
            event_type="crawl.detail_persisted",
            payload={
                "detail_crawl_job_id": str(detail_crawl_job_id),
                "source_job_id": str(source_job_id),
                "encrypted_job_id": str(encrypted_job_id),
                "encrypted_job_id_source": str(encrypted_job_id_source),
                "listing_ids": [str(listing_id) for listing_id in listing_ids],
                "published_job_id": str(published_job_id),
                "response_identity_hash": str(response_identity_hash),
            },
            emitted_by="offertoday-detail-pipeline",
            auto_commit=False,
        )

    def sync_detail_transition_metrics(self, db, *, listing, detail_crawl_job_id) -> None:
        self.sync_detail_group_transition_metrics(
            db,
            listings=(listing,),
            detail_crawl_job_id=detail_crawl_job_id,
        )

    def sync_detail_group_transition_metrics(
        self,
        db,
        *,
        listings,
        detail_crawl_job_id,
        locked_detail_job: CrawlJob | None = None,
    ) -> None:
        normalized_listings = tuple(listings)
        for source_site in sorted({listing.source_site for listing in normalized_listings}):
            ids = {row.crawl_job_id for row in normalized_listings if row.source_site == source_site}
            # Workers lock the detail job before its members, then the listing
            # jobs in ID order. Keep large groups bounded and support legacy
            # combined crawls whose listing and detail metrics share one job.
            listing_jobs = []
            if locked_detail_job is not None and locked_detail_job.id not in ids and len(ids) <= 500:
                listing_jobs = self.crawl_job_repository.lock_progress_rows(db, ids)
            else:
                self.sync_listing_batches(db, source_site=source_site, crawl_job_ids=ids)
            self.sync_detail_run_metrics(
                db,
                detail_crawl_job_id=detail_crawl_job_id,
                source_site=source_site,
                locked_detail_job=locked_detail_job,
                locked_listing_jobs=listing_jobs,
            )

    def sync_listing_batches(self, db, *, source_site: str, crawl_job_ids) -> None:
        # Agree on the same lock order even if two workers see reversed siblings.
        for ids in batched(sorted(set(crawl_job_ids), key=str), 500):
            if len(ids) == 1:
                self.sync_listing_metrics(
                    db, crawl_job_id=ids[0], source_site=source_site, skipped_existing_delta=0,
                )
                continue
            jobs = self.crawl_job_repository.lock_progress_rows(db, ids)
            counts = self.crawl_job_listing_repository.count_progress_batches(
                db, crawl_job_ids=ids, source_site=source_site,
            )
            self.crawl_job_repository.merge_progress_batch_metrics(
                db, jobs=jobs,
                patches={
                    job.id: self._listing_patch(job, counts[_locked_job_id(job)])
                    for job in jobs
                },
            )

    def sync_listing_metrics(
        self,
        db,
        *,
        crawl_job_id,
        source_site: str,
        skipped_existing_delta: int,
        raw_job_ids_delta: int = 0,
        page_progress: dict[str, Any] | None = None,
        staging_page: bool = False,
    ) -> None:
        crawl_job = self.crawl_job_repository.lock_progress_row(db, crawl_job_id)
        if staging_page:
            # Detail work still updates metrics of completed listing jobs.
            # Only a fresh page needs an active listing owner.
            require_active_worker(getattr(crawl_job, "status", None), crawl_job_id)
            if getattr(crawl_job, "source_site", source_site) != source_site:
                raise ValueError("Listing source differs from the current crawl job")
        counts = self.crawl_job_listing_repository.count_detail_statuses(
            db,
            source_site=source_site,
            source_listing_crawl_job_id=crawl_job_id,
        )
        patch = self._listing_patch(crawl_job, counts, skipped_existing_delta, raw_job_ids_delta)
        if page_progress is not None:
            patch.update(
                pages_processed=page_progress["pages_processed"],
                listing_pages_requested=page_progress["pages_processed"],
                job_ids_collected=page_progress["job_ids_collected"],
                jobs_skipped_existing=page_progress["jobs_skipped_existing"],
            )
        self.crawl_job_repository.merge_locked_metrics(
            db, crawl_job=crawl_job, metrics_patch=patch,
        )

    @staticmethod
    def _listing_patch(
        crawl_job: CrawlJob, counts: dict[str, int],
        skipped_existing_delta: int = 0, raw_job_ids_delta: int = 0,
    ) -> dict[str, Any]:
        listings_staged = sum(int(value or 0) for value in counts.values())
        existing_metrics = dict(getattr(crawl_job, "metrics", None) or {})
        skipped_existing_total = int(existing_metrics.get("jobs_skipped_existing") or 0) + int(
            skipped_existing_delta or 0
        )
        raw_job_ids_total = int(existing_metrics.get("raw_job_ids_collected") or 0) + int(
            raw_job_ids_delta or 0
        )
        metrics_patch: dict[str, Any] = {
            "listings_staged": listings_staged,
            "detail_pending": int(counts.get("pending", 0)),
            "detail_running": int(counts.get("running", 0)),
            "detail_completed": int(counts.get("completed", 0)),
            "detail_failed": int(counts.get("failed", 0)),
            "detail_manual_action_required": int(counts.get("manual_action_required", 0)),
            "detail_terminal_unavailable": int(counts.get("terminal_unavailable", 0)),
            "detail_identity_conflict": int(counts.get("identity_conflict", 0)),
            "jobs_skipped_existing": skipped_existing_total,
        }
        if raw_job_ids_delta or "raw_job_ids_collected" in existing_metrics:
            metrics_patch["raw_job_ids_collected"] = raw_job_ids_total
        return metrics_patch

    def sync_detail_run_metrics(
        self,
        db,
        *,
        detail_crawl_job_id,
        source_site: str,
        locked_detail_job: CrawlJob | None = None,
        locked_listing_jobs: list[CrawlJob] | None = None,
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
    ) -> dict[str, Any]:
        """Persist and return the same live counts for the worker and the control board."""
        snapshot_status_counts: dict[str, int] | None = None
        snapshot_run_cap: int | None = None
        crawl_job = locked_detail_job or self.crawl_job_repository.lock_progress_row(
            db, detail_crawl_job_id,
        )
        if getattr(crawl_job, "dispatch_plan_id", None) is not None:
            assert isinstance(crawl_job.dispatch_plan_id, UUID)
            assert isinstance(crawl_job.id, UUID)
            snapshot = DispatchPlanRepository.detail_progress_snapshot(
                db,
                plan_id=crawl_job.dispatch_plan_id,
                job_id=crawl_job.id,
                fingerprint=str(crawl_job.dispatch_plan_fingerprint or ""),
                source_site=str(crawl_job.source_site or ""),
            )
            runtime_plan = self._progress_plan(
                db, crawl_job, source_site, snapshot.version if snapshot else None,
            )
            snapshot_run_cap = runtime_plan.complete_run_cap
            if snapshot_target_count is None:
                snapshot_target_count = runtime_plan.selected_target_count
            snapshot_status_counts = (
                _primary_status_counts(snapshot.primary_counts)
                if snapshot is not None
                else runtime_plan_status_counts(
                    self.crawl_job_listing_repository, db, detail_runtime_plan=runtime_plan,
                    detail_crawl_job_id=detail_crawl_job_id,
                )
            )
            if snapshot_remaining_target_count is None:
                snapshot_remaining_target_count = snapshot_status_counts["remaining"]
            if live_future_eligible_target_count is None:
                live_future_eligible_target_count = count_live_future_eligible(
                    self.crawl_job_listing_repository,
                    db,
                    detail_runtime_plan=runtime_plan,
                )
            if snapshot_cutoff_at is None:
                snapshot_cutoff_at = runtime_plan.snapshot_cutoff_at.isoformat()
        listing_patches = {}
        if locked_listing_jobs:
            counts = self.crawl_job_listing_repository.count_progress_batches(
                db, crawl_job_ids=map(_locked_job_id, locked_listing_jobs),
                source_site=source_site, detail_crawl_job_id=_locked_job_id(crawl_job),
            )
            run_counts = counts[_locked_job_id(crawl_job)]
            listing_patches = {
                job.id: self._listing_patch(job, counts[_locked_job_id(job)])
                for job in locked_listing_jobs
            }
        else:
            run_counts = self.crawl_job_listing_repository.count_detail_statuses_for_detail_crawl_job(
                db, detail_crawl_job_id=detail_crawl_job_id, source_site=source_site,
            )
        metrics_patch: dict[str, Any] = {
            "detail_run_completed": int(run_counts.get("completed", 0)),
            "detail_run_failed": int(run_counts.get("failed", 0)),
            "detail_run_manual_action_required": int(run_counts.get("manual_action_required", 0)),
            "detail_run_terminal_unavailable": int(run_counts.get("terminal_unavailable", 0)),
            "detail_run_identity_conflict": int(run_counts.get("identity_conflict", 0)),
        }
        if selected_rows is not None:
            metrics_patch["detail_selected_rows"] = int(selected_rows)
        if skipped_existing_rows is not None:
            metrics_patch["detail_skipped_existing_rows"] = int(skipped_existing_rows)
        if target_rows is not None:
            metrics_patch["detail_target_rows"] = int(target_rows)
        if distinct_selected_ids is not None:
            metrics_patch["detail_distinct_selected_ids"] = int(distinct_selected_ids)
        if reconciled_rows is not None:
            metrics_patch["detail_reconciled_rows"] = int(reconciled_rows)
        if duplicate_rows is not None:
            metrics_patch["detail_duplicate_rows"] = int(duplicate_rows)
        if snapshot_target_count is not None:
            metrics_patch["detail_snapshot_target_count"] = int(snapshot_target_count)
        if snapshot_remaining_target_count is not None:
            metrics_patch["detail_snapshot_remaining_count"] = int(
                snapshot_remaining_target_count
            )
        if live_future_eligible_target_count is not None:
            metrics_patch["detail_live_future_eligible_count"] = int(
                live_future_eligible_target_count
            )
        if snapshot_cutoff_at is not None:
            metrics_patch["detail_snapshot_cutoff_at"] = snapshot_cutoff_at
        if snapshot_status_counts is not None:
            metrics_patch.update(
                {
                    "detail_snapshot_fetched_count": snapshot_status_counts["completed"],
                    "detail_snapshot_failed_count": snapshot_status_counts["failed"],
                    "detail_snapshot_manual_action_count": snapshot_status_counts[
                        "manual_action_required"
                    ],
                    "detail_snapshot_unavailable_count": snapshot_status_counts[
                        "terminal_unavailable"
                    ],
                    "detail_snapshot_identity_conflict_count": snapshot_status_counts[
                        "identity_conflict"
                    ],
                }
            )
        if snapshot_run_cap is not None:
            metrics_patch["detail_run_cap"] = snapshot_run_cap
        if locked_listing_jobs:
            self.crawl_job_repository.merge_progress_batch_metrics(
                db, jobs=[*locked_listing_jobs, crawl_job],
                patches={**listing_patches, crawl_job.id: metrics_patch},
            )
        else:
            self.crawl_job_repository.merge_locked_metrics(
                db, crawl_job=crawl_job, metrics_patch=metrics_patch,
            )
        return metrics_patch
