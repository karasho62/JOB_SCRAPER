"""Frozen listing membership and atomic outcomes for connector and LinkedIn flows."""

import asyncio
from collections import Counter, deque
from collections.abc import Callable, Iterator, Sequence
from itertools import batched
import logging
from typing import Any
from datetime import datetime
from uuid import UUID

from sqlalchemy import func, select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import defer

from app.crawl_cancellation import CrawlCancellationRequested
from app.crawl_control.detail_runtime import DetailRuntimePlan
from app.crawl_control.errors import DispatchPlanStaleError
from app.database import runtime_table_names
from app.models.crawl_job import CrawlJob
from app.models.crawl_job_listing import CrawlJobListing
from app.repositories.crawl_job_listing_repository import CrawlJobListingRepository
from app.repositories.crawl_job_repository import CrawlJobRepository
from app.scraper.isolated_worker_pool import run_worker_io
from app.services.crawl_job_runtime import CrawlJobRuntime
from app.utils.time import utc_now


logger = logging.getLogger(__name__)

# The run cap controls the number of targets. This only bounds the amount
# of listing JSON resident at once, including for feed-hydrated sources.
_DETAIL_SEGMENT_SIZE = 256
DetailItem = dict[str, Any]
DetailMapper = Callable[[CrawlJobListing, tuple[UUID, ...]], DetailItem]


class DetailWorkQueue:
    """One ordered reader shared by all workers, with no session between segments."""

    def __init__(self, target_count: int, load: Callable[[int, int], list[DetailItem]]) -> None:
        self.target_count = target_count
        self.loaded_count = 0
        self._load = load
        self._offset = 0
        self._items: deque[DetailItem] = deque()
        self._lock = asyncio.Lock()

    async def take(self) -> DetailItem | None:
        async with self._lock:
            while not self._items and self._offset < self.target_count:
                end = min(self.target_count, self._offset + _DETAIL_SEGMENT_SIZE)
                try:
                    items = await run_worker_io(self._load, self._offset, end)
                except BaseException:
                    # A sibling waiting on the lock must not re-read a failed
                    # segment while the coordinator is stopping the pool.
                    self._offset = self.target_count
                    raise
                self._offset = end
                self.loaded_count += len(items)
                self._items.extend(items)
            return self._items.popleft() if self._items else None


def standalone_detail_queue(
    session_factory: Any,
    *,
    source_site: str,
    crawl_job_uuid: UUID | None,
    to_item: DetailMapper,
    limit: int | None = None,
    resume_job_id: str | None = None,
) -> DetailWorkQueue:
    """Snapshot IDs once, then reload only still-eligible rows, never a moving OFFSET."""
    repository = CrawlJobListingRepository()

    def candidates(db):
        if source_site == "linkedin":
            return repository.ordered_detail_candidates(
                db, source_site=source_site, detail_crawl_job_id=crawl_job_uuid,
            )
        return db.query(CrawlJobListing).filter(
            CrawlJobListing.source_site == source_site,
            CrawlJobListing.detail_status.in_(("pending", "failed", "manual_action_required")),
        ).order_by(CrawlJobListing.created_at, CrawlJobListing.listing_rank, CrawlJobListing.id)

    with session_factory() as db:
        keys = []
        if CrawlJobListing.__tablename__ in runtime_table_names(db):
            query = candidates(db).with_entities(CrawlJobListing.id, CrawlJobListing.source_job_id)
            if limit is not None:
                query = query.limit(limit)
            keys = [(lid, job_id) for lid, job_id in query.yield_per(500)]
    if resume_job_id:
        keys.sort(key=lambda pair: pair[1] != resume_job_id)

    def read_segment(start: int, end: int) -> list[DetailItem]:
        segment = keys[start:end]
        with session_factory() as db:
            rows = candidates(db).filter(
                CrawlJobListing.id.in_([lid for lid, _ in segment])
            ).options(defer(CrawlJobListing.detail_payload))
            by_key = {(row.id, row.source_job_id): row for row in rows}
            return [to_item(by_key[key], (key[0],)) for key in segment if key in by_key]

    return DetailWorkQueue(len(keys), read_segment)


def frozen_detail_queue(
    session_factory: Any,
    *,
    source_site: str,
    plan: Any,
    crawl_job_uuid: UUID | None,
    to_item: DetailMapper,
) -> DetailWorkQueue:
    """Read only dispatched members. Recheck each segment immediately before use."""
    if getattr(plan, "source_site", source_site) != source_site or (
        getattr(plan, "crawl_job_id", None) is not None
        and str(plan.crawl_job_id) != str(crawl_job_uuid)
    ):
        raise DispatchPlanStaleError(
            "Detail plan belongs to another worker", reason="detail_runtime_authority_mismatch"
        )
    targets = tuple(plan.targets)
    cap = getattr(plan, "complete_run_cap", None)
    if cap is not None:
        targets = targets[: max(0, int(cap))]
    repository = CrawlJobListingRepository()
    executor = CrawlJobRuntime(crawl_job_listing_repository=repository).detail_executor

    def read_segment(start: int, end: int) -> list[DetailItem]:
        with session_factory() as db:
            return [
                to_item(row, ids)
                for row, ids in _segment_groups(
                    db, repository, executor, plan, targets[start:end], source_site, crawl_job_uuid,
                )
            ]

    return DetailWorkQueue(len(targets), read_segment)


def _segment_groups(
    db: Any,
    repository: CrawlJobListingRepository,
    executor: Any,
    plan: Any,
    segment: tuple[Any, ...],
    source_site: str,
    crawl_job_uuid: UUID | None,
) -> Iterator[tuple[CrawlJobListing, tuple[UUID, ...]]]:
    if isinstance(plan, DetailRuntimePlan):
        # Reuse the same identity, ownership, fingerprint and resume checks
        # as the specialized browser workers. Never broaden an empty plan.
        rows = executor.load_runtime_plan_rows(
            db,
            detail_runtime_plan=plan,
            runtime_targets=segment,
            detail_crawl_job_id=crawl_job_uuid,
            include_detail_payload=False,
        )
    else:
        # Standalone callers can supply an ID-only snapshot.
        rows = repository.list_by_ids(
            db, listing_ids=[UUID(str(lid)) for target in segment for lid in target.listing_ids],
            include_detail_payload=False,
        )
    by_id = {row.id: row for row in rows}
    for target in segment:
        ids = tuple(lid if isinstance(lid, UUID) else UUID(str(lid)) for lid in target.listing_ids)
        if not ids or (isinstance(plan, DetailRuntimePlan) and ids[0] not in by_id):
            continue
        primary = by_id.get(ids[0])
        # Dispatch groups by stripped source ID. The runtime fingerprints above
        # still reject any edit to the original row after the plan was frozen.
        fallback_id = primary.source_job_id if primary is not None else ""
        source_id = str(getattr(target, "source_job_id", fallback_id) or "").strip()
        if not source_id or primary is None or any(
            lid not in by_id
            or by_id[lid].source_site != source_site
            or by_id[lid].source_job_id.strip() != source_id
            for lid in ids
        ):
            raise DispatchPlanStaleError(
                "Frozen detail membership changed", reason="detail_target_identity_changed"
            )
        if primary.detail_status not in {
            "completed",
            "terminal_unavailable",
            "identity_conflict",
        }:
            yield primary, ids


def detail_snapshot_metrics_for_plan(session_factory: Any, plan: Any) -> dict[str, Any]:
    """Read only status columns, not the potentially large listing and detail JSON."""
    targets = tuple(plan.targets)
    cap = getattr(plan, "complete_run_cap", None)
    run_cap = max(0, int(cap)) if cap is not None else len(targets)
    ids = (t.listing_ids[0] for t in targets[:run_cap] if t.listing_ids)
    target_count = 0
    counts: Counter[str] = Counter()
    owned: Counter[str] = Counter()
    owner = getattr(plan, "crawl_job_id", None)
    owner = UUID(str(owner)) if owner is not None else None
    with session_factory() as db:
        if owner is not None:
            committed = db.scalar(select(CrawlJob.metrics).where(CrawlJob.id == owner)) or {}
        else:
            committed = {}
        status = CrawlJobListing.detail_status
        last_owner = CrawlJobListing.last_detail_crawl_job_id
        for chunk in batched(ids, 500):
            target_count += len(chunk)
            keys = [lid if isinstance(lid, UUID) else UUID(str(lid)) for lid in chunk]
            for state, claimed_by, count in db.execute(
                select(status, last_owner, func.count())
                .where(CrawlJobListing.id.in_(keys))
                .group_by(status, last_owner)
            ):
                counts[state] += count
                if owner is not None and claimed_by == owner:
                    owned[state] += count
    settled = sum(
        counts[key] for key in ("completed", "failed", "terminal_unavailable", "identity_conflict")
    )
    result: dict[str, Any] = {
        "detail_target_rows": target_count,
        "detail_snapshot_target_count": target_count,
        "detail_snapshot_fetched_count": counts["completed"],
        "detail_snapshot_failed_count": counts["failed"],
        "detail_snapshot_manual_action_count": counts["manual_action_required"],
        "detail_snapshot_unavailable_count": counts["terminal_unavailable"],
        "detail_snapshot_remaining_count": max(target_count - settled, 0),
        "detail_run_cap": run_cap,
    }
    if owner is not None:
        # One job can span several manual pauses and worker generations.
        # Count each primary once, and keep fetch counts for this attempt separate.
        result.update({
            "detail_run_completed": owned["completed"],
            "detail_run_failed": owned["failed"],
            "detail_run_manual_action_required": owned["manual_action_required"],
            "detail_run_terminal_unavailable": owned["terminal_unavailable"],
        })
        for key in ("jobs_created", "jobs_updated", "jobs_skipped"):
            if f"ingest_{key}" in committed:
                result[key] = int(committed[f"ingest_{key}"] or 0)
        if any(key in result for key in ("jobs_created", "jobs_updated", "jobs_skipped")):
            result["jobs_saved"] = result.get("jobs_created", 0) + result.get("jobs_updated", 0)
    cutoff_at = getattr(plan, "snapshot_cutoff_at", None)
    if cutoff_at is not None:
        result["detail_snapshot_cutoff_at"] = (
            cutoff_at.isoformat() if hasattr(cutoff_at, "isoformat") else str(cutoff_at)
        )
    return result


def record_detail_progress(
    session_factory: Any, *, crawl_job_uuid: UUID | None, metrics_patch: dict[str, Any],
) -> None:
    if crawl_job_uuid is None:
        return
    try:
        with session_factory() as db, db.begin():
            CrawlJobRepository().merge_metrics(
                db,
                crawl_job_id=crawl_job_uuid,
                metrics_patch=metrics_patch,
                worker_update=True,
                auto_commit=False,
            )
    except CrawlCancellationRequested:
        # A paused or replaced worker must leave the current snapshot alone.
        return
    except SQLAlchemyError as exc:
        logger.warning(
            "Crawl progress update failed job=%s error_type=%s", crawl_job_uuid, type(exc).__name__,
        )


def apply_listing_status(
    db: Any,
    *,
    listing_ids: Sequence[str | UUID],
    status: str,
    crawl_job_uuid: UUID | None = None,
    published_job_id: str | None = None,
    detail_payload: dict[str, Any] | None = None,
    count_attempt: bool = True,
    attempt_started_at: datetime | None = None,
    error_message: str | None = None,
) -> None:
    parsed_ids = [UUID(str(raw)) for raw in listing_ids]
    if not parsed_ids:
        return
    worker = (
        CrawlJobRepository.lock_active_worker(db, crawl_job_uuid) if crawl_job_uuid is not None else None
    )
    now = utc_now()
    updates: dict[str, Any] = {"detail_status": status, "detail_completed_at": now}
    if count_attempt:
        updates["detail_attempts"] = CrawlJobListing.detail_attempts + 1
        updates["detail_started_at"] = attempt_started_at or now
    if status == "running":
        updates.update(detail_started_at=now, detail_completed_at=None, detail_error_message=None)
    if detail_payload is not None:
        updates["detail_payload"] = detail_payload
    if crawl_job_uuid is not None:
        updates["last_detail_crawl_job_id"] = crawl_job_uuid
    if status == "completed":
        updates["detail_error_message"] = None
        updates["published_job_id"] = UUID(str(published_job_id)) if published_job_id else None
    elif error_message is not None:
        updates["detail_error_message"] = error_message[:1000]
    CrawlJobListingRepository.update_owned_detail_rows(
        db, listing_ids=parsed_ids, detail_crawl_job_id=crawl_job_uuid, updates=updates,
        attempt_started_at=attempt_started_at, locked_job=worker,
    )


def mark_listing_detail_status(session_factory: Any, **kwargs: Any) -> None:
    with session_factory() as db, db.begin():
        apply_listing_status(db, **kwargs)
