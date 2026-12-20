from __future__ import annotations

from collections import defaultdict
from collections.abc import Mapping
from typing import Any, cast
from uuid import UUID

from sqlalchemy import JSON, Row, String, and_, case, column, desc, func, or_, select, true
from sqlalchemy.orm import Session, defer, lazyload, load_only, selectinload

from app.database import runtime_table_names

from app.models.crawl_job import CrawlJob, CrawlJobEvent
from app.models.schedule import ScheduleExecution
from app.crawl_cancellation import require_active_worker, require_flow_owner, runtime_transition_allowed
from app.services.source_sites import SUPPORTED_SOURCE_SITES
from app.services.source_verification import register_pause
from app.utils.time import utc_now
from app.workers.event_types import INGEST_ITEM_SETTLED_EVENT_TYPE

_HEADLESS_DEFAULT_CRAWL_SOURCES = tuple(
    source_site
    for source_site in SUPPORTED_SOURCE_SITES
    if source_site not in {"jobsdb", "ctgoodjobs"}
)

_UNSET = object()


class CrawlJobRepository:
    """Repository for durable crawl jobs and their ordered event history."""

    def create_crawl_job(
        self,
        db: Session,
        *,
        source_site: str,
        trigger_type: str,
        request_payload: dict[str, Any],
        requested_by: str | None = None,
        schedule_id=None,
        dispatch_plan_id=None,
        dispatch_plan_fingerprint: str | None = None,
        status: str = "queued",
        crawl_job_id=None,
        auto_commit: bool = True,
    ) -> CrawlJob:
        if (dispatch_plan_id is None) != (dispatch_plan_fingerprint is None):
            raise ValueError(
                "Crawl Job Dispatch Plan ID and fingerprint must be supplied together"
            )
        if (
            dispatch_plan_fingerprint is not None
            and len(dispatch_plan_fingerprint) != 64
        ):
            raise ValueError("Crawl Job Dispatch Plan fingerprint must be SHA-256")
        crawl_job_kwargs = {
            "source_site": source_site,
            "trigger_type": trigger_type,
            "schedule_id": schedule_id,
            "dispatch_plan_id": dispatch_plan_id,
            "dispatch_plan_fingerprint": dispatch_plan_fingerprint,
            "status": status,
            "request_payload": request_payload,
            "requested_by": requested_by,
        }
        if crawl_job_id is not None:
            crawl_job_kwargs["id"] = crawl_job_id
        crawl_job = CrawlJob(**crawl_job_kwargs)
        db.add(crawl_job)
        if auto_commit:
            db.commit()
            db.refresh(crawl_job)
        else:
            db.flush()
        return crawl_job

    def append_event(
        self,
        db: Session,
        *,
        crawl_job_id,
        event_type: str,
        payload: dict[str, Any],
        emitted_by: str | None = None,
        auto_commit: bool = True,
        worker_update: bool = False,
    ) -> CrawlJobEvent:
        # Serialize sequence allocation without pulling request/resume JSON or runs.
        parent = (
            db.query(CrawlJob.id, CrawlJob.status, CrawlJob.prefect_flow_run_id)
            .filter(CrawlJob.id == crawl_job_id)
            .with_for_update(key_share=True)
            .one_or_none()
        )
        if parent is None:
            raise ValueError(f"Crawl job not found: {crawl_job_id}")

        require_flow_owner(parent.id, parent.prefect_flow_run_id, parent.status)
        if worker_update:
            require_active_worker(parent.status, parent.id)

        event = self._add_locked_event(
            db, crawl_job_id=crawl_job_id, event_type=event_type, payload=payload, emitted_by=emitted_by,
        )
        if auto_commit:
            db.commit()
            db.refresh(event)
        else:
            db.flush()
        return event

    @staticmethod
    def _add_locked_event(
        db: Session, *, crawl_job_id, event_type: str, payload: dict[str, Any], emitted_by: str | None,
    ) -> CrawlJobEvent:
        # The parent was locked in a preceding statement. Allocate the next
        # sequence in the INSERT so there is no separate round trip for MAX.
        next_sequence = (
            select(func.coalesce(func.max(CrawlJobEvent.sequence_no), 0) + 1)
            .where(CrawlJobEvent.crawl_job_id == crawl_job_id)
            .scalar_subquery()
        )
        event = CrawlJobEvent(
            crawl_job_id=crawl_job_id, sequence_no=cast(Any, next_sequence),
            event_type=event_type, payload=payload, emitted_by=emitted_by,
        )
        db.add(event)
        return event

    def get_crawl_job_by_id(
        self,
        db: Session,
        crawl_job_id,
        *,
        include_runs: bool = False,
    ) -> CrawlJob | None:
        query = db.query(CrawlJob)
        if include_runs:
            query = query.options(selectinload(CrawlJob.crawl_runs))
        return query.filter(CrawlJob.id == crawl_job_id).first()

    @staticmethod
    def get_ingest_policy(db: Session, crawl_job_id) -> tuple[str, bool] | None:
        """Project only the source and skip flag, even for large frozen plans."""
        row = db.execute(
            select(
                CrawlJob.source_site, CrawlJob.request_payload["skip_existing"],
                CrawlJob.status, CrawlJob.prefect_flow_run_id,
            ).where(CrawlJob.id == crawl_job_id)
        ).one_or_none()
        if row is None:
            return None
        require_flow_owner(crawl_job_id, row.prefect_flow_run_id, row.status)
        require_active_worker(row.status, crawl_job_id)
        return row.source_site, bool(row[1])

    def get_active_listing_trigger(self, db: Session, crawl_job_id, *, source_site: str) -> str:
        """Reject mismatched batches before looking up or modifying historical rows."""
        row = db.execute(
            select(CrawlJob.trigger_type, CrawlJob.source_site, CrawlJob.status, CrawlJob.prefect_flow_run_id)
            .where(CrawlJob.id == crawl_job_id)
        ).one_or_none()
        if row is None:
            raise ValueError(f"Crawl job not found: {crawl_job_id}")
        require_flow_owner(crawl_job_id, row.prefect_flow_run_id, row.status)
        require_active_worker(row.status, crawl_job_id)
        if row.source_site != source_site:
            raise ValueError("Listing source differs from the current crawl job")
        return str(row.trigger_type)

    @staticmethod
    def lock_active_worker(db: Session, crawl_job_id) -> Row[Any]:
        """Lock and return the worker's source and plan without loading its payload."""
        row = db.execute(
            select(
                CrawlJob.status, CrawlJob.prefect_flow_run_id,
                CrawlJob.source_site, CrawlJob.dispatch_plan_id,
            )
            .where(CrawlJob.id == crawl_job_id).with_for_update(key_share=True)
        ).one_or_none()
        if row is None:
            raise ValueError(f"Crawl job not found: {crawl_job_id}")
        require_flow_owner(crawl_job_id, row.prefect_flow_run_id, row.status)
        require_active_worker(row.status, crawl_job_id)
        return row

    def lock_progress_row(self, db: Session, crawl_job_id) -> CrawlJob:
        return self.lock_progress_rows(db, (crawl_job_id,))[0]

    def lock_progress_rows(self, db: Session, crawl_job_ids) -> list[CrawlJob]:
        """Refresh under NO KEY UPDATE before reading counts or merging deltas.

        The application runs with autoflush disabled. Flush the worker's own
        changes first so populate_existing cannot discard an earlier patch.
        NO KEY UPDATE lets unrelated foreign-key references proceed.
        """
        db.flush()
        ids = tuple(dict.fromkeys(crawl_job_ids))
        jobs = (
            db.query(CrawlJob)
            .options(
                lazyload(CrawlJob.crawl_runs),
                load_only(
                    CrawlJob.id, CrawlJob.status, CrawlJob.metrics, CrawlJob.source_site,
                    CrawlJob.prefect_flow_run_id,
                    CrawlJob.dispatch_plan_id, CrawlJob.dispatch_plan_fingerprint,
                    CrawlJob.started_at, CrawlJob.completed_at, CrawlJob.error_message,
                ),
            )
            .filter(CrawlJob.id.in_(ids))
            .order_by(CrawlJob.id)
            .populate_existing()
            .with_for_update(key_share=True)
            .all()
        )
        if len(jobs) != len(ids):
            missing = set(map(str, ids)) - {str(job.id) for job in jobs}
            raise ValueError(f"Crawl job not found: {min(missing)}")
        for job in jobs:
            require_flow_owner(job.id, job.prefect_flow_run_id, job.status)
        return jobs

    def get_crawl_job_by_id_for_update(self, db: Session, crawl_job_id) -> CrawlJob | None:
        return (
            db.query(CrawlJob)
            .filter(CrawlJob.id == crawl_job_id)
            .populate_existing()
            .with_for_update()
            .one_or_none()
        )

    @staticmethod
    def _manual_detail_filter():
        return and_(
            CrawlJob.trigger_type == "manual",
            CrawlJob.schedule_id.is_(None),
            func.lower(CrawlJob.request_payload["crawl_phase"].as_string()) == "detail",
        )

    @classmethod
    def active_counts_and_detail_conflicts(
        cls, db: Session, *, statuses: set[str] | frozenset[str],
    ) -> tuple[dict[str, int], dict[str, UUID]]:
        """Return active counts and newest manual detail IDs without loading job payloads."""
        result = db.execute(
            select(CrawlJob.source_site, CrawlJob.id, cls._manual_detail_filter())
            .where(CrawlJob.status.in_(statuses))
            .order_by(CrawlJob.queued_at.desc(), CrawlJob.id)
        )
        counts: dict[str, int] = defaultdict(int)
        conflicts: dict[str, UUID] = {}
        for site, job_id, is_detail in result:
            source = str(site).strip().lower()
            counts[source] += 1
            if is_detail:
                conflicts.setdefault(source, job_id)
        return counts, conflicts

    def list_active_manual_detail_jobs_for_update(
        self,
        db: Session,
        *,
        source_site: str,
        statuses: set[str],
    ) -> list[CrawlJob]:
        return (
            db.query(CrawlJob)
            .options(load_only(CrawlJob.id), lazyload("*"))
            .filter(
                CrawlJob.source_site == source_site,
                self._manual_detail_filter(),
                CrawlJob.status.in_(statuses),
            )
            .order_by(CrawlJob.id)
            .with_for_update()
            .all()
        )

    def count_active_manual_detail_jobs(
        self,
        db: Session,
        *,
        statuses: set[str] | frozenset[str],
    ) -> int:
        return int(db.scalar(
            select(func.count()).select_from(CrawlJob).where(
                self._manual_detail_filter(), CrawlJob.status.in_(statuses),
            )
        ) or 0)

    def record_runtime_event(
        self,
        db: Session,
        *,
        crawl_job_id,
        status: str,
        event_type: str,
        payload: dict[str, Any],
        emitted_by: str = "crawl-worker",
        started_at=_UNSET,
        completed_at=_UNSET,
        error_message=_UNSET,
        metrics: dict[str, Any] | None = None,
        auto_commit: bool = True,
    ) -> CrawlJob:
        crawl_job = self.lock_progress_row(db, crawl_job_id)

        if not runtime_transition_allowed(
            current_status=str(crawl_job.status or ""),
            next_status=status,
        ):
            if auto_commit:
                db.commit()
                db.refresh(crawl_job)
            else:
                db.flush()
            return crawl_job

        crawl_job.status = status
        if started_at is not _UNSET:
            crawl_job.started_at = started_at
        if completed_at is not _UNSET:
            crawl_job.completed_at = completed_at
        if error_message is not _UNSET:
            crawl_job.error_message = error_message
        if metrics is not None:
            crawl_job.metrics = self._merge_metrics(crawl_job.metrics, metrics)

        if (
            crawl_job.source_site == "offertoday"
            and status in {"completed", "failed", "manual_action_required", "cancelled"}
            and payload.get("crawl_phase") != "detail"
        ):
            summary = self.listing_request_summaries(db, [crawl_job.id]).get(crawl_job.id)
            if summary:
                crawl_job.metrics = self._merge_metrics(
                    crawl_job.metrics,
                    {"listing_pages_requested": summary["pages_requested"],
                     "listing_request_summary": summary},
                )

        recorded = self._add_locked_event(
            db, crawl_job_id=crawl_job_id, event_type=event_type,
            payload=payload, emitted_by=emitted_by,
        )
        if status == "manual_action_required" and event_type == "crawl.manual_action_required":
            register_pause(db, crawl_job, recorded)
        self._sync_linked_schedule_execution(
            db,
            crawl_job=crawl_job,
            event_type=event_type,
            payload=payload,
        )

        if auto_commit:
            db.commit()
            db.refresh(crawl_job)
        else:
            db.flush()
        return crawl_job

    def increment_metrics(
        self,
        db: Session,
        *,
        crawl_job_id,
        metrics_delta: dict[str, Any],
        expected_source_site: str | None = None,
        settled_item: dict[str, Any] | None = None,
        emitted_by: str | None = None,
        auto_commit: bool = True,
    ) -> CrawlJob:
        crawl_job = self.lock_progress_row(db, crawl_job_id)

        require_active_worker(crawl_job.status, crawl_job_id)
        if expected_source_site and crawl_job.source_site != expected_source_site:
            raise ValueError("Metrics source differs from the current crawl job")
        merged_metrics = self._merge_metrics(crawl_job.metrics, {})
        for key, value in metrics_delta.items():
            merged_metrics[key] = int(merged_metrics.get(key) or 0) + int(value)
        crawl_job.metrics = merged_metrics
        if settled_item is not None:
            self._add_locked_event(
                db, crawl_job_id=crawl_job_id, event_type=INGEST_ITEM_SETTLED_EVENT_TYPE,
                payload=settled_item, emitted_by=emitted_by,
            )
        self._sync_linked_schedule_execution(db, crawl_job=crawl_job)

        if auto_commit:
            db.commit()
            db.refresh(crawl_job)
        else:
            db.flush()
        return crawl_job

    def merge_metrics(
        self,
        db: Session,
        *,
        crawl_job_id,
        metrics_patch: dict[str, Any],
        auto_commit: bool = True,
        worker_update: bool = False,
    ) -> CrawlJob:
        crawl_job = self.lock_progress_row(db, crawl_job_id)
        # Linked enrichment runs can legitimately update their completed source.
        if worker_update:
            require_active_worker(crawl_job.status, crawl_job_id)
        self.merge_locked_metrics(db, crawl_job=crawl_job, metrics_patch=metrics_patch)
        if auto_commit:
            db.commit()
            db.refresh(crawl_job)
        return crawl_job

    def merge_locked_metrics(
        self, db: Session, *, crawl_job: CrawlJob, metrics_patch: dict[str, Any],
    ) -> None:
        """Merge into a row already obtained from lock_progress_row in this transaction."""
        crawl_job.metrics = self._merge_metrics(crawl_job.metrics, metrics_patch)
        self._sync_linked_schedule_execution(db, crawl_job=crawl_job)
        db.flush()

    def merge_progress_batch_metrics(
        self, db: Session, *, jobs: list[CrawlJob], patches: dict,
    ) -> None:
        """Apply locked job counts and synchronize each latest schedule in one flush."""
        by_job = {}
        if ScheduleExecution.__tablename__ in runtime_table_names(db):
            job_ids = [job.id for job in jobs]
            newest = (
                desc(ScheduleExecution.started_at),
                desc(ScheduleExecution.created_at),
                desc(ScheduleExecution.id),
            )
            executions = db.query(ScheduleExecution).options(
                defer(ScheduleExecution.request_payload_snapshot),
                defer(ScheduleExecution.automation_snapshot),
            )
            if db.get_bind().dialect.name == "postgresql":
                # DISTINCT ON keeps the same winner as the single-job lookup.
                # Progress writes need neither the schedule JSON nor another job join.
                executions = (
                    executions.filter(ScheduleExecution.crawl_job_id.in_(job_ids))
                    .order_by(ScheduleExecution.crawl_job_id, *newest)
                    .distinct(ScheduleExecution.crawl_job_id)
                )
            else:
                latest_id = (
                    select(ScheduleExecution.id)
                    .where(ScheduleExecution.crawl_job_id == CrawlJob.id)
                    .order_by(*newest)
                    .limit(1)
                    .correlate(CrawlJob)
                    .scalar_subquery()
                )
                executions = (
                    executions.select_from(CrawlJob)
                    .join(ScheduleExecution, ScheduleExecution.id == latest_id)
                    .filter(CrawlJob.id.in_(job_ids))
                )
            by_job = {execution.crawl_job_id: execution for execution in executions.all()}
        for job in jobs:
            job.metrics = self._merge_metrics(job.metrics, patches[job.id])
            execution = by_job.get(job.id)
            if execution is not None:
                self._apply_schedule_metrics(execution, crawl_job=job)
        db.flush()

    def list_events(
        self,
        db: Session,
        crawl_job_id,
        event_types: set[str] | list[str] | None = None,
        limit: int | None = None,
        tail: bool = False,
    ) -> list[CrawlJobEvent]:
        query = db.query(CrawlJobEvent).filter(CrawlJobEvent.crawl_job_id == crawl_job_id)
        if event_types:
            query = query.filter(CrawlJobEvent.event_type.in_(list(event_types)))
        if tail and limit is not None:
            events = query.order_by(CrawlJobEvent.sequence_no.desc()).limit(limit).all()
            events.reverse()
            return events
        if limit is not None:
            return query.order_by(CrawlJobEvent.sequence_no.asc()).limit(limit).all()
        return query.order_by(CrawlJobEvent.sequence_no.asc()).all()

    @staticmethod
    def event_total_for_job(db: Session, crawl_job_id) -> int | None:
        """Distinguish a missing job from zero events without hydrating its runs."""
        total = (
            select(func.count())
            .select_from(CrawlJobEvent)
            .where(CrawlJobEvent.crawl_job_id == CrawlJob.id)
            .scalar_subquery()
        )
        return db.scalar(select(total).select_from(CrawlJob).where(CrawlJob.id == crawl_job_id))

    @staticmethod
    def list_event_summaries(db: Session, crawl_job_id, *, limit: int) -> list[dict[str, Any]]:
        """Project the inspector's fields only, leaving raw listing pages in PG."""
        metadata = ("id", "crawl_job_id", "sequence_no", "event_type", "emitted_by", "created_at")
        fields = (
            "message", "error", "failure_event_sequence", "page", "attempt",
            "api_code", "classification",
        )
        tail = (
            select(CrawlJobEvent)
            .where(CrawlJobEvent.crawl_job_id == crawl_job_id)
            .order_by(CrawlJobEvent.sequence_no.desc())
            .limit(limit)
            .subquery()
        )
        # PostgreSQL parses each selected JSON object once for the whole record.
        # Extracting individual keys with -> repeatedly detoasts large page audits.
        summary = (
            func.json_to_record(tail.c.payload)
            .table_valued(*(column(key, JSON) for key in fields))
            .render_derived(name="summary", with_types=True)
        )
        query = (
            select(*(tail.c[key] for key in metadata), summary)
            .select_from(tail.join(summary, true()))
            .order_by(tail.c.sequence_no)
        )
        results = []
        for row in db.execute(query).mappings():
            event = {key: row[key] for key in metadata}
            payload: dict[str, int | str] = {}
            for key in fields:
                value = row[key]
                if type(value) is int:
                    payload[key] = value
                elif isinstance(value, str):
                    payload[key] = value if len(value) <= 512 else value[:511] + "…"
            results.append({**event, "payload": payload})
        return results

    def list_offertoday_listing_identity_observations(
        self,
        db: Session,
    ) -> list[dict[str, Any]]:
        events = (
            db.query(CrawlJobEvent)
            .join(CrawlJob, CrawlJob.id == CrawlJobEvent.crawl_job_id)
            .filter(
                CrawlJob.source_site == "offertoday",
                CrawlJobEvent.event_type == "crawl.listing_observed",
            )
            .order_by(CrawlJobEvent.created_at.asc(), CrawlJobEvent.id.asc())
            .all()
        )
        observations: list[dict[str, Any]] = []
        for event in events:
            payload = event.payload if isinstance(event.payload, Mapping) else {}
            values = payload.get("observations")
            if not isinstance(values, list):
                continue
            for value in values:
                if not isinstance(value, Mapping):
                    continue
                if not {
                    "job_id",
                    "encrypted_job_id",
                    "encrypted_job_id_source",
                }.issubset(value):
                    continue
                observations.append(dict(value))
        return observations

    def count_events(
        self,
        db: Session,
        crawl_job_id,
        event_types: set[str] | list[str] | None = None,
    ) -> int:
        query = db.query(func.count(CrawlJobEvent.id)).filter(CrawlJobEvent.crawl_job_id == crawl_job_id)
        if event_types:
            query = query.filter(CrawlJobEvent.event_type.in_(list(event_types)))
        return int(query.scalar() or 0)

    @staticmethod
    def processed_page_counts(db: Session, crawl_job_ids) -> dict[UUID, int]:
        """Reconstruct pre-checkpoint page totals without loading the audit payloads."""
        if not crawl_job_ids:
            return {}

        def key(name):
            value = CrawlJobEvent.payload[name]
            if db.get_bind().dialect.name == "postgresql":
                # Keep JSON strings distinct from numbers as the original
                # Python set did. Treat missing and null keys identically.
                return func.nullif(value.cast(String), "null")
            return value.as_string()

        pages = (
            select(
                CrawlJobEvent.crawl_job_id.label("job_id"),
                key("category_id").label("category_key"),
                key("current_page").label("page_key"),
                func.count().label("occurrences"),
            )
            .where(
                CrawlJobEvent.crawl_job_id.in_(crawl_job_ids),
                CrawlJobEvent.event_type == "crawl.page_processed",
            )
            .group_by(CrawlJobEvent.crawl_job_id, "category_key", "page_key")
            .subquery()
        )
        # Early emitters omitted the page number. Each such event counted.
        totals = select(
            pages.c.job_id,
            func.sum(case((pages.c.page_key.is_(None), pages.c.occurrences), else_=1)),
        ).group_by(pages.c.job_id)
        return {job_id: int(count) for job_id, count in db.execute(totals)}

    @staticmethod
    def listing_request_summaries(db: Session, crawl_job_ids) -> dict:
        """Count distinct pages and all attempts without loading raw audit JSON.

        Page numbers restart at one for every condition. A successful retry
        counts as one successful page, irrespective of earlier failed attempts.
        """
        if not crawl_job_ids:
            return {}
        payload = CrawlJobEvent.payload
        condition = payload["condition_id"].as_string()
        page = payload["page"].as_string()
        successful = payload["classification"].as_string() == "success"
        pages = (
            select(
                CrawlJobEvent.crawl_job_id.label("job_id"),
                condition.label("condition_key"),
                page.label("page_key"),
                func.count().label("attempts"),
                func.max(case((successful, 1), else_=0)).label("succeeded"),
            )
            .where(
                CrawlJobEvent.crawl_job_id.in_(crawl_job_ids),
                CrawlJobEvent.event_type == "crawl.listing_page_attempt",
                condition.is_not(None),
                page.is_not(None),
            )
            .group_by(CrawlJobEvent.crawl_job_id, "condition_key", "page_key")
            .subquery()
        )
        totals = select(
            pages.c.job_id, func.count(), func.sum(pages.c.attempts), func.sum(pages.c.succeeded),
        ).group_by(pages.c.job_id)
        return {
            job_id: {"pages_requested": int(requested), "page_attempts": int(attempts),
                     "pages_succeeded": int(succeeded)}
            for job_id, requested, attempts, succeeded in db.execute(totals)
        }

    def get_latest_event(self, db: Session, crawl_job_id) -> CrawlJobEvent | None:
        return (
            db.query(CrawlJobEvent)
            .filter(CrawlJobEvent.crawl_job_id == crawl_job_id)
            .order_by(CrawlJobEvent.sequence_no.desc())
            .first()
        )

    def list_latest_events_for_jobs(
        self,
        db: Session,
        *,
        crawl_job_ids,
    ) -> dict[Any, CrawlJobEvent]:
        normalized_job_ids = list(dict.fromkeys(crawl_job_ids))
        if not normalized_job_ids:
            return {}

        # Probe the (job_id, sequence_no) index once per requested job. A
        # grouped MAX reads every page and detail attempt on every refresh.
        last_id = (
            select(CrawlJobEvent.id)
            .where(CrawlJobEvent.crawl_job_id == CrawlJob.id)
            .order_by(CrawlJobEvent.sequence_no.desc())
            .limit(1)
            .correlate(CrawlJob)
            .scalar_subquery()
        )
        latest_events = db.scalars(
            select(CrawlJobEvent)
            .select_from(CrawlJob)
            .join(CrawlJobEvent, CrawlJobEvent.id == last_id)
            .where(CrawlJob.id.in_(normalized_job_ids))
        )
        latest_events_by_job = {event.crawl_job_id: event for event in latest_events}
        return {
            crawl_job_id: latest_events_by_job[crawl_job_id]
            for crawl_job_id in normalized_job_ids
            if crawl_job_id in latest_events_by_job
        }

    def list_events_by_job_ids(
        self,
        db: Session,
        *,
        crawl_job_ids,
        event_types: set[str] | list[str] | None = None,
    ) -> dict[Any, list[CrawlJobEvent]]:
        normalized_job_ids = list(dict.fromkeys(crawl_job_ids))
        if not normalized_job_ids:
            return {}

        query = db.query(CrawlJobEvent).filter(CrawlJobEvent.crawl_job_id.in_(normalized_job_ids))
        if event_types:
            query = query.filter(CrawlJobEvent.event_type.in_(list(event_types)))
        events = (
            query.order_by(CrawlJobEvent.crawl_job_id.asc(), CrawlJobEvent.sequence_no.asc()).all()
        )

        grouped_events: defaultdict[Any, list[CrawlJobEvent]] = defaultdict(list)
        for event in events:
            grouped_events[event.crawl_job_id].append(event)
        return dict(grouped_events)

    def get_latest_manual_action_event(self, db: Session, crawl_job_id) -> CrawlJobEvent | None:
        return (
            db.query(CrawlJobEvent)
            .filter(CrawlJobEvent.crawl_job_id == crawl_job_id)
            .filter(CrawlJobEvent.event_type == "crawl.manual_action_required")
            .order_by(CrawlJobEvent.sequence_no.desc())
            .first()
        )

    def list_recent_crawl_jobs(
        self,
        db: Session,
        *,
        limit: int = 100,
        updated_since=None,
        statuses: set[str] | list[str] | None = None,
    ) -> list[CrawlJob]:
        query = db.query(CrawlJob)
        if updated_since is not None:
            query = query.filter(CrawlJob.updated_at >= updated_since)
        if statuses:
            query = query.filter(CrawlJob.status.in_(list(statuses)))
        return (
            query.order_by(
                desc(CrawlJob.queued_at),
                desc(CrawlJob.created_at),
                desc(CrawlJob.id),
            )
            .limit(limit)
            .all()
        )

    def list_crawl_jobs_by_statuses(
        self,
        db: Session,
        *,
        statuses: set[str] | list[str],
        limit: int | None = None,
    ) -> list[CrawlJob]:
        if not statuses:
            return []
        query = (
            db.query(CrawlJob)
            .filter(CrawlJob.status.in_(list(statuses)))
            .order_by(
                desc(CrawlJob.queued_at),
                desc(CrawlJob.created_at),
                desc(CrawlJob.id),
            )
        )
        if limit is not None:
            return query.limit(limit).all()
        return query.all()

    def list_crawl_task_page(
        self,
        db: Session,
        *,
        page: int,
        page_size: int,
        status: str | None,
        source_site: str | None,
        crawl_mode: str | None,
        updated_since=None,
    ) -> tuple[list[CrawlJob], int]:
        query = db.query(CrawlJob)
        if status:
            query = query.filter(CrawlJob.status == status)
        if source_site:
            query = query.filter(CrawlJob.source_site == source_site)
        if updated_since is not None:
            query = query.filter(CrawlJob.updated_at >= updated_since)
        if crawl_mode is not None:
            normalized_crawl_mode = str(crawl_mode).strip().lower()
            if normalized_crawl_mode:
                query = query.filter(self._effective_crawl_mode_clause(normalized_crawl_mode))

        total = int(query.count() or 0)
        rows = (
            query.options(selectinload(CrawlJob.crawl_runs))
            .order_by(
                desc(CrawlJob.queued_at),
                desc(CrawlJob.created_at),
                desc(CrawlJob.id),
            )
            .offset((page - 1) * page_size)
            .limit(page_size)
            .all()
        )
        return rows, total

    def _effective_crawl_mode_clause(self, crawl_mode: str):
        normalized_mode = str(crawl_mode or "").strip().lower()
        if normalized_mode not in {"headed", "headless"}:
            raise ValueError(f"Unsupported crawl_mode: {crawl_mode}")

        payload_mode = func.nullif(
            func.trim(func.lower(CrawlJob.request_payload["crawl_mode"].as_string())),
            "",
        )
        if normalized_mode == "headed":
            return or_(
                and_(
                    CrawlJob.source_site == "jobsdb",
                    or_(payload_mode.is_(None), payload_mode != "headless"),
                ),
                CrawlJob.source_site == "ctgoodjobs",
                and_(
                    CrawlJob.source_site.in_(_HEADLESS_DEFAULT_CRAWL_SOURCES),
                    payload_mode == "headed",
                ),
            )

        return or_(
            and_(CrawlJob.source_site == "jobsdb", payload_mode == "headless"),
            and_(
                CrawlJob.source_site.in_(_HEADLESS_DEFAULT_CRAWL_SOURCES),
                or_(payload_mode.is_(None), payload_mode != "headed"),
            ),
        )

    def _merge_metrics(self, existing_metrics, metrics_patch: dict[str, Any]) -> dict[str, Any]:
        merged = dict(existing_metrics) if isinstance(existing_metrics, dict) else {}
        for key, value in (metrics_patch or {}).items():
            merged[key] = value
        return merged

    def _sync_linked_schedule_execution(
        self,
        db: Session,
        *,
        crawl_job: CrawlJob,
        event_type: str | None = None,
        payload: dict[str, Any] | None = None,
    ) -> None:
        if ScheduleExecution.__tablename__ not in runtime_table_names(db):
            return
        execution = (
            db.query(ScheduleExecution)
            .filter(ScheduleExecution.crawl_job_id == crawl_job.id)
            .order_by(
                desc(ScheduleExecution.started_at),
                desc(ScheduleExecution.created_at),
                desc(ScheduleExecution.id),
            )
            .first()
        )
        if execution is not None:
            self._apply_schedule_metrics(
                execution, crawl_job=crawl_job, event_type=event_type, payload=payload,
            )

    def _apply_schedule_metrics(
        self, execution: ScheduleExecution, *, crawl_job: CrawlJob,
        event_type: str | None = None, payload: dict[str, Any] | None = None,
    ) -> None:
        metrics = dict(crawl_job.metrics or {})
        payload = dict(payload or {})
        items_emitted = self._metric_as_int(metrics.get("items_emitted"))
        ingest_items_seen = self._metric_as_int(metrics.get("ingest_items_seen"))
        ingest_items_settled = self._metric_as_int(metrics.get("ingest_items_settled"))
        ingest_items_failed = self._metric_as_int(metrics.get("ingest_items_failed"))
        ingest_dead_lettered = self._metric_as_int(metrics.get("ingest_dead_lettered"))
        ids_collected = self._metric_as_int(metrics.get("job_ids_collected"))
        jobs_classified = self._metric_as_int(metrics.get("jobs_classified"))
        ai_completed_items = self._metric_as_int(metrics.get("ai_completed_items"))
        ai_failed_items = self._metric_as_int(metrics.get("ai_failed_items"))
        ai_total_items = self._metric_as_int(metrics.get("ai_total_items"))
        ai_run_id = metrics.get("ai_run_id")
        pages_processed = self._metric_as_int(metrics.get("pages_processed"))

        execution.started_at = crawl_job.started_at or execution.started_at
        execution.ids_collected = ids_collected
        execution.jobs_scraped = items_emitted
        execution.jobs_saved = ingest_items_seen
        execution.jobs_classified = jobs_classified

        effective_ingest_items_settled = ingest_items_settled
        if effective_ingest_items_settled <= 0:
            effective_ingest_items_settled = ingest_items_seen + max(
                ingest_items_failed,
                ingest_dead_lettered,
            )

        current_page = self._metric_as_int(payload.get("current_page"))
        total_pages = self._metric_as_int(payload.get("total_pages"))
        if (total_pages > 0 and current_page >= total_pages) or (
            pages_processed > 0 and crawl_job.status in {"completed", "failed", "cancelled"}
        ):
            execution.phase1_completed = True

        if event_type in {"crawl.completed", "crawl.failed", "crawl.cancelled"}:
            execution.phase2_completed = True

        save_backlog_remaining = items_emitted > effective_ingest_items_settled
        execution.phase4_completed = items_emitted == 0 or not save_backlog_remaining
        execution.phase5_completed = (
            ai_total_items > 0 and (ai_completed_items + ai_failed_items) >= ai_total_items
        )

        if crawl_job.status in {"queued", "dispatching"}:
            execution.status = "pending"
            execution.completed_at = None
            execution.duration_seconds = None
            execution.error_message = None
            return

        if crawl_job.status == "running":
            execution.status = "running"
            execution.completed_at = None
            execution.duration_seconds = None
            execution.error_message = None
            return

        if crawl_job.status == "completed" and save_backlog_remaining:
            execution.status = "running"
            execution.completed_at = None
            execution.duration_seconds = None
            execution.error_message = None
            return

        if (
            crawl_job.status == "completed"
            and ai_run_id
            and ai_total_items > 0
            and (ai_completed_items + ai_failed_items) < ai_total_items
        ):
            execution.status = "running"
            execution.completed_at = None
            execution.duration_seconds = None
            execution.error_message = None
            return

        terminal_status = "failed" if crawl_job.status == "cancelled" else crawl_job.status
        if (
            terminal_status == "completed"
            and ai_failed_items > 0
            and ai_total_items > 0
            and (ai_completed_items + ai_failed_items) >= ai_total_items
        ):
            terminal_status = "completed_with_ai_failures"
        execution.status = terminal_status
        execution.error_message = crawl_job.error_message if terminal_status == "failed" else None
        execution.completed_at = crawl_job.completed_at or execution.completed_at or utc_now()
        if execution.started_at is not None and execution.completed_at is not None:
            started_at = execution.started_at
            completed_at = execution.completed_at
            if started_at.tzinfo is not None and completed_at.tzinfo is None:
                completed_at = completed_at.replace(tzinfo=started_at.tzinfo)
            elif started_at.tzinfo is None and completed_at.tzinfo is not None:
                started_at = started_at.replace(tzinfo=completed_at.tzinfo)
            try:
                execution.duration_seconds = max(
                    0,
                    int((completed_at - started_at).total_seconds()),
                )
            except TypeError:
                execution.duration_seconds = None

    def _metric_as_int(self, value: Any) -> int:
        try:
            return int(value or 0)
        except (TypeError, ValueError):
            return 0
