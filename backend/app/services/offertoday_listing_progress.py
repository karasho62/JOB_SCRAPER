"""Durable OfferToday request admission shared by all listing workers."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import fields
from typing import Any

from pydantic_core import from_json
from sqlalchemy import Text, cast, func, select

from app.crawl_cancellation import require_active_worker
from app.crawl_control.errors import DispatchPlanStaleError, ListingRunPageCapExceededError
from app.crawl_control.listing_runtime import ListingRuntimePlan
from app.models.crawl_job import CrawlJobEvent
from app.services.crawl_runtime.listing_executor import ListingBatchPersistResult
from app.sources.offertoday.detail_identity import OfferTodayDetailIdentity
from app.sources.offertoday.listing.merge import ListingHistory
from app.sources.offertoday.listing.models import ListingConditionOutcome, OfferTodayListingCondition
from app.sources.offertoday.response_policy import OfferTodayResponseKind


_PAGE = "crawl.listing_page_attempt"
_BATCH = "crawl.listing_observed"
_COMPLETED = "crawl.listing_condition_completed"
_PARTIAL = "crawl.listing_condition_partial"
_INCOMPLETE = "crawl.listing_condition_incomplete"
_COMPLETE_STOPS = {"natural_exhaustion", "result_cohort_exhaustion"}
_PARTIAL_STOPS = {"page_cap", "stalled_after_session_recovery", "source_collection_window"}


def _counter(value) -> int:
    if type(value) is not int or value < 0:
        raise ValueError("Invalid OfferToday listing checkpoint counter")
    return value


def _ids(values) -> tuple[str, ...]:
    if not isinstance(values, list) or any(
        not isinstance(key, str) or not key.strip() for key in values
    ):
        raise ValueError("Invalid OfferToday listing checkpoint identifiers")
    return tuple(values)


def _restore_batch(payload, history: ListingHistory) -> ListingBatchPersistResult:
    if payload.get("source_site") != "offertoday":
        raise ValueError("Unexpected source in OfferToday staging event")
    seen = set()
    for row in payload["observations"]:
        identity = OfferTodayDetailIdentity(
            row["job_id"], row["encrypted_job_id"], row["encrypted_job_id_source"],
        )
        if identity.job_id != row["source_job_id"]:
            raise ValueError("OfferToday staging job identity changed")
        history.identities[identity] = None
        seen.add(identity.job_id)
    if seen != set(_ids(payload["source_job_ids"])) or len(seen) != payload["job_ids_seen"]:
        raise ValueError("Inconsistent OfferToday staging event")
    batch_kwargs: dict[str, Any] = {
        field.name: (
            _ids(payload[field.name]) if field.name.endswith("_source_job_ids")
            else _counter(payload[field.name])
        )
        for field in fields(ListingBatchPersistResult)
        if field.name in payload
    }
    return ListingBatchPersistResult(**batch_kwargs)


def _restore_attempt(payload, history: ListingHistory) -> None:
    key = payload["condition_id"]
    # A later attempt supersedes a previously recorded settlement, even when
    # the replacement process disappeared before recording its own outcome.
    history.settled.pop(key, None)
    history.attempts += 1
    history.successful_pages += int(payload["classification"] == OfferTodayResponseKind.SUCCESS.value)
    history.non_job_cards += _counter(payload.get("non_job_cards_observed", 0))
    cursor = payload.get("cursor_evidence") or {}
    history.supplemental_rows += _counter(cursor.get("supplemental_row_count", 0))
    history.supplemental_ids.update(dict.fromkeys(_ids(cursor.get("supplemental_job_ids", []))))
    history.supplemental_issues += len(payload.get("supplemental_identity_issues", ()))
    history.supplemental_issues += len(payload.get("supplemental_identity_conflicts", ()))
    ids = history.result_ids.setdefault(key, {})
    for pair in payload.get("id_pairs", ()):
        ids[pair["job_id"]] = None


def _restore_outcome(event_type, payload, history, planned, page_depth, created_at):
    condition = OfferTodayListingCondition(**payload["condition"])
    key = condition.condition_id
    if condition != planned.get(key):
        raise DispatchPlanStaleError("OfferToday listing condition is outside the current plan")
    history.settled.pop(key, None)
    if event_type == _INCOMPLETE:
        return
    complete = event_type == _COMPLETED
    partial = event_type == _PARTIAL
    outcome = ListingConditionOutcome(**{**payload, "condition": condition})
    if (
        outcome.is_complete is not complete
        or outcome.is_partial is not partial
        or outcome.stop_reason not in (_COMPLETE_STOPS if complete else _PARTIAL_STOPS)
        or not 0 < _counter(outcome.pages_observed) <= page_depth
        or key not in history.result_ids
    ):
        raise ValueError("Inconsistent OfferToday listing condition outcome")
    for name in (
        "observed_job_id_count", "distinct_job_id_count", "newly_contributed_job_id_count",
        "stall_recovery_count", "browser_loss_recovery_count", "terminal_empty_count",
    ):
        _counter(getattr(outcome, name))
    history.settled[key] = outcome
    history.settled_at[key] = created_at


class OfferTodayListingProgress:
    def __init__(self, runtime, crawl_job_id, plan: ListingRuntimePlan) -> None:
        self.runtime = runtime
        self.plan = plan
        self.job_id = plan.crawl_job_id
        self.durable = hasattr(runtime, "session_factory")
        if plan.source_site != "offertoday" or (
            self.durable and str(crawl_job_id) != str(self.job_id)
        ):
            raise DispatchPlanStaleError("OfferToday listing plan belongs to a different job")
        self.local_budget = plan.new_request_budget()
        self._prior_attempts = 0

    def _lock_job(self, db):
        job = self.runtime.crawl_job_repository.lock_progress_row(db, self.job_id)
        require_active_worker(job.status, job.id)
        if (
            job.source_site != self.plan.source_site
            or job.dispatch_plan_id != self.plan.dispatch_plan_id
            or job.dispatch_plan_fingerprint != self.plan.dispatch_plan_fingerprint
        ):
            raise DispatchPlanStaleError(
                "OfferToday listing plan changed during execution",
                plan_id=self.plan.dispatch_plan_id,
            )
        return job

    def reserve_request(self) -> bool:
        """Charge each attempt before network I/O, even if the process exits mid-fetch."""
        if not self.durable:
            # An in-memory adapter still shares one budget across all its runners.
            try:
                self.local_budget.claim()
            except ListingRunPageCapExceededError:
                return False
            return True

        with self.runtime.session_factory() as db, db.begin():
            job = self._lock_job(db)
            metrics = dict(job.metrics or {})
            if "listing_requests_started" in metrics:
                count = metrics["listing_requests_started"]
                if type(count) is not int or count < 0:
                    raise ValueError("Invalid OfferToday listing request count")
            else:
                # Runs started by older workers only recorded completed attempts.
                count = db.scalar(
                    select(func.count()).select_from(CrawlJobEvent).where(
                        CrawlJobEvent.crawl_job_id == job.id,
                        CrawlJobEvent.event_type == _PAGE,
                    )
                )
            count = max(count, self._prior_attempts)
            if count >= self.plan.run_page_cap:
                return False
            metrics["listing_requests_started"] = count + 1
            job.metrics = metrics
            return True

    def restore(
        self, conditions: Sequence[OfferTodayListingCondition], staging_sink,
    ) -> ListingHistory:
        """Reuse only terminal conditions whose observed result IDs were committed."""
        history = ListingHistory()
        if not self.durable:
            return history
        planned = {condition.condition_id: condition for condition in conditions}
        query = (
            # Decode each audit record once. Repeated source IDs across the
            # attempt, staged batch and counters can share the same strings.
            select(CrawlJobEvent.event_type, cast(CrawlJobEvent.payload, Text), CrawlJobEvent.created_at)
            .where(
                CrawlJobEvent.crawl_job_id == self.job_id,
                CrawlJobEvent.event_type.in_((_PAGE, _BATCH, _COMPLETED, _PARTIAL, _INCOMPLETE)),
            )
            .order_by(CrawlJobEvent.sequence_no)
            .execution_options(yield_per=50)
        )
        with self.runtime.session_factory() as db, db.begin():
            for kind, raw, created_at in db.execute(query):
                payload = from_json(raw, cache_strings=True)
                if kind == _PAGE:
                    if payload.get("condition_id") not in planned:
                        raise DispatchPlanStaleError("Unexpected OfferToday listing attempt")
                    _restore_attempt(payload, history)
                elif kind == _BATCH:
                    staging_sink.apply_batch(_restore_batch(payload, history))
                else:
                    _restore_outcome(kind, payload, history, planned, self.plan.page_depth, created_at)
            job = self._lock_job(db)
            # A crash before receiving a response leaves only a reservation.
            # Likewise older binaries may have emitted attempts without one.
            reserved = _counter((job.metrics or {}).get("listing_requests_started", 0))
            self._prior_attempts = max(history.attempts, reserved)
            history.exhausted = self._prior_attempts >= self.plan.run_page_cap
        committed = {identity.job_id for identity in history.identities}
        for key, ids in history.result_ids.items():
            if not ids.keys() <= committed:
                # A page attempt is recorded before staging. A missing batch
                # must never be mistaken for a completed, empty condition.
                history.settled.pop(key, None)
                history.result_ids[key] = {job_id: None for job_id in ids if job_id in committed}
        return history
