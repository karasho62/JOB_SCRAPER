"""Recover listing positions from the exact manual-action event of a Crawl Job."""

from __future__ import annotations

from collections.abc import Callable, Collection, Iterator, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from itertools import chain
from typing import Annotated, Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, StrictStr
from sqlalchemy import select

from app.utils.run_metrics import timed
from app.crawl_cancellation import require_active_worker
from app.models.crawl_job import CrawlJobEvent
from app.models.crawl_job_listing import CrawlJobListing
from app.repositories.crawl_job_listing_repository import CrawlJobListingRepository
from app.repositories.crawl_job_repository import CrawlJobRepository
from app.scraper.isolated_worker_pool import MAX_ISOLATED_WORKERS

_CURSOR_FIELDS = (
    "target_index", "page", "start_offset", "source_job_id", "listing_id", "listing_checkpoint",
    "retry_after_utc",
)


def load_resume_state(
    session_factory: Any, crawl_job_uuid: UUID | None, context: Any, source_site: str, phase: str
) -> dict[str, Any]:
    if context is None:
        return {}
    if isinstance(context, Mapping):
        state = dict(context)
    elif hasattr(context, "model_dump"):
        state = context.model_dump()
    else:
        keys = (*_CURSOR_FIELDS, "manual_action_event_sequence", "resume_strategy", "strategy",
                "browser_profile_path")
        state = {key: getattr(context, key) for key in keys if hasattr(context, key)}

    # Journal bounds are internal and can never come from a resume request.
    state.pop("_listing_recovery_origin", None)
    seq = state.get("manual_action_event_sequence")
    if not seq or not crawl_job_uuid:
        return state
    with session_factory() as db:
        payload = db.scalar(select(CrawlJobEvent.payload).where(
            CrawlJobEvent.crawl_job_id == crawl_job_uuid,
            CrawlJobEvent.sequence_no == int(seq),
            CrawlJobEvent.event_type == "crawl.manual_action_required",
        ))
    if not isinstance(payload, dict) or payload.get("source_site", source_site) != source_site:
        return state
    if payload.get("crawl_phase", phase) != phase:
        return state
    if phase == "listing" and "listing_recovery_origin" in payload:
        origin = _checkpoint_int(payload["listing_recovery_origin"])
        if origin < 1 or origin >= int(seq):
            raise ValueError("Invalid listing recovery interval")
        state["_listing_recovery_origin"] = origin
    action = payload.get("manual_action") or payload
    cursor = action.get("resume_context") if isinstance(action, dict) else None
    # Never import browser profiles, strategy, pacing or scope from old events.
    if isinstance(cursor, dict):
        for key in _CURSOR_FIELDS:
            if key in cursor and state.get(key) is None:
                state[key] = cursor[key]
    return state


def persisted_listing_positions(
    session_factory: Any, crawl_job_uuid: UUID | None, source_site: str,
) -> tuple[set[str], int]:
    if not crawl_job_uuid:
        return set(), 0
    ids = set()
    last_rank = 0
    with session_factory() as db:
        rows = db.execute(
            select(CrawlJobListing.source_job_id, CrawlJobListing.listing_rank)
            .where(
                CrawlJobListing.crawl_job_id == crawl_job_uuid,
                CrawlJobListing.source_site == source_site,
            )
            .execution_options(yield_per=1000)
        )
        for source_id, rank in rows:
            ids.add(source_id)
            last_rank = max(last_rank, rank or 0)
    return ids, last_rank


@timed("stage")
def stage_listing_page(
    session_factory: Any, *, crawl_job_uuid: UUID, source_site: str,
    rows: list[dict[str, Any]], known_ids: Collection[str],
    pages_processed: int, cards_seen: int, settled: SettledPage | None = None,
) -> dict[str, UUID]:
    """Commit the page with its progress before the worker advances its cursor.

    The flow serializes changes to known_ids across this call. No browser or
    transport operation runs under the progress lock.
    """
    repository = CrawlJobRepository()
    with session_factory() as db, db.begin():
        job = repository.lock_progress_row(db, crawl_job_uuid)
        require_active_worker(job.status, crawl_job_uuid)
        if job.source_site != source_site:
            raise ValueError("Listing source differs from the current crawl job")
        staged = CrawlJobListingRepository().upsert_listing_page(
            db, crawl_job_id=crawl_job_uuid, source_site=source_site, cards=rows,
        )
        count = len(known_ids) + sum(key not in known_ids for key in staged.listing_ids)
        repository.merge_locked_metrics(
            db, crawl_job=job, metrics_patch={
                "pages_processed": pages_processed,
                "job_ids_collected": cards_seen,
                "listings_staged": count,
            },
        )
        if settled is not None:
            settled.append(db, crawl_job_uuid)
        return staged.listing_ids


def _checkpoint_int(value: Any) -> int:
    # bool, fractions and lossy float coercion can silently skip a target.
    if type(value) is not int or not 0 <= value <= 2**63 - 1:
        raise ValueError("Invalid listing checkpoint count")
    return value


def _active_pages(raw: Any) -> dict[int, int]:
    if not isinstance(raw, Mapping) or len(raw) > MAX_ISOLATED_WORKERS:
        raise ValueError("Invalid active workers")
    result = {}
    for key, value in raw.items():
        if isinstance(key, str):
            if not key.isascii() or not key.isdecimal() or str(int(key)) != key:
                raise ValueError("Invalid target index")
            key = int(key)
        index = _checkpoint_int(key)
        if index in result:
            raise ValueError("Duplicate target index")
        result[index] = _checkpoint_int(value)
    return result


TargetKey = Annotated[str, Field(pattern=r"^(0|[1-9][0-9]{0,18})$")]
CheckpointCount = Annotated[int, Field(strict=True, ge=0, le=2**63 - 1)]
_ProgressKind = Literal["generic", "linkedin"]
_SETTLED_EVENT = "crawl.resumed_listing_page"


class SettledPage(BaseModel):
    """One delta, rather than copying all previous IDs on every recovered page."""

    model_config = ConfigDict(strict=True, extra="forbid", hide_input_in_errors=True)
    source: str
    target: CheckpointCount
    page: int = Field(ge=1)
    ids: list[str] = Field(default_factory=list)
    has_more: bool = False
    unavailable: bool = False

    def append(self, db, job_id: UUID) -> None:
        CrawlJobRepository().append_event(
            db, crawl_job_id=job_id, event_type=_SETTLED_EVENT,
            emitted_by="listing-recovery", payload=self.model_dump(),
            worker_update=True, auto_commit=False,
        )

    def save(self, session_factory, job_id: UUID) -> None:
        with session_factory() as db, db.begin():
            self.append(db, job_id)


class SavedTargetHistory(BaseModel):
    model_config = ConfigDict(hide_input_in_errors=True)
    ids: list[Annotated[StrictStr, Field(min_length=1)]]
    stalls: CheckpointCount

    def checked_ids(self, next_page: int, max_stalls: int) -> set[str]:
        ids = set(self.ids)
        if (
            len(ids) != len(self.ids)
            or self.stalls >= min(next_page, max_stalls)
            or (next_page == 1 and ids)
        ):
            raise ValueError("Invalid active listing target history")
        return ids


@dataclass
class ListingCheckpoint:
    """Track only unfinished worker positions and the first unclaimed target.

    Mutations run on the flow event loop. A page advances after its writes have
    finished. A sibling cancelled mid-page therefore replays that page safely.
    """

    next_target: int = 0
    active: dict[int, int] = field(default_factory=dict)
    pages_completed: int = 0
    cards_seen: int = 0
    pages_skipped: int = 0

    @property
    def requests_settled(self) -> int:
        return self.pages_completed + self.pages_skipped

    @classmethod
    def restore(
        cls,
        state: dict[str, Any],
        *,
        targets: int,
        depth: int,
        concurrency: int,
        legacy_page: int = 1,
    ) -> ListingCheckpoint:
        saved = state.get("listing_checkpoint")
        if "listing_checkpoint" in state:
            if not isinstance(saved, Mapping):
                raise ValueError("Invalid listing checkpoint")
            try:
                result = cls(
                    next_target=_checkpoint_int(saved["next_target"]),
                    active=_active_pages(saved["active"]),
                    pages_completed=_checkpoint_int(saved["pages_completed"]),
                    cards_seen=_checkpoint_int(saved["cards_seen"]),
                    pages_skipped=_checkpoint_int(saved.get("pages_skipped", 0)),
                )
            except (KeyError, TypeError, ValueError) as exc:
                raise ValueError("Invalid listing checkpoint") from exc
            if (
                not 0 <= result.next_target <= targets
                or any(not 0 <= i < result.next_target or not 1 <= p <= depth
                       for i, p in result.active.items())
                or result.requests_settled > (
                    (result.next_target - len(result.active)) * depth
                    + sum(page - 1 for page in result.active.values())
                )
                or result.pages_skipped > result.next_target - len(result.active)
            ):
                raise ValueError("Listing checkpoint outside the frozen plan")
            return result

        # Old concurrent events named only the blocked worker. Earlier targets
        # may still be unfinished, so safely replay them instead of skipping.
        if state.get("manual_action_event_sequence") and concurrency > 1:
            return cls()
        index = max(0, int(state.get("target_index") or 0))
        page = max(1, int(state.get("page") or legacy_page))
        if index >= targets or page > depth:
            return cls()
        if index or page > 1:
            return cls(next_target=index + 1, active={index: page})
        return cls()

    def remaining(self, targets: int) -> Iterator[int]:
        return chain(sorted(self.active), range(self.next_target, targets))

    def claim(self, index: int, start: int = 1) -> int:
        self.next_target = max(self.next_target, index + 1)
        return self.active.setdefault(index, start)

    def complete_page(self, index: int, page: int, cards: int, *, finished: bool) -> None:
        self.pages_completed += 1
        self.cards_seen += cards
        if finished:
            self.active.pop(index, None)
        else:
            self.active[index] = page + 1

    def skip_target(self, index: int) -> None:
        """Charge a terminal HTTP failure once, leaving interrupted pages retryable."""
        self.active.pop(index)
        self.pages_skipped += 1

    def replay(
        self, session_factory, job_id: UUID, state: Mapping, *, source: str, targets: int,
        depth: int, cap: int | None, settle: Callable[[SettledPage, datetime], None],
    ) -> None:
        """Advance only through durable, sequential pages inside a retained pause."""
        origin = state["_listing_recovery_origin"]
        end = state["manual_action_event_sequence"]
        query = (
            select(CrawlJobEvent.payload, CrawlJobEvent.created_at)
            .where(
                CrawlJobEvent.crawl_job_id == job_id,
                CrawlJobEvent.sequence_no > origin, CrawlJobEvent.sequence_no < end,
                CrawlJobEvent.event_type == _SETTLED_EVENT,
                CrawlJobEvent.emitted_by == "listing-recovery",
            )
            .order_by(CrawlJobEvent.sequence_no)
            .execution_options(yield_per=128)
        )
        with session_factory() as db:
            for payload, at in db.execute(query):
                delta = SettledPage.model_validate(payload)
                idx = delta.target
                if (delta.source != source or idx >= targets or delta.page > depth
                        or idx - self.next_target >= MAX_ISOLATED_WORKERS
                        or (delta.unavailable and (delta.ids or delta.has_more))
                        or (cap is not None and self.requests_settled >= cap)):
                    raise ValueError("Recovered listing page outside the frozen plan")
                # A later worker can commit before an earlier one. Keep all
                # intervening claims open until their own evidence arrives.
                while self.next_target <= idx:
                    self.claim(self.next_target)
                if len(self.active) > MAX_ISOLATED_WORKERS or self.active.get(idx) != delta.page:
                    raise ValueError("Recovered listing page is out of sequence")
                settle(delta, at if at.tzinfo else at.replace(tzinfo=UTC))

    def snapshot(self) -> dict[str, Any]:
        return {
            "next_target": self.next_target,
            "active": {str(i): p for i, p in self.active.items()},
            "pages_completed": self.pages_completed,
            "pages_skipped": self.pages_skipped,
            "cards_seen": self.cards_seen,
        }

    def save_progress(
        self, session_factory, job_id: UUID | None, kind: _ProgressKind, data: dict[str, Any],
    ) -> dict[str, Any]:
        """Keep large identity sets out of the manual action sent to operators."""
        state = self.snapshot()
        key = f"{kind}_progress"
        payload = {**data, "cursor": dict(state)}
        if job_id is None:
            state[key] = payload
        else:
            with session_factory() as db, db.begin():
                event = CrawlJobRepository().append_event(
                    db, crawl_job_id=job_id, event_type=f"crawl.{kind}_listing_progress",
                    payload=payload, emitted_by=f"{kind}-crawl", worker_update=True, auto_commit=False,
                )
                state[f"{key}_sequence"] = event.sequence_no
        return state

    def load_progress(
        self, session_factory, job_id: UUID | None, kind: _ProgressKind, saved: Mapping,
    ) -> Mapping | None:
        """Read only the event associated with this job and this exact cursor."""
        key = f"{kind}_progress"
        seq_key = f"{key}_sequence"
        if job_id is not None and seq_key in saved:
            sequence = _checkpoint_int(saved[seq_key])
            if sequence < 1:
                raise ValueError("Invalid listing progress sequence")
            with session_factory() as db:
                data = db.scalar(select(CrawlJobEvent.payload).where(
                    CrawlJobEvent.crawl_job_id == job_id, CrawlJobEvent.sequence_no == sequence,
                    CrawlJobEvent.event_type == f"crawl.{kind}_listing_progress",
                ))
        elif job_id is None and key in saved:
            data = saved[key]
        elif key in saved or seq_key in saved:
            raise ValueError("Listing checkpoint requires a matching crawl job")
        else:
            return None
        if not isinstance(data, Mapping) or data.get("cursor") != self.snapshot():
            raise ValueError("Listing progress does not match this listing checkpoint")
        return data
