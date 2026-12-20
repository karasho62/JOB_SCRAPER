"""Keep settled LinkedIn search coverage across worker order and manual pauses."""

from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Annotated, Any
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, StrictBool, StrictStr

from app.services.keyword_evidence import KeywordEvidence
from app.sources.linkedin.request import StalledQueryTargetTracker
from app.utils.time import utc_now
from app.workflows.listing_checkpoint import (
    CheckpointCount, ListingCheckpoint, SavedTargetHistory, TargetKey,
)


_JobId = Annotated[StrictStr, Field(min_length=1, pattern=r"^\S+$")]


class _SavedProgress(BaseModel):
    model_config = ConfigDict(hide_input_in_errors=True)
    keyword_coverage: StrictBool
    first_target: dict[_JobId, CheckpointCount]
    totals: dict[TargetKey, CheckpointCount]
    finished: dict[TargetKey, AwareDatetime]
    trackers: dict[TargetKey, SavedTargetHistory]


@dataclass
class LinkedInListingProgress:
    """Local duplicates stop a query. The first planned query gets keyword credit."""

    targets: Sequence[dict[str, Any]]
    first_target: dict[str, int] = field(default_factory=dict)
    totals: Counter[int] = field(default_factory=Counter)
    finished: dict[int, datetime] = field(default_factory=dict)
    trackers: dict[int, StalledQueryTargetTracker] = field(default_factory=dict)

    def __post_init__(self) -> None:
        self.keywords = {
            index: (target["classification_id"], target["normalized_keyword"])
            for index, target in enumerate(self.targets)
            if target.get("classification_id") and target.get("normalized_keyword")
        }

    def tracker(self, index, *, max_consecutive_stalled_pages, duplicate_ratio_threshold):
        if index not in self.trackers:
            self.trackers[index] = StalledQueryTargetTracker(
                max_consecutive_stalled_pages=max_consecutive_stalled_pages,
                duplicate_ratio_threshold=duplicate_ratio_threshold,
            )
        return self.trackers[index]

    def settle(self, index: int, ids: list[str]):
        """Call only after the whole page, including its detail work, settles."""
        decision = self.trackers[index].record_page(ids)
        if self.keywords:
            self.totals[index] += decision.total_cards
            for key in decision.new_ids:
                if key not in self.first_target or index < self.first_target[key]:
                    self.first_target[key] = index
        return decision

    def close(self, index: int, *, completed: bool, finished_at: datetime | None = None) -> None:
        self.trackers.pop(index, None)
        if completed and index in self.keywords:
            self.finished[index] = finished_at or utc_now()

    def updates(self) -> list[KeywordEvidence]:
        if not self.finished:
            return []
        counts = Counter(self.first_target.values())
        grouped: dict[tuple[str, str], list[int]] = {}
        for index, key in self.keywords.items():
            grouped.setdefault(key, []).append(index)

        updates = []
        for (classification, keyword), indices in grouped.items():
            if any(index not in self.finished for index in indices):
                continue
            total = sum(self.totals[index] for index in indices)
            new = sum(counts[index] for index in indices)
            updates.append(KeywordEvidence(
                classification, keyword, new, (total - new) / total if total else 0.0,
                run_at=max(self.finished[index] for index in indices),
            ))
        return updates

    def save(self, session_factory, job_id: UUID | None, cursor: ListingCheckpoint) -> dict[str, Any]:
        """Keep identities out of the operator-facing manual action and request payload."""
        if not cursor.pages_completed:
            return cursor.snapshot()
        data = {
            "first_target": self.first_target if job_id else dict(self.first_target),
            "totals": {str(i): count for i, count in self.totals.items()},
            "finished": {str(i): end.isoformat() for i, end in self.finished.items()},
            "trackers": {
                str(i): {"ids": sorted(tracker.seen_job_ids), "stalls": tracker.consecutive_stalled_pages}
                for i, tracker in self.trackers.items() if i in cursor.active
            },
            "keyword_coverage": bool(self.keywords),
        }
        return cursor.save_progress(session_factory, job_id, "linkedin", data)

    def restore(
        self, session_factory, job_id: UUID | None, cursor: ListingCheckpoint, saved: Mapping,
        *, max_consecutive_stalled_pages: int, duplicate_ratio_threshold: float,
    ) -> None:
        data = cursor.load_progress(session_factory, job_id, "linkedin", saved)
        if data is None:
            # Older manual actions did not persist observations. Resume their
            # cursor without overwriting the catalog with a partial sample.
            if cursor.requests_settled or cursor.next_target > len(cursor.active) or any(
                page > 1 for page in cursor.active.values()
            ):
                self.keywords.clear()
            return

        # Validate the entire event before changing any in-memory progress.
        # Older cursors lacking keyword evidence deliberately keep it disabled.
        event = _SavedProgress.model_validate(data)
        totals = Counter({int(i): n for i, n in event.totals.items()})
        finished = {int(i): end for i, end in event.finished.items()}
        trackers = {int(i): record for i, record in event.trackers.items()}
        owners = Counter(event.first_target.values())
        if (
            (event.keyword_coverage and not self.keywords)
            or (not event.keyword_coverage and (owners or totals or finished))
            or (event.keyword_coverage and sum(totals.values()) != cursor.cards_seen)
            or any(i >= cursor.next_target for i in totals)
            or any(n > totals[i] for i, n in owners.items())
            or any(i >= cursor.next_target or i not in self.keywords or i in cursor.active for i in finished)
        ):
            raise ValueError("LinkedIn keyword coverage does not match the listing checkpoint")
        if trackers.keys() != cursor.active.keys():
            raise ValueError("LinkedIn progress does not match the active listing targets")
        active = {}
        for index, record in trackers.items():
            ids = record.checked_ids(cursor.active[index], max_consecutive_stalled_pages)
            if event.keyword_coverage and (
                len(ids) > totals[index]
                or any(event.first_target.get(key, index + 1) > index for key in ids)
            ):
                raise ValueError("LinkedIn progress does not match this active target")
            tracker = StalledQueryTargetTracker(
                max_consecutive_stalled_pages=max_consecutive_stalled_pages,
                duplicate_ratio_threshold=duplicate_ratio_threshold,
            )
            tracker.seen_job_ids = ids
            tracker.consecutive_stalled_pages = record.stalls
            active[index] = tracker
        if not event.keyword_coverage:
            self.keywords.clear()
        self.first_target = event.first_target
        self.totals = totals
        self.finished = finished
        self.trackers = active
