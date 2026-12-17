"""Preserve per-query duplicate streaks across operator verification."""

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any
from uuid import UUID

from pydantic import BaseModel, ConfigDict, StrictStr

from app.workflows.listing_checkpoint import (
    CheckpointCount,
    ListingCheckpoint,
    SavedTargetHistory,
    TargetKey,
)

STALLED_CONSECUTIVE_PAGES = 3


class _SavedProgress(BaseModel):
    model_config = ConfigDict(hide_input_in_errors=True)
    source_site: StrictStr
    stalled_targets: list[CheckpointCount]
    trackers: dict[TargetKey, SavedTargetHistory]


@dataclass
class GenericListingProgress:
    """Retain identities only for targets with unfinished listing pages."""

    seen: dict[int, set[str]] = field(default_factory=dict)
    streaks: dict[int, int] = field(default_factory=dict)
    stalled: list[int] = field(default_factory=list)

    def settle(self, index: int, page_ids: set[str], *, has_more: bool) -> bool:
        """Only a committed page can change the next resume decision."""
        seen = self.seen.setdefault(index, set())
        stalled_pages = self.streaks.get(index, 0) + 1 if page_ids.issubset(seen) else 0
        seen.update(page_ids)
        self.streaks[index] = stalled_pages
        if has_more and stalled_pages >= STALLED_CONSECUTIVE_PAGES:
            self.stalled.append(index)
            return True
        return False

    def close(self, index: int) -> None:
        self.seen.pop(index, None)
        self.streaks.pop(index, None)

    def save(
        self, session_factory, job_id: UUID | None, cursor: ListingCheckpoint, source_site: str,
    ) -> dict[str, Any]:
        if not self.seen and not self.stalled:
            return cursor.snapshot()
        data = {
            "source_site": source_site,
            "stalled_targets": list(self.stalled),
            "trackers": {
                str(index): {
                    "ids": sorted(self.seen.get(index, ())),
                    "stalls": self.streaks.get(index, 0),
                }
                for index in cursor.active
            },
        }
        return cursor.save_progress(session_factory, job_id, "generic", data)

    @classmethod
    def restore(
        cls, session_factory, job_id: UUID | None, cursor: ListingCheckpoint,
        source_site: str, saved: Mapping,
    ) -> "GenericListingProgress":
        data = cursor.load_progress(session_factory, job_id, "generic", saved)
        if data is None:
            return cls()
        event = _SavedProgress.model_validate(data)
        trackers = {int(i): record for i, record in event.trackers.items()}
        stalled = event.stalled_targets
        if (
            event.source_site != source_site
            or trackers.keys() != cursor.active.keys()
            or len(set(stalled)) != len(stalled)
            or any(i >= cursor.next_target or i in cursor.active for i in stalled)
            or sum(len(record.ids) for record in trackers.values()) > cursor.cards_seen
        ):
            raise ValueError("Generic listing progress does not match this listing checkpoint")
        return cls(
            seen={
                i: record.checked_ids(cursor.active[i], STALLED_CONSECUTIVE_PAGES)
                for i, record in trackers.items()
            },
            streaks={i: record.stalls for i, record in trackers.items()},
            stalled=stalled,
        )
