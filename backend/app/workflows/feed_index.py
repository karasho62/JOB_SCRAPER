"""Keep feed details in their original index groups across concurrent runs."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from hashlib import sha256
from itertools import batched
import json
import logging
from typing import TYPE_CHECKING, Any

from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError

from app.crawl_control.detail_runtime import DetailRuntimePlan
from app.models.crawl_job import CrawlJob
from app.models.crawl_job_listing import CrawlJobListing

if TYPE_CHECKING:
    from app.search.meilisearch_service import BatchedMeilisearchSyncBuffer


_LAYOUT = "feed_index_layout_v1"
_MAX_FEED = 200


def _digest(keys: list[str]) -> str:
    return sha256(json.dumps(keys, separators=(",", ":")).encode()).hexdigest()


def _previous_order(session_factory: Any, site: str, size: int) -> tuple[str, ...]:
    """A hint from one completed import, never a source of work or vector data."""
    with session_factory() as db:
        prior = db.execute(
            select(CrawlJob.id, CrawlJob.metrics)
            .where(
                CrawlJob.source_site == site,
                CrawlJob.status == "completed",
                CrawlJob.completed_at.is_not(None),
                CrawlJob.request_payload["crawl_phase"].as_string() == "detail",
            )
            .order_by(CrawlJob.completed_at.desc(), CrawlJob.id.desc()).limit(1)
        ).first()
        if prior is None or not isinstance(prior.metrics, dict):
            return ()
        hint = prior.metrics.get(_LAYOUT)
        if not isinstance(hint, dict) or hint.get("size") != size:
            return ()
        order = hint.get("order")
        if not isinstance(order, list) or not size < len(order) <= _MAX_FEED:
            return ()
        if any(type(i) is not int for i in order) or sorted(order) != list(range(len(order))):
            return ()
        keys = sorted(db.scalars(
            select(CrawlJobListing.source_job_id).where(
                CrawlJobListing.last_detail_crawl_job_id == prior.id,
                CrawlJobListing.source_site == site,
                CrawlJobListing.detail_status == "completed",
                CrawlJobListing.published_job_id.is_not(None),
            ).limit(len(order) + 1)
        ))
    if len(keys) != len(order) or len(set(keys)) != len(keys) or _digest(keys) != hint.get("digest"):
        return ()
    return tuple(keys[i] for i in order)


@dataclass(frozen=True)
class FeedIndexLayout:
    """Route only committed IDs. All hydration and publication stays in plan order."""

    positions: dict[str, int]
    order: tuple[str, ...]
    size: int

    def metrics(self) -> dict[str, Any]:
        # Ordinals relative to the staged rows. No raw IDs, text or vectors.
        keys = sorted(self.order)
        ranks = {key: i for i, key in enumerate(keys)}
        return {_LAYOUT: {
            "size": self.size, "digest": _digest(keys),
            "order": [ranks[k] for k in self.order],
        }}


def _layout(keys: tuple[str, ...], prior: tuple[str, ...], size: int) -> FeedIndexLayout:
    """Retain complete sets only. Repack the remaining inputs in selection order."""
    fallback = FeedIndexLayout({}, keys, size)
    offsets = {k: i for i, k in enumerate(keys)}
    retained = tuple(
        k for group in batched(prior, size)
        if len(group) == size and all(k in offsets for k in group)
        for k in group
    )
    if not retained:
        return fallback
    stable = set(retained)
    order = retained + tuple(k for k in keys if k not in stable)
    positions = {k: i // size for i, k in enumerate(order)}
    if all(len({positions[k] for k in group}) == 1 for group in batched(keys, size)):
        return fallback
    # Avoid spreading an index batch across most of the import on large shuffles.
    for group in batched(order, size):
        indices = [offsets[k] for k in group]
        if max(indices) - min(indices) >= 3 * size:
            return fallback
    return FeedIndexLayout(positions, order, size)


def feed_index_layout(session_factory: Any, plan: Any, size: int) -> FeedIndexLayout | None:
    """Only HKSTP's bounded, complete, fresh feed exhibited unstable listing ranks."""
    if (
        not isinstance(plan, DetailRuntimePlan) or plan.source_site != "hkstp"
        or plan.resume_context is not None or plan.source_listing_crawl_job_id is None
        or not size < plan.selected_target_count <= _MAX_FEED
        or plan.eligible_target_count != plan.selected_target_count
        or plan.selected_row_count != plan.selected_target_count
        or any(t.eligibility_statuses != ("pending",) for t in plan.targets)
    ):
        return None
    keys = tuple(t.source_job_id for t in plan.targets)
    if any(not k or k != k.strip() for k in keys) or len(set(keys)) != len(keys):
        return None
    try:
        prior = _previous_order(session_factory, plan.source_site, size)
    except SQLAlchemyError as exc:
        logging.getLogger(__name__).warning("Feed grouping unavailable error_type=%s", type(exc).__name__)
        prior = ()
    return _layout(keys, prior, size)


class FeedIndexWindow:
    """Reserve space for in-flight details without serializing their writes.

    Each worker can append at most one ID. When the buffer is almost full,
    admitting a later item before a slow earlier one can change two entire
    ONNX inputs. Wait in queue order only at that boundary. Failed, duplicate
    and cancelled items return their reservations without filling a slot.
    """

    def __init__(self) -> None:
        self._loop = asyncio.get_running_loop()
        self._turn = asyncio.Lock()
        self._changed = asyncio.Event()
        self._active = 0

    async def acquire(self, buffer: BatchedMeilisearchSyncBuffer) -> None:
        async with self._turn:
            while self._active >= buffer.available_batch_slots:
                self._changed.clear()
                await self._changed.wait()
            self._active += 1

    def release(self) -> None:
        self._active -= 1
        self._changed.set()

    def batch_started(self) -> None:
        # The sync callback runs on a thread, after the buffer has been
        # emptied. The next group can start while the last group is indexed.
        self._loop.call_soon_threadsafe(self._changed.set)
