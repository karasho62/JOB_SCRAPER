"""Schedule identical source postings after the first publication in a run."""
from __future__ import annotations

import asyncio
from collections import deque
from collections.abc import Sequence
from uuid import UUID

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.models.enrichment_run import EnrichmentRunItem as Item
from app.models.job import Job
from app.sources.registry import SOURCE_SPEC_BY_KEY

Entry = tuple[str, UUID]


def pending_items(
    db: Session, run_id: str, *, group: bool,
) -> tuple[tuple[Entry, ...], dict[str, str]]:
    """One frozen query. Only the item IDs leave Postgres for grouping.

    A match is strictly an ordering hint. It cannot approve reuse, change the
    stored order or replace checking today's candidate against committed data.
    """
    order = (Item.position.asc(), Item.id.asc())
    pending = (Item.run_id == run_id, Item.status == "pending")
    if not group:
        plain = select(Item.id, Item.job_id).where(*pending).order_by(*order)
        return tuple((a, b) for a, b in db.execute(plain)), {}

    # Look at long descriptions only when the batch contains another
    # posting for the same title and employer of the same byte length.
    postgres = db.get_bind().dialect.name == "postgresql"
    size = func.octet_length(Job.description) if postgres else func.length(Job.description)
    candidates = (
        select(
            Item.id, Item.job_id, Item.position,
            func.count().over(partition_by=(Job.source_site, Job.company_id, Job.title, size)).label("copies"),
        ).outerjoin(Job, Job.id == Item.job_id)
        .where(*pending)
        .cte("candidates")
    )
    c = candidates.c
    # A digest collision can only delay work. The publisher compares the
    # actual posting and evidence before allowing any reuse.
    body = func.md5(Job.description) if postgres else Job.description
    first = func.first_value(c.id).over(
        partition_by=(
            Job.source_site, Job.company_id, Job.title, Job.location, Job.salary_range,
            Job.salary_min, Job.salary_max, Job.salary_currency, Job.salary_period,
            Job.country_code, Job.employment_type, Job.source_classification_id,
            Job.source_subclassification_id, Job.source_classification_name,
            Job.source_subclassification_name, body,
        ), order_by=(c.position, c.id),
    )
    leaders = (
        select(c.id, first.label("owner")).join(Job, Job.id == c.job_id)
        .where(
            c.copies > 1, Job.company_id.is_not(None), Job.source_site.in_(tuple(SOURCE_SPEC_BY_KEY)),
            func.length(Job.description) >= 120,
        ).subquery()
    )
    rows = db.execute(
        select(c.id, c.job_id, leaders.c.owner).outerjoin(leaders, leaders.c.id == c.id)
        .order_by(c.position, c.id)
    )
    items: list[Entry] = []
    after: dict[str, str] = {}
    for item_id, job_id, owner in rows:
        items.append((item_id, job_id))
        if owner and owner != item_id:
            after[item_id] = owner
    return tuple(items), after


class JobItemOrder:
    """Keep followers pending without occupying a slot, session or worker."""

    def __init__(self, items: Sequence[Entry], after: dict[str, str]) -> None:
        self._ready: deque[Entry] = deque()
        self._waiting: dict[str, deque[Entry]] = {}
        self._changed = asyncio.Event()
        for entry in items:
            owner = after.get(entry[0])
            if owner is None:
                self._ready.append(entry)
            else:
                self._waiting.setdefault(owner, deque()).append(entry)

    async def take(self) -> Entry | None:
        # All changes are synchronous on the same event loop. An idle worker
        # can still help with publication after the last leader completes.
        while not self._ready:
            if not self._waiting:
                return None
            self._changed.clear()
            await self._changed.wait()
        return self._ready.popleft()

    def finish(self, item_id: str, *, published: bool) -> None:
        followers = self._waiting.pop(item_id, None)
        if followers:
            if published:
                self._ready.extend(followers)
            else:
                # A failed or excluded leader supplied nothing. Give the
                # next pending job its own chance without a burst of calls.
                replacement = followers.popleft()
                self._ready.append(replacement)
                if followers:
                    self._waiting[replacement[0]] = followers
            self._changed.set()
