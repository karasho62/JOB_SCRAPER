"""Transactional listing-page progress for JobsDB, SEEK and CTgoodjobs."""

from __future__ import annotations

import asyncio
import hashlib
import json
from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Any
from uuid import UUID

from sqlalchemy import select

from app.crawl_control.listing_runtime import ListingRequestBudget
from app.models.crawl_job import CrawlJob, CrawlJobEvent
from app.models.crawl_job_listing import CrawlJobListing
from app.scraper.isolated_worker_pool import run_worker_io
from app.services.crawl_runtime.listing_executor import ListingBatchPersistResult

_COUNTERS = (
    "pages_processed", "job_ids_collected", "raw_job_ids_collected",
    "listings_staged", "jobs_skipped_existing",
)


def _counter(value: Any) -> int:
    if type(value) is int and value >= 0:
        return value
    if isinstance(value, str) and len(value) <= 12 and value.isdecimal():
        return int(value)
    return 0


@dataclass
class ListingPageProgress:
    """A page is resumable only after staging and its event commit together."""

    source_site: str
    totals: dict[str, int] = field(default_factory=lambda: dict.fromkeys(_COUNTERS, 0))
    completed: dict[str, set[int]] = field(default_factory=dict)
    page_fingerprints: dict[str, set[str]] = field(default_factory=dict)
    end_pages: dict[str, int] = field(default_factory=dict)
    seen: set[str] = field(default_factory=set)
    created: dict[str, None] = field(default_factory=dict)
    published: dict[str, None] = field(default_factory=dict)
    historical: dict[str, None] = field(default_factory=dict)
    _lock: asyncio.Lock = field(default_factory=asyncio.Lock, repr=False)

    def pending_start(self, category: str | int, depth: int) -> int | None:
        key = str(category)
        done = self.completed.get(key, set())
        end = min(depth, self.end_pages.get(key, depth))
        return next((page for page in range(1, end + 1) if page not in done), None)

    def restore(
        self, runtime, *, crawl_job_id, categories: Iterable[str | int], depth: int,
        budget: ListingRequestBudget | None,
    ) -> None:
        allowed = {str(value) for value in categories}
        job_id = UUID(str(crawl_job_id))
        # Do not silently restart from page one after a failed checkpoint read.
        with runtime.session_factory() as db:
            events = db.scalars(
                select(CrawlJobEvent.payload)
                .join(CrawlJob, CrawlJobEvent.crawl_job_id == CrawlJob.id)
                .where(
                    CrawlJob.id == job_id, CrawlJob.source_site == self.source_site,
                    CrawlJobEvent.event_type == "crawl.page_processed",
                )
                .order_by(CrawlJobEvent.sequence_no)
                .execution_options(yield_per=250)
            )
            for payload in events:
                if not isinstance(payload, dict) or payload.get("phase") not in (None, 1, "1"):
                    continue
                key = str(payload.get("category_id"))
                page = _counter(payload.get("current_page"))
                if key not in allowed or not 1 <= page <= depth:
                    continue
                self.completed.setdefault(key, set()).add(page)
                signature = payload.get("page_fingerprint")
                if isinstance(signature, str) and signature:
                    self.page_fingerprints.setdefault(key, set()).add(signature)
                end = _counter(payload.get("total_pages"))
                if payload.get("category_finished") is True:
                    self.end_pages[key] = page
                elif self.source_site != "ctgoodjobs" and page <= end <= depth:
                    self.end_pages[key] = end
                for name in _COUNTERS[1:]:
                    self.totals[name] = max(self.totals[name], _counter(payload.get(name)))
                if self.source_site != "ctgoodjobs":
                    for name, target in (("published_ids", self.published), ("historical_ids", self.historical)):
                        values = payload.get(name)
                        if isinstance(values, list):
                            target.update(dict.fromkeys(value for value in values if isinstance(value, str)))
            if self.source_site != "ctgoodjobs":
                self.created.update(dict.fromkeys(db.scalars(
                    select(CrawlJobListing.source_job_id)
                    .where(CrawlJobListing.crawl_job_id == job_id, CrawlJobListing.source_site == self.source_site)
                    .order_by(CrawlJobListing.listing_rank, CrawlJobListing.id)
                )))
                self.seen.update(self.created)
                self.seen.update(self.published)
                self.seen.update(self.historical)
                self.totals["job_ids_collected"] = max(self.totals["job_ids_collected"], len(self.seen))
                self.totals["listings_staged"] = len(self.created)

        count = sum(map(len, self.completed.values()))
        self.totals["pages_processed"] = count
        if budget is not None:
            budget.restore(count)

    async def stage(
        self, runtime, *, crawl_job_id, category_id: str | int, page: int,
        total_pages: int, payloads: list[dict[str, Any]], skip_existing: bool,
        category_finished: bool = False,
    ) -> ListingBatchPersistResult:
        # Only staging is serialized. Browser I/O and parsing remain concurrent.
        # A waiting sibling uses no thread or DB connection until its turn.
        async with self._lock:
            key = str(category_id)
            if page in self.completed.get(key, ()):
                raise ValueError(f"Listing page already staged: {key}/{page}")
            ids = {str(item["source_job_id"]).strip() for item in payloads}
            ids.discard("")
            unique = self.source_site != "ctgoodjobs"
            # SEEK reverse walks legitimately overlap the probe and tail.
            # CTgoodjobs walks forward and can return the same page for a
            # stale cursor. Retain only a digest, scoped to this classification.
            signature = (
                hashlib.sha256(json.dumps(sorted(ids)).encode()).hexdigest()
                if ids and self.source_site == "ctgoodjobs" else None
            )
            if signature and signature in self.page_fingerprints.get(key, set()):
                raise ValueError(f"{self.source_site} repeated an earlier page for category {key} at page {page}")

            def page_event(result: ListingBatchPersistResult) -> dict[str, Any]:
                new_skipped = result.skipped_existing
                if unique:
                    skipped = set(result.published_source_job_ids).union(result.historical_source_job_ids)
                    new_skipped = sum(job not in self.published and job not in self.historical for job in skipped)
                data: dict[str, Any] = {
                    "phase": 1,
                    "category_id": category_id,
                    "current_page": page,
                    "total_pages": total_pages,
                    "pages_processed": self.totals["pages_processed"] + 1,
                    "job_ids_collected": self.totals["job_ids_collected"] + (
                        len(ids.difference(self.seen)) if unique else result.job_ids_seen
                    ),
                    "raw_job_ids_collected": self.totals["raw_job_ids_collected"] + result.raw_job_ids_seen,
                    "listings_staged": self.totals["listings_staged"] + result.rows_staged,
                    "jobs_skipped_existing": self.totals["jobs_skipped_existing"] + new_skipped,
                }
                if signature:
                    data["page_fingerprint"] = signature
                if category_finished:
                    data["category_finished"] = True
                if unique and result.published_source_job_ids:
                    data["published_ids"] = list(result.published_source_job_ids)
                if unique and result.historical_source_job_ids:
                    data["historical_ids"] = list(result.historical_source_job_ids)
                return data

            result: ListingBatchPersistResult = await run_worker_io(
                runtime.stage_listing_batch, crawl_job_id=crawl_job_id, source_site=self.source_site,
                payloads=payloads, skip_existing=skip_existing, page_event=page_event,
            )
            # Publish the in-memory advance only after a successful commit.
            payload = page_event(result)
            self.totals.update({name: payload[name] for name in _COUNTERS})
            self.completed.setdefault(key, set()).add(page)
            if signature:
                self.page_fingerprints.setdefault(key, set()).add(signature)
            if category_finished:
                self.end_pages[key] = page
            if unique:
                self.seen.update(ids)
                self.created.update(dict.fromkeys(result.created_source_job_ids))
                self.published.update(dict.fromkeys(result.published_source_job_ids))
                self.historical.update(dict.fromkeys(result.historical_source_job_ids))
            return result
