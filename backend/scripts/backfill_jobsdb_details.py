#!/usr/bin/env python3
"""Repair degraded JobsDB detail rows using the headed browser detail scraper."""
from __future__ import annotations

import asyncio
import sys
from pathlib import Path
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).parent.parent))

from app.database import SessionLocal
from app.scraper.browser_worker_budget import get_browser_worker_budget_coordinator
from app.scraper.jobsdb_browser_detail_scraper import (
    JobsDBBrowserDetailScraper,
    SeekDetailTerminalUnavailableError,
)
from app.search.meilisearch_service import (
    BatchedMeilisearchSyncBuffer,
    suppress_post_commit_meilisearch_sync,
)
from app.services.detail_pacing import DetailPacingController
from app.services.jobsdb_detail_repair_service import JobsDBDetailRepairService, JobsDBRepairTarget
from app.services.scraper_pacing_settings_service import ScraperPacingSettingsService
from app.utils.async_work import run_sync_step


def _prepare(limit):
    with SessionLocal() as db:
        targets = JobsDBDetailRepairService(db).list_repair_targets(limit=limit)
        pacing = ScraperPacingSettingsService(db).resolve("jobsdb", phase="detail") if targets else None
        return targets, pacing


def _publish(target: JobsDBRepairTarget, parsed: dict, buffer: BatchedMeilisearchSyncBuffer) -> bool:
    with SessionLocal() as db, suppress_post_commit_meilisearch_sync(db):
        with db.begin():
            changed = JobsDBDetailRepairService(db).apply_if_current(target, parsed)
    if changed is not None:
        buffer.add(target.job_id)
    return bool(changed)


async def repair_jobs(*, limit: int = 100) -> dict[str, int]:
    """No transactions span browser waits. Each validated repair commits independently."""
    if limit < 0:
        raise ValueError("Repair limit cannot be negative")
    counts = {"repaired": 0, "failed": 0, "skipped": 0}
    targets, pacing = await run_sync_step(_prepare, limit)
    if not targets:
        return counts

    controller = DetailPacingController(
        config=pacing, cancellation_owner=None, persist_attempt_count=lambda _count: None,
    )
    budget = get_browser_worker_budget_coordinator()
    buffer = BatchedMeilisearchSyncBuffer(session_factory=SessionLocal)
    try:
        async with (
            budget.acquire_slot(source_site="jobsdb", crawl_job_id=f"repair-{uuid4()}"),
            JobsDBBrowserDetailScraper() as scraper,
        ):
            for target in targets:
                await controller.before_attempt()
                try:
                    parsed = await scraper.fetch_job_detail(target.source_job_id)
                except SeekDetailTerminalUnavailableError:
                    counts["failed"] += 1
                    continue
                if not parsed:
                    counts["failed"] += 1
                    continue
                repaired = await run_sync_step(_publish, target, parsed, buffer)
                counts["repaired" if repaired else "skipped"] += 1
    finally:
        await run_sync_step(buffer.flush)
    return counts


def main() -> None:
    result = asyncio.run(repair_jobs())
    print(result)


if __name__ == "__main__":
    main()
