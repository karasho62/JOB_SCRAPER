#!/usr/bin/env python3
from __future__ import annotations

import argparse
import asyncio
from collections import Counter
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
import json
from pathlib import Path
import sys
from tempfile import SpooledTemporaryFile
from typing import Any, BinaryIO, cast
from uuid import UUID, uuid4

sys.path.insert(0, str(Path(__file__).parent.parent))

from app.database import SessionLocal
from app.scraper.browser_worker_budget import get_browser_worker_budget_coordinator
from app.scraper.manual_action import RESUME_STRATEGY_FRESH_PROFILE
from app.scraper.offertoday_browser_detail_scraper import OfferTodayBrowserDetailScraper
from app.services.detail_pacing import DetailPacingController
from app.services.offertoday_job_repair_service import (
    OfferTodayJobRepairService,
    OfferTodayRepairResult,
    OfferTodayRepairTarget,
)
from app.services.scraper_pacing_settings_service import ScraperPacingSettingsService
from app.sources.offertoday.detail_identity import (
    OfferTodayDetailFetchResult,
    OfferTodayDetailIdentity,
    OfferTodayIdentityError,
)
from app.sources.offertoday.response_policy import OfferTodayResponseClassification, OfferTodayResponseKind
from app.utils.async_work import run_sync_step


@dataclass(frozen=True, slots=True)
class _Request:
    job_id: UUID
    identity: OfferTodayDetailIdentity
    listing_id: UUID
    listing_updated_at: datetime


def _prepare(limit: int | None, live: bool):
    with SessionLocal() as db:
        service = OfferTodayJobRepairService(db)
        targets = service.list_repair_targets(limit=limit)
        requests = []
        if live:
            for job in service.current_jobs(targets):
                try:
                    canonical, _ = service.cached_snapshot(job)
                    if canonical.source_attribute_evidence is not None and str(canonical.description or "").strip():
                        continue
                    source_job_id = str(job.source_job_id or "")
                    listing = service.get_latest_listing(source_job_id)
                    identity = service.resolve_detail_identity(job, listing)
                except OfferTodayIdentityError:
                    # Recheck and count conflicts in the final transaction.
                    continue
                if job.id is None or listing is None or listing.id is None or listing.updated_at is None:
                    continue
                requests.append(
                    _Request(
                        cast(UUID, job.id),
                        identity,
                        cast(UUID, listing.id),
                        listing.updated_at,
                    )
                )
        pacing = ScraperPacingSettingsService(db).resolve("offertoday") if requests else None
        return targets, requests, pacing


def _store(stream: BinaryIO, result: OfferTodayDetailFetchResult | str) -> int:
    # Retain the CLI's all-or-nothing semantics without holding one transaction
    # or all raw browser payloads in memory for an unlimited repair run.
    offset = stream.tell()
    value = result if isinstance(result, str) else asdict(result)
    stream.write(json.dumps(value, ensure_ascii=False).encode() + b"\n")
    return offset


def _load(stream: BinaryIO, offset: int) -> OfferTodayDetailFetchResult | str:
    stream.seek(offset)
    value = json.loads(stream.readline())
    if isinstance(value, str):
        return value
    value["identity"] = OfferTodayDetailIdentity(**value["identity"])
    details = value["classification"]
    details["kind"] = OfferTodayResponseKind(details["kind"])
    value["classification"] = OfferTodayResponseClassification(**details)
    return OfferTodayDetailFetchResult(**value)


def _count(counts: Counter, stage: str, result: OfferTodayRepairResult) -> None:
    counts[stage + "_repaired_descriptions"] += int(result.description_repaired)
    counts["reassigned_companies"] += int(result.company_reassigned)
    counts["attached_listings"] += int(result.listing_attached)
    if result.action in ("created", "updated"):
        counts[f"{stage}_{result.action}_jobs"] += 1


def _apply(
    targets: list[OfferTodayRepairTarget],
    fetched: dict[UUID, tuple[_Request, int]],
    stream: BinaryIO,
    blocked_id: str | None,
    execute: bool,
) -> dict[str, int | str | None]:
    counts = Counter(scanned_jobs=len(targets), skipped_changed_jobs=len(targets))
    with SessionLocal() as db:
        service = OfferTodayJobRepairService(db)
        for job in service.current_jobs(targets, lock=True):
            staged = fetched.get(cast(UUID, job.id)) if job.id is not None else None
            staged_listing: Any = None
            try:
                if staged is not None:
                    request, offset = staged
                    source_job_id = str(job.source_job_id or "")
                    listing = service.get_latest_listing(source_job_id)
                    if (listing is None or listing.id != request.listing_id
                            or listing.updated_at != request.listing_updated_at
                            or service.resolve_detail_identity(job, listing) != request.identity):
                        continue
                    staged_listing = listing
                cached = service.repair_job(job)
            except OfferTodayIdentityError:
                counts["identity_conflicts"] += 1
                counts["skipped_changed_jobs"] -= 1
                counts["remaining_missing_descriptions"] += 1
                continue
            counts["skipped_changed_jobs"] -= 1
            _count(counts, "cached", cached)
            if staged is not None and staged_listing is not None and service.is_degraded_job(job):
                detail = _load(stream, offset)
                if isinstance(detail, str):
                    staged_listing.detail_status = "failed"
                    staged_listing.detail_error_message = detail
                    staged_listing.detail_completed_at = datetime.now(UTC)
                    counts["live_fetch_failed"] += 1
                else:
                    result = service.repair_job_with_detail_result(job, detail)
                    kind = detail.classification.kind
                    if kind is OfferTodayResponseKind.SUCCESS:
                        _count(counts, "live", result)
                    elif kind is OfferTodayResponseKind.TERMINAL_UNAVAILABLE:
                        counts["live_terminal_unavailable"] += 1
                    elif kind is not OfferTodayResponseKind.IP_BLOCKED:
                        counts["live_fetch_failed"] += 1
            counts["remaining_missing_descriptions"] += int(service.is_degraded_job(job))

        if execute:
            db.commit()
        else:
            db.rollback()

    summary = {key: counts[key] for key in (
        "scanned_jobs", "reassigned_companies", "attached_listings", "live_fetch_failed",
        "live_terminal_unavailable", "remaining_missing_descriptions", "skipped_changed_jobs",
        "identity_conflicts",
    )}
    for field in ("repaired_descriptions", "updated_jobs", "created_jobs"):
        summary["cached_" + field] = counts["cached_" + field]
        summary["live_" + field] = counts["live_" + field]
        summary[field] = counts["cached_" + field] + counts["live_" + field]
    return {**summary, "live_ip_blocked": int(blocked_id is not None),
            "live_ip_blocked_job_id": blocked_id, "committed": int(execute)}


async def repair_jobs(
    *,
    limit: int | None = None,
    execute: bool = False,
    live_fetch_missing: bool = True,
    auth_state_path: str | None = None,
    headed: bool = False,
    resume_strategy: str = RESUME_STRATEGY_FRESH_PROFILE,
    manual_verification_timeout_seconds: int = 180,
) -> dict[str, int | str | None]:
    if limit is not None and limit < 0:
        raise ValueError("Repair limit cannot be negative")
    targets, requests, pacing = await run_sync_step(_prepare, limit, live_fetch_missing)
    blocked_id = None
    fetched = {}
    with SpooledTemporaryFile(max_size=4 * 1024 * 1024) as stream:
        if requests:
            budget = get_browser_worker_budget_coordinator()
            controller = DetailPacingController(
                config=pacing, cancellation_owner=None, persist_attempt_count=lambda _count: None,
            )
            async with (
                budget.acquire_slot(source_site="offertoday", crawl_job_id=f"repair-{uuid4()}"),
                OfferTodayBrowserDetailScraper(
                    request_payload={"resume_strategy": resume_strategy},
                    auth_state_path=auth_state_path,
                    headed=headed,
                    manual_verification_timeout_seconds=manual_verification_timeout_seconds,
                ) as scraper,
            ):
                for request in requests:
                    identity = request.identity
                    await controller.before_attempt()
                    try:
                        result = await scraper.fetch_job_detail(
                            identity.job_id,
                            encrypted_job_id=identity.encrypted_job_id,
                            encrypted_job_id_source=identity.encrypted_job_id_source,
                        )
                    except OfferTodayIdentityError as exc:
                        fetched[request.job_id] = request, await run_sync_step(_store, stream, str(exc))
                        continue
                    fetched[request.job_id] = request, await run_sync_step(_store, stream, result)
                    if result.classification.kind is OfferTodayResponseKind.IP_BLOCKED:
                        blocked_id = identity.job_id
                        break
                    if result.classification.stop_batch:
                        break
        return cast(
            dict[str, int | str | None],
            await run_sync_step(_apply, targets, fetched, stream, blocked_id, execute),
        )


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Repair stored OfferToday jobs using cached detail payloads."
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Maximum number of OfferToday jobs to inspect.",
    )
    parser.add_argument(
        "--execute",
        action="store_true",
        default=False,
        help="Persist repaired jobs and company assignments. Default is dry-run.",
    )
    parser.add_argument(
        "--skip-live-fetch",
        action="store_true",
        default=False,
        help="Only repair from cached OfferToday payloads; do not re-fetch missing live details.",
    )
    parser.add_argument(
        "--auth-state",
        default="",
        help="Optional Playwright storage_state JSON file for OfferToday live detail fetches.",
    )
    parser.add_argument(
        "--headed",
        action="store_true",
        default=False,
        help="Run OfferToday live detail repair in a visible browser so WAF verification can be completed manually.",
    )
    parser.add_argument(
        "--resume-strategy",
        default=RESUME_STRATEGY_FRESH_PROFILE,
        choices=("fresh_profile", "reuse_open_browser"),
        help="How live detail repair should create or attach to the browser session.",
    )
    parser.add_argument(
        "--manual-timeout",
        type=int,
        default=180,
        help="Seconds to wait for manual OfferToday WAF verification in headed mode. Default: 180.",
    )
    args = parser.parse_args()

    result = asyncio.run(
        repair_jobs(
            limit=args.limit,
            execute=args.execute,
            live_fetch_missing=not args.skip_live_fetch,
            auth_state_path=args.auth_state or None,
            headed=args.headed,
            resume_strategy=args.resume_strategy,
            manual_verification_timeout_seconds=args.manual_timeout,
        )
    )
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
