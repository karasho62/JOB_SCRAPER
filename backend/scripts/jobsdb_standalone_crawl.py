#!/usr/bin/env python3
"""Standalone JobsDB crawl executor using app-layer scrapers and shared runtime state."""

from __future__ import annotations

import argparse
import asyncio
from contextlib import asynccontextmanager, nullcontext
import logging
from pathlib import Path
import sys
import time
from typing import Any, AsyncIterator, Callable, Sequence, cast
from uuid import UUID, uuid4

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(name)s] %(levelname)s: %(message)s")
logger = logging.getLogger("jobsdb-crawl")

BACKEND = str(Path(__file__).resolve().parents[1])
if BACKEND not in sys.path:
    sys.path.insert(0, BACKEND)

from app.utils.run_metrics import measure_crawl_subprocess, timed  # noqa: E402
from app.config import settings  # noqa: E402
from app.database import SessionLocal  # noqa: E402
from app.repositories.company_repository import CompanyRepository  # noqa: E402
from app.crawl_control.contracts import (  # noqa: E402
    JobsDBQueryTargetParametersV1,
)
from app.crawl_control.detail_runtime import DetailRuntimePlan  # noqa: E402
from app.crawl_control.errors import DetailPersistenceError  # noqa: E402
from app.crawl_control.listing_runtime import ListingRuntimePlan  # noqa: E402
from app.crawl_control.runtime_authority import (  # noqa: E402
    WorkerStartupInput,
    load_worker_startup_input,
)
from app.repositories.job_repository import JobRepository  # noqa: E402
from app.scraper.browser_worker_budget import (  # noqa: E402
    get_browser_worker_budget_coordinator,
)
from app.scraper.category_scraper import CategoryListScraper  # noqa: E402
from app.scraper.jobsdb_browser_detail_scraper import (  # noqa: E402
    JobsDBBrowserDetailScraper,
    SeekDetailTerminalUnavailableError,
)
from app.scraper.log_events import build_scrape_log_event  # noqa: E402
from app.utils.async_work import await_owned  # noqa: E402
from app.scraper.isolated_worker_pool import (  # noqa: E402
    CoordinatorCancellationToken,
    IsolatedWorkerPoolCoordinator,
    run_worker_io,
    WorkerPoolStopped,
    clamp_worker_count,
    derive_worker_profile_path,
    derive_worker_task_id,
    discover_reusable_worker_profiles,
    strip_worker_profile_suffix,
)
from app.scraper.manual_action import (  # noqa: E402
    ManualActionRequiredError,
    RESUME_STRATEGY_FRESH_PROFILE,
    RESUME_STRATEGY_REUSE_OPEN_BROWSER,
    SUPPORTED_RESUME_STRATEGIES,
    derive_source_browser_profile_path,
)
from app.search.meilisearch_service import (  # noqa: E402
    BatchedMeilisearchSyncBuffer,
    DEFAULT_BULK_MEILISEARCH_BATCH_SIZE,
    suppress_post_commit_meilisearch_sync,
    sync_job_id_best_effort,
)
from app.services.crawl_job_cancellation_service import (  # noqa: E402
    CrawlJobCancellationService,
)
from app.repositories.crawl_job_listing_repository import ListingIdentityMismatch  # noqa: E402
from app.services.crawl_job_runtime import CrawlJobRuntime, DetailPublication, ListingBatchPersistResult  # noqa: E402
from app.services.crawl_cancellation_token import (  # noqa: E402
    CrawlCancellationRequested,
    CrawlCancellationToken,
    resolve_cancellation_token,
)
from app.services.crawl_runtime.listing_pages import ListingPageProgress  # noqa: E402
from app.services.detail_pacing import (  # noqa: E402
    build_detail_pacing_controller,
    resolve_listing_worker_settings,
)
from app.sources.contracts import (  # noqa: E402
    build_jobsdb_canonical_job,
    build_seek_canonical_job,
)
from app.sources.connectors.browser_runner import is_target_closed_error  # noqa: E402
from app.sources.seek.config import get_seek_site_config  # noqa: E402
from app.source_classifications.runtime import load_source_query_plan  # noqa: E402
from app.workflows.ingest_service import (  # noqa: E402
    InvalidIngestPayloadError,
    JobIngestService,
)

JOBSDB_SOURCE_SITE = "jobsdb"
SUPPORTED_SEEK_SOURCES: tuple[str, ...] = ("jobsdb", "jobstreet_sg")
DEFAULT_DETAIL_STATUSES = ["pending", "manual_action_required"]


def _build_argument_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Standalone SEEK APAC (JobsDB / JobStreet SG) crawler")
    parser.add_argument("--crawl-job-id", type=str, default="")
    parser.add_argument(
        "--source-site",
        choices=list(SUPPORTED_SEEK_SOURCES),
        default=JOBSDB_SOURCE_SITE,
    )
    parser.add_argument("--execution-generation", type=str, default="")
    parser.add_argument("--category-ids", type=str, default="")
    parser.add_argument("--max-pages", type=int, default=1)
    parser.add_argument("--detail-limit", type=int, default=100)
    parser.add_argument("--crawl-mode", choices=["headless", "headed"], default="headless")
    parser.add_argument("--crawl-phase", choices=["full", "listing", "detail"], default="full")
    parser.add_argument("--source-listing-crawl-job-id", type=str, default="")
    parser.add_argument("--detail-statuses", type=str, default="pending,manual_action_required")
    parser.add_argument(
        "--resume-strategy",
        choices=list(SUPPORTED_RESUME_STRATEGIES),
        default=RESUME_STRATEGY_FRESH_PROFILE,
    )
    parser.add_argument("--skip-existing", action="store_true", default=True)
    parser.add_argument("--is-resume", action="store_true", default=False)
    return parser


def _resolve_source_site(args) -> str:
    raw_source = getattr(args, "source_site", None) or JOBSDB_SOURCE_SITE
    normalized = str(raw_source).strip().lower()
    if normalized in SUPPORTED_SEEK_SOURCES:
        return normalized
    return JOBSDB_SOURCE_SITE


def _load_runtime_input(
    crawl_job_id: str,
    *,
    default_source_site: str = JOBSDB_SOURCE_SITE,
    allow_missing: bool = False,
) -> WorkerStartupInput:
    db = SessionLocal()
    try:
        return load_worker_startup_input(
            db,
            crawl_job_id=crawl_job_id,
            default_source_site=default_source_site,
            allow_missing=allow_missing,
            allowed_source_sites=SUPPORTED_SEEK_SOURCES,
        )
    finally:
        db.close()


def _parse_category_ids(raw_value) -> list[int | str]:
    raw_items = (
        str(raw_value or "").split(",")
        if isinstance(raw_value, str)
        else raw_value or []
    )
    category_ids: list[int | str] = []
    for raw_item in raw_items:
        value = str(raw_item).strip()
        if not value:
            continue
        if value.isdigit():
            category_ids.append(int(value))
            continue
        prefix, separator, native_id = value.partition(":")
        if separator and prefix in SUPPORTED_SEEK_SOURCES and native_id.isdigit():
            category_ids.append(value)
            continue
        raise ValueError(f"Invalid SEEK Source Classification ID: {value}")
    return category_ids


def _parse_detail_statuses(raw_value: str) -> list[str]:
    statuses = [value.strip() for value in str(raw_value or "").split(",") if value.strip()]
    return statuses or list(DEFAULT_DETAIL_STATUSES)


def _apply_request_payload_defaults(args, request_payload: dict[str, Any]) -> None:
    if not request_payload:
        return

    args.category_ids = _parse_category_ids(request_payload.get("category_ids") or [])
    args.max_pages = int(request_payload.get("max_pages") or args.max_pages)
    args.detail_limit = int(request_payload.get("detail_limit") or args.detail_limit)
    args.crawl_mode = str(request_payload.get("crawl_mode") or args.crawl_mode)
    requested_phase = str(request_payload.get("crawl_phase") or "").strip().lower()
    if requested_phase in {"listing", "detail"}:
        args.crawl_phase = requested_phase
    else:
        args.crawl_phase = "full"
    args.source_listing_crawl_job_id = str(
        request_payload.get("source_listing_crawl_job_id") or args.source_listing_crawl_job_id
    )
    args.detail_statuses = list(request_payload.get("detail_statuses") or args.detail_statuses)
    args.resume_strategy = str(request_payload.get("resume_strategy") or args.resume_strategy)
    args.manual_action_browser_channel = str(
        request_payload.get("manual_action_browser_channel") or ""
    ).strip()
    args.manual_action_browser_profile_path = str(
        request_payload.get("manual_action_browser_profile_path") or ""
    ).strip()
    args.skip_existing = True
    args.is_resume = bool(request_payload.get("is_resume"))
    args.detail_pacing = request_payload.get("detail_pacing")
    args.detail_concurrency = clamp_worker_count(
        request_payload.get("detail_concurrency"),
        default=1,
    )
    args.lightweight_page_mode = bool(
        request_payload.get("lightweight_page_mode", False)
    )


def _apply_listing_runtime_plan(
    args,
    runtime_plan: ListingRuntimePlan | None,
) -> None:
    args.listing_runtime_plan = runtime_plan
    if runtime_plan is None:
        return
    listing_pacing = getattr(runtime_plan, "listing_pacing", None)
    if listing_pacing is not None:
        args.listing_pacing = dict(listing_pacing)
        args.listing_concurrency = runtime_plan.listing_concurrency or 1
    args.source_site = runtime_plan.source_site
    args.category_ids = [target.classification_id for target in runtime_plan.targets]
    args.max_pages = runtime_plan.page_depth
    args.crawl_mode = runtime_plan.crawl_mode
    args.crawl_phase = "listing"
    args.skip_existing = True
    args.lightweight_page_mode = bool(
        getattr(runtime_plan, "lightweight_page_mode", False)
    )
    resume_context = getattr(runtime_plan, "resume_context", None)
    args.is_resume = resume_context is not None
    args.manual_action_browser_channel = ""
    args.manual_action_browser_profile_path = ""
    if resume_context is not None:
        args.resume_strategy = resume_context.resume_strategy
        args.manual_action_browser_channel = (
            resume_context.browser_channel or ""
        )
        args.manual_action_browser_profile_path = (
            resume_context.browser_profile_path or ""
        )


def _apply_detail_runtime_plan(
    args,
    runtime_plan: DetailRuntimePlan | None,
) -> None:
    args.detail_runtime_plan = runtime_plan
    if runtime_plan is None:
        return
    args.source_site = runtime_plan.source_site
    args.category_ids = list(runtime_plan.classification_ids)
    args.crawl_mode = runtime_plan.crawl_mode
    args.crawl_phase = "detail"
    args.detail_limit = runtime_plan.complete_run_cap
    args.source_listing_crawl_job_id = str(
        runtime_plan.source_listing_crawl_job_id or ""
    )
    args.detail_statuses = list(runtime_plan.resume_statuses)
    args.skip_existing = True
    args.is_resume = runtime_plan.resume_context is not None
    args.detail_pacing = getattr(runtime_plan, "detail_pacing", None)
    args.detail_concurrency = clamp_worker_count(
        getattr(runtime_plan, "detail_concurrency", 1),
        default=1,
    )
    args.lightweight_page_mode = bool(
        getattr(runtime_plan, "lightweight_page_mode", False)
    )
    args.manual_action_browser_channel = ""
    args.manual_action_browser_profile_path = ""
    if runtime_plan.resume_context is not None:
        args.resume_strategy = runtime_plan.resume_context.resume_strategy
        args.manual_action_browser_channel = (
            runtime_plan.resume_context.browser_channel or ""
        )
        args.manual_action_browser_profile_path = (
            runtime_plan.resume_context.browser_profile_path or ""
        )


def _resolve_source_listing_crawl_job_id(args) -> str | None:
    runtime_plan: DetailRuntimePlan | None = getattr(
        args,
        "detail_runtime_plan",
        None,
    )
    if runtime_plan is not None:
        return (
            str(runtime_plan.source_listing_crawl_job_id)
            if runtime_plan.source_listing_crawl_job_id is not None
            else None
        )
    return str(args.source_listing_crawl_job_id or args.crawl_job_id)


def _detail_target_listing_ids(target: dict[str, Any]) -> tuple[Any, ...]:
    return tuple(
        target.get("listing_ids")
        or (
            target["listing_id"],
            *tuple(target.get("duplicate_listing_ids") or ()),
        )
    )


def _build_listing_request_payload(args) -> dict[str, Any]:
    runtime_plan = getattr(args, "listing_runtime_plan", None)
    if runtime_plan is not None:
        return {
            "crawl_phase": "listing",
            "crawl_mode": runtime_plan.crawl_mode,
            **runtime_plan.audit_payload(),
        }
    return {
        "crawl_phase": "listing",
        "crawl_mode": args.crawl_mode,
        "category_ids": list(args.category_ids),
        "max_pages": args.max_pages,
        "skip_existing": args.skip_existing,
    }


def _build_detail_request_payload(args) -> dict[str, Any]:
    runtime_plan: DetailRuntimePlan | None = getattr(
        args,
        "detail_runtime_plan",
        None,
    )
    if runtime_plan is not None:
        return {
            "crawl_phase": "detail",
            "crawl_mode": runtime_plan.crawl_mode,
            **runtime_plan.audit_payload(),
        }
    payload = {
        "crawl_phase": "detail",
        "crawl_mode": args.crawl_mode,
        "source_listing_crawl_job_id": _resolve_source_listing_crawl_job_id(args),
        "category_ids": list(args.category_ids),
        "detail_limit": args.detail_limit,
        "detail_statuses": list(args.detail_statuses),
        "skip_existing": args.skip_existing,
    }
    if isinstance(getattr(args, "detail_pacing", None), dict):
        payload["detail_pacing"] = dict(args.detail_pacing)
    detail_concurrency = clamp_worker_count(
        getattr(args, "detail_concurrency", 1),
        default=1,
    )
    if detail_concurrency > 1:
        payload["detail_concurrency"] = detail_concurrency
    if bool(getattr(args, "lightweight_page_mode", False)):
        payload["lightweight_page_mode"] = True
    return payload


def _build_manual_action_payload(
    args,
    exc: ManualActionRequiredError,
    *,
    crawl_phase: str,
) -> dict[str, Any]:
    source_site = _resolve_source_site(args)
    raw_profile_path = (
        dict(exc.resume_context or {}).get("browser_profile_path")
        or getattr(args, "manual_action_browser_profile_path", "")
        or derive_source_browser_profile_path(
            source_site,
            settings.jobsdb_headed_browser_user_data_dir,
        )
    )
    canonical_profile_path = strip_worker_profile_suffix(str(raw_profile_path)) or str(
        raw_profile_path
    )
    payload = exc.to_payload(
        crawl_mode=args.crawl_mode,
        browser_channel=(
            dict(exc.resume_context or {}).get("browser_channel")
            or getattr(args, "manual_action_browser_channel", "")
            or settings.jobsdb_headed_browser_channel
        ),
        browser_profile_path=canonical_profile_path,
    )
    if crawl_phase == "detail":
        payload["worker_count"] = clamp_worker_count(
            getattr(args, "detail_concurrency", 1),
            default=1,
        )
    else:
        payload["worker_count"] = clamp_worker_count(
            getattr(args, "_effective_listing_concurrency", 1),
            default=1,
        )
    runtime_plan = getattr(args, "listing_runtime_plan", None)
    resume_context: dict[str, Any]
    if crawl_phase == "listing" and runtime_plan is not None:
        resume_context = {
            "crawl_phase": "listing",
            "crawl_mode": runtime_plan.crawl_mode,
            "resume_strategy": args.resume_strategy,
            **runtime_plan.audit_payload(),
        }
    else:
        resume_context = {
            "crawl_phase": crawl_phase,
            "crawl_mode": args.crawl_mode,
            "category_ids": list(args.category_ids),
            "skip_existing": args.skip_existing,
            "resume_strategy": args.resume_strategy,
        }
    if crawl_phase == "listing" and runtime_plan is None:
        resume_context["max_pages"] = args.max_pages
    elif crawl_phase != "listing":
        resume_context.update(_build_detail_request_payload(args))
    payload["resume_context"] = {
        **resume_context,
        **dict(payload.get("resume_context") or {}),
    }
    return payload


def _create_listing_scraper(
    args,
    *,
    source_site: str,
    browser_profile_path: str | None = None,
) -> Any:
    profile = (
        browser_profile_path
        if browser_profile_path is not None
        else (getattr(args, "manual_action_browser_profile_path", "") or None)
    )
    try:
        scraper = CategoryListScraper(
            source_site=source_site,
            resume_strategy=getattr(args, "resume_strategy", None),
            browser_channel=(
                getattr(args, "manual_action_browser_channel", "") or None
            ),
            browser_profile_path=profile,
        )
    except TypeError:
        try:
            scraper = CategoryListScraper(source_site=source_site)
        except TypeError:
            scraper = CategoryListScraper()
    if getattr(args, "listing_runtime_plan", None) is not None:
        scraper.reuse_first_page = True
    return scraper


def _apply_listing_pacing(
    scraper: Any,
    *,
    source_site: str,
    pacing_payload: dict[str, Any] | None = None,
) -> None:
    resolved: dict[str, Any] | None = (
        dict(pacing_payload) if isinstance(pacing_payload, dict) else None
    )
    if not resolved:
        return
    try:
        min_s = float(resolved.get("interval_min_seconds") or 0)
        max_s = float(resolved.get("interval_max_seconds") or 0)
        if min_s > 0 and max_s >= min_s:
            scraper.min_delay = max(min_s, 1.0)
            scraper.max_delay = max(max_s, scraper.min_delay)
        burst_size = int(resolved.get("burst_size") or 0)
        burst_pause = float(resolved.get("burst_pause_seconds") or 0)
        if burst_size > 0 and burst_pause > 0:
            scraper.burst_size = burst_size
            scraper.burst_pause_seconds = burst_pause
        logger.info(
            "Applied listing pacing source=%s interval=%s-%ss burst_size=%s burst_pause=%ss",
            source_site,
            getattr(scraper, "min_delay", None),
            getattr(scraper, "max_delay", None),
            getattr(scraper, "burst_size", 0),
            getattr(scraper, "burst_pause_seconds", 0.0),
        )
    except (TypeError, ValueError):
        return


async def run_listing_phase(args, crawl_runtime: CrawlJobRuntime) -> ListingBatchPersistResult:
    source_site = _resolve_source_site(args)
    site_config = get_seek_site_config(source_site)
    runtime_plan: ListingRuntimePlan | None = getattr(
        args,
        "listing_runtime_plan",
        None,
    )
    if runtime_plan is None:
        query_plan = await run_worker_io(
            load_source_query_plan, source_site,
            args.category_ids,
        )
        native_category_ids = [
            int(entry.target.payload["native_id"])
            for entry in query_plan.entries
        ]
        classification_by_native = {
            int(entry.target.payload["native_id"]): str(
                entry.node.classification_id
            )
            for entry in query_plan.entries
        }
    else:
        native_category_ids = []
        classification_by_native = {}
        for target in runtime_plan.targets:
            parameters = target.query_target.parameters
            if not isinstance(parameters, JobsDBQueryTargetParametersV1):
                raise RuntimeError("SEEK Dispatch Plan contains another adapter")
            native_category_ids.append(parameters.native_id)
            classification_by_native[parameters.native_id] = (
                target.classification_id
            )
    try:
        scraper = CategoryListScraper(
            source_site=source_site,
            resume_strategy=getattr(args, "resume_strategy", None),
            browser_channel=(
                getattr(args, "manual_action_browser_channel", "") or None
            ),
            browser_profile_path=(
                getattr(args, "manual_action_browser_profile_path", "") or None
            ),
        )
    except TypeError:
        try:
            scraper = CategoryListScraper(source_site=source_site)
        except TypeError:
            scraper = CategoryListScraper()
    if runtime_plan is not None:
        scraper.reuse_first_page = True
    cancellation_token = resolve_cancellation_token(args)
    request_budget = (
        runtime_plan.new_request_budget()
        if runtime_plan is not None
        else None
    )

    def before_request() -> None:
        cancellation_token.raise_if_cancelled()
        if request_budget is not None:
            request_budget.claim()

    if hasattr(scraper, "before_request"):
        scraper.before_request = before_request
    if hasattr(scraper, "sleep"):
        scraper.sleep = cancellation_token.sleep
    pacing_payload, requested_listing_concurrency = await run_worker_io(
        resolve_listing_worker_settings,
        source_site,
        pacing_payload=getattr(args, "listing_pacing", None),
        concurrency=getattr(args, "listing_concurrency", None),
        crawl_job_id=getattr(args, "crawl_job_id", None),
        session_factory=SessionLocal,
    )
    if getattr(args, "crawl_job_id", None):
        _apply_listing_pacing(
            scraper,
            source_site=source_site,
            pacing_payload=pacing_payload,
        )
    progress = ListingPageProgress(source_site)
    if getattr(args, "is_resume", False):
        await run_worker_io(
            progress.restore, crawl_runtime, crawl_job_id=args.crawl_job_id,
            categories=native_category_ids, depth=args.max_pages, budget=request_budget,
        )
    totals = progress.totals
    phase_started_at = time.perf_counter()
    preexisting_staged_source_job_ids: dict[str, None] = {}
    current_page_context: dict[str, Any] = {}
    page_started_at: dict[tuple[int, int], float] = {}
    phase_outcome = "completed"

    async def on_page_start(
        *,
        category_id: int,
        category_name: str,
        page: int,
        total_pages: int,
    ) -> None:
        current_page_context.update(
            {
                "category_id": category_id,
                "category_name": category_name,
                "page": page,
                "total_pages": total_pages,
            }
        )
        page_started_at[(category_id, page)] = time.perf_counter()
        logger.info(
            build_scrape_log_event(
                "SCRAPE_LISTING_PAGE_START",
                source=source_site,
                crawl_job_id=args.crawl_job_id,
                crawl_phase="listing",
                crawl_mode=args.crawl_mode,
                category_id=category_id,
                category_name=category_name,
                current_page=page,
                total_pages=total_pages,
            )
        )

    async def stage_page(
        *,
        category_id: int,
        category_name: str,
        page: int,
        total_pages: int,
        jobs: list[dict[str, Any]],
    ) -> None:
        page_payloads = [
            {
                "source_job_id": source_job_id,
                "source_url": site_config.job_detail_url(source_job_id),
                "source_classification_id": classification_by_native[category_id],
                "source_classification_name": None,
                "listing_page": page,
                "listing_payload": dict(job),
            }
            for job in jobs
            if (source_job_id := str(job.get("id") or "").strip())
        ]
        batch_result = await progress.stage(
            crawl_runtime, crawl_job_id=args.crawl_job_id,
            category_id=category_id, page=page, total_pages=total_pages,
            payloads=page_payloads, skip_existing=args.skip_existing,
        )
        preexisting_staged_source_job_ids.update(dict.fromkeys(batch_result.preexisting_staged_source_job_ids))

        started_at = page_started_at.pop((category_id, page), None)
        elapsed_ms = (
            max(int((time.perf_counter() - started_at) * 1000), 0)
            if started_at is not None
            else 0
        )
        logger.info(
            build_scrape_log_event(
                "SCRAPE_LISTING_BATCH_STAGED",
                source=source_site,
                crawl_job_id=args.crawl_job_id,
                crawl_phase="listing",
                crawl_mode=args.crawl_mode,
                category_id=category_id,
                category_name=category_name,
                current_page=page,
                total_pages=total_pages,
                elapsed_ms=elapsed_ms,
                job_ids=batch_result.job_ids_seen,
                raw_job_ids=batch_result.raw_job_ids_seen,
                listings_staged=batch_result.rows_staged,
                jobs_skipped_existing=batch_result.skipped_existing,
                cumulative_pages=totals["pages_processed"],
                cumulative_job_ids=totals["job_ids_collected"],
                cumulative_raw_job_ids=totals["raw_job_ids_collected"],
                cumulative_listings_staged=totals["listings_staged"],
                cumulative_skipped=totals["jobs_skipped_existing"],
            )
        )
    pending_categories = [
        (category_id, start)
        for category_id in dict.fromkeys(native_category_ids)
        if (start := progress.pending_start(category_id, args.max_pages)) is not None
    ]

    async def scrape_pending(active_scraper, category_id: int, start_page: int) -> None:
        depth = min(args.max_pages, progress.end_pages.get(str(category_id), args.max_pages))
        while True:
            options: dict[str, Any] = {
                "max_pages": depth,
                "page_sink": stage_page,
                "on_page_start": on_page_start,
            }
            if done := progress.completed.get(str(category_id)):
                options.update(start_page=start_page, completed_pages=frozenset(done))
            summary = await active_scraper.scrape_category(category_id, **options)
            if not isinstance(summary, dict):
                return
            if summary.get("total_count") == 0 and summary.get("pages_scraped") == 0:
                # Keep a genuinely empty scope in the request budget.
                await progress.stage(
                    crawl_runtime, crawl_job_id=args.crawl_job_id, category_id=category_id,
                    page=start_page, total_pages=start_page, payloads=[],
                    skip_existing=args.skip_existing, category_finished=True,
                )
                return
            # An inflated count can end a reverse walk early. Fill only
            # outstanding gaps below the corrected tail. Every continuation
            # strictly reduces the depth and shares the original page cap.
            limit = summary.get("remaining_page_limit")
            if type(limit) is not int or not 0 < limit < depth:
                return
            depth = limit
            next_start_page = progress.pending_start(category_id, depth)
            if next_start_page is None:
                return
            start_page = next_start_page

    effective_listing_concurrency = (
        min(requested_listing_concurrency, len(pending_categories))
        if len(pending_categories) > 1
        else 1
    )
    args._effective_listing_concurrency = effective_listing_concurrency

    is_browser_listing = (
        getattr(args, "resume_strategy", None) == RESUME_STRATEGY_REUSE_OPEN_BROWSER
    )

    try:
        if effective_listing_concurrency <= 1:
            listing_budget_cm = (
                get_browser_worker_budget_coordinator().acquire_slot(
                    source_site=source_site,
                    crawl_job_id=getattr(args, "crawl_job_id", None),
                    worker_index=1,
                    cancellation_token=cancellation_token,
                )
                if is_browser_listing
                else nullcontext()
            )
            async with listing_budget_cm, getattr(scraper, "listing_session", nullcontext)():
                for category_id, start_page in pending_categories:
                    logger.info(
                        build_scrape_log_event(
                            "SCRAPE_LISTING_CATEGORY_START",
                            source=source_site,
                            crawl_job_id=args.crawl_job_id,
                            crawl_phase="listing",
                            crawl_mode=args.crawl_mode,
                            category_id=category_id,
                            max_pages=args.max_pages,
                            start_page=start_page,
                            skip_existing=args.skip_existing,
                        )
                    )
                    await scrape_pending(scraper, category_id, start_page)
        else:
            base_profile = str(
                getattr(args, "manual_action_browser_profile_path", "")
                or derive_source_browser_profile_path(
                    source_site,
                    settings.jobsdb_headed_browser_user_data_dir,
                )
                or ""
            )
            if (
                getattr(args, "resume_strategy", None)
                == RESUME_STRATEGY_REUSE_OPEN_BROWSER
            ):
                live_profiles = await run_worker_io(
                    discover_reusable_worker_profiles,
                    base_profile,
                    requested_workers=effective_listing_concurrency,
                )
                worker_profiles = live_profiles or [base_profile]
            else:
                worker_profiles = [
                    derive_worker_profile_path(base_profile, idx)
                    for idx in range(1, effective_listing_concurrency + 1)
                ]

            logger.info(
                "Starting isolated listing worker pool source=%s crawl_job_id=%s workers=%s targets=%s",
                source_site,
                args.crawl_job_id,
                len(worker_profiles),
                len(pending_categories),
            )
            coordinator = IsolatedWorkerPoolCoordinator()
            category_queue: asyncio.Queue[tuple[int, int]] = asyncio.Queue()
            for item in pending_categories:
                category_queue.put_nowait(item)

            async def _listing_worker(worker_idx: int, slot_profile: str | None) -> None:
                if not await coordinator.wait_stagger(
                    worker_idx,
                    cancellation_token=cancellation_token,
                ):
                    return
                worker_token = CoordinatorCancellationToken(
                    cancellation_token,
                    coordinator,
                )
                worker_scraper = _create_listing_scraper(
                    args,
                    source_site=source_site,
                    browser_profile_path=slot_profile,
                )

                def _worker_before_request() -> None:
                    worker_token.raise_if_cancelled()
                    if request_budget is not None:
                        request_budget.claim()

                if hasattr(worker_scraper, "before_request"):
                    worker_scraper.before_request = _worker_before_request
                if hasattr(worker_scraper, "sleep"):
                    worker_scraper.sleep = worker_token.sleep
                if getattr(args, "crawl_job_id", None):
                    _apply_listing_pacing(
                        worker_scraper,
                        source_site=source_site,
                        pacing_payload=pacing_payload,
                    )
                worker_budget_cm = (
                    get_browser_worker_budget_coordinator().acquire_slot(
                        source_site=source_site,
                        crawl_job_id=getattr(args, "crawl_job_id", None),
                        worker_index=worker_idx,
                        cancellation_token=worker_token,
                        coordinator=coordinator,
                        stop_waiting_if=category_queue.empty,
                    )
                    if is_browser_listing
                    else nullcontext()
                )
                try:
                    async with worker_budget_cm, getattr(worker_scraper, "listing_session", nullcontext)():
                        while not coordinator.should_stop():
                            try:
                                cat_id, cat_start_page = category_queue.get_nowait()
                            except asyncio.QueueEmpty:
                                return
                            logger.info(
                                build_scrape_log_event(
                                    "SCRAPE_LISTING_CATEGORY_START",
                                    source=source_site,
                                    crawl_job_id=args.crawl_job_id,
                                    crawl_phase="listing",
                                    crawl_mode=args.crawl_mode,
                                    category_id=cat_id,
                                    max_pages=args.max_pages,
                                    start_page=cat_start_page,
                                    skip_existing=args.skip_existing,
                                    worker_index=worker_idx,
                                )
                            )
                            await scrape_pending(worker_scraper, cat_id, cat_start_page)
                except WorkerPoolStopped:
                    return
                except CrawlCancellationRequested:
                    coordinator.signal_cancel()
                    return
                except ManualActionRequiredError as exc:
                    coordinator.signal_manual_action(exc)
                    return
                except Exception as exc:
                    coordinator.signal_error(exc)
                    return

            await coordinator.run_slots(_listing_worker, list(enumerate(worker_profiles, start=1)))
            if coordinator.cancelled:
                raise CrawlCancellationRequested()
            if coordinator.first_manual_action is not None:
                raise coordinator.first_manual_action
            if coordinator.first_unexpected_error is not None:
                raise coordinator.first_unexpected_error
    except ManualActionRequiredError as exc:
        phase_outcome = "manual_action_required"
        logger.warning(
            build_scrape_log_event(
                "SCRAPE_LISTING_MANUAL_ACTION",
                source=source_site,
                crawl_job_id=args.crawl_job_id,
                crawl_phase="listing",
                crawl_mode=args.crawl_mode,
                category_id=current_page_context.get("category_id"),
                current_page=current_page_context.get("page"),
                total_pages=current_page_context.get("total_pages"),
                classification=exc.classification,
                code=exc.code,
                stage=exc.stage,
                blocked_url=exc.blocked_url,
                cumulative_pages=totals["pages_processed"],
                cumulative_job_ids=totals["job_ids_collected"],
                cumulative_raw_job_ids=totals["raw_job_ids_collected"],
                cumulative_listings_staged=totals["listings_staged"],
            )
        )
        raise
    except Exception as exc:
        phase_outcome = "failed"
        logger.warning(
            build_scrape_log_event(
                "SCRAPE_LISTING_PAGE_FAIL",
                source=source_site,
                crawl_job_id=args.crawl_job_id,
                crawl_phase="listing",
                crawl_mode=args.crawl_mode,
                category_id=current_page_context.get("category_id"),
                current_page=current_page_context.get("page"),
                total_pages=current_page_context.get("total_pages"),
                error_type=type(exc).__name__,
                cumulative_pages=totals["pages_processed"],
                cumulative_job_ids=totals["job_ids_collected"],
                cumulative_raw_job_ids=totals["raw_job_ids_collected"],
                cumulative_listings_staged=totals["listings_staged"],
            )
        )
        raise
    finally:
        logger.info(
            build_scrape_log_event(
                "SCRAPE_LISTING_DONE",
                source=source_site,
                crawl_job_id=args.crawl_job_id,
                crawl_phase="listing",
                crawl_mode=args.crawl_mode,
                outcome=phase_outcome,
                elapsed_ms=max(
                    int((time.perf_counter() - phase_started_at) * 1000),
                    0,
                ),
                categories=len(args.category_ids),
                pages_processed=totals["pages_processed"],
                job_ids_collected=totals["job_ids_collected"],
                raw_job_ids_collected=totals["raw_job_ids_collected"],
                listings_staged=totals["listings_staged"],
                jobs_skipped_existing=totals["jobs_skipped_existing"],
            )
        )

    return ListingBatchPersistResult(
        rows_created=totals["listings_staged"],
        created_source_job_ids=tuple(progress.created),
        preexisting_staged_source_job_ids=tuple(
            preexisting_staged_source_job_ids
        ),
        published_source_job_ids=tuple(progress.published),
        historical_source_job_ids=tuple(progress.historical),
        job_ids_seen=totals["job_ids_collected"],
        skipped_existing=totals["jobs_skipped_existing"],
        raw_job_ids_seen=totals["raw_job_ids_collected"],
    )


def _build_detail_scraper_request_payload(
    args,
    *,
    worker_index: int = 1,
    override_profile_path: str | None = None,
) -> dict[str, Any]:
    worker_job_id = derive_worker_task_id(args.crawl_job_id, worker_index) or args.crawl_job_id
    profile_path = (
        override_profile_path
        if override_profile_path is not None
        else getattr(args, "manual_action_browser_profile_path", "")
    )
    return {
        "crawl_job_id": worker_job_id,
        "source_site": _resolve_source_site(args),
        "crawl_phase": "detail",
        "crawl_mode": args.crawl_mode,
        "is_resume": args.is_resume,
        "resume_strategy": args.resume_strategy,
        "resume_context": _build_detail_request_payload(args),
        "manual_action_browser_channel": getattr(
            args, "manual_action_browser_channel", ""
        ),
        "manual_action_browser_profile_path": profile_path,
        "lightweight_page_mode": bool(getattr(args, "lightweight_page_mode", False)),
    }


@asynccontextmanager
async def _detail_scraper_context(
    args,
    *,
    worker_index: int = 1,
    override_profile_path: str | None = None,
    cancellation_token: Any | None = None,
    coordinator: IsolatedWorkerPoolCoordinator | None = None,
    stop_waiting_if: Callable[[], bool] | None = None,
) -> AsyncIterator[Any]:
    source_site = _resolve_source_site(args)
    resolved_token = cancellation_token or resolve_cancellation_token(args)
    user_data_dir = (
        override_profile_path
        if override_profile_path is not None
        else (getattr(args, "manual_action_browser_profile_path", "") or None)
    )
    async with get_browser_worker_budget_coordinator().acquire_slot(
        source_site=source_site,
        crawl_job_id=getattr(args, "crawl_job_id", None),
        worker_index=worker_index,
        cancellation_token=resolved_token,
        coordinator=coordinator,
        stop_waiting_if=stop_waiting_if,
    ):
        async with JobsDBBrowserDetailScraper(
            source_site=source_site,
            request_payload=_build_detail_scraper_request_payload(
                args,
                worker_index=worker_index,
                override_profile_path=override_profile_path,
            ),
            browser_channel=(
                getattr(args, "manual_action_browser_channel", "") or None
            ),
            user_data_dir=user_data_dir,
            cancellation_token=resolved_token,
            lightweight_page_mode=bool(getattr(args, "lightweight_page_mode", False)),
        ) as scraper:
            yield scraper


@timed("publish")
def _persist_seek_detail_job(
    *,
    source_site: str,
    source_job_id: str,
    canonical: dict[str, Any],
    sync_meilisearch: bool = True,
    publication: DetailPublication | None = None,
):
    db = publication.runtime.session_factory() if publication is not None else SessionLocal()
    try:
        ingest_service = JobIngestService()
        company_repository = CompanyRepository()
        job_repository = JobRepository()
        try:
            with suppress_post_commit_meilisearch_sync(db):
                if hasattr(ingest_service, "_validate_canonical_job"):
                    ingest_service._validate_canonical_job(canonical)
                company_data = ingest_service._build_company_data(canonical)
                company, _ = company_repository.upsert_company(
                    db,
                    company_data,
                    auto_commit=False,
                )
                job_data = ingest_service._build_job_data(canonical, company.id)
                saved_job, _ = job_repository.upsert_source_job(
                    db,
                    job_data,
                    skip_existing=False,
                    auto_commit=False,
                )
                ingest_service.project_source_attributes(
                    db,
                    saved_job,
                    canonical,
                )
                saved_id = cast(UUID, saved_job.id)
                if publication is not None:
                    publication.complete(
                        db,
                        saved_id,
                        published_identity=(
                            str(saved_job.source_site or ""),
                            str(saved_job.source_job_id or ""),
                        ),
                    )
                db.commit()
            if sync_meilisearch:
                sync_job_id_best_effort(db, saved_id)
            return saved_id
        except ListingIdentityMismatch as exc:
            db.rollback()
            raise InvalidIngestPayloadError("listing_identity_mismatch", str(exc)) from exc
        except (InvalidIngestPayloadError, CrawlCancellationRequested):
            db.rollback()
            raise
        except Exception as exc:
            db.rollback()
            logger.exception(
                "Detail persistence failed for source_site=%s source_job_id=%s",
                source_site,
                source_job_id,
            )
            raise DetailPersistenceError(
                source_site=source_site,
                source_job_id=source_job_id,
                cause=exc,
            ) from exc
    finally:
        db.close()


async def run_detail_phase(args, crawl_runtime: CrawlJobRuntime) -> dict[str, int]:
    source_site = _resolve_source_site(args)
    cancellation_token = resolve_cancellation_token(args)
    detail_pacing_controller = await run_worker_io(
        build_detail_pacing_controller,
        request_payload={"detail_pacing": getattr(args, "detail_pacing", None)},
        crawl_job_id=args.crawl_job_id,
        crawl_runtime=crawl_runtime,
        cancellation_owner=args,
    )
    phase_started_at = time.perf_counter()
    try:
        detail_targets = await run_worker_io(
            crawl_runtime.load_detail_targets,
            source_site=source_site,
            request_payload=_build_detail_request_payload(args),
            detail_crawl_job_id=args.crawl_job_id,
            detail_runtime_plan=getattr(
                args,
                "detail_runtime_plan",
                None,
            ),
        )
    except Exception as exc:
        logger.info(
            build_scrape_log_event(
                "SCRAPE_DETAIL_DONE",
                source=source_site,
                crawl_job_id=args.crawl_job_id,
                crawl_phase="detail",
                crawl_mode=args.crawl_mode,
                source_listing_crawl_job_id=(
                    _resolve_source_listing_crawl_job_id(args)
                ),
                outcome="failed",
                elapsed_ms=max(
                    int((time.perf_counter() - phase_started_at) * 1000),
                    0,
                ),
                detail_target_rows=0,
                processed=0,
                succeeded=0,
                failed=0,
                saved=0,
                error_type=type(exc).__name__,
            )
        )
        raise
    logger.info(
        build_scrape_log_event(
            "SCRAPE_DETAIL_TARGETS_LOADED",
            source=source_site,
            crawl_job_id=args.crawl_job_id,
            crawl_phase="detail",
            crawl_mode=args.crawl_mode,
            source_listing_crawl_job_id=_resolve_source_listing_crawl_job_id(args),
            detail_selected_rows=detail_targets.selected_rows,
            detail_skipped_existing_rows=detail_targets.skipped_existing_rows,
            detail_target_rows=detail_targets.target_rows,
        )
    )

    counts = {
        "selected_rows": int(detail_targets.selected_rows),
        "skipped_existing_rows": int(detail_targets.skipped_existing_rows),
        "target_rows": int(detail_targets.target_rows),
        "completed": 0,
        "failed": 0,
        "terminal_unavailable": 0,
        "manual_action_required": 0,
    }
    if detail_targets.target_rows == 0:
        logger.info(
            build_scrape_log_event(
                "SCRAPE_DETAIL_TARGETS_EMPTY",
                source=source_site,
                crawl_job_id=args.crawl_job_id,
                crawl_phase="detail",
                crawl_mode=args.crawl_mode,
                source_listing_crawl_job_id=(
                    _resolve_source_listing_crawl_job_id(args)
                ),
                detail_statuses=",".join(args.detail_statuses),
                detail_limit=args.detail_limit,
            )
        )
        logger.info(
            build_scrape_log_event(
                "SCRAPE_DETAIL_DONE",
                source=source_site,
                crawl_job_id=args.crawl_job_id,
                crawl_phase="detail",
                crawl_mode=args.crawl_mode,
                source_listing_crawl_job_id=(
                    _resolve_source_listing_crawl_job_id(args)
                ),
                outcome="completed",
                elapsed_ms=max(
                    int((time.perf_counter() - phase_started_at) * 1000),
                    0,
                ),
                detail_selected_rows=counts["selected_rows"],
                detail_skipped_existing_rows=counts["skipped_existing_rows"],
                detail_target_rows=0,
                processed=0,
                succeeded=0,
                failed=0,
                manual_action_required=0,
                saved=0,
            )
        )
        return counts
    requested_concurrency = clamp_worker_count(
        getattr(args, "detail_concurrency", 1),
        default=1,
    )
    effective_concurrency = min(requested_concurrency, len(detail_targets.targets))
    phase_outcome = "completed"
    progress_counter = 0
    meilisearch_sync_buffer = BatchedMeilisearchSyncBuffer(
        batch_size=DEFAULT_BULK_MEILISEARCH_BATCH_SIZE,
    )

    async def _process_single_detail_target(
        *,
        detail_scraper: Any,
        pacing_controller: Any | None,
        worker_token: Any,
        coordinator: IsolatedWorkerPoolCoordinator | None,
        worker_index: int,
        index: int,
        target: dict[str, Any],
    ) -> None:
        nonlocal progress_counter
        await run_worker_io(worker_token.raise_if_cancelled)
        item_started_at = time.perf_counter()
        logger.info(
            build_scrape_log_event(
                "SCRAPE_DETAIL_ITEM_START",
                source=source_site,
                crawl_job_id=args.crawl_job_id,
                crawl_phase="detail",
                crawl_mode=args.crawl_mode,
                source_listing_crawl_job_id=(
                    _resolve_source_listing_crawl_job_id(args)
                ),
                detail_index=index,
                detail_total=detail_targets.target_rows,
                source_job_id=target["source_job_id"],
                listing_id=target["listing_id"],
                worker_index=worker_index,
            )
        )
        listing_ids = _detail_target_listing_ids(target)
        await run_worker_io(
            crawl_runtime.mark_detail_running,
            listing_ids=listing_ids,
            detail_crawl_job_id=args.crawl_job_id,
        )
        fetched_detail = None
        try:
            await run_worker_io(worker_token.raise_if_cancelled)
            if pacing_controller is not None:
                await pacing_controller.before_attempt()
            await run_worker_io(worker_token.raise_if_cancelled)
            fetched_detail = await detail_scraper.fetch_job_detail(
                target["source_job_id"]
            )
            if fetched_detail is None:
                raise RuntimeError(f"{source_site} detail returned no payload")
        except WorkerPoolStopped:
            if hasattr(crawl_runtime, "revert_detail_running_to_pending"):
                await run_worker_io(
                    crawl_runtime.revert_detail_running_to_pending,
                    listing_ids=listing_ids,
                    detail_crawl_job_id=args.crawl_job_id,
                )
            raise
        except CrawlCancellationRequested:
            if hasattr(crawl_runtime, "revert_detail_running_to_pending"):
                await run_worker_io(
                    crawl_runtime.revert_detail_running_to_pending,
                    listing_ids=listing_ids,
                    detail_crawl_job_id=args.crawl_job_id,
                )
            raise
        except ManualActionRequiredError as exc:
            await run_worker_io(
                crawl_runtime.mark_detail_manual_action_required,
                listing_ids=listing_ids,
                detail_crawl_job_id=args.crawl_job_id,
                error_message=exc.message,
            )
            counts["manual_action_required"] += 1
            logger.warning(
                build_scrape_log_event(
                    "SCRAPE_DETAIL_ITEM_MANUAL_ACTION",
                    source=source_site,
                    crawl_job_id=args.crawl_job_id,
                    crawl_phase="detail",
                    crawl_mode=args.crawl_mode,
                    source_listing_crawl_job_id=(
                        _resolve_source_listing_crawl_job_id(args)
                    ),
                    detail_index=index,
                    detail_total=detail_targets.target_rows,
                    source_job_id=target["source_job_id"],
                    worker_index=worker_index,
                    stage=exc.stage,
                    blocked_url=exc.blocked_url,
                    classification=exc.classification,
                    code=exc.code,
                    elapsed_ms=max(
                        int((time.perf_counter() - item_started_at) * 1000),
                        0,
                    ),
                    outcome="manual_action_required",
                    cumulative_processed=(
                        counts["completed"]
                        + counts["failed"]
                        + counts["manual_action_required"]
                    ),
                    cumulative_succeeded=counts["completed"],
                    cumulative_failed=counts["failed"],
                    cumulative_manual_action=counts["manual_action_required"],
                    cumulative_saved=counts["completed"],
                )
            )
            raise
        except SeekDetailTerminalUnavailableError as exc:
            await run_worker_io(
                crawl_runtime.mark_detail_terminal_unavailable,
                listing_ids=listing_ids,
                detail_crawl_job_id=args.crawl_job_id,
                error_message=str(exc),
            )
            counts["terminal_unavailable"] += 1
            logger.info(
                build_scrape_log_event(
                    "SCRAPE_DETAIL_ITEM_UNAVAILABLE",
                    source=source_site,
                    crawl_job_id=args.crawl_job_id,
                    crawl_phase="detail",
                    crawl_mode=args.crawl_mode,
                    source_listing_crawl_job_id=(
                        _resolve_source_listing_crawl_job_id(args)
                    ),
                    detail_index=index,
                    detail_total=detail_targets.target_rows,
                    source_job_id=target["source_job_id"],
                    worker_index=worker_index,
                    reason=exc.reason,
                    status_code=exc.status_code,
                    elapsed_ms=max(
                        int((time.perf_counter() - item_started_at) * 1000),
                        0,
                    ),
                    outcome="terminal_unavailable",
                    cumulative_processed=(
                        counts["completed"]
                        + counts["failed"]
                        + counts["terminal_unavailable"]
                    ),
                    cumulative_succeeded=counts["completed"],
                    cumulative_failed=counts["failed"],
                    cumulative_terminal_unavailable=counts["terminal_unavailable"],
                    cumulative_saved=counts["completed"],
                )
            )
        except Exception as exc:
            if is_target_closed_error(exc):
                if hasattr(crawl_runtime, "revert_detail_running_to_pending"):
                    await run_worker_io(
                        crawl_runtime.revert_detail_running_to_pending,
                        listing_ids=listing_ids,
                        detail_crawl_job_id=args.crawl_job_id,
                    )
                site_cfg = get_seek_site_config(source_site)
                profile_path = (
                    getattr(args, "manual_action_browser_profile_path", "")
                    or derive_source_browser_profile_path(
                        source_site,
                        settings.jobsdb_headed_browser_user_data_dir,
                    )
                )
                channel = (
                    getattr(args, "manual_action_browser_channel", "")
                    or settings.jobsdb_headed_browser_channel
                )
                raise ManualActionRequiredError(
                    source_site=source_site,
                    stage="browser_session",
                    blocked_url=f"{site_cfg.base_url.rstrip('/')}/jobs",
                    referer=site_cfg.base_url,
                    message=(
                        f"{source_site} verification browser window was closed or disconnected. "
                        "Click Open Verification Browser again (keep it open) and resume this crawl."
                    ),
                    action_type="human_verification",
                    instructions=[
                        "Click Open Verification Browser to launch the visible browser for this source profile.",
                        "Complete any verification challenge in that browser, then resume with Reuse Open Browser (or choose Fresh Profile).",
                    ],
                    resume_context={
                        "browser_channel": channel,
                        "browser_profile_path": profile_path,
                    },
                ) from exc
            await run_worker_io(
                crawl_runtime.mark_detail_failed,
                listing_ids=listing_ids,
                detail_crawl_job_id=args.crawl_job_id,
                error_message=str(exc),
            )
            counts["failed"] += 1
            logger.warning(
                build_scrape_log_event(
                    "SCRAPE_DETAIL_ITEM_FAIL",
                    source=source_site,
                    crawl_job_id=args.crawl_job_id,
                    crawl_phase="detail",
                    crawl_mode=args.crawl_mode,
                    source_listing_crawl_job_id=(
                        _resolve_source_listing_crawl_job_id(args)
                    ),
                    detail_index=index,
                    detail_total=detail_targets.target_rows,
                    source_job_id=target["source_job_id"],
                    worker_index=worker_index,
                    error_type=type(exc).__name__,
                    elapsed_ms=max(
                        int((time.perf_counter() - item_started_at) * 1000),
                        0,
                    ),
                    outcome="failed",
                    cumulative_processed=(
                        counts["completed"] + counts["failed"]
                    ),
                    cumulative_succeeded=counts["completed"],
                    cumulative_failed=counts["failed"],
                    cumulative_saved=counts["completed"],
                )
            )
        else:
            # Graceful save: once HTML/detail payload was fetched, finish saving it
            # even if a sibling worker just triggered Stop-All (Q9=A).
            try:
                if source_site == JOBSDB_SOURCE_SITE:
                    canonical = build_jobsdb_canonical_job(
                        fetched_detail,
                        source_url=target["source_url"],
                    ).to_dict()
                else:
                    canonical = build_seek_canonical_job(
                        fetched_detail,
                        source_url=target["source_url"],
                        source_site=source_site,
                    ).to_dict()

                async def save_and_complete():
                    published_job_id = await run_worker_io(
                        _persist_seek_detail_job,
                        source_site=source_site,
                        source_job_id=target["source_job_id"],
                        canonical=canonical,
                        sync_meilisearch=False,
                        publication=DetailPublication(
                            runtime=crawl_runtime, listing_ids=listing_ids,
                            detail_crawl_job_id=args.crawl_job_id, detail_payload=canonical["raw_data"],
                        ),
                    )
                    await run_worker_io(meilisearch_sync_buffer.add, published_job_id)
                    return published_job_id

                published_job_id = await await_owned(asyncio.create_task(save_and_complete()))
                counts["completed"] += 1
                logger.info(
                    build_scrape_log_event(
                        "SCRAPE_DETAIL_ITEM_OK",
                        source=source_site,
                        crawl_job_id=args.crawl_job_id,
                        crawl_phase="detail",
                        crawl_mode=args.crawl_mode,
                        source_listing_crawl_job_id=(
                            _resolve_source_listing_crawl_job_id(args)
                        ),
                        detail_index=index,
                        detail_total=detail_targets.target_rows,
                        source_job_id=target["source_job_id"],
                        worker_index=worker_index,
                        published_job_id=published_job_id,
                        elapsed_ms=max(
                            int((time.perf_counter() - item_started_at) * 1000),
                            0,
                        ),
                        outcome="success",
                        cumulative_processed=(
                            counts["completed"] + counts["failed"]
                        ),
                        cumulative_succeeded=counts["completed"],
                        cumulative_failed=counts["failed"],
                        cumulative_saved=counts["completed"],
                    )
                )
            except CrawlCancellationRequested:
                raise
            except DetailPersistenceError as exc:
                await run_worker_io(
                    crawl_runtime.mark_detail_failed,
                    listing_ids=listing_ids,
                    detail_crawl_job_id=args.crawl_job_id,
                    error_message=str(exc),
                )
                counts["failed"] += 1
                raise
            except Exception as exc:
                await run_worker_io(
                    crawl_runtime.mark_detail_failed,
                    listing_ids=listing_ids,
                    detail_crawl_job_id=args.crawl_job_id,
                    error_message=str(exc),
                )
                counts["failed"] += 1
                logger.warning(
                    build_scrape_log_event(
                        "SCRAPE_DETAIL_ITEM_FAIL",
                        source=source_site,
                        crawl_job_id=args.crawl_job_id,
                        crawl_phase="detail",
                        crawl_mode=args.crawl_mode,
                        source_listing_crawl_job_id=(
                            _resolve_source_listing_crawl_job_id(args)
                        ),
                        detail_index=index,
                        detail_total=detail_targets.target_rows,
                        source_job_id=target["source_job_id"],
                        worker_index=worker_index,
                        error_type=type(exc).__name__,
                        elapsed_ms=max(
                            int((time.perf_counter() - item_started_at) * 1000),
                            0,
                        ),
                        outcome="failed",
                        cumulative_processed=(
                            counts["completed"] + counts["failed"]
                        ),
                        cumulative_succeeded=counts["completed"],
                        cumulative_failed=counts["failed"],
                        cumulative_saved=counts["completed"],
                    )
                )

        progress_counter += 1
        await run_worker_io(
            crawl_runtime.write_progress_event,
            crawl_job_id=args.crawl_job_id,
            event_type="crawl.detail_progress",
            emitted_by=f"{source_site}-crawl",
            payload={
                "phase": 2,
                "detail_ok": counts["completed"],
                "detail_fail": counts["failed"],
                "detail_total": counts["target_rows"],
                "detail_index": progress_counter,
                "detail_selected_rows": counts["selected_rows"],
                "detail_skipped_existing_rows": counts["skipped_existing_rows"],
                "detail_target_rows": counts["target_rows"],
            },
        )
        _ = coordinator

    try:
        if effective_concurrency <= 1:
            async with _detail_scraper_context(args) as detail_scraper:
                for index, target in enumerate(detail_targets.targets, start=1):
                    await _process_single_detail_target(
                        detail_scraper=detail_scraper,
                        pacing_controller=detail_pacing_controller,
                        worker_token=cancellation_token,
                        coordinator=None,
                        worker_index=1,
                        index=index,
                        target=target,
                    )
        else:
            if args.resume_strategy == RESUME_STRATEGY_REUSE_OPEN_BROWSER:
                base_profile = str(
                    getattr(args, "manual_action_browser_profile_path", "")
                    or derive_source_browser_profile_path(
                        source_site,
                        settings.jobsdb_headed_browser_user_data_dir,
                    )
                    or ""
                )
                live_profiles = await run_worker_io(
                    discover_reusable_worker_profiles,
                    base_profile,
                    requested_workers=effective_concurrency,
                )
                worker_slots: list[tuple[int, str | None]] = (
                    [(idx, prof) for idx, prof in enumerate(live_profiles, start=1)]
                    if live_profiles
                    else [(1, base_profile)]
                )
            else:
                worker_slots = [
                    (idx, None) for idx in range(1, effective_concurrency + 1)
                ]

            logger.info(
                "Starting isolated detail worker pool source=%s crawl_job_id=%s workers=%s targets=%s strategy=%s",
                source_site,
                args.crawl_job_id,
                len(worker_slots),
                len(detail_targets.targets),
                args.resume_strategy,
            )
            coordinator = IsolatedWorkerPoolCoordinator()
            work_queue: asyncio.Queue[tuple[int, dict[str, Any]]] = asyncio.Queue()
            for index, target in enumerate(detail_targets.targets, start=1):
                work_queue.put_nowait((index, target))

            raw_detail_pacing = getattr(args, "detail_pacing", None)

            async def _detail_worker(
                worker_idx: int,
                override_profile: str | None,
            ) -> None:
                if not await coordinator.wait_stagger(
                    worker_idx,
                    cancellation_token=cancellation_token,
                ):
                    return
                worker_token = CoordinatorCancellationToken(
                    cancellation_token,
                    coordinator,
                )
                worker_pacing = await run_worker_io(
                    build_detail_pacing_controller,
                    request_payload={"detail_pacing": raw_detail_pacing},
                    crawl_job_id=args.crawl_job_id if worker_idx == 1 else None,
                    crawl_runtime=crawl_runtime,
                    cancellation_owner=worker_token,
                )
                try:
                    if work_queue.empty() or coordinator.should_stop():
                        return
                    async with _detail_scraper_context(
                        args,
                        worker_index=worker_idx,
                        override_profile_path=override_profile,
                        cancellation_token=worker_token,
                        coordinator=coordinator,
                        stop_waiting_if=work_queue.empty,
                    ) as worker_scraper:
                        while not coordinator.should_stop():
                            try:
                                item_index, item_target = work_queue.get_nowait()
                            except asyncio.QueueEmpty:
                                return
                            await _process_single_detail_target(
                                detail_scraper=worker_scraper,
                                pacing_controller=worker_pacing,
                                worker_token=worker_token,
                                coordinator=coordinator,
                                worker_index=worker_idx,
                                index=item_index,
                                target=item_target,
                            )
                except WorkerPoolStopped:
                    return
                except CrawlCancellationRequested:
                    coordinator.signal_cancel()
                    return
                except ManualActionRequiredError as exc:
                    coordinator.signal_manual_action(exc)
                    return
                except Exception as exc:
                    coordinator.signal_error(exc)
                    return

            await coordinator.run_slots(_detail_worker, worker_slots)
            if coordinator.cancelled:
                raise CrawlCancellationRequested()
            if coordinator.first_manual_action is not None:
                raise coordinator.first_manual_action
            if coordinator.first_unexpected_error is not None:
                raise coordinator.first_unexpected_error
    except ManualActionRequiredError:
        phase_outcome = "manual_action_required"
        raise
    except Exception:
        phase_outcome = "failed"
        raise
    finally:
        await run_worker_io(meilisearch_sync_buffer.flush)
        logger.info(
            build_scrape_log_event(
                "SCRAPE_DETAIL_DONE",
                source=source_site,
                crawl_job_id=args.crawl_job_id,
                crawl_phase="detail",
                crawl_mode=args.crawl_mode,
                source_listing_crawl_job_id=(
                    _resolve_source_listing_crawl_job_id(args)
                ),
                outcome=phase_outcome,
                elapsed_ms=max(
                    int((time.perf_counter() - phase_started_at) * 1000),
                    0,
                ),
                detail_selected_rows=counts["selected_rows"],
                detail_skipped_existing_rows=counts["skipped_existing_rows"],
                detail_target_rows=counts["target_rows"],
                processed=(
                    counts["completed"]
                    + counts["failed"]
                    + counts["manual_action_required"]
                ),
                succeeded=counts["completed"],
                failed=counts["failed"],
                manual_action_required=counts["manual_action_required"],
                saved=counts["completed"],
            )
        )

    return counts


def _acknowledge_cancelled_best_effort(args, *, source_site: str) -> None:
    crawl_job_id = str(getattr(args, "crawl_job_id", "") or "").strip()
    if not crawl_job_id:
        return
    try:
        CrawlJobCancellationService().acknowledge_cancelled(
            crawl_job_id=crawl_job_id,
            execution_generation=(
                getattr(getattr(args, "cancellation_token", None), "execution_generation", None)
                or getattr(args, "execution_generation", None) or None
            ),
            emitted_by=f"{source_site}-crawl",
        )
    except Exception:
        logger.warning(
            "Unable to acknowledge cancellation for %s crawl_job_id=%s",
            source_site,
            crawl_job_id,
            exc_info=True,
        )


async def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_argument_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    args.category_ids = _parse_category_ids(args.category_ids)
    args.detail_statuses = _parse_detail_statuses(args.detail_statuses)
    requested_crawl_job_id = str(args.crawl_job_id or "").strip()
    args.crawl_job_id = requested_crawl_job_id or str(uuid4())
    startup = await run_worker_io(
        _load_runtime_input,
        args.crawl_job_id,
        default_source_site=_resolve_source_site(args),
        allow_missing=not requested_crawl_job_id,
    )
    resolved_startup_source = str(
        startup.source_site or args.source_site or JOBSDB_SOURCE_SITE
    ).strip().lower()
    if resolved_startup_source in SUPPORTED_SEEK_SOURCES:
        args.source_site = resolved_startup_source
    else:
        logger.warning(
            "SEEK executor received unsupported source_site=%s; continuing with jobsdb runtime",
            startup.source_site,
        )
        args.source_site = JOBSDB_SOURCE_SITE
    _apply_request_payload_defaults(args, startup.request_payload)
    _apply_listing_runtime_plan(args, startup.listing_runtime_plan)
    _apply_detail_runtime_plan(args, startup.detail_runtime_plan)
    source_site = _resolve_source_site(args)
    args.cancellation_token = CrawlCancellationToken(
        crawl_job_id=args.crawl_job_id,
        execution_generation=args.execution_generation or None,
    )
    logger.info(
        build_scrape_log_event(
            "SCRAPE_EXECUTOR_START",
            source=source_site,
            crawl_job_id=args.crawl_job_id,
            crawl_phase=args.crawl_phase,
            crawl_mode=args.crawl_mode,
            categories=len(args.category_ids),
            detail_limit=args.detail_limit,
            source_listing_crawl_job_id=args.source_listing_crawl_job_id or None,
            is_resume=args.is_resume,
            resume_strategy=args.resume_strategy,
            skip_existing=args.skip_existing,
        )
    )

    crawl_runtime = CrawlJobRuntime()
    try:
        await run_worker_io(args.cancellation_token.raise_if_cancelled)
    except CrawlCancellationRequested:
        await run_worker_io(_acknowledge_cancelled_best_effort, args, source_site=source_site)
        logger.info(
            build_scrape_log_event(
                "SCRAPE_EXECUTOR_CANCELLED",
                source=source_site,
                crawl_job_id=args.crawl_job_id,
                crawl_phase=args.crawl_phase,
                crawl_mode=args.crawl_mode,
            )
        )
        return 0
    await run_worker_io(
        crawl_runtime.mark_started,
        crawl_job_id=args.crawl_job_id,
        source_site=source_site,
        payload=(
            _build_listing_request_payload(args)
            if args.crawl_phase == "listing"
            else {
                "crawl_phase": args.crawl_phase,
                "crawl_mode": args.crawl_mode,
                "category_ids": list(args.category_ids),
            }
        ),
    )

    listing_result = None
    detail_result: dict[str, int] | None = None
    active_phase = "listing" if args.crawl_phase in {"listing", "full"} else "detail"

    try:
        if args.crawl_phase in {"full", "listing"}:
            try:
                listing_result = await run_listing_phase(args, crawl_runtime)
                await run_worker_io(
                    crawl_runtime.write_progress_event,
                    crawl_job_id=args.crawl_job_id,
                    event_type="listing_completed",
                    emitted_by=f"{source_site}-crawl",
                    payload={
                        "phase": 1,
                        "job_ids_collected": int(listing_result.job_ids_seen),
                        "raw_job_ids_collected": int(listing_result.raw_job_ids_seen),
                        "listings_staged": int(listing_result.rows_staged),
                        "jobs_skipped_existing": int(listing_result.skipped_existing),
                        "detail_target_rows": (
                            0
                            if getattr(args, "listing_runtime_plan", None)
                            is not None
                            else int(listing_result.rows_staged)
                        ),
                        "message": (
                            "Listing phase completed."
                            if getattr(args, "listing_runtime_plan", None)
                            is not None
                            else "Listing phase completed; detail phase will continue."
                        ),
                    },
                )
            except ManualActionRequiredError as exc:
                logger.warning(
                    build_scrape_log_event(
                        "SCRAPE_EXECUTOR_MANUAL_ACTION",
                        source=source_site,
                        crawl_job_id=args.crawl_job_id,
                        crawl_phase="listing",
                        crawl_mode=args.crawl_mode,
                        classification=exc.classification,
                        code=exc.code,
                        stage=exc.stage,
                        blocked_url=exc.blocked_url,
                    )
                )
                await run_worker_io(
                    crawl_runtime.mark_manual_action_required,
                    crawl_job_id=args.crawl_job_id,
                    source_site=source_site,
                    request_payload=_build_listing_request_payload(args),
                    payload=_build_manual_action_payload(args, exc, crawl_phase="listing"),
                    error_message=exc.message,
                )
                return 1

        if args.crawl_phase in {"full", "detail"}:
            active_phase = "detail"
            try:
                detail_result = await run_detail_phase(args, crawl_runtime)
            except ManualActionRequiredError as exc:
                logger.warning(
                    build_scrape_log_event(
                        "SCRAPE_EXECUTOR_MANUAL_ACTION",
                        source=source_site,
                        crawl_job_id=args.crawl_job_id,
                        crawl_phase="detail",
                        crawl_mode=args.crawl_mode,
                        classification=exc.classification,
                        code=exc.code,
                        stage=exc.stage,
                        blocked_url=exc.blocked_url,
                    )
                )
                await run_worker_io(
                    crawl_runtime.mark_manual_action_required,
                    crawl_job_id=args.crawl_job_id,
                    source_site=source_site,
                    request_payload=_build_detail_request_payload(args),
                    payload=_build_manual_action_payload(args, exc, crawl_phase="detail"),
                    error_message=exc.message,
                )
                return 1

        metrics = {
            "job_ids_collected": int(listing_result.job_ids_seen) if listing_result is not None else 0,
            "raw_job_ids_collected": int(listing_result.raw_job_ids_seen) if listing_result is not None else 0,
            "listings_staged": int(listing_result.rows_staged) if listing_result is not None else 0,
            "jobs_skipped_existing": int(listing_result.skipped_existing) if listing_result is not None else 0,
            "detail_selected_rows": int(detail_result["selected_rows"]) if detail_result is not None else 0,
            "detail_skipped_existing_rows": int(detail_result["skipped_existing_rows"])
            if detail_result is not None
            else 0,
            "detail_target_rows": int(detail_result["target_rows"]) if detail_result is not None else 0,
            "detail_completed": int(detail_result["completed"]) if detail_result is not None else 0,
            "detail_failed": int(detail_result["failed"]) if detail_result is not None else 0,
            "items_emitted": int(detail_result["completed"]) if detail_result is not None else 0,
            "jobs_saved": int(detail_result["completed"]) if detail_result is not None else 0,
        }
        await run_worker_io(
            crawl_runtime.mark_completed,
            crawl_job_id=args.crawl_job_id,
            source_site=source_site,
            payload=(
                _build_listing_request_payload(args)
                if args.crawl_phase == "listing"
                else {
                    "crawl_phase": args.crawl_phase,
                    "crawl_mode": args.crawl_mode,
                    "category_ids": list(args.category_ids),
                }
            ),
            metrics=metrics,
        )
        logger.info(
            build_scrape_log_event(
                "SCRAPE_EXECUTOR_DONE",
                source=source_site,
                crawl_job_id=args.crawl_job_id,
                crawl_phase=args.crawl_phase,
                crawl_mode=args.crawl_mode,
                job_ids_collected=metrics["job_ids_collected"],
                raw_job_ids_collected=metrics["raw_job_ids_collected"],
                listings_staged=metrics["listings_staged"],
                detail_target_rows=metrics["detail_target_rows"],
                detail_completed=metrics["detail_completed"],
                detail_failed=metrics["detail_failed"],
            )
        )
        return 0
    except CrawlCancellationRequested:
        await run_worker_io(_acknowledge_cancelled_best_effort, args, source_site=source_site)
        logger.info(
            build_scrape_log_event(
                "SCRAPE_EXECUTOR_CANCELLED",
                source=source_site,
                crawl_job_id=args.crawl_job_id,
                crawl_phase=args.crawl_phase,
                crawl_mode=args.crawl_mode,
            )
        )
        return 0
    except Exception as exc:
        logger.exception(
            build_scrape_log_event(
                "SCRAPE_EXECUTOR_FAIL",
                source=source_site,
                crawl_job_id=args.crawl_job_id,
                crawl_phase=args.crawl_phase,
                crawl_mode=args.crawl_mode,
                error_type=type(exc).__name__,
            )
        )
        failure_payload = (
            _build_listing_request_payload(args)
            if args.crawl_phase == "listing"
            else {
                "crawl_phase": args.crawl_phase,
                "crawl_mode": args.crawl_mode,
                "category_ids": list(args.category_ids),
            }
        )
        if active_phase == "detail":
            await run_worker_io(
                crawl_runtime.mark_detail_run_failed,
                crawl_job_id=args.crawl_job_id,
                source_site=source_site,
                error_message=str(exc),
                payload=failure_payload,
            )
        else:
            await run_worker_io(
                crawl_runtime.mark_failed,
                crawl_job_id=args.crawl_job_id,
                source_site=source_site,
                error_message=str(exc),
                payload=failure_payload,
            )
        return 1


if __name__ == "__main__":
    with measure_crawl_subprocess(sys.argv[1:]):
        exit_code = asyncio.run(main())
    raise SystemExit(exit_code)
