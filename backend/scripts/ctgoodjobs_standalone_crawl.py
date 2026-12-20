#!/usr/bin/env python3
"""Standalone CTGoodJobs crawl executor using source-specific browser/proxy runtime."""

from __future__ import annotations

import argparse
import asyncio
from dataclasses import dataclass
import logging
from pathlib import Path
import sys
import time
from typing import Any, Sequence, cast
from uuid import UUID, uuid4

from sqlalchemy import inspect as inspect_database

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(name)s] %(levelname)s: %(message)s")
logger = logging.getLogger("ctgoodjobs-crawl")

BACKEND = str(Path(__file__).resolve().parents[1])
if BACKEND not in sys.path:
    sys.path.insert(0, BACKEND)

from app.utils.run_metrics import measure_crawl_subprocess, timed  # noqa: E402
from app.config import settings  # noqa: E402
from app.crawl_control.contracts import (  # noqa: E402
    CTgoodjobsQueryTargetParametersV1,
)
from app.crawl_control.detail_runtime import DetailRuntimePlan  # noqa: E402
from app.crawl_control.errors import DetailPersistenceError  # noqa: E402
from app.crawl_control.listing_runtime import ListingRuntimePlan  # noqa: E402
from app.database import SessionLocal  # noqa: E402
from app.repositories.company_repository import CompanyRepository  # noqa: E402
from app.crawl_control.runtime_authority import (  # noqa: E402
    WorkerStartupInput,
    load_worker_startup_input,
)
from app.repositories.job_repository import JobRepository  # noqa: E402
from app.scraper.browser_worker_budget import (  # noqa: E402
    get_browser_worker_budget_coordinator,
)
from app.scraper.ctgoodjobs.category_registry import CTGOODJOBS_BASE_URL  # noqa: E402
from app.scraper.ctgoodjobs.detail_scraper import parse_detail_page  # noqa: E402
from app.scraper.ctgoodjobs.list_scraper import (  # noqa: E402
    category_page_url, parse_category_page, verify_category_page,
)
from app.scraper.ctgoodjobs.merge import merge_ctgoodjobs_job  # noqa: E402
from app.scraper.ctgoodjobs.page_state import CTGoodJobsTerminalUnavailableError  # noqa: E402
from app.scraper.ctgoodjobs_browser_page_scraper import CTGoodJobsBrowserPageScraper  # noqa: E402
from app.scraper.log_events import build_scrape_log_event  # noqa: E402
from app.utils.async_work import await_owned  # noqa: E402
from app.scraper.isolated_worker_pool import (  # noqa: E402
    CoordinatorCancellationToken,
    IsolatedWorkerPoolCoordinator,
    run_worker_io,
    WorkerPoolStopped,
    clamp_worker_count,
    derive_worker_task_id,
    discover_reusable_worker_profiles,
    strip_worker_profile_suffix,
)
from app.scraper.manual_action import (  # noqa: E402
    ManualActionRequiredError,
    RESUME_STRATEGY_FRESH_PROFILE,
    RESUME_STRATEGY_REUSE_OPEN_BROWSER,
    build_session_recovery_manual_action,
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
from app.services.crawl_job_runtime import CrawlJobRuntime, DetailPublication  # noqa: E402
from app.services.crawl_cancellation_token import (  # noqa: E402
    CrawlCancellationRequested,
    CrawlCancellationToken,
    resolve_cancellation_token,
)
from app.services.crawl_runtime.listing_pages import ListingPageProgress  # noqa: E402
from app.services.detail_pacing import (  # noqa: E402
    build_detail_pacing_controller,
    build_listing_pacing_controller,
    resolve_listing_worker_settings,
)
from app.sources.contracts import build_ctgoodjobs_canonical_job  # noqa: E402
from app.sources.vacancy_url import VacancyRedirectError  # noqa: E402
from app.source_classifications.runtime import load_source_scope_query_plan  # noqa: E402
from app.workflows.ingest_service import (  # noqa: E402
    InvalidIngestPayloadError,
    JobIngestService,
)

CTGOODJOBS_SOURCE_SITE = "ctgoodjobs"
DEFAULT_DETAIL_STATUSES = ["pending", "manual_action_required"]
CONTENT_ANOMALY_REASONS = frozenset({"missing_job_content", "missing_company_identity"})


def _build_argument_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Standalone CTGoodJobs crawler")
    parser.add_argument("--crawl-job-id", type=str, default="")
    parser.add_argument("--execution-generation", type=str, default="")
    parser.add_argument("--category-ids", type=str, default="")
    parser.add_argument("--max-pages", type=int, default=1)
    parser.add_argument("--detail-limit", type=int, default=100)
    parser.add_argument("--crawl-mode", choices=["headless", "headed"], default="headless")
    parser.add_argument("--crawl-phase", choices=["full", "listing", "detail"], default="full")
    parser.add_argument("--source-listing-crawl-job-id", type=str, default="")
    parser.add_argument("--detail-statuses", type=str, default="pending,manual_action_required")
    parser.add_argument("--skip-existing", action="store_true", default=True)
    parser.add_argument("--is-resume", action="store_true", default=False)
    parser.add_argument("--resume-strategy", type=str, default="fresh_profile")
    return parser


def _parse_category_ids(raw_value: str | Sequence[str]) -> list[str]:
    if isinstance(raw_value, (list, tuple)):
        return [str(value).strip() for value in raw_value if str(value).strip()]
    return [value.strip() for value in str(raw_value or "").split(",") if value.strip()]


def _parse_detail_statuses(raw_value: str | Sequence[str]) -> list[str]:
    if isinstance(raw_value, (list, tuple)):
        statuses = [str(value).strip() for value in raw_value if str(value).strip()]
    else:
        statuses = [value.strip() for value in str(raw_value or "").split(",") if value.strip()]
    return statuses or list(DEFAULT_DETAIL_STATUSES)


def _load_runtime_input(
    crawl_job_id: str,
    *,
    allow_missing: bool = False,
) -> WorkerStartupInput:
    db = SessionLocal()
    try:
        return load_worker_startup_input(
            db,
            crawl_job_id=crawl_job_id,
            default_source_site=CTGOODJOBS_SOURCE_SITE,
            allow_missing=allow_missing,
        )
    finally:
        db.close()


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
    args.detail_statuses = _parse_detail_statuses(request_payload.get("detail_statuses") or args.detail_statuses)
    args.skip_existing = True
    args.is_resume = bool(request_payload.get("is_resume"))
    args.resume_strategy = str(request_payload.get("resume_strategy") or args.resume_strategy)
    args.manual_action_browser_channel = str(
        request_payload.get("manual_action_browser_channel") or ""
    ).strip()
    args.manual_action_browser_profile_path = str(
        request_payload.get("manual_action_browser_profile_path") or ""
    ).strip()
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


@dataclass(frozen=True)
class _PublishedCTGoodJobsCategory:
    source_classification_id: str
    ctgoodjobs_id: str
    name: str
    slug: str
    url: str


def _categories_by_id(
    runtime_plan: ListingRuntimePlan | None = None,
) -> dict[str, _PublishedCTGoodJobsCategory]:
    if runtime_plan is not None:
        runtime_categories: dict[str, _PublishedCTGoodJobsCategory] = {}
        for target in runtime_plan.targets:
            parameters = target.query_target.parameters
            if not isinstance(parameters, CTgoodjobsQueryTargetParametersV1):
                raise RuntimeError(
                    "CTGoodJobs Dispatch Plan contains another adapter"
                )
            url_path = parameters.url_path
            runtime_categories[target.classification_id] = (
                _PublishedCTGoodJobsCategory(
                    source_classification_id=target.classification_id,
                    ctgoodjobs_id=parameters.native_id,
                    name=target.selected_classification.native_label,
                    slug=url_path.removeprefix("/jobs/jobs-in-"),
                    url=f"{CTGOODJOBS_BASE_URL}{url_path}",
                )
            )
        return runtime_categories

    plan = load_source_scope_query_plan("ctgoodjobs", mode="all")
    categories: dict[str, _PublishedCTGoodJobsCategory] = {}
    for entry in plan.entries:
        classification_id = str(entry.node.classification_id or "").strip()
        if not classification_id:
            continue
        url_path = str(entry.target.payload.get("url_path") or "")
        categories[classification_id] = _PublishedCTGoodJobsCategory(
            source_classification_id=classification_id,
            ctgoodjobs_id=str(entry.target.payload.get("native_id") or ""),
            name=entry.node.native_label,
            slug=str(entry.node.source_metadata.get("slug") or ""),
            url=f"{CTGOODJOBS_BASE_URL}{url_path}",
        )
    return categories


def _resolve_category(category_lookup: dict[str, Any], category_id: str):
    category = category_lookup.get(str(category_id).strip())
    if category is None:
        raise RuntimeError(f"Unknown CTGoodJobs category: {category_id}")
    return category


def _build_browser_request_payload(args) -> dict[str, Any]:
    lightweight_page_mode = bool(getattr(args, "lightweight_page_mode", False))
    runtime_plan = getattr(args, "listing_runtime_plan", None)
    if runtime_plan is not None:
        return {
            "crawl_job_id": args.crawl_job_id,
            "crawl_phase": "listing",
            "crawl_mode": runtime_plan.crawl_mode,
            "is_resume": bool(getattr(args, "is_resume", False)),
            "resume_strategy": str(
                getattr(args, "resume_strategy", "") or RESUME_STRATEGY_FRESH_PROFILE
            ),
            "lightweight_page_mode": lightweight_page_mode,
            **runtime_plan.audit_payload(),
        }
    return {
        "crawl_job_id": args.crawl_job_id,
        "crawl_phase": args.crawl_phase,
        "crawl_mode": args.crawl_mode,
        "category_ids": list(args.category_ids),
        "max_pages": args.max_pages,
        "detail_limit": args.detail_limit,
        "detail_statuses": list(args.detail_statuses),
        "skip_existing": args.skip_existing,
        "is_resume": args.is_resume,
        "resume_strategy": args.resume_strategy,
        "source_listing_crawl_job_id": args.source_listing_crawl_job_id,
        "lightweight_page_mode": lightweight_page_mode,
    }


def _build_manual_action_payload(
    args,
    exc: ManualActionRequiredError,
    *,
    crawl_phase: str,
    source_listing_crawl_job_id: str | None,
) -> dict[str, Any]:
    exc_resume_context = dict(exc.resume_context or {})
    raw_profile_path = (
        exc_resume_context.get("browser_profile_path")
        or getattr(args, "manual_action_browser_profile_path", "")
        or derive_source_browser_profile_path(
            CTGOODJOBS_SOURCE_SITE,
            settings.jobsdb_headed_browser_user_data_dir,
        )
    )
    canonical_profile_path = strip_worker_profile_suffix(str(raw_profile_path)) or str(
        raw_profile_path
    )
    payload = exc.to_payload(
        crawl_mode=args.crawl_mode,
        browser_channel=(
            exc_resume_context.get("browser_channel")
            or getattr(args, "manual_action_browser_channel", "")
            or settings.jobsdb_headed_browser_channel
        ),
        browser_profile_path=canonical_profile_path,
    )
    payload["worker_count"] = clamp_worker_count(
        getattr(args, "detail_concurrency", 1)
        if crawl_phase == "detail"
        else getattr(args, "_effective_listing_concurrency", 1),
        default=1,
    )
    resume_context = dict(payload.get("resume_context") or {})
    runtime_plan = getattr(args, "listing_runtime_plan", None)
    if crawl_phase == "listing" and runtime_plan is not None:
        resume_context.update(runtime_plan.audit_payload())
    resume_context.setdefault("crawl_phase", crawl_phase)
    resume_context.setdefault("crawl_mode", args.crawl_mode)
    if runtime_plan is None:
        resume_context.setdefault("category_ids", list(args.category_ids))
        resume_context.setdefault("skip_existing", args.skip_existing)
    resume_context.setdefault("resume_strategy", args.resume_strategy)
    if source_listing_crawl_job_id:
        resume_context.setdefault("source_listing_crawl_job_id", source_listing_crawl_job_id)
    payload["resume_context"] = resume_context
    return payload


def _resolve_detail_scope(
    args,
    *,
    listing_phase_completed: bool,
) -> tuple[str | None, str]:
    runtime_plan: DetailRuntimePlan | None = getattr(
        args,
        "detail_runtime_plan",
        None,
    )
    if runtime_plan is not None:
        return (
            str(runtime_plan.source_listing_crawl_job_id)
            if runtime_plan.source_listing_crawl_job_id is not None
            else None,
            runtime_plan.backlog_scope_kind,
        )
    requested_source_listing_crawl_job_id = str(args.source_listing_crawl_job_id or "").strip() or None
    if requested_source_listing_crawl_job_id:
        return requested_source_listing_crawl_job_id, "listing_batch"
    if listing_phase_completed:
        return str(args.crawl_job_id), "current_run_listing_batch"
    return None, "category_backlog"


def _build_detail_request_payload(
    args,
    *,
    source_listing_crawl_job_id: str | None,
) -> dict[str, Any]:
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
        "source_listing_crawl_job_id": source_listing_crawl_job_id,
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


def _detail_target_listing_ids(target: dict[str, Any]) -> tuple[Any, ...]:
    return tuple(
        target.get("listing_ids")
        or (
            target["listing_id"],
            *tuple(target.get("duplicate_listing_ids") or ()),
        )
    )


def _build_ctgoodjobs_company_data(
    ingest_service: JobIngestService,
    canonical_job: dict[str, Any],
) -> dict[str, Any]:
    """Keep CTgoodjobs Job-location evidence out of Company persistence."""

    company_data = ingest_service._build_company_data(canonical_job)
    company_data.pop("location", None)
    return company_data


def _validate_ctgoodjobs_storage_contract(
    db,
    canonical_job: dict[str, Any],
) -> None:
    """Reject a known item value before a deployed finite column can fail."""

    location = canonical_job.get("location")
    if not isinstance(location, str) or len(location) <= 255:
        return

    bind = db.connection() if hasattr(db, "connection") else db.get_bind()
    columns = inspect_database(bind).get_columns("jobs")
    location_column = next(
        (column for column in columns if column.get("name") == "location"),
        None,
    )
    if location_column is None:
        raise RuntimeError("deployed jobs table has no location column")
    deployed_limit = getattr(location_column.get("type"), "length", None)
    if (
        isinstance(deployed_limit, int)
        and not isinstance(deployed_limit, bool)
        and len(location) > deployed_limit
    ):
        raise InvalidIngestPayloadError(
            "persistence_value_too_long",
            "Persistence value exceeds deployed storage contract: "
            f"field=location limit={deployed_limit} "
            f"value_length={len(location)}",
        )


async def _persist_ctgoodjobs_job(
    *,
    canonical_job: dict[str, Any],
    sync_meilisearch: bool = True,
    publication: DetailPublication | None = None,
):
    return await run_worker_io(
        _persist_ctgoodjobs_job_sync,
        canonical_job=canonical_job,
        sync_meilisearch=sync_meilisearch,
        publication=publication,
    )


@timed("publish")
def _persist_ctgoodjobs_job_sync(
    *,
    canonical_job: dict[str, Any],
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
                _validate_ctgoodjobs_storage_contract(db, canonical_job)
                company_data = _build_ctgoodjobs_company_data(
                    ingest_service,
                    canonical_job,
                )
                company, _ = company_repository.upsert_company(
                    db,
                    company_data,
                    auto_commit=False,
                )
                job_data = ingest_service._build_job_data(canonical_job, company.id)
                saved_job, _ = job_repository.upsert_source_job(
                    db,
                    job_data,
                    skip_existing=False,
                    auto_commit=False,
                )
                ingest_service.project_source_attributes(db, saved_job, canonical_job)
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
            source_job_id = str(canonical_job.get("source_job_id") or "unknown")
            logger.exception(
                "Detail persistence failed for source_site=%s source_job_id=%s",
                CTGOODJOBS_SOURCE_SITE,
                source_job_id,
            )
            raise DetailPersistenceError(
                source_site=CTGOODJOBS_SOURCE_SITE,
                source_job_id=source_job_id,
                cause=exc,
            ) from exc
    finally:
        db.close()


def _build_ctgoodjobs_worker_scraper(
    args,
    *,
    worker_index: int,
    override_profile_path: str | None,
    cancellation_token: Any,
    crawl_runtime: CrawlJobRuntime,
    include_listing_pacing: bool,
    include_detail_pacing: bool,
) -> CTGoodJobsBrowserPageScraper:
    worker_payload = _build_browser_request_payload(args)
    worker_payload["crawl_job_id"] = (
        derive_worker_task_id(args.crawl_job_id, worker_index) or args.crawl_job_id
    )
    user_data_dir = (
        override_profile_path
        if override_profile_path is not None
        else (getattr(args, "manual_action_browser_profile_path", "") or None)
    )
    detail_pacing_ctrl = (
        build_detail_pacing_controller(
            request_payload={"detail_pacing": getattr(args, "detail_pacing", None)},
            crawl_job_id=args.crawl_job_id if worker_index == 1 else None,
            crawl_runtime=crawl_runtime,
            cancellation_owner=cancellation_token,
        )
        if include_detail_pacing
        else None
    )
    listing_pacing_ctrl = (
        build_listing_pacing_controller(
            source_site=CTGOODJOBS_SOURCE_SITE,
            pacing_payload=getattr(args, "listing_pacing", None),
            cancellation_owner=cancellation_token,
        )
        if include_listing_pacing
        else None
    )
    return CTGoodJobsBrowserPageScraper(
        request_payload=worker_payload,
        browser_channel=getattr(args, "manual_action_browser_channel", "") or None,
        user_data_dir=user_data_dir,
        cancellation_token=cancellation_token,
        detail_pacing_controller=detail_pacing_ctrl,
        listing_pacing_controller=listing_pacing_ctrl,
        lightweight_page_mode=bool(getattr(args, "lightweight_page_mode", False)),
    )


async def _run_listing_phase_impl(
    args,
    crawl_runtime: CrawlJobRuntime,
    browser_scraper,
    *,
    totals: dict[str, int],
    current_page_context: dict[str, Any],
) -> dict[str, int]:
    cancellation_token = resolve_cancellation_token(args)
    runtime_plan: ListingRuntimePlan | None = getattr(
        args,
        "listing_runtime_plan",
        None,
    )
    category_lookup = (
        await run_worker_io(_categories_by_id)
        if runtime_plan is None
        else _categories_by_id(runtime_plan)
    )
    request_budget = (
        runtime_plan.new_request_budget()
        if runtime_plan is not None
        else None
    )

    progress = ListingPageProgress(CTGOODJOBS_SOURCE_SITE, totals=totals)
    depth = int(args.max_pages)
    if getattr(args, "is_resume", False):
        await run_worker_io(
            progress.restore, crawl_runtime, crawl_job_id=args.crawl_job_id,
            categories=args.category_ids, depth=depth, budget=request_budget,
        )
    pending_categories = [
        key for key in dict.fromkeys(args.category_ids)
        if progress.pending_start(key, depth) is not None
    ]

    async def _scrape_one_category(
        category_id: str,
        *,
        active_scraper: Any,
        active_token: Any,
        worker_index: int = 1,
    ) -> None:
        category = _resolve_category(category_lookup, category_id)
        logger.info(
            build_scrape_log_event(
                "SCRAPE_LISTING_CATEGORY_START",
                source=CTGOODJOBS_SOURCE_SITE,
                crawl_job_id=args.crawl_job_id,
                crawl_phase="listing",
                crawl_mode=args.crawl_mode,
                category_id=category.source_classification_id,
                max_pages=args.max_pages,
                skip_existing=args.skip_existing,
                worker_index=worker_index,
            )
        )
        key = category.source_classification_id
        for page_number in range(1, min(depth, progress.end_pages.get(key, depth)) + 1):
            if page_number in progress.completed.get(key, ()):
                continue
            url = category_page_url(category.url, page=page_number)
            current_page_context.update(
                {
                    "category_id": category.source_classification_id,
                    "page": page_number,
                    "total_pages": int(args.max_pages),
                    "url": url,
                }
            )
            page_started_at = time.perf_counter()
            logger.info(
                build_scrape_log_event(
                    "SCRAPE_LISTING_PAGE_START",
                    source=CTGOODJOBS_SOURCE_SITE,
                    crawl_job_id=args.crawl_job_id,
                    crawl_phase="listing",
                    crawl_mode=args.crawl_mode,
                    category_id=category.source_classification_id,
                    current_page=page_number,
                    total_pages=int(args.max_pages),
                    worker_index=worker_index,
                )
            )
            await run_worker_io(active_token.raise_if_cancelled)
            if request_budget is not None:
                request_budget.claim()
            html = await active_scraper.fetch_page_html(
                url,
                stage="category_page",
                referer="https://jobs.ctgoodjobs.hk/jobs",
            )
            parsed = parse_category_page(
                getattr(active_scraper, "take_category_document", lambda value: value)(html),
                category_slug=category.slug,
                source_classification_id=category.source_classification_id,
                source_classification_name=category.name,
                page=page_number,
                url=url,
            )
            category_finished = verify_category_page(
                html, parsed, page=page_number, requested_url=url,
                final_url=getattr(active_scraper, "last_page_url", None),
            )
            page_payloads = []
            job_urls = list(parsed.get("job_urls") or [])
            job_ids = list(parsed.get("job_ids") or [])
            for index, source_job_id in enumerate(job_ids):
                source_url = (
                    job_urls[index]
                    if index < len(job_urls)
                    else f"https://jobs.ctgoodjobs.hk/job/{source_job_id}"
                )
                page_payloads.append(
                    {
                        "source_job_id": str(source_job_id),
                        "source_url": source_url,
                        "source_classification_id": category.source_classification_id,
                        "source_classification_name": category.name,
                        "listing_page": page_number,
                        "listing_payload": {
                            "job_id": str(source_job_id),
                            "url": source_url,
                            "source_classification_id": category.source_classification_id,
                            "source_classification_name": category.name,
                            "source_classification_slug": category.slug,
                        },
                    }
                )

            batch_result = await progress.stage(
                crawl_runtime, crawl_job_id=args.crawl_job_id,
                category_id=key, page=page_number, total_pages=depth,
                category_finished=category_finished,
                payloads=page_payloads, skip_existing=args.skip_existing,
            )
            logger.info(
                build_scrape_log_event(
                    "SCRAPE_LISTING_BATCH_STAGED",
                    source=CTGOODJOBS_SOURCE_SITE,
                    crawl_job_id=args.crawl_job_id,
                    crawl_phase="listing",
                    crawl_mode=args.crawl_mode,
                    category_id=category.source_classification_id,
                    current_page=page_number,
                    total_pages=int(args.max_pages),
                    job_ids=batch_result.job_ids_seen,
                    raw_job_ids=batch_result.raw_job_ids_seen,
                    listings_staged=batch_result.rows_staged,
                    jobs_skipped_existing=batch_result.skipped_existing,
                    elapsed_ms=max(
                        int((time.perf_counter() - page_started_at) * 1000),
                        0,
                    ),
                    cumulative_pages=totals["pages_processed"],
                    cumulative_job_ids=totals["job_ids_collected"],
                    cumulative_raw_job_ids=totals["raw_job_ids_collected"],
                    cumulative_listings_staged=totals["listings_staged"],
                    cumulative_skipped=totals["jobs_skipped_existing"],
                )
            )
            if category_finished:
                break

    requested_listing_concurrency = (
        clamp_worker_count(getattr(args, "listing_concurrency", None), default=1)
        if isinstance(browser_scraper, CTGoodJobsBrowserPageScraper)
        else 1
    )
    effective_listing_concurrency = (
        min(requested_listing_concurrency, len(pending_categories))
        if len(pending_categories) > 1
        else 1
    )
    args._effective_listing_concurrency = effective_listing_concurrency

    if effective_listing_concurrency <= 1:
        for category_id in pending_categories:
            await _scrape_one_category(
                category_id,
                active_scraper=browser_scraper,
                active_token=cancellation_token,
                worker_index=1,
            )
    else:
        if args.resume_strategy == RESUME_STRATEGY_REUSE_OPEN_BROWSER:
            base_profile = str(
                getattr(args, "manual_action_browser_profile_path", "")
                or derive_source_browser_profile_path(
                    CTGOODJOBS_SOURCE_SITE,
                    settings.jobsdb_headed_browser_user_data_dir,
                )
                or ""
            )
            live_profiles = await run_worker_io(
                discover_reusable_worker_profiles,
                base_profile,
                requested_workers=effective_listing_concurrency,
            )
            worker_slots: list[tuple[int, str | None]] = (
                [(idx, prof) for idx, prof in enumerate(live_profiles, start=1)]
                if live_profiles
                else [(1, base_profile)]
            )
        else:
            worker_slots = [
                (idx, None) for idx in range(1, effective_listing_concurrency + 1)
            ]

        logger.info(
            "Starting isolated CTGoodJobs listing worker pool crawl_job_id=%s workers=%s categories=%s",
            args.crawl_job_id,
            len(worker_slots),
            len(pending_categories),
        )
        coordinator = IsolatedWorkerPoolCoordinator()
        category_queue: asyncio.Queue[str] = asyncio.Queue()
        for cat_id in pending_categories:
            category_queue.put_nowait(cat_id)

        async def _ct_listing_worker(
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
            try:
                if worker_idx == 1:
                    orig_token = browser_scraper.cancellation_token
                    browser_scraper.cancellation_token = worker_token
                    try:
                        while not coordinator.should_stop():
                            try:
                                cat_id = category_queue.get_nowait()
                            except asyncio.QueueEmpty:
                                return
                            await _scrape_one_category(
                                cat_id,
                                active_scraper=browser_scraper,
                                active_token=worker_token,
                                worker_index=worker_idx,
                            )
                    finally:
                        browser_scraper.cancellation_token = orig_token
                else:
                    if category_queue.empty() or coordinator.should_stop():
                        return
                    async with (
                        get_browser_worker_budget_coordinator().acquire_slot(
                            source_site=CTGOODJOBS_SOURCE_SITE,
                            crawl_job_id=getattr(args, "crawl_job_id", None),
                            worker_index=worker_idx,
                            cancellation_token=worker_token,
                            coordinator=coordinator,
                            stop_waiting_if=category_queue.empty,
                        ),
                        await run_worker_io(
                            _build_ctgoodjobs_worker_scraper,
                            args,
                            worker_index=worker_idx,
                            override_profile_path=override_profile,
                            cancellation_token=worker_token,
                            crawl_runtime=crawl_runtime,
                            include_listing_pacing=True,
                            include_detail_pacing=False,
                        ) as worker_scraper,
                    ):
                        while not coordinator.should_stop():
                            try:
                                cat_id = category_queue.get_nowait()
                            except asyncio.QueueEmpty:
                                return
                            await _scrape_one_category(
                                cat_id,
                                active_scraper=worker_scraper,
                                active_token=worker_token,
                                worker_index=worker_idx,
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

        await coordinator.run_slots(_ct_listing_worker, worker_slots)
        if coordinator.cancelled:
            raise CrawlCancellationRequested()
        if coordinator.first_manual_action is not None:
            raise coordinator.first_manual_action
        if coordinator.first_unexpected_error is not None:
            raise coordinator.first_unexpected_error

    await run_worker_io(
        crawl_runtime.write_progress_event,
        crawl_job_id=args.crawl_job_id,
        event_type="listing_completed",
        emitted_by="ctgoodjobs-crawl",
        payload={
            "phase": 1,
            "pages_processed": totals["pages_processed"],
            "job_ids_collected": totals["job_ids_collected"],
            "raw_job_ids_collected": totals["raw_job_ids_collected"],
            "listings_staged": totals["listings_staged"],
            "jobs_skipped_existing": totals["jobs_skipped_existing"],
            "detail_target_rows": (
                0
                if getattr(args, "listing_runtime_plan", None) is not None
                else totals["listings_staged"]
            ),
            "message": (
                "Listing phase completed."
                if getattr(args, "listing_runtime_plan", None) is not None
                else "Listing phase completed; detail phase will continue."
            ),
        },
    )
    return totals


async def _run_listing_phase(
    args,
    crawl_runtime: CrawlJobRuntime,
    browser_scraper,
) -> dict[str, int]:
    totals = {
        "pages_processed": 0,
        "job_ids_collected": 0,
        "raw_job_ids_collected": 0,
        "listings_staged": 0,
        "jobs_skipped_existing": 0,
    }
    current_page_context: dict[str, Any] = {}
    phase_started_at = time.perf_counter()
    outcome = "completed"
    try:
        return await _run_listing_phase_impl(
            args,
            crawl_runtime,
            browser_scraper,
            totals=totals,
            current_page_context=current_page_context,
        )
    except ManualActionRequiredError as exc:
        outcome = "manual_action_required"
        logger.warning(
            build_scrape_log_event(
                "SCRAPE_LISTING_MANUAL_ACTION",
                source=CTGOODJOBS_SOURCE_SITE,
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
        outcome = "failed"
        logger.warning(
            build_scrape_log_event(
                "SCRAPE_LISTING_PAGE_FAIL",
                source=CTGOODJOBS_SOURCE_SITE,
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
                source=CTGOODJOBS_SOURCE_SITE,
                crawl_job_id=args.crawl_job_id,
                crawl_phase="listing",
                crawl_mode=args.crawl_mode,
                outcome=outcome,
                elapsed_ms=max(
                    int((time.perf_counter() - phase_started_at) * 1000),
                    0,
                ),
                pages_processed=totals["pages_processed"],
                job_ids_collected=totals["job_ids_collected"],
                raw_job_ids_collected=totals["raw_job_ids_collected"],
                listings_staged=totals["listings_staged"],
                jobs_skipped_existing=totals["jobs_skipped_existing"],
            )
        )


async def _run_detail_phase(
    args,
    crawl_runtime: CrawlJobRuntime,
    browser_scraper,
    *,
    source_listing_crawl_job_id: str | None,
    detail_scope: str,
) -> dict[str, int]:
    cancellation_token = resolve_cancellation_token(args)
    phase_started_at = time.perf_counter()
    try:
        detail_targets = await run_worker_io(
            crawl_runtime.load_detail_targets,
            source_site=CTGOODJOBS_SOURCE_SITE,
            request_payload=_build_detail_request_payload(
                args,
                source_listing_crawl_job_id=source_listing_crawl_job_id,
            ),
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
                source=CTGOODJOBS_SOURCE_SITE,
                crawl_job_id=args.crawl_job_id,
                crawl_phase="detail",
                crawl_mode=args.crawl_mode,
                source_listing_crawl_job_id=source_listing_crawl_job_id,
                detail_scope=detail_scope,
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
            source=CTGOODJOBS_SOURCE_SITE,
            crawl_job_id=args.crawl_job_id,
            crawl_phase="detail",
            crawl_mode=args.crawl_mode,
            source_listing_crawl_job_id=source_listing_crawl_job_id,
            detail_scope=detail_scope,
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
    last_content_anomaly_reason: str | None = None

    def log_detail_done(outcome: str) -> None:
        logger.info(
            build_scrape_log_event(
                "SCRAPE_DETAIL_DONE",
                source=CTGOODJOBS_SOURCE_SITE,
                crawl_job_id=args.crawl_job_id,
                crawl_phase="detail",
                crawl_mode=args.crawl_mode,
                source_listing_crawl_job_id=source_listing_crawl_job_id,
                detail_scope=detail_scope,
                outcome=outcome,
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
                    + counts["terminal_unavailable"]
                    + counts["manual_action_required"]
                ),
                succeeded=counts["completed"],
                failed=counts["failed"],
                terminal_unavailable=counts["terminal_unavailable"],
                manual_action_required=counts["manual_action_required"],
                saved=counts["completed"],
            )
        )

    async def record_failure(*, exc: Exception, index: int, target, item_started_at: float) -> None:
        await run_worker_io(
            crawl_runtime.mark_detail_failed,
            listing_ids=_detail_target_listing_ids(target),
            detail_crawl_job_id=args.crawl_job_id,
            error_message=str(exc),
        )
        counts["failed"] += 1
        logger.warning(
            build_scrape_log_event(
                "SCRAPE_DETAIL_ITEM_FAIL",
                source=CTGOODJOBS_SOURCE_SITE,
                crawl_job_id=args.crawl_job_id,
                crawl_phase="detail",
                crawl_mode=args.crawl_mode,
                source_listing_crawl_job_id=source_listing_crawl_job_id,
                detail_index=index,
                detail_total=detail_targets.target_rows,
                source_job_id=target["source_job_id"],
                error_type=type(exc).__name__,
                anomaly_reason=(
                    exc.reason if isinstance(exc, InvalidIngestPayloadError) else None
                ),
                elapsed_ms=max(int((time.perf_counter() - item_started_at) * 1000), 0),
                outcome="failed",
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

    async def pause_for_manual_action(
        *,
        exc: ManualActionRequiredError,
        index: int,
        target,
        item_started_at: float,
    ) -> dict[str, int]:
        await run_worker_io(
            crawl_runtime.mark_detail_manual_action_required,
            listing_ids=_detail_target_listing_ids(target),
            detail_crawl_job_id=args.crawl_job_id,
            error_message=exc.message,
        )
        logger.warning(
            build_scrape_log_event(
                "SCRAPE_DETAIL_ITEM_MANUAL_ACTION",
                source=CTGOODJOBS_SOURCE_SITE,
                crawl_job_id=args.crawl_job_id,
                crawl_phase="detail",
                crawl_mode=args.crawl_mode,
                source_listing_crawl_job_id=source_listing_crawl_job_id,
                detail_index=index,
                detail_total=detail_targets.target_rows,
                source_job_id=target["source_job_id"],
                stage=exc.stage,
                blocked_url=exc.blocked_url,
                classification=exc.classification,
                code=exc.code,
                reason=exc.evidence.get("reason"),
                consecutive_count=exc.evidence.get("consecutive_count"),
                elapsed_ms=max(int((time.perf_counter() - item_started_at) * 1000), 0),
                outcome="manual_action_required",
                cumulative_processed=(
                    counts["completed"]
                    + counts["failed"]
                    + counts["terminal_unavailable"]
                    + 1
                ),
                cumulative_succeeded=counts["completed"],
                cumulative_failed=counts["failed"],
                cumulative_terminal_unavailable=counts["terminal_unavailable"],
                cumulative_manual_action=1,
                cumulative_saved=counts["completed"],
            )
        )
        await run_worker_io(
            crawl_runtime.mark_manual_action_required,
            crawl_job_id=args.crawl_job_id,
            source_site=CTGOODJOBS_SOURCE_SITE,
            request_payload=_build_detail_request_payload(
                args,
                source_listing_crawl_job_id=source_listing_crawl_job_id,
            ),
            payload=_build_manual_action_payload(
                args,
                exc,
                crawl_phase="detail",
                source_listing_crawl_job_id=source_listing_crawl_job_id,
            ),
            error_message=exc.message,
        )
        counts["manual_action_required"] = 1
        log_detail_done("manual_action_required")
        return counts

    if detail_targets.target_rows == 0:
        logger.warning(
            build_scrape_log_event(
                "SCRAPE_DETAIL_TARGETS_EMPTY",
                source=CTGOODJOBS_SOURCE_SITE,
                crawl_job_id=args.crawl_job_id,
                source_listing_crawl_job_id=source_listing_crawl_job_id,
                detail_scope=detail_scope,
                categories=",".join(str(category_id) for category_id in args.category_ids),
                detail_statuses=",".join(str(status) for status in args.detail_statuses),
                detail_limit=args.detail_limit,
            )
        )
        log_detail_done("empty")
        return counts
    detail_runtime_plan: DetailRuntimePlan | None = getattr(
        args,
        "detail_runtime_plan",
        None,
    )
    category_lookup = (
        _categories_by_id() if detail_runtime_plan is None else {}
    )

    progress_counter = 0
    meilisearch_sync_buffer = BatchedMeilisearchSyncBuffer(
        batch_size=DEFAULT_BULK_MEILISEARCH_BATCH_SIZE,
    )

    async def _process_one_ct_detail(
        *,
        active_scraper: Any,
        active_token: Any,
        index: int,
        target: dict[str, Any],
        worker_index: int = 1,
    ) -> tuple[str, ManualActionRequiredError | None, float]:
        nonlocal last_content_anomaly_reason, progress_counter
        await run_worker_io(active_token.raise_if_cancelled)
        item_started_at = time.perf_counter()
        logger.info(
            build_scrape_log_event(
                "SCRAPE_DETAIL_ITEM_START",
                source=CTGOODJOBS_SOURCE_SITE,
                crawl_job_id=args.crawl_job_id,
                crawl_phase="detail",
                crawl_mode=args.crawl_mode,
                source_listing_crawl_job_id=source_listing_crawl_job_id,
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
        listing_payload = dict(target.get("listing_payload") or {})
        category_id = str(
            target.get("source_classification_id")
            or listing_payload.get("source_classification_id")
            or ""
        ).strip()
        try:
            if detail_runtime_plan is None:
                category = _resolve_category(category_lookup, category_id)
            else:
                category = _PublishedCTGoodJobsCategory(
                    source_classification_id=category_id,
                    ctgoodjobs_id="",
                    name=str(
                        target.get("source_classification_name")
                        or listing_payload.get("source_classification_name")
                        or category_id
                    ),
                    slug=str(
                        listing_payload.get("source_classification_slug") or ""
                    ),
                    url=str(target.get("source_url") or ""),
                )
            await run_worker_io(active_token.raise_if_cancelled)
            html = await active_scraper.fetch_page_html(
                target["source_url"],
                stage="detail_page",
                referer=target["source_url"],
            )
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
            return ("manual_action", exc, item_started_at)
        except VacancyRedirectError as exc:
            last_content_anomaly_reason = None
            await record_failure(
                exc=InvalidIngestPayloadError("listing_identity_mismatch", str(exc)),
                index=index, target=target, item_started_at=item_started_at,
            )
        except CTGoodJobsTerminalUnavailableError as exc:
            last_content_anomaly_reason = None
            await run_worker_io(
                crawl_runtime.mark_detail_terminal_unavailable,
                listing_ids=listing_ids,
                detail_crawl_job_id=args.crawl_job_id,
                error_message=str(exc),
            )
            counts["terminal_unavailable"] += 1
            logger.warning(
                build_scrape_log_event(
                    "SCRAPE_DETAIL_ITEM_FAIL",
                    source=CTGOODJOBS_SOURCE_SITE,
                    crawl_job_id=args.crawl_job_id,
                    crawl_phase="detail",
                    crawl_mode=args.crawl_mode,
                    source_listing_crawl_job_id=source_listing_crawl_job_id,
                    detail_index=index,
                    detail_total=detail_targets.target_rows,
                    source_job_id=target["source_job_id"],
                    worker_index=worker_index,
                    classification="terminal_unavailable",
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
            last_content_anomaly_reason = None
            await record_failure(
                exc=exc,
                index=index,
                target=target,
                item_started_at=item_started_at,
            )
            raise
        else:
            # Graceful save: HTML already fetched -> finish parse + DB save even on Stop-All.
            try:
                take_document = getattr(active_scraper, "take_detail_document", None)
                detail_job = parse_detail_page(
                    take_document(html) if callable(take_document) else html,
                    source_classification_id=category.source_classification_id,
                    source_classification_name=category.name,
                    source_classification_slug=category.slug,
                    url=target["source_url"],
                )
                if "posting_identity_mismatch" in (detail_job.get("errors") or ()) or (
                    detail_job.get("job_id") and str(detail_job["job_id"]) != str(target["source_job_id"])
                ):
                    raise InvalidIngestPayloadError(
                        "listing_identity_mismatch", "CTgoodjobs detail identity differs from requested vacancy"
                    )
                merged = merge_ctgoodjobs_job(
                    category={
                        "source_classification_id": category.source_classification_id,
                        "name": category.name,
                        "slug": category.slug,
                    },
                    list_job=listing_payload,
                    detail_job=detail_job,
                )
                canonical = build_ctgoodjobs_canonical_job(merged).to_dict()

                async def save_and_complete():
                    saved_job_id = await _persist_ctgoodjobs_job(
                        canonical_job=canonical,
                        sync_meilisearch=False,
                        publication=DetailPublication(
                            runtime=crawl_runtime, listing_ids=listing_ids,
                            detail_crawl_job_id=args.crawl_job_id, detail_payload=canonical["raw_data"],
                        ),
                    )
                    await run_worker_io(meilisearch_sync_buffer.add, saved_job_id)
                    return saved_job_id

                saved_job_id = await await_owned(asyncio.create_task(save_and_complete()))
                counts["completed"] += 1
                last_content_anomaly_reason = None
                logger.info(
                    build_scrape_log_event(
                        "SCRAPE_DETAIL_ITEM_OK",
                        source=CTGOODJOBS_SOURCE_SITE,
                        crawl_job_id=args.crawl_job_id,
                        crawl_phase="detail",
                        crawl_mode=args.crawl_mode,
                        source_listing_crawl_job_id=source_listing_crawl_job_id,
                        detail_index=index,
                        detail_total=detail_targets.target_rows,
                        source_job_id=target["source_job_id"],
                        worker_index=worker_index,
                        published_job_id=saved_job_id,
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
            except InvalidIngestPayloadError as exc:
                if (
                    exc.reason in CONTENT_ANOMALY_REASONS
                    and last_content_anomaly_reason == exc.reason
                ):
                    manual_exc = build_session_recovery_manual_action(
                        source_site=CTGOODJOBS_SOURCE_SITE,
                        stage="detail_page",
                        blocked_url=target["source_url"],
                        referer=target["source_url"],
                        classification="content_anomaly",
                        evidence={"reason": exc.reason, "consecutive_count": 2},
                    )
                    return ("manual_action", manual_exc, item_started_at)
                last_content_anomaly_reason = (
                    exc.reason if exc.reason in CONTENT_ANOMALY_REASONS else None
                )
                await record_failure(
                    exc=exc,
                    index=index,
                    target=target,
                    item_started_at=item_started_at,
                )
            except DetailPersistenceError as exc:
                last_content_anomaly_reason = None
                await record_failure(
                    exc=exc,
                    index=index,
                    target=target,
                    item_started_at=item_started_at,
                )
                raise
            except Exception as exc:
                last_content_anomaly_reason = None
                await record_failure(
                    exc=exc,
                    index=index,
                    target=target,
                    item_started_at=item_started_at,
                )
                raise

        progress_counter += 1
        await run_worker_io(
            crawl_runtime.write_progress_event,
            crawl_job_id=args.crawl_job_id,
            event_type="crawl.detail_progress",
            emitted_by="ctgoodjobs-crawl",
            payload={
                "phase": 2,
                "detail_ok": counts["completed"],
                "detail_fail": counts["failed"],
                "detail_unavailable": counts["terminal_unavailable"],
                "detail_manual_action": counts["manual_action_required"],
                "detail_total": counts["target_rows"],
                "detail_index": progress_counter,
                "detail_selected_rows": counts["selected_rows"],
                "detail_skipped_existing_rows": counts["skipped_existing_rows"],
                "detail_target_rows": counts["target_rows"],
            },
        )
        return ("ok", None, item_started_at)

    requested_detail_concurrency = (
        clamp_worker_count(getattr(args, "detail_concurrency", 1), default=1)
        if isinstance(browser_scraper, CTGoodJobsBrowserPageScraper)
        else 1
    )
    effective_detail_concurrency = min(
        requested_detail_concurrency,
        len(detail_targets.targets),
    )

    try:
        if effective_detail_concurrency <= 1:
            for index, target in enumerate(detail_targets.targets, start=1):
                status, manual_exc, started = await _process_one_ct_detail(
                    active_scraper=browser_scraper,
                    active_token=cancellation_token,
                    index=index,
                    target=target,
                    worker_index=1,
                )
                if status == "manual_action" and manual_exc is not None:
                    return await pause_for_manual_action(
                        exc=manual_exc,
                        index=index,
                        target=target,
                        item_started_at=started,
                    )
        else:
            if args.resume_strategy == RESUME_STRATEGY_REUSE_OPEN_BROWSER:
                base_profile = str(
                    getattr(args, "manual_action_browser_profile_path", "")
                    or derive_source_browser_profile_path(
                        CTGOODJOBS_SOURCE_SITE,
                        settings.jobsdb_headed_browser_user_data_dir,
                    )
                    or ""
                )
                live_profiles = await run_worker_io(
                    discover_reusable_worker_profiles,
                    base_profile,
                    requested_workers=effective_detail_concurrency,
                )
                worker_slots: list[tuple[int, str | None]] = (
                    [(idx, prof) for idx, prof in enumerate(live_profiles, start=1)]
                    if live_profiles
                    else [(1, base_profile)]
                )
            else:
                worker_slots = [
                    (idx, None) for idx in range(1, effective_detail_concurrency + 1)
                ]

            logger.info(
                "Starting isolated CTGoodJobs detail worker pool crawl_job_id=%s workers=%s targets=%s",
                args.crawl_job_id,
                len(worker_slots),
                len(detail_targets.targets),
            )
            coordinator = IsolatedWorkerPoolCoordinator()
            work_queue: asyncio.Queue[tuple[int, dict[str, Any]]] = asyncio.Queue()
            for index, target in enumerate(detail_targets.targets, start=1):
                work_queue.put_nowait((index, target))

            first_manual_pause_context: dict[str, Any] = {}

            async def _ct_detail_worker(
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
                try:
                    if worker_idx == 1:
                        orig_token = browser_scraper.cancellation_token
                        browser_scraper.cancellation_token = worker_token
                        orig_pacing = browser_scraper.detail_pacing_controller
                        if orig_pacing is not None:
                            orig_pacing.cancellation_token = worker_token
                        try:
                            while not coordinator.should_stop():
                                try:
                                    idx, tgt = work_queue.get_nowait()
                                except asyncio.QueueEmpty:
                                    return
                                status, manual_exc, started = await _process_one_ct_detail(
                                    active_scraper=browser_scraper,
                                    active_token=worker_token,
                                    index=idx,
                                    target=tgt,
                                    worker_index=worker_idx,
                                )
                                if status == "manual_action" and manual_exc is not None:
                                    if not first_manual_pause_context:
                                        first_manual_pause_context.update(
                                            {
                                                "exc": manual_exc,
                                                "index": idx,
                                                "target": tgt,
                                                "item_started_at": started,
                                            }
                                        )
                                    coordinator.signal_manual_action(manual_exc)
                                    return
                        finally:
                            browser_scraper.cancellation_token = orig_token
                            if orig_pacing is not None:
                                orig_pacing.cancellation_token = orig_token
                    else:
                        if work_queue.empty() or coordinator.should_stop():
                            return
                        async with (
                            get_browser_worker_budget_coordinator().acquire_slot(
                                source_site=CTGOODJOBS_SOURCE_SITE,
                                crawl_job_id=getattr(args, "crawl_job_id", None),
                                worker_index=worker_idx,
                                cancellation_token=worker_token,
                                coordinator=coordinator,
                                stop_waiting_if=work_queue.empty,
                            ),
                            await run_worker_io(
                                _build_ctgoodjobs_worker_scraper,
                                args,
                                worker_index=worker_idx,
                                override_profile_path=override_profile,
                                cancellation_token=worker_token,
                                crawl_runtime=crawl_runtime,
                                include_listing_pacing=False,
                                include_detail_pacing=True,
                            ) as worker_scraper,
                        ):
                            while not coordinator.should_stop():
                                try:
                                    idx, tgt = work_queue.get_nowait()
                                except asyncio.QueueEmpty:
                                    return
                                status, manual_exc, started = await _process_one_ct_detail(
                                    active_scraper=worker_scraper,
                                    active_token=worker_token,
                                    index=idx,
                                    target=tgt,
                                    worker_index=worker_idx,
                                )
                                if status == "manual_action" and manual_exc is not None:
                                    if not first_manual_pause_context:
                                        first_manual_pause_context.update(
                                            {
                                                "exc": manual_exc,
                                                "index": idx,
                                                "target": tgt,
                                                "item_started_at": started,
                                            }
                                        )
                                    coordinator.signal_manual_action(manual_exc)
                                    return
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

            await coordinator.run_slots(_ct_detail_worker, worker_slots)
            if coordinator.cancelled:
                raise CrawlCancellationRequested()
            if first_manual_pause_context:
                return await pause_for_manual_action(**first_manual_pause_context)
            if coordinator.first_manual_action is not None:
                raise coordinator.first_manual_action
            if coordinator.first_unexpected_error is not None:
                raise coordinator.first_unexpected_error

        log_detail_done("completed")
        return counts
    finally:
        await run_worker_io(meilisearch_sync_buffer.flush)


def _acknowledge_cancelled_best_effort(args) -> None:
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
            emitted_by="ctgoodjobs-crawl",
        )
    except Exception:
        logger.warning(
            "Unable to acknowledge cancellation for CTGoodJobs crawl_job_id=%s",
            crawl_job_id,
            exc_info=True,
        )


async def main(argv: Sequence[str] | None = None) -> int:
    args = _build_argument_parser().parse_args(list(argv) if argv is not None else None)
    args.category_ids = _parse_category_ids(args.category_ids)
    args.detail_statuses = _parse_detail_statuses(args.detail_statuses)
    requested_crawl_job_id = str(args.crawl_job_id or "").strip()
    args.crawl_job_id = requested_crawl_job_id or str(uuid4())
    startup = await run_worker_io(
        _load_runtime_input,
        args.crawl_job_id,
        allow_missing=not requested_crawl_job_id,
    )
    _apply_request_payload_defaults(args, startup.request_payload)
    _apply_listing_runtime_plan(args, startup.listing_runtime_plan)
    _apply_detail_runtime_plan(args, startup.detail_runtime_plan)
    args.cancellation_token = CrawlCancellationToken(
        crawl_job_id=args.crawl_job_id,
        execution_generation=args.execution_generation or None,
    )
    if str(startup.source_site).strip().lower() != CTGOODJOBS_SOURCE_SITE:
        logger.warning(
            "CTGoodJobs executor received source_site=%s; continuing with ctgoodjobs runtime",
            startup.source_site,
        )
    logger.info(
        build_scrape_log_event(
            "SCRAPE_EXECUTOR_START",
            source=CTGOODJOBS_SOURCE_SITE,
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
        await run_worker_io(_acknowledge_cancelled_best_effort, args)
        logger.info(
            build_scrape_log_event(
                "SCRAPE_EXECUTOR_CANCELLED",
                source=CTGOODJOBS_SOURCE_SITE,
                crawl_job_id=args.crawl_job_id,
                crawl_phase=args.crawl_phase,
                crawl_mode=args.crawl_mode,
            )
        )
        return 0
    await run_worker_io(
        crawl_runtime.mark_started,
        crawl_job_id=args.crawl_job_id,
        source_site=CTGOODJOBS_SOURCE_SITE,
        payload=(
            _build_browser_request_payload(args)
            if args.crawl_phase == "listing"
            else {
                "crawl_phase": args.crawl_phase,
                "crawl_mode": args.crawl_mode,
                "category_ids": list(args.category_ids),
            }
        ),
    )

    listing_summary = {
        "pages_processed": 0,
        "job_ids_collected": 0,
        "raw_job_ids_collected": 0,
        "listings_staged": 0,
        "jobs_skipped_existing": 0,
    }
    source_listing_crawl_job_id, detail_scope = _resolve_detail_scope(
        args,
        listing_phase_completed=False,
    )
    active_phase = "listing" if args.crawl_phase in {"listing", "full"} else "detail"

    try:
        await run_worker_io(args.cancellation_token.raise_if_cancelled)
        detail_pacing_controller = await run_worker_io(
            build_detail_pacing_controller,
            request_payload={"detail_pacing": getattr(args, "detail_pacing", None)},
            crawl_job_id=args.crawl_job_id,
            crawl_runtime=crawl_runtime,
            cancellation_owner=args,
        )
        if args.crawl_phase in {"full", "listing"}:
            args.listing_pacing, args.listing_concurrency = await run_worker_io(
                resolve_listing_worker_settings,
                CTGOODJOBS_SOURCE_SITE,
                pacing_payload=getattr(args, "listing_pacing", None),
                concurrency=getattr(args, "listing_concurrency", None),
                crawl_job_id=args.crawl_job_id,
                session_factory=SessionLocal,
            )
        listing_pacing_controller = (
            await run_worker_io(
                build_listing_pacing_controller,
                source_site=CTGOODJOBS_SOURCE_SITE,
                pacing_payload=getattr(args, "listing_pacing", None),
                cancellation_owner=args,
            )
            if args.crawl_phase in {"full", "listing"} and args.listing_pacing is not None
            else None
        )
        async with (
            get_browser_worker_budget_coordinator().acquire_slot(
                source_site=CTGOODJOBS_SOURCE_SITE,
                crawl_job_id=args.crawl_job_id,
                worker_index=1,
                cancellation_token=args.cancellation_token,
            ),
            CTGoodJobsBrowserPageScraper(
                request_payload=_build_browser_request_payload(args),
                browser_channel=(
                    getattr(args, "manual_action_browser_channel", "") or None
                ),
                user_data_dir=(
                    getattr(args, "manual_action_browser_profile_path", "") or None
                ),
                cancellation_token=args.cancellation_token,
                detail_pacing_controller=detail_pacing_controller,
                listing_pacing_controller=listing_pacing_controller,
                lightweight_page_mode=bool(getattr(args, "lightweight_page_mode", False)),
            ) as browser_scraper,
        ):
            if args.crawl_phase in {"full", "listing"}:
                listing_summary = await _run_listing_phase(args, crawl_runtime, browser_scraper)
                source_listing_crawl_job_id, detail_scope = _resolve_detail_scope(
                    args,
                    listing_phase_completed=True,
                )

            detail_summary = {
                "selected_rows": 0,
                "skipped_existing_rows": 0,
                "target_rows": 0,
                "completed": 0,
                "failed": 0,
                "manual_action_required": 0,
            }
            if args.crawl_phase in {"full", "detail"}:
                active_phase = "detail"
                logger.info(
                    build_scrape_log_event(
                        "SCRAPE_DETAIL_SCOPE_RESOLVED",
                        source=CTGOODJOBS_SOURCE_SITE,
                        crawl_job_id=args.crawl_job_id,
                        source_listing_crawl_job_id=source_listing_crawl_job_id,
                        detail_scope=detail_scope,
                        categories=",".join(str(category_id) for category_id in args.category_ids),
                        detail_statuses=",".join(str(status) for status in args.detail_statuses),
                        detail_limit=args.detail_limit,
                    )
                )
                detail_summary = await _run_detail_phase(
                    args,
                    crawl_runtime,
                    browser_scraper,
                    source_listing_crawl_job_id=source_listing_crawl_job_id,
                    detail_scope=detail_scope,
                )
                if detail_summary.get("manual_action_required"):
                    logger.warning(
                        build_scrape_log_event(
                            "SCRAPE_EXECUTOR_MANUAL_ACTION",
                            source=CTGOODJOBS_SOURCE_SITE,
                            crawl_job_id=args.crawl_job_id,
                            crawl_phase="detail",
                            crawl_mode=args.crawl_mode,
                            source_listing_crawl_job_id=(
                                source_listing_crawl_job_id
                            ),
                        )
                    )
                    return 1

            await run_worker_io(
                crawl_runtime.mark_completed,
                crawl_job_id=args.crawl_job_id,
                source_site=CTGOODJOBS_SOURCE_SITE,
                payload=(
                    _build_browser_request_payload(args)
                    if args.crawl_phase == "listing"
                    else {
                        "crawl_phase": args.crawl_phase,
                        "crawl_mode": args.crawl_mode,
                        "category_ids": list(args.category_ids),
                    }
                ),
                metrics={
                    "pages_processed": listing_summary["pages_processed"],
                    "job_ids_collected": listing_summary["job_ids_collected"],
                    "raw_job_ids_collected": listing_summary["raw_job_ids_collected"],
                    "listings_staged": listing_summary["listings_staged"],
                    "jobs_skipped_existing": listing_summary["jobs_skipped_existing"],
                    "detail_selected_rows": detail_summary["selected_rows"],
                    "detail_skipped_existing_rows": detail_summary["skipped_existing_rows"],
                    "detail_target_rows": detail_summary["target_rows"],
                    "detail_completed": detail_summary["completed"],
                    "detail_failed": detail_summary["failed"],
                    "items_emitted": detail_summary["completed"],
                    "jobs_saved": detail_summary["completed"],
                },
            )
            logger.info(
                build_scrape_log_event(
                    "SCRAPE_EXECUTOR_DONE",
                    source=CTGOODJOBS_SOURCE_SITE,
                    crawl_job_id=args.crawl_job_id,
                    crawl_phase=args.crawl_phase,
                    crawl_mode=args.crawl_mode,
                    job_ids_collected=listing_summary["job_ids_collected"],
                    raw_job_ids_collected=listing_summary["raw_job_ids_collected"],
                    listings_staged=listing_summary["listings_staged"],
                    detail_target_rows=detail_summary["target_rows"],
                    detail_completed=detail_summary["completed"],
                    detail_failed=detail_summary["failed"],
                )
            )
            return 0
    except CrawlCancellationRequested:
        await run_worker_io(_acknowledge_cancelled_best_effort, args)
        logger.info(
            build_scrape_log_event(
                "SCRAPE_EXECUTOR_CANCELLED",
                source=CTGOODJOBS_SOURCE_SITE,
                crawl_job_id=args.crawl_job_id,
                crawl_phase=args.crawl_phase,
                crawl_mode=args.crawl_mode,
            )
        )
        return 0
    except ManualActionRequiredError as exc:
        resume_crawl_phase = "detail" if args.crawl_phase == "detail" else "listing"
        resume_source_listing_crawl_job_id = source_listing_crawl_job_id
        if resume_crawl_phase == "listing":
            resume_source_listing_crawl_job_id = str(args.crawl_job_id)
        logger.warning(
            build_scrape_log_event(
                "SCRAPE_EXECUTOR_MANUAL_ACTION",
                source=CTGOODJOBS_SOURCE_SITE,
                crawl_job_id=args.crawl_job_id,
                crawl_phase=resume_crawl_phase,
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
            source_site=CTGOODJOBS_SOURCE_SITE,
            request_payload=_build_browser_request_payload(args),
            payload=_build_manual_action_payload(
                args,
                exc,
                crawl_phase=resume_crawl_phase,
                source_listing_crawl_job_id=resume_source_listing_crawl_job_id,
            ),
            error_message=exc.message,
        )
        return 1
    except Exception as exc:
        logger.exception(
            build_scrape_log_event(
                "SCRAPE_EXECUTOR_FAIL",
                source=CTGOODJOBS_SOURCE_SITE,
                crawl_job_id=args.crawl_job_id,
                crawl_phase=args.crawl_phase,
                crawl_mode=args.crawl_mode,
                error_type=type(exc).__name__,
            )
        )
        failure_payload = (
            _build_browser_request_payload(args)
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
                source_site=CTGOODJOBS_SOURCE_SITE,
                error_message=str(exc),
                payload=failure_payload,
            )
        else:
            await run_worker_io(
                crawl_runtime.mark_failed,
                crawl_job_id=args.crawl_job_id,
                source_site=CTGOODJOBS_SOURCE_SITE,
                error_message=str(exc),
                payload=failure_payload,
            )
        return 1


if __name__ == "__main__":
    with measure_crawl_subprocess(sys.argv[1:]):
        exit_code = asyncio.run(main())
    raise SystemExit(exit_code)
