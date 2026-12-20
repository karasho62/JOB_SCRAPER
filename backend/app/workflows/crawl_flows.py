"""Prefect 3 crawl execution flows and tasks honoring ADR-0010 authority."""

from __future__ import annotations

import asyncio
import inspect
import logging
import os
import subprocess
import sys
from collections.abc import Callable, Coroutine, Mapping
from datetime import datetime
from pathlib import Path
from typing import Any
from uuid import UUID

from prefect import flow, pause_flow_run, task
from prefect.cache_policies import NO_CACHE
from prefect.context import FlowRunContext

from app.utils.run_metrics import measure_run
from app.services.source_verification import PAUSED, pause_sibling, worker_status
from app.config import settings
from app.crawl_cancellation import (
    CANCELLATION_PROTECTED_STATUSES,
    PREFECT_CRAWL_OWNER_ENV,
    TERMINAL_CRAWL_JOB_STATUSES,
    CrawlOwnerChanged,
    crawl_flow_owner,
    expected_flow_owner,
    require_flow_owner,
)
from app.crawl_control.dispatch_plan_service import DispatchPlanService
from app.crawl_control.runtime_authority import load_worker_startup_input
from app.crawl_modes import normalize_source_site
from app.database import SessionLocal
from app.models.crawl_job import CrawlJob
from app.repositories.crawl_job_repository import CrawlJobRepository
from app.scraper.browser_worker_budget import BROWSER_LEASE_OWNER_ENV, browser_worker_scope
from app.scraper.request_errors import crawl_error_message
from app.scraper.manual_action import (
    SOURCE_BROWSER_PROFILE_DIR_NAMES,
    ManualActionRequiredError,
    derive_source_browser_profile_path,
)
from app.sources.registry import is_generic_source
from app.search.meilisearch_service import (
    sync_job_id_best_effort,
    sync_job_ids_best_effort,
)
from app.services.crawl_job_cancellation_service import CrawlJobCancellationService
from app.utils.time import utc_now
from app.workflows.ingest_service import JobIngestService

logger = logging.getLogger(__name__)

MAX_MANUAL_ACTION_PAUSES = 50

SOURCE_RUNNER_SCRIPTS: dict[str, str] = {
    "offertoday": "offertoday_standalone_crawl.py",
    "jobsdb": "jobsdb_standalone_crawl.py",
    "jobstreet_sg": "jobsdb_standalone_crawl.py",
    "ctgoodjobs": "ctgoodjobs_standalone_crawl.py",
}


def _resolve_script_path(script_name: str) -> str:
    return str(Path(__file__).resolve().parents[2] / "scripts" / script_name)


def _execute_source_crawl_script(
    *,
    source_site: str,
    crawl_job_id: str,
    lease_owner: str | None = None,
    flow_run_id: str | None = None,
) -> dict[str, Any]:
    normalized_source = normalize_source_site(source_site)
    script_name = SOURCE_RUNNER_SCRIPTS.get(normalized_source)
    if not script_name:
        raise ValueError(f"Unsupported crawl source_site for Prefect task: {source_site}")

    command = [
        sys.executable,
        _resolve_script_path(script_name),
        "--crawl-job-id",
        str(crawl_job_id),
    ]
    env = os.environ.copy()
    if lease_owner:
        env[BROWSER_LEASE_OWNER_ENV] = lease_owner
    if flow_run_id:
        env[PREFECT_CRAWL_OWNER_ENV] = f"{crawl_job_id}:{flow_run_id}"
    completed = subprocess.run(command, check=False, env=env)
    return {
        "source_site": normalized_source,
        "crawl_job_id": str(crawl_job_id),
        "returncode": completed.returncode,
        "command": command,
    }


@task(name="run-listing-task", retries=0, cache_policy=NO_CACHE)
def run_listing_task(
    crawl_job_id: str,
    dispatch_plan_id: str | None = None,
    *,
    source_site: str,
    lease_owner: str | None = None,
    flow_run_id: str | None = None,
) -> dict[str, Any]:
    """Execute listing phase for one frozen DispatchPlan."""
    logger.info(
        "Prefect run_listing_task source=%s crawl_job_id=%s dispatch_plan_id=%s",
        source_site,
        crawl_job_id,
        dispatch_plan_id,
    )
    return _execute_source_crawl_script(
        source_site=source_site,
        crawl_job_id=crawl_job_id,
        lease_owner=lease_owner,
        flow_run_id=flow_run_id,
    )


@task(name="run-detail-task", retries=0, cache_policy=NO_CACHE)
def run_detail_task(
    crawl_job_id: str,
    dispatch_plan_id: str | None = None,
    *,
    source_site: str,
    lease_owner: str | None = None,
    flow_run_id: str | None = None,
) -> dict[str, Any]:
    """Execute detail phase for one frozen DispatchPlan."""
    logger.info(
        "Prefect run_detail_task source=%s crawl_job_id=%s dispatch_plan_id=%s",
        source_site,
        crawl_job_id,
        dispatch_plan_id,
    )
    return _execute_source_crawl_script(
        source_site=source_site,
        crawl_job_id=crawl_job_id,
        lease_owner=lease_owner,
        flow_run_id=flow_run_id,
    )


@task(name="ingest-crawled-job-task", retries=2, retry_delay_seconds=10, cache_policy=NO_CACHE)
def ingest_crawled_job_task(
    canonical_job: dict[str, Any],
    *,
    crawl_job_id: str | None = None,
    listing_id: str | None = None,
    session_factory: Any = None,
) -> dict[str, Any]:
    """Persist one canonical crawled job via pure JobIngestService."""
    ingest_service = JobIngestService(session_factory=session_factory or SessionLocal)
    payload: dict[str, Any] = {
        "job": canonical_job,
        "crawl_job_id": crawl_job_id,
        "listing_id": listing_id,
        "source_site": canonical_job.get("source_site"),
    }
    result = ingest_service.ingest_payload(
        payload,
        sync_meilisearch=False,
        raise_on_invalid=True,
    )
    assert result is not None
    return {
        "action": result.action,
        "job_id": result.job_id,
        "company_id": result.company_id,
        "source_site": result.source_site,
        "source_job_id": result.source_job_id,
    }


@task(name="sync-meilisearch-task", retries=2, retry_delay_seconds=5, cache_policy=NO_CACHE)
def sync_meilisearch_task(
    job_ids: list[str],
    *,
    session_factory: Any = None,
) -> dict[str, Any]:
    """Sync persisted job IDs to Meilisearch in a single batched upsert (ADR-0016)."""
    synced_ids: list[str] = []
    reported_synced_count = 0
    if not job_ids:
        return {"synced_count": 0, "job_ids": synced_ids}

    parsed_uuids: list[UUID] = []
    fallback_strings: dict[str, None] = {}
    seen_uuids: set[UUID] = set()
    for raw_id in job_ids:
        try:
            uid = raw_id if isinstance(raw_id, UUID) else UUID(str(raw_id))
            if uid not in seen_uuids:
                seen_uuids.add(uid)
                parsed_uuids.append(uid)
        except (TypeError, ValueError):
            text_id = str(raw_id)
            if text_id:
                fallback_strings[text_id] = None

    db = (session_factory or SessionLocal)()
    try:
        if parsed_uuids:
            sync_result = sync_job_ids_best_effort(db, parsed_uuids)
            if isinstance(sync_result, Mapping):
                indexed_count = int(sync_result.get("indexed", 0) or 0)
                deleted_count = int(sync_result.get("deleted", 0) or 0)
            else:
                indexed_count = int(sync_result or 0)
                deleted_count = 0
            if isinstance(sync_result, Mapping) and "synced_ids" in sync_result:
                batch_ids = list(sync_result["synced_ids"])
                synced_ids.extend(batch_ids)
                reported_synced_count += len(batch_ids)
            elif indexed_count + deleted_count == len(parsed_uuids):
                synced_ids.extend(str(uid) for uid in parsed_uuids)
                reported_synced_count += len(parsed_uuids)
            else:
                reported_synced_count += max(0, indexed_count + deleted_count)
        for text_id in fallback_strings:
            if sync_job_id_best_effort(db, text_id):
                synced_ids.append(text_id)
                reported_synced_count += 1
    finally:
        db.close()
    return {"synced_count": reported_synced_count, "job_ids": synced_ids}


def _pause_for_manual_action(reason: str, timeout: int | None = None) -> bool:
    """Durable waits leave the worker. Only explicit bounded legacy waits can park it."""
    if timeout is None:
        return False
    if FlowRunContext.get() is None:
        logger.info(
            "ManualActionRequired outside Prefect flow-run context (%s); skipping pause_flow_run.",
            reason,
        )
        return False
    try:
        pause_flow_run(timeout=timeout)
        return True
    except RuntimeError as exc:
        logger.info(
            "pause_flow_run unavailable in current context (%s): %s",
            reason,
            exc,
        )
        return False


def _worker_should_stop(session_factory: Any, job_uuid: UUID) -> bool:
    # A shared worker pool polls frequently. Do not hydrate request payloads,
    # resume data, metrics or relationships just to read one status.
    with session_factory() as db:
        row = db.query(worker_status(db), CrawlJob.prefect_flow_run_id).filter(CrawlJob.id == job_uuid).one_or_none()
    if row is None:
        raise ValueError(f"CrawlJob not found: {job_uuid}")
    owner = expected_flow_owner(job_uuid)
    return bool(owner and owner != row.prefect_flow_run_id) or row.status == PAUSED or row.status in (
        CANCELLATION_PROTECTED_STATUSES | TERMINAL_CRAWL_JOB_STATUSES
    )


def _load_crawl_job_state(
    session_factory: Any,
    job_uuid: UUID,
) -> tuple[str | None, str | None, dict[str, Any] | None, Any]:
    db = session_factory()
    try:
        job = (
            db.query(
                CrawlJob.status, CrawlJob.error_message, CrawlJob.resume_context,
                CrawlJob.started_at, CrawlJob.prefect_flow_run_id,
            )
            .filter(CrawlJob.id == job_uuid)
            .one_or_none()
        )
        if job is None:
            return None, None, None, None
        require_flow_owner(job_uuid, job.prefect_flow_run_id, job.status)
        return (
            job.status,
            job.error_message,
            dict(job.resume_context) if isinstance(job.resume_context, dict) else None,
            job.started_at,
        )
    finally:
        db.close()


def _acknowledge_if_cancelling(
    session_factory: Any,
    job_uuid: UUID,
    *,
    reason: str,
    emitted_by: str = "prefect-crawl-flow",
) -> bool:
    return CrawlJobCancellationService(
        session_factory=session_factory
    ).acknowledge_cancelled(
        crawl_job_id=job_uuid,
        reason=reason,
        emitted_by=emitted_by,
    )


def _record_crawl_failure(
    session_factory: Any,
    *,
    job_uuid: UUID,
    crawl_phase: str,
    dispatch_plan_id: Any,
    payload: dict[str, Any],
    error_message: str,
    emitted_by: str,
    metrics: dict[str, Any] | None = None,
    repository: CrawlJobRepository | None = None,
) -> None:
    repo = repository or CrawlJobRepository()
    now = utc_now()
    fail_db = session_factory()
    try:
        if crawl_phase == "detail":
            CrawlJobCancellationService(
                session_factory=session_factory,
                crawl_job_repository=repo,
            ).release_running_detail_rows(
                fail_db,
                crawl_job_id=job_uuid,
                dispatch_plan_id=dispatch_plan_id,
                timestamp=now,
                outcome="failed_retryable",
            )
        repo.record_runtime_event(
            fail_db,
            crawl_job_id=job_uuid,
            status="failed",
            event_type="crawl.failed",
            payload=payload,
            emitted_by=emitted_by,
            completed_at=now,
            error_message=error_message,
            metrics=metrics,
        )
    finally:
        fail_db.close()


def _resolve_source_browser_defaults(
    source_site: str | None,
) -> tuple[str | None, str | None]:
    normalized = str(source_site or "").strip().lower()
    if normalized == "offertoday":
        return (
            settings.offertoday_headed_browser_channel,
            settings.offertoday_headed_browser_user_data_dir,
        )
    if normalized in SOURCE_BROWSER_PROFILE_DIR_NAMES:
        return (
            settings.jobsdb_headed_browser_channel,
            derive_source_browser_profile_path(
                normalized,
                settings.jobsdb_headed_browser_user_data_dir,
            ),
        )
    return None, None


def _filter_supported_kwargs(
    callable_obj: Any,
    base_kwargs: dict[str, Any],
    optional_kwargs: dict[str, Any],
) -> dict[str, Any]:
    merged = dict(base_kwargs)
    try:
        sig = inspect.signature(callable_obj)
    except (TypeError, ValueError):
        return merged
    has_var_keyword = any(
        param.kind == inspect.Parameter.VAR_KEYWORD
        for param in sig.parameters.values()
    )
    for key, value in optional_kwargs.items():
        if has_var_keyword or key in sig.parameters:
            merged[key] = value
    return merged


def _build_linkedin_metrics(linkedin_result: dict[str, Any]) -> dict[str, Any]:
    jobs_created = int(linkedin_result.get("jobs_created") or 0)
    jobs_updated = int(linkedin_result.get("jobs_updated") or 0)
    jobs_skipped = int(linkedin_result.get("jobs_skipped") or 0)
    cards_seen = int(linkedin_result.get("cards_seen") or 0)
    pages_fetched = int(linkedin_result.get("pages_fetched") or 0)
    targets_run = int(linkedin_result.get("targets_run") or 0)
    stalled_targets = list(linkedin_result.get("stalled_targets") or [])
    metrics: dict[str, Any] = {
        "jobs_created": jobs_created,
        "jobs_updated": jobs_updated,
        "jobs_skipped": jobs_skipped,
        "jobs_saved": jobs_created + jobs_updated,
        "jobs_scraped": cards_seen,
        "cards_seen": cards_seen,
        "pages_fetched": pages_fetched,
        "pages_processed": pages_fetched,
        "listing_pages_requested": int(linkedin_result.get("page_requests", pages_fetched)),
        "targets_run": targets_run,
        "stalled_targets_count": len(stalled_targets),
    }
    for key in (
        "listings_staged",
        "detail_run_completed",
        "detail_run_failed",
        "detail_run_manual_action_required",
        "detail_run_terminal_unavailable",
        "detail_target_rows",
        "detail_snapshot_target_count",
        "detail_snapshot_fetched_count",
        "detail_snapshot_failed_count",
        "detail_snapshot_manual_action_count",
        "detail_snapshot_unavailable_count",
        "detail_snapshot_remaining_count",
        "detail_run_cap",
        "detail_snapshot_cutoff_at",
    ):
        if key in linkedin_result and linkedin_result[key] is not None:
            metrics[key] = linkedin_result[key]
    return metrics


def _run_linkedin_dispatch_flow(
    *,
    job_uuid: UUID,
    resolved_plan_id: str,
    crawl_phase: str,
    authority: Any,
    session_factory: Any,
) -> dict[str, Any]:
    from app.workflows.linkedin_flows import linkedin_jobs_crawl_flow

    content = authority.dispatch_plan.content
    query_targets = list(getattr(content.resolved_scope, "query_targets", ()) or ())
    function_codes: list[str] = []
    country_codes: list[str] = []
    keywords: list[str] = []
    time_range: str | None = "7d"
    for target in query_targets:
        params = getattr(target, "parameters", None)
        func_code = str(getattr(params, "function_code", "") or "").strip().lower()
        if func_code and func_code not in function_codes:
            function_codes.append(func_code)
        country = str(getattr(params, "country_code", "") or "").strip().upper()
        if country and country not in country_codes:
            country_codes.append(country)
        keyword = str(getattr(params, "keyword", "") or "").strip()
        if keyword and keyword not in keywords:
            keywords.append(keyword)
        target_time_range = getattr(params, "time_range", None)
        if target_time_range:
            time_range = str(target_time_range)

    listing_settings = getattr(content, "listing_settings", None)
    max_pages = int(getattr(listing_settings, "page_depth", None) or 3)
    run_page_cap = (
        int(listing_settings.run_page_cap)
        if listing_settings is not None
        and getattr(listing_settings, "run_page_cap", None) is not None
        else None
    )
    serialized_query_targets = [
        target.model_dump(mode="json") if hasattr(target, "model_dump") else dict(target)
        for target in query_targets
    ]
    repository = CrawlJobRepository()

    def _cancel_check() -> bool:
        return _worker_should_stop(session_factory, job_uuid)

    pause_count = 0
    try:
        while True:
            current_status, current_error, prior_resume_context, started_at = (
                _load_crawl_job_state(session_factory, job_uuid)
            )
            if current_status in {"failed", "completed", "manual_action_required"}:
                return {
                    "status": current_status, "crawl_job_id": str(job_uuid), "skipped": True,
                    "dispatch_plan_id": resolved_plan_id, "source_site": "linkedin", "crawl_phase": crawl_phase,
                }
            if current_status in {"cancelling", "cancelled"}:
                if current_status == "cancelling":
                    _acknowledge_if_cancelling(
                        session_factory,
                        job_uuid,
                        reason=current_error or "Cancelled before LinkedIn execution.",
                        emitted_by="prefect-linkedin-flow",
                    )
                return {
                    "status": "cancelled",
                    "crawl_job_id": str(job_uuid),
                    "dispatch_plan_id": resolved_plan_id,
                    "source_site": "linkedin",
                    "crawl_phase": crawl_phase,
                }

            startup_db = session_factory()
            try:
                startup = load_worker_startup_input(
                    startup_db,
                    crawl_job_id=job_uuid,
                    default_source_site="linkedin",
                )
            finally:
                startup_db.close()

            listing_plan = getattr(startup, "listing_runtime_plan", None)
            detail_plan = getattr(startup, "detail_runtime_plan", None)
            resume_context = (
                getattr(listing_plan, "resume_context", None)
                if listing_plan is not None
                else getattr(detail_plan, "resume_context", None)
            )
            detail_pacing = (
                getattr(detail_plan, "detail_pacing", None)
                if detail_plan is not None
                else DispatchPlanService.detail_pacing_payload(authority.dispatch_plan)
            )
            detail_concurrency = (
                getattr(detail_plan, "detail_concurrency", 1)
                if detail_plan is not None
                else DispatchPlanService.detail_concurrency(authority.dispatch_plan)
            )

            start_db = session_factory()
            try:
                start_kwargs: dict[str, Any] = {
                    "crawl_job_id": job_uuid,
                    "status": "running",
                    "event_type": "crawl.started",
                    "payload": {
                        "crawl_job_id": str(job_uuid),
                        "source_site": "linkedin",
                        "crawl_phase": crawl_phase,
                        "crawl_mode": "headless",
                        "dispatch_plan_id": resolved_plan_id,
                        "status": "running",
                        "is_resume": resume_context is not None,
                    },
                    "emitted_by": "prefect-linkedin-flow",
                }
                if started_at is None:
                    start_kwargs["started_at"] = utc_now()
                repository.record_runtime_event(start_db, **start_kwargs)
            finally:
                start_db.close()

            flow_fn = getattr(linkedin_jobs_crawl_flow, "fn", linkedin_jobs_crawl_flow)
            call_kwargs = _filter_supported_kwargs(
                flow_fn,
                {
                    "function_codes": tuple(function_codes) or ("it",),
                    "country_codes": tuple(country_codes) or ("HK",),
                    "time_range": time_range,
                    "keywords": tuple(keywords),
                    "max_pages": max_pages,
                    "fetch_details": True,
                    "crawl_job_id": str(job_uuid),
                    "session_factory": session_factory,
                },
                {
                    "query_targets": serialized_query_targets,
                    "run_page_cap": run_page_cap,
                    "crawl_phase": crawl_phase,
                    "cancel_check": _cancel_check,
                    "resume_context": resume_context,
                    "detail_pacing": detail_pacing,
                    "detail_concurrency": detail_concurrency,
                    "listing_pacing": getattr(listing_plan, "listing_pacing", None),
                    "listing_concurrency": getattr(listing_plan, "listing_concurrency", None),
                    "detail_runtime_plan": detail_plan,
                },
            )
            try:
                linkedin_result = asyncio.run(flow_fn(**call_kwargs))
            except ManualActionRequiredError as exc:
                reason = str(exc) or "manual_action_required"
                default_channel, default_profile = _resolve_source_browser_defaults(
                    "linkedin"
                )
                manual_action_payload = exc.to_payload(
                    crawl_mode="headless",
                    browser_channel=default_channel,
                    browser_profile_path=default_profile,
                    resume_supported=True,
                    reuse_open_browser_supported=bool(
                        exc.blocked_url and default_channel and default_profile
                    ),
                )
                manual_db = session_factory()
                try:
                    repository.record_runtime_event(
                        manual_db,
                        crawl_job_id=job_uuid,
                        status="manual_action_required",
                        event_type="crawl.manual_action_required",
                        payload={
                            "crawl_job_id": str(job_uuid),
                            "source_site": "linkedin",
                            "crawl_phase": crawl_phase,
                            "crawl_mode": "headless",
                            "dispatch_plan_id": resolved_plan_id,
                            "status": "manual_action_required",
                            "manual_action": manual_action_payload,
                            "message": reason,
                        },
                        emitted_by="prefect-linkedin-flow",
                        error_message=reason,
                    )
                finally:
                    manual_db.close()

                paused = _pause_for_manual_action(reason)
                if not paused:
                    return {
                        "status": "paused_for_manual_action",
                        "paused": False,
                        "crawl_job_id": str(job_uuid),
                        "dispatch_plan_id": resolved_plan_id,
                        "source_site": "linkedin",
                        "crawl_phase": crawl_phase,
                        "reason": reason,
                    }
                resumed_status, resumed_error, resumed_context, _ = (
                    _load_crawl_job_state(session_factory, job_uuid)
                )
                if resumed_status in {"cancelling", "cancelled"}:
                    if resumed_status == "cancelling":
                        _acknowledge_if_cancelling(
                            session_factory,
                            job_uuid,
                            reason=resumed_error
                            or "Cancelled while paused for manual action.",
                            emitted_by="prefect-linkedin-flow",
                        )
                    return {
                        "status": "cancelled",
                        "crawl_job_id": str(job_uuid),
                        "dispatch_plan_id": resolved_plan_id,
                        "source_site": "linkedin",
                        "crawl_phase": crawl_phase,
                    }
                if resumed_status in {"dispatching", "queued", "running"} or (
                    resumed_context is not None
                    and resumed_context != prior_resume_context
                ):
                    pause_count += 1
                    if pause_count >= MAX_MANUAL_ACTION_PAUSES:
                        return {
                            "status": "paused_for_manual_action",
                            "paused": True,
                            "crawl_job_id": str(job_uuid),
                            "dispatch_plan_id": resolved_plan_id,
                            "source_site": "linkedin",
                            "crawl_phase": crawl_phase,
                            "reason": (
                                f"max_manual_action_pauses_exceeded ({MAX_MANUAL_ACTION_PAUSES}): {reason}"
                            ),
                        }
                    continue
                return {
                    "status": "paused_for_manual_action",
                    "paused": True,
                    "crawl_job_id": str(job_uuid),
                    "dispatch_plan_id": resolved_plan_id,
                    "source_site": "linkedin",
                    "crawl_phase": crawl_phase,
                    "reason": reason,
                }
            except Exception as exc:
                err_status, err_reason, _, _ = _load_crawl_job_state(
                    session_factory, job_uuid
                )
                if err_status in {"cancelling", "cancelled"}:
                    if err_status == "cancelling":
                        _acknowledge_if_cancelling(
                            session_factory,
                            job_uuid,
                            reason=err_reason or crawl_error_message(exc) or "Cancelled during LinkedIn crawl.",
                            emitted_by="prefect-linkedin-flow",
                        )
                    return {
                        "status": "cancelled",
                        "crawl_job_id": str(job_uuid),
                        "dispatch_plan_id": resolved_plan_id,
                        "source_site": "linkedin",
                        "crawl_phase": crawl_phase,
                    }
                fail_db = session_factory()
                try:
                    repository.record_runtime_event(
                        fail_db,
                        crawl_job_id=job_uuid,
                        status="failed",
                        event_type="crawl.failed",
                        payload={
                            "crawl_job_id": str(job_uuid),
                            "source_site": "linkedin",
                            "crawl_phase": crawl_phase,
                            "crawl_mode": "headless",
                            "dispatch_plan_id": resolved_plan_id,
                            "status": "failed",
                            "error": crawl_error_message(exc),
                            "error_type": type(exc).__name__,
                        },
                        emitted_by="prefect-linkedin-flow",
                        completed_at=utc_now(),
                        error_message=crawl_error_message(exc),
                    )
                finally:
                    fail_db.close()
                raise

            result_dict = linkedin_result if isinstance(linkedin_result, dict) else {}
            result_status = str(result_dict.get("status") or "completed").strip().lower()
            post_status, post_error, _, _ = _load_crawl_job_state(
                session_factory, job_uuid
            )
            if result_status == "cancelled" or post_status in {"cancelling", "cancelled"}:
                if post_status == "cancelling":
                    _acknowledge_if_cancelling(
                        session_factory,
                        job_uuid,
                        reason=post_error or "Cancelled by operator request.",
                        emitted_by="prefect-linkedin-flow",
                    )
                return {
                    "status": "cancelled",
                    "crawl_job_id": str(job_uuid),
                    "dispatch_plan_id": resolved_plan_id,
                    "source_site": "linkedin",
                    "crawl_phase": crawl_phase,
                    "task_result": result_dict,
                }

            metrics = _build_linkedin_metrics(result_dict)
            if result_status == "failed" or post_status == "failed":
                error_text = (
                    str(result_dict.get("error") or post_error or "LinkedIn crawl failed")
                )
                fail_db = session_factory()
                try:
                    repository.record_runtime_event(
                        fail_db,
                        crawl_job_id=job_uuid,
                        status="failed",
                        event_type="crawl.failed",
                        payload={
                            "crawl_job_id": str(job_uuid),
                            "source_site": "linkedin",
                            "crawl_phase": crawl_phase,
                            "crawl_mode": "headless",
                            "dispatch_plan_id": resolved_plan_id,
                            "status": "failed",
                            "error": error_text,
                            **metrics,
                        },
                        emitted_by="prefect-linkedin-flow",
                        completed_at=utc_now(),
                        error_message=error_text,
                        metrics=metrics,
                    )
                finally:
                    fail_db.close()
                return {
                    "status": "failed",
                    "crawl_job_id": str(job_uuid),
                    "dispatch_plan_id": resolved_plan_id,
                    "source_site": "linkedin",
                    "crawl_phase": crawl_phase,
                    "task_result": result_dict,
                    "meilisearch_sync": result_dict.get("meilisearch_sync")
                    or {"synced_count": 0, "job_ids": []},
                }

            complete_db = session_factory()
            try:
                repository.record_runtime_event(
                    complete_db,
                    crawl_job_id=job_uuid,
                    status="completed",
                    event_type="crawl.completed",
                    payload={
                        "crawl_job_id": str(job_uuid),
                        "source_site": "linkedin",
                        "crawl_phase": crawl_phase,
                        "crawl_mode": "headless",
                        "dispatch_plan_id": resolved_plan_id,
                        "status": "completed",
                        **metrics,
                    },
                    emitted_by="prefect-linkedin-flow",
                    completed_at=utc_now(),
                    error_message=None,
                    metrics=metrics,
                )
            finally:
                complete_db.close()

            return {
                "status": "completed",
                "crawl_job_id": str(job_uuid),
                "dispatch_plan_id": resolved_plan_id,
                "source_site": "linkedin",
                "crawl_phase": crawl_phase,
                "task_result": result_dict,
                "meilisearch_sync": result_dict.get("meilisearch_sync")
                or {"synced_count": 0, "job_ids": []},
            }
    except CrawlOwnerChanged:
        raise
    except BaseException:
        try:
            current_status, current_error, _, _ = _load_crawl_job_state(
                session_factory, job_uuid
            )
            if current_status == "cancelling":
                _acknowledge_if_cancelling(
                    session_factory,
                    job_uuid,
                    reason=current_error or "Cancelled during LinkedIn crawl execution.",
                    emitted_by="prefect-linkedin-flow",
                )
        except Exception:
            logger.exception(
                "Failed to acknowledge LinkedIn crawl cancellation for crawl_job_id=%s",
                job_uuid,
            )
        raise


def _build_generic_source_metrics(result: dict[str, Any]) -> dict[str, Any]:
    base = _build_linkedin_metrics(result)
    metrics: dict[str, Any] = {
        **base,
        "unavailable_targets": int(result.get("unavailable_targets") or 0),
        "listings_staged": int(result.get("listings_staged") or 0),
        "jobs_failed": int(result.get("jobs_failed") or 0),
        "detail_hydrated_count": int(result.get("detail_hydrated_count") or 0),
        "detail_fetched_count": int(result.get("detail_fetched_count") or 0),
        "meilisearch_synced": int(result.get("meilisearch_synced") or 0),
    }
    return metrics


def _run_generic_source_dispatch_flow(
    *,
    source_site: str,
    job_uuid: UUID,
    resolved_plan_id: str,
    crawl_phase: str,
    authority: Any,
    session_factory: Any,
) -> dict[str, Any]:
    """Execute any declarative generic Source via generic_source_crawl_flow (ADR-0017)."""
    from app.services.scraper_pacing_settings_service import ScraperPacingSettingsService
    from app.workflows.generic_source_flows import generic_source_crawl_flow

    content = authority.dispatch_plan.content
    query_targets = list(getattr(content.resolved_scope, "query_targets", ()) or ())
    listing_settings = getattr(content, "listing_settings", None)
    detail_settings = getattr(content, "detail_settings", None)
    max_pages = int(getattr(listing_settings, "page_depth", None) or 3)
    run_page_cap = (
        int(listing_settings.run_page_cap)
        if listing_settings is not None
        and getattr(listing_settings, "run_page_cap", None) is not None
        else None
    )
    plan_crawl_mode = str(
        (
            getattr(detail_settings, "crawl_mode", None)
            if crawl_phase == "detail"
            else getattr(listing_settings, "crawl_mode", None)
        )
        or "headless"
    )
    serialized_query_targets = [
        target.model_dump(mode="json") if hasattr(target, "model_dump") else dict(target)
        for target in query_targets
    ]
    repository = CrawlJobRepository()
    emitter = f"prefect-{source_site}-flow"

    def _cancel_check() -> bool:
        return _worker_should_stop(session_factory, job_uuid)

    pause_count = 0
    try:
        while True:
            current_status, current_error, prior_resume_context, started_at = (
                _load_crawl_job_state(session_factory, job_uuid)
            )
            if current_status in {"failed", "completed", "manual_action_required"}:
                return {
                    "status": current_status, "crawl_job_id": str(job_uuid), "skipped": True,
                    "dispatch_plan_id": resolved_plan_id, "source_site": source_site, "crawl_phase": crawl_phase,
                }
            if current_status in {"cancelling", "cancelled"}:
                if current_status == "cancelling":
                    _acknowledge_if_cancelling(
                        session_factory,
                        job_uuid,
                        reason=current_error or f"Cancelled before {source_site} execution.",
                        emitted_by=emitter,
                    )
                return {
                    "status": "cancelled",
                    "crawl_job_id": str(job_uuid),
                    "dispatch_plan_id": resolved_plan_id,
                    "source_site": source_site,
                    "crawl_phase": crawl_phase,
                }

            startup_db = session_factory()
            try:
                startup = load_worker_startup_input(
                    startup_db,
                    crawl_job_id=job_uuid,
                    default_source_site=source_site,
                )
            finally:
                startup_db.close()

            listing_plan = getattr(startup, "listing_runtime_plan", None)
            detail_plan = getattr(startup, "detail_runtime_plan", None)
            crawl_mode = str(
                (
                    getattr(detail_plan, "crawl_mode", None)
                    if detail_plan is not None
                    else getattr(listing_plan, "crawl_mode", None)
                )
                or plan_crawl_mode
            )
            resume_context = (
                getattr(listing_plan, "resume_context", None)
                if listing_plan is not None
                else getattr(detail_plan, "resume_context", None)
            )
            lightweight_page_mode = bool(
                getattr(listing_plan, "lightweight_page_mode", False)
                if listing_plan is not None
                else getattr(detail_plan, "lightweight_page_mode", False)
            )
            pacing_payload: Mapping[str, Any] | None = None
            concurrency: int = 1
            if crawl_phase == "detail":
                pacing_payload = (
                    getattr(detail_plan, "detail_pacing", None)
                    if detail_plan is not None
                    else DispatchPlanService.detail_pacing_payload(authority.dispatch_plan)
                )
                concurrency = int(
                    (
                        getattr(detail_plan, "detail_concurrency", 1)
                        if detail_plan is not None
                        else DispatchPlanService.detail_concurrency(authority.dispatch_plan)
                    )
                    or 1
                )
            elif (
                listing_plan is not None
                and getattr(listing_plan, "listing_pacing", None) is not None
            ):
                pacing_payload = listing_plan.listing_pacing
                concurrency = int(getattr(listing_plan, "listing_concurrency", None) or 1)
            else:
                # Plans prepared before listing pacing was persisted remain runnable.
                pacing_db = session_factory()
                try:
                    resolved_listing_pacing = ScraperPacingSettingsService(
                        pacing_db
                    ).resolve(source_site, phase="listing")
                    pacing_payload = resolved_listing_pacing.to_payload()
                    concurrency = int(resolved_listing_pacing.concurrency)
                finally:
                    pacing_db.close()

            start_db = session_factory()
            try:
                start_kwargs: dict[str, Any] = {
                    "crawl_job_id": job_uuid,
                    "status": "running",
                    "event_type": "crawl.started",
                    "payload": {
                        "crawl_job_id": str(job_uuid),
                        "source_site": source_site,
                        "crawl_phase": crawl_phase,
                        "crawl_mode": crawl_mode,
                        "dispatch_plan_id": resolved_plan_id,
                        "status": "running",
                        "is_resume": resume_context is not None,
                    },
                    "emitted_by": emitter,
                }
                if started_at is None:
                    start_kwargs["started_at"] = utc_now()
                repository.record_runtime_event(start_db, **start_kwargs)
            finally:
                start_db.close()

            flow_fn: Callable[..., Coroutine[Any, Any, dict[str, Any]]] = getattr(
                generic_source_crawl_flow, "fn", generic_source_crawl_flow
            )
            try:
                flow_result = asyncio.run(
                    flow_fn(
                        source_site=source_site,
                        crawl_phase=crawl_phase,
                        query_targets=serialized_query_targets,
                        max_pages=max_pages,
                        run_page_cap=run_page_cap,
                        crawl_mode=crawl_mode,
                        lightweight_page_mode=lightweight_page_mode,
                        crawl_job_id=str(job_uuid),
                        session_factory=session_factory,
                        cancel_check=_cancel_check,
                        resume_context=resume_context,
                        pacing=pacing_payload,
                        concurrency=concurrency,
                        detail_runtime_plan=detail_plan,
                    )
                )
            except ManualActionRequiredError as exc:
                reason = str(exc) or "manual_action_required"
                default_channel, default_profile = _resolve_source_browser_defaults(
                    source_site
                )
                manual_action_payload = exc.to_payload(
                    crawl_mode=crawl_mode,
                    browser_channel=default_channel,
                    browser_profile_path=default_profile,
                    resume_supported=True,
                    reuse_open_browser_supported=bool(
                        exc.blocked_url and default_channel and default_profile
                    ),
                )
                manual_db = session_factory()
                try:
                    repository.record_runtime_event(
                        manual_db,
                        crawl_job_id=job_uuid,
                        status="manual_action_required",
                        event_type="crawl.manual_action_required",
                        payload={
                            "crawl_job_id": str(job_uuid),
                            "source_site": source_site,
                            "crawl_phase": crawl_phase,
                            "crawl_mode": crawl_mode,
                            "dispatch_plan_id": resolved_plan_id,
                            "status": "manual_action_required",
                            "manual_action": manual_action_payload,
                            "message": reason,
                        },
                        emitted_by=emitter,
                        error_message=reason,
                    )
                finally:
                    manual_db.close()

                paused = _pause_for_manual_action(reason)
                if not paused:
                    return {
                        "status": "paused_for_manual_action",
                        "paused": False,
                        "crawl_job_id": str(job_uuid),
                        "dispatch_plan_id": resolved_plan_id,
                        "source_site": source_site,
                        "crawl_phase": crawl_phase,
                        "reason": reason,
                    }
                resumed_status, resumed_error, resumed_context, _ = (
                    _load_crawl_job_state(session_factory, job_uuid)
                )
                if resumed_status in {"cancelling", "cancelled"}:
                    if resumed_status == "cancelling":
                        _acknowledge_if_cancelling(
                            session_factory,
                            job_uuid,
                            reason=resumed_error
                            or "Cancelled while paused for manual action.",
                            emitted_by=emitter,
                        )
                    return {
                        "status": "cancelled",
                        "crawl_job_id": str(job_uuid),
                        "dispatch_plan_id": resolved_plan_id,
                        "source_site": source_site,
                        "crawl_phase": crawl_phase,
                    }
                if resumed_status in {"dispatching", "queued", "running"} or (
                    resumed_context is not None
                    and resumed_context != prior_resume_context
                ):
                    pause_count += 1
                    if pause_count >= MAX_MANUAL_ACTION_PAUSES:
                        return {
                            "status": "paused_for_manual_action",
                            "paused": True,
                            "crawl_job_id": str(job_uuid),
                            "dispatch_plan_id": resolved_plan_id,
                            "source_site": source_site,
                            "crawl_phase": crawl_phase,
                            "reason": (
                                f"max_manual_action_pauses_exceeded ({MAX_MANUAL_ACTION_PAUSES}): {reason}"
                            ),
                        }
                    continue
                return {
                    "status": "paused_for_manual_action",
                    "paused": True,
                    "crawl_job_id": str(job_uuid),
                    "dispatch_plan_id": resolved_plan_id,
                    "source_site": source_site,
                    "crawl_phase": crawl_phase,
                    "reason": reason,
                }
            except Exception as exc:
                err_status, err_reason, _, _ = _load_crawl_job_state(
                    session_factory, job_uuid
                )
                if err_status in {"cancelling", "cancelled"}:
                    if err_status == "cancelling":
                        _acknowledge_if_cancelling(
                            session_factory,
                            job_uuid,
                            reason=err_reason or crawl_error_message(exc) or f"Cancelled during {source_site} crawl.",
                            emitted_by=emitter,
                        )
                    return {
                        "status": "cancelled",
                        "crawl_job_id": str(job_uuid),
                        "dispatch_plan_id": resolved_plan_id,
                        "source_site": source_site,
                        "crawl_phase": crawl_phase,
                    }
                fail_db = session_factory()
                try:
                    repository.record_runtime_event(
                        fail_db,
                        crawl_job_id=job_uuid,
                        status="failed",
                        event_type="crawl.failed",
                        payload={
                            "crawl_job_id": str(job_uuid),
                            "source_site": source_site,
                            "crawl_phase": crawl_phase,
                            "crawl_mode": crawl_mode,
                            "dispatch_plan_id": resolved_plan_id,
                            "status": "failed",
                            "error": crawl_error_message(exc),
                            "error_type": type(exc).__name__,
                        },
                        emitted_by=emitter,
                        completed_at=utc_now(),
                        error_message=crawl_error_message(exc),
                    )
                finally:
                    fail_db.close()
                raise

            result_dict = flow_result if isinstance(flow_result, dict) else {}
            result_status = str(result_dict.get("status") or "completed").strip().lower()
            post_status, post_error, _, _ = _load_crawl_job_state(
                session_factory, job_uuid
            )
            if result_status == "cancelled" or post_status in {"cancelling", "cancelled"}:
                if post_status == "cancelling":
                    _acknowledge_if_cancelling(
                        session_factory,
                        job_uuid,
                        reason=post_error or "Cancelled by operator request.",
                        emitted_by=emitter,
                    )
                return {
                    "status": "cancelled",
                    "crawl_job_id": str(job_uuid),
                    "dispatch_plan_id": resolved_plan_id,
                    "source_site": source_site,
                    "crawl_phase": crawl_phase,
                    "task_result": result_dict,
                }

            metrics = _build_generic_source_metrics(result_dict)
            if result_status == "failed" or post_status == "failed":
                error_text = str(
                    result_dict.get("error")
                    or post_error
                    or f"{source_site} crawl failed"
                )
                _record_crawl_failure(
                    session_factory,
                    job_uuid=job_uuid,
                    crawl_phase=crawl_phase,
                    dispatch_plan_id=getattr(
                        getattr(authority, "dispatch_plan", None),
                        "plan_id",
                        None,
                    ),
                    payload={
                        "crawl_job_id": str(job_uuid),
                        "source_site": source_site,
                        "crawl_phase": crawl_phase,
                        "crawl_mode": crawl_mode,
                        "dispatch_plan_id": resolved_plan_id,
                        "status": "failed",
                        "error": error_text,
                        **metrics,
                    },
                    error_message=error_text,
                    emitted_by=emitter,
                    metrics=metrics,
                    repository=repository,
                )
                return {
                    "status": "failed",
                    "crawl_job_id": str(job_uuid),
                    "dispatch_plan_id": resolved_plan_id,
                    "source_site": source_site,
                    "crawl_phase": crawl_phase,
                    "task_result": result_dict,
                }

            complete_db = session_factory()
            try:
                repository.record_runtime_event(
                    complete_db,
                    crawl_job_id=job_uuid,
                    status="completed",
                    event_type="crawl.completed",
                    payload={
                        "crawl_job_id": str(job_uuid),
                        "source_site": source_site,
                        "crawl_phase": crawl_phase,
                        "crawl_mode": crawl_mode,
                        "dispatch_plan_id": resolved_plan_id,
                        "status": "completed",
                        **metrics,
                    },
                    emitted_by=emitter,
                    completed_at=utc_now(),
                    error_message=None,
                    metrics=metrics,
                )
            finally:
                complete_db.close()

            return {
                "status": "completed",
                "crawl_job_id": str(job_uuid),
                "dispatch_plan_id": resolved_plan_id,
                "source_site": source_site,
                "crawl_phase": crawl_phase,
                "task_result": result_dict,
            }
    except CrawlOwnerChanged:
        raise
    except BaseException:
        try:
            current_status, current_error, _, _ = _load_crawl_job_state(
                session_factory, job_uuid
            )
            if current_status == "cancelling":
                _acknowledge_if_cancelling(
                    session_factory,
                    job_uuid,
                    reason=current_error or f"Cancelled during {source_site} execution.",
                    emitted_by=emitter,
                )
        except Exception:
            logger.exception(
                "Failed to acknowledge %s crawl cancellation for crawl_job_id=%s",
                source_site,
                job_uuid,
            )
        raise


def _claim_flow(db, job, flow_run) -> bool:
    """Bind a worker which arrived before the dispatch response was persisted."""
    owner = str(getattr(flow_run, "id", "") or "")
    if owner:
        db.refresh(job, with_for_update={"key_share": True})
    if job.status in TERMINAL_CRAWL_JOB_STATUSES or job.status == "manual_action_required":
        return False
    if not owner or job.prefect_flow_run_id == owner:
        return True
    if job.status not in {"queued", "dispatching"}:
        return False
    expected_key = f"crawl-job:{job.id}"
    sequence = (job.resume_context or {}).get("manual_action_event_sequence")
    if sequence is not None:
        # A replacement can win the race with the HTTP response only when
        # Prefect identifies this exact operator resume, never a previous one.
        if getattr(flow_run, "idempotency_key", None) != f"{expected_key}:resume-{sequence}":
            return False
    elif job.prefect_flow_run_id or getattr(flow_run, "idempotency_key", None) not in (None, expected_key):
        return False
    job.prefect_flow_run_id = owner
    db.commit()
    return True


@flow(name="crawl-dispatch-flow", log_prints=True)
def crawl_dispatch_flow(
    crawl_job_id: str,
    dispatch_plan_id: str | None = None,
    *,
    session_factory: Any = None,
) -> dict[str, Any]:
    """Authoritative one-way Prefect crawl flow (ADR-0010).

    Reads frozen DispatchPlan & CrawlJob from PostgreSQL without mutating
    schedule/scope definitions, executes listing or detail tasks under
    per-source concurrency tags, pauses cleanly on ManualActionRequiredError,
    re-runs after operator resume, and syncs updated jobs to Meilisearch.
    """
    job_uuid = UUID(str(crawl_job_id))
    resolved_factory = session_factory or SessionLocal
    db = resolved_factory()
    try:
        crawl_job = CrawlJobRepository().get_crawl_job_by_id(db, job_uuid)
        if crawl_job is None:
            raise ValueError(f"CrawlJob not found: {crawl_job_id}")
        if (
            dispatch_plan_id is not None
            and crawl_job.dispatch_plan_id is not None
            and str(crawl_job.dispatch_plan_id) != str(dispatch_plan_id)
        ):
            raise ValueError(
                "DispatchPlan mismatch between trigger and authoritative CrawlJob"
            )
        authority = DispatchPlanService(db).load_execution_authority(job_uuid)
        if authority is None:
            raise ValueError(f"Execution authority not found for CrawlJob {crawl_job_id}")
        source_site = authority.dispatch_plan.content.source_site
        crawl_phase = authority.dispatch_plan.content.crawl_phase
        resolved_plan_id = str(authority.dispatch_plan.plan_id)
        flow_run = getattr(FlowRunContext.get(), "flow_run", None)
        owner = str(getattr(flow_run, "id", "") or "") or None
        identity = {
            "crawl_job_id": str(job_uuid), "dispatch_plan_id": resolved_plan_id,
            "source_site": source_site, "crawl_phase": crawl_phase,
        }
        if not _claim_flow(db, crawl_job, flow_run):
            return {**identity, "status": crawl_job.status, "skipped": True}
        if pause_sibling(db, crawl_job):
            return {**identity, "status": "paused_for_manual_action", "skipped": True}
    finally:
        db.close()

    with crawl_flow_owner(job_uuid, owner), measure_run("crawl", str(job_uuid), resolved_factory):
        try:
            if normalize_source_site(source_site) == "linkedin":
                result = _run_linkedin_dispatch_flow(
                    job_uuid=job_uuid, resolved_plan_id=resolved_plan_id, crawl_phase=crawl_phase,
                    authority=authority, session_factory=resolved_factory,
                )
            else:
                with browser_worker_scope(str(job_uuid)) as lease_owner:
                    result = _run_browser_dispatch(
                        source_site=source_site, crawl_phase=crawl_phase, job_uuid=job_uuid,
                        resolved_plan_id=resolved_plan_id, authority=authority,
                        resolved_factory=resolved_factory, lease_owner=lease_owner,
                    )
            # After the coordinator has drained writes and released all slots,
            # distinguish a source fence from an actual operator cancellation.
            with resolved_factory() as drained:
                current = CrawlJobRepository().get_crawl_job_by_id(drained, job_uuid)
                if current is not None and pause_sibling(drained, current):
                    return {**identity, "status": "paused_for_manual_action", "paused": False}
            return result
        except CrawlOwnerChanged as exc:
            logger.info("Stopping superseded crawl %s flow=%s", job_uuid, owner)
            return {**identity, "status": exc.status, "skipped": True}


def _run_browser_dispatch(
    *, source_site: str, crawl_phase: str, job_uuid: UUID, resolved_plan_id: str,
    authority: Any, resolved_factory: Any, lease_owner: str,
) -> dict[str, Any]:
    pause_count = 0
    try:
        if is_generic_source(source_site):
            return _run_generic_source_dispatch_flow(
                source_site=normalize_source_site(source_site),
                job_uuid=job_uuid,
                resolved_plan_id=resolved_plan_id,
                crawl_phase=crawl_phase,
                authority=authority,
                session_factory=resolved_factory,
            )

        while True:
            pre_status, pre_error, prior_resume_context, _ = _load_crawl_job_state(
                resolved_factory, job_uuid
            )
            if pre_status in {"failed", "completed", "manual_action_required"}:
                return {
                    "status": pre_status, "crawl_job_id": str(job_uuid), "skipped": True,
                    "dispatch_plan_id": resolved_plan_id, "source_site": source_site, "crawl_phase": crawl_phase,
                }
            if pre_status in {"cancelling", "cancelled"}:
                if pre_status == "cancelling":
                    _acknowledge_if_cancelling(
                        resolved_factory,
                        job_uuid,
                        reason=pre_error or "Cancelled before crawl task execution.",
                    )
                return {
                    "status": "cancelled",
                    "crawl_job_id": str(job_uuid),
                    "dispatch_plan_id": resolved_plan_id,
                    "source_site": source_site,
                    "crawl_phase": crawl_phase,
                }

            try:
                if crawl_phase == "listing":
                    task_result = run_listing_task.with_options(
                        tags=[f"source:{source_site}", "phase:listing"]
                    )(
                        crawl_job_id=str(job_uuid),
                        dispatch_plan_id=resolved_plan_id,
                        source_site=source_site,
                        lease_owner=lease_owner,
                        flow_run_id=expected_flow_owner(job_uuid),
                    )
                else:
                    task_result = run_detail_task.with_options(
                        tags=[f"source:{source_site}", "phase:detail"]
                    )(
                        crawl_job_id=str(job_uuid),
                        dispatch_plan_id=resolved_plan_id,
                        source_site=source_site,
                        lease_owner=lease_owner,
                        flow_run_id=expected_flow_owner(job_uuid),
                    )
            except ManualActionRequiredError as exc:
                reason = str(exc) or "manual_action_required"
                paused = _pause_for_manual_action(reason)
                if not paused:
                    return {
                        "status": "paused_for_manual_action",
                        "paused": False,
                        "crawl_job_id": str(job_uuid),
                        "dispatch_plan_id": resolved_plan_id,
                        "source_site": source_site,
                        "crawl_phase": crawl_phase,
                        "reason": reason,
                    }
                resumed_status, resumed_error, resumed_context, _ = (
                    _load_crawl_job_state(resolved_factory, job_uuid)
                )
                if resumed_status in {"cancelling", "cancelled"}:
                    if resumed_status == "cancelling":
                        _acknowledge_if_cancelling(
                            resolved_factory,
                            job_uuid,
                            reason=resumed_error
                            or "Cancelled while paused for manual action.",
                        )
                    return {
                        "status": "cancelled",
                        "crawl_job_id": str(job_uuid),
                        "dispatch_plan_id": resolved_plan_id,
                        "source_site": source_site,
                        "crawl_phase": crawl_phase,
                    }
                if resumed_status == "dispatching" or (
                    resumed_context is not None
                    and resumed_context != prior_resume_context
                ):
                    pause_count += 1
                    if pause_count >= MAX_MANUAL_ACTION_PAUSES:
                        return {
                            "status": "paused_for_manual_action",
                            "paused": True,
                            "crawl_job_id": str(job_uuid),
                            "dispatch_plan_id": resolved_plan_id,
                            "source_site": source_site,
                            "crawl_phase": crawl_phase,
                            "reason": (
                                f"max_manual_action_pauses_exceeded ({MAX_MANUAL_ACTION_PAUSES}): {reason}"
                            ),
                        }
                    continue
                return {
                    "status": "paused_for_manual_action",
                    "paused": True,
                    "crawl_job_id": str(job_uuid),
                    "dispatch_plan_id": resolved_plan_id,
                    "source_site": source_site,
                    "crawl_phase": crawl_phase,
                    "reason": reason,
                }

            post_status, post_error, post_resume_context, _ = _load_crawl_job_state(
                resolved_factory, job_uuid
            )
            if post_status == "manual_action_required":
                reason = post_error or "manual_action_required"
                paused = _pause_for_manual_action(reason)
                if not paused:
                    return {
                        "status": "paused_for_manual_action",
                        "paused": False,
                        "crawl_job_id": str(job_uuid),
                        "dispatch_plan_id": resolved_plan_id,
                        "source_site": source_site,
                        "crawl_phase": crawl_phase,
                        "reason": reason,
                    }
                resumed_status, resumed_error, resumed_context, _ = (
                    _load_crawl_job_state(resolved_factory, job_uuid)
                )
                if resumed_status in {"cancelling", "cancelled"}:
                    if resumed_status == "cancelling":
                        _acknowledge_if_cancelling(
                            resolved_factory,
                            job_uuid,
                            reason=resumed_error
                            or "Cancelled while paused for manual action.",
                        )
                    return {
                        "status": "cancelled",
                        "crawl_job_id": str(job_uuid),
                        "dispatch_plan_id": resolved_plan_id,
                        "source_site": source_site,
                        "crawl_phase": crawl_phase,
                    }
                if resumed_status in {"dispatching", "queued", "running"} or (
                    resumed_context is not None
                    and resumed_context != post_resume_context
                ):
                    pause_count += 1
                    if pause_count >= MAX_MANUAL_ACTION_PAUSES:
                        return {
                            "status": "paused_for_manual_action",
                            "paused": True,
                            "crawl_job_id": str(job_uuid),
                            "dispatch_plan_id": resolved_plan_id,
                            "source_site": source_site,
                            "crawl_phase": crawl_phase,
                            "reason": (
                                f"max_manual_action_pauses_exceeded ({MAX_MANUAL_ACTION_PAUSES}): {reason}"
                            ),
                        }
                    continue
                return {
                    "status": "paused_for_manual_action",
                    "paused": True,
                    "crawl_job_id": str(job_uuid),
                    "dispatch_plan_id": resolved_plan_id,
                    "source_site": source_site,
                    "crawl_phase": crawl_phase,
                    "reason": reason,
                }

            if post_status in {"cancelling", "cancelled"}:
                if post_status == "cancelling":
                    _acknowledge_if_cancelling(
                        resolved_factory,
                        job_uuid,
                        reason=post_error or "Cancelled by operator request.",
                    )
                return {
                    "status": "cancelled",
                    "crawl_job_id": str(job_uuid),
                    "dispatch_plan_id": resolved_plan_id,
                    "source_site": source_site,
                    "crawl_phase": crawl_phase,
                    "task_result": task_result,
                }

            ingested_job_ids = list(task_result.get("ingested_job_ids") or [])
            sync_summary = (
                sync_meilisearch_task(ingested_job_ids, session_factory=resolved_factory)
                if ingested_job_ids
                else {"synced_count": 0, "job_ids": []}
            )
            returncode = task_result.get("returncode", 0)
            if post_status != "failed" and returncode != 0:
                fail_reason = (
                    f"{source_site} {crawl_phase} worker exited with non-zero status ({returncode})."
                )
                _record_crawl_failure(
                    resolved_factory,
                    job_uuid=job_uuid,
                    crawl_phase=crawl_phase,
                    dispatch_plan_id=getattr(
                        getattr(authority, "dispatch_plan", None),
                        "plan_id",
                        None,
                    ),
                    payload={
                        "crawl_job_id": str(job_uuid),
                        "source_site": source_site,
                        "crawl_phase": crawl_phase,
                        "dispatch_plan_id": resolved_plan_id,
                        "status": "failed",
                        "returncode": returncode,
                        "error": fail_reason,
                    },
                    error_message=fail_reason,
                    emitted_by="prefect-control-plane",
                )
            final_status = (
                "failed"
                if post_status == "failed" or returncode != 0
                else "completed"
            )
            return {
                "status": final_status,
                "crawl_job_id": str(job_uuid),
                "dispatch_plan_id": resolved_plan_id,
                "source_site": source_site,
                "crawl_phase": crawl_phase,
                "task_result": task_result,
                "meilisearch_sync": sync_summary,
            }
    except CrawlOwnerChanged:
        raise
    except BaseException:
        try:
            current_status, current_error, _, _ = _load_crawl_job_state(
                resolved_factory, job_uuid
            )
            if current_status == "cancelling":
                _acknowledge_if_cancelling(
                    resolved_factory,
                    job_uuid,
                    reason=current_error or "Cancelled during Prefect crawl flow execution.",
                )
        except Exception:
            logger.exception(
                "Failed to acknowledge cancellation in BaseException handler for crawl_job_id=%s",
                job_uuid,
            )
        raise


@flow(name="scheduled-automation-dispatch-flow", log_prints=True)
def scheduled_automation_dispatch_flow(
    automation_id: str,
    *,
    session_factory: Any = None,
) -> dict[str, Any]:
    """Compile and freeze one authoritative DispatchPlan for a ScrapeSchedule and run it."""
    from app.services.dispatch_gate import dispatch_permit

    with dispatch_permit() as permitted:
        if not permitted:
            return {"status": "skipped", "reason": "maintenance", "automation_id": automation_id}
        return _dispatch_scheduled_automation(automation_id, session_factory)


def _dispatch_scheduled_automation(automation_id: str, session_factory: Any) -> dict[str, Any]:
    from app.models.schedule import ScrapeSchedule
    from app.services.deferred_schedules import TickSkipped
    from app.services.crawl_job_dispatch_service import CrawlJobDispatchService

    schedule_uuid = UUID(str(automation_id))
    db = (session_factory or SessionLocal)()
    try:
        schedule = (
            db.query(ScrapeSchedule)
            .filter(ScrapeSchedule.id == schedule_uuid)
            .one_or_none()
        )
        if schedule is None or schedule.lifecycle_state != "active" or not schedule.is_active:
            logger.warning(
                "Scheduled automation dispatch skipped for automation_id=%s: reason=automation_inactive_or_missing",
                schedule_uuid,
            )
            return {
                "status": "skipped",
                "automation_id": str(schedule_uuid),
                "reason": "automation_inactive_or_missing",
            }
        try:
            run = getattr(FlowRunContext.get(), "flow_run", None)
            scheduled = getattr(run, "expected_start_time", None)
            dispatch_result = CrawlJobDispatchService().dispatch_schedule_crawl_job(
                db,
                schedule=schedule,
                requested_by="prefect-schedule",
                trigger_type="schedule",
                triggered_at=scheduled if isinstance(scheduled, datetime) else None,
            )
        except TickSkipped as skipped:
            return {"status": "skipped", "automation_id": automation_id, "reason": str(skipped)}
        except Exception:
            logger.exception(
                "Scheduled automation dispatch raised for automation_id=%s source=%s",
                schedule_uuid,
                getattr(schedule, "source_site", None),
            )
            raise
        if dispatch_result.dispatch_status != "dispatched":
            logger.warning(
                "Scheduled automation dispatch non-dispatched for automation_id=%s crawl_job_id=%s status=%s reason=%s",
                schedule_uuid,
                dispatch_result.crawl_job.id,
                dispatch_result.dispatch_status,
                dispatch_result.dispatch_reason,
            )
        return {
            "status": dispatch_result.dispatch_status,
            **({"reason": dispatch_result.dispatch_reason} if dispatch_result.dispatch_reason else {}),
            "automation_id": str(schedule_uuid),
            "crawl_job_id": str(dispatch_result.crawl_job.id),
            "dispatch_plan_id": (
                str(dispatch_result.dispatch_plan.plan_id)
                if dispatch_result.dispatch_plan is not None
                else None
            ),
        }
    finally:
        db.close()
