"""Prefect 3 AI job & Canonical Employer enrichment flows (interactive + batch)."""

from __future__ import annotations

import asyncio
import inspect
import logging
import threading
from dataclasses import dataclass
from datetime import datetime
from functools import partial
from typing import Any

from prefect import flow, task
from prefect.context import FlowRunContext
from sqlalchemy.orm import load_only

from app.ai.gateway import LLMUpstreamError, safe_llm_error_message
from app.ai.schemas import CanonicalEmployerProfileOutput, JobInsightOutput
from app.database import SessionLocal, runtime_table_names
from app.models.company_enrichment_run import CompanyEnrichmentRun, CompanyEnrichmentRunItem
from app.models.enrichment_run import EnrichmentRun, EnrichmentRunItem
from app.search.meilisearch_service import BatchedMeilisearchSyncBuffer
from app.services.ai_enrichment_service import AIEnrichmentService
from app.services.ai_runtime_settings_service import AIRuntimeSettingsService
from app.services.company_enrichment_run_service import CompanyEnrichmentRunService
from app.services.company_enrichment_service import CompanyEnrichmentService
from app.services.enrichment_run_service import EnrichmentRunService
from app.services.job_reuse import exact_plan
from app.utils.async_work import await_owned, run_sync_step
from app.utils.time import utc_now_naive
from app.workflows.crawl_flows import sync_meilisearch_task
from app.workflows.enrichment_batch_items import (
    item_session,
    prepare_company_request,
    prepare_job_request,
    publish_company_batch_entry,
    publish_job_batch_entry,
)

logger = logging.getLogger(__name__)


def _load_batch_adapter():
    """Lazy-import BatchEnrichmentAdapter from app.ai.batch_adapter (Stage 4A)."""
    from app.ai.batch_adapter import BatchEnrichmentAdapter

    return BatchEnrichmentAdapter


def _resolve_batch_adapter(
    db: Any, *, scope: str = "jobs", batch_adapter: Any = None
) -> Any:
    """Resolve a concrete BatchEnrichmentAdapter instance via Stage 4A factory."""
    if batch_adapter is not None:
        return batch_adapter

    adapter_cls = _load_batch_adapter()
    if not getattr(adapter_cls, "__abstractmethods__", None):
        init_vars = getattr(
            getattr(adapter_cls, "__init__", None),
            "__code__",
            type("_", (), {"co_varnames": ()})(),
        ).co_varnames
        return adapter_cls(db=db) if "db" in init_vars else adapter_cls()

    from app.ai.batch_adapter import build_batch_adapter

    runtime_settings = AIRuntimeSettingsService(db).get_effective_settings(scope=scope)
    return build_batch_adapter(
        runtime_settings.llm_provider or "",
        runtime_settings=runtime_settings,
    )


def _resolve_batch_llm_status(db: Any, adapter: Any, *, scope: str = "jobs") -> dict[str, Any]:
    provider = getattr(adapter, "provider_name", None)
    model = getattr(adapter, "model", None)
    if not provider and "app_runtime_settings" in runtime_table_names(db):
        try:
            effective = AIRuntimeSettingsService(db).get_effective_settings(scope=scope)
            provider = effective.llm_provider
            if provider == "gemini":
                model = model or effective.gemini_model
            elif provider in {"anthropic", "claude"}:
                model = model or effective.anthropic_model
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                "Failed to resolve batch LLM runtime status for scope=%s (%s)",
                scope,
                type(exc).__name__,
            )
    return {
        "active_provider": provider or "batch",
        "active_model": model,
    }


def _submit_with_optional_system_prompt(
    adapter: Any,
    batch_items: list[Any],
    *,
    shared_system_prompt: str,
    display_name: str,
) -> Any:
    try:
        sig = inspect.signature(adapter.submit_batch)
        accepts_shared = "shared_system_prompt" in sig.parameters or any(
            param.kind == inspect.Parameter.VAR_KEYWORD
            for param in sig.parameters.values()
        )
    except (TypeError, ValueError):
        accepts_shared = True
    if accepts_shared:
        return adapter.submit_batch(
            batch_items,
            shared_system_prompt=shared_system_prompt,
            display_name=display_name,
        )
    return adapter.submit_batch(batch_items, display_name=display_name)


def _fetch_results_with_output_type(
    adapter: Any,
    batch_id: str,
    *,
    output_type: type[Any],
    results_uri: str | None,
) -> Any:
    try:
        sig = inspect.signature(adapter.fetch_results)
        accepts_output_type = "output_type" in sig.parameters or any(
            param.kind == inspect.Parameter.VAR_KEYWORD
            for param in sig.parameters.values()
        )
    except (TypeError, ValueError):
        accepts_output_type = True
    if accepts_output_type:
        return adapter.fetch_results(
            batch_id,
            output_type=output_type,
            results_uri=results_uri,
        )
    return adapter.fetch_results(batch_id, results_uri=results_uri)


@dataclass(frozen=True)
class _BatchOwner:
    started_at: datetime | None
    flow_id: str | None

    def matches(self, run) -> bool:
        # A fast worker may be claimed before dispatch saves the initial flow ID.
        return (
            run is not None
            and run.started_at == self.started_at
            and (not self.flow_id or run.prefect_flow_run_id == self.flow_id)
        )


@dataclass(frozen=True)
class _BatchSubmission:
    operation: Any
    count: int
    owner: _BatchOwner


def _submission_status(run_id: str, run: Any) -> dict[str, Any]:
    return {
        "run_id": run_id,
        "execution_mode": "batch",
        "status": run.status if run is not None else "missing",
        "provider_batch_id": getattr(run, "provider_batch_id", None),
    }


def _lock_submission(db: Any, run_id: str, company: bool) -> Any:
    model = CompanyEnrichmentRun if company else EnrichmentRun
    return db.get(model, run_id, populate_existing=True, with_for_update=True)


def _submission_active(run: Any) -> bool:
    return bool(run is not None and run.status == "running" and not run.provider_batch_id)


def _settle_stopped_submission(
    db: Any, run: Any, company: bool, batch_id: str | None = None
) -> dict[str, Any] | None:
    """The submitting worker has drained and can acknowledge an operator stop."""
    if company or run.status not in ("stopping", "cancelled") or run.provider_batch_id:
        return None
    if batch_id:
        # Preserve the provider receipt for audit without enabling polling.
        run.provider_batch_id = batch_id
    if run.status == "stopping":
        EnrichmentRunService(db)._finalize_stopping_run(run)
    result = _submission_status(run.id, run)
    db.commit()
    return result


def _fail_submission(
    db: Any, run_id: str, company: bool, owner: _BatchOwner, exc: Exception
) -> dict[str, Any] | None:
    db.rollback()
    run = _lock_submission(db, run_id, company)
    if not owner.matches(run):
        return _submission_status(run_id, run)
    if not _submission_active(run):
        return _settle_stopped_submission(db, run, company)
    service: CompanyEnrichmentRunService | EnrichmentRunService = (
        CompanyEnrichmentRunService(db) if company else EnrichmentRunService(db)
    )
    service.mark_run_failed(run_id, safe_llm_error_message(exc))
    db.commit()
    return None


def _prepare_submission(
    factory: Any, run_id: str, company: bool, supplied: Any
) -> dict[str, Any] | _BatchSubmission:
    """Claim once and persist exclusions and evidence before releasing the connection."""
    with factory() as db:
        company_service = CompanyEnrichmentRunService(db) if company else None
        job_service = None if company else EnrichmentRunService(db)
        service: CompanyEnrichmentRunService | EnrichmentRunService
        if company_service is not None:
            service = company_service
        else:
            assert job_service is not None
            service = job_service
        run = service.claim_run(run_id)
        if run is None:
            return _submission_status(run_id, service.get_run(run_id))
        owner = _BatchOwner(run.started_at, run.prefect_flow_run_id)
        if not _submission_active(run):
            run = _lock_submission(db, run_id, company)
            if owner.matches(run):
                return _settle_stopped_submission(db, run, company) or _submission_status(run_id, run)
            return _submission_status(run_id, run)
        try:
            if not company and exact_plan(run) is not None:
                raise ValueError("Manual exact reuse cannot submit a provider batch")
            adapter = _resolve_batch_adapter(db, scope="companies" if company else "jobs", batch_adapter=supplied)
            fingerprints: dict[str, Any] = {}
            related_ids: dict[str, Any] = {}
            if company_service is not None:
                company_items = company_service.list_run_items(run_id)
                prompt, requests, skipped = prepare_company_request(db, run, company_items)
                count = len(requests)
                operation = partial(
                    _submit_with_optional_system_prompt, adapter, requests,
                    shared_system_prompt=prompt, display_name=f"company-enrichment-{run_id}",
                )
            else:
                assert job_service is not None
                job_items = job_service.list_run_items(run_id, status="pending")
                if not hasattr(adapter, "submit_batch"):
                    operation = partial(
                        adapter.submit_job_enrichment_batch,
                        run_id=run_id,
                        job_ids=[str(item.job_id) for item in job_items],
                    )
                    count = len(job_items)
                    skipped = []
                else:
                    prompt, requests, skipped = prepare_job_request(
                        db, run_id, job_items, fingerprints=fingerprints, related_ids=related_ids,
                    )
                    count = len(requests)
                    operation = partial(
                        _submit_with_optional_system_prompt, adapter, requests,
                        shared_system_prompt=prompt, display_name=f"job-enrichment-{run_id}",
                    )

            # Evidence preparation can be long. Recheck operator intent before
            # issuing an external request or persisting changes to the items.
            run = _lock_submission(db, run_id, company)
            if not owner.matches(run):
                return _submission_status(run_id, run)
            if not _submission_active(run):
                return _settle_stopped_submission(db, run, company) or _submission_status(run_id, run)
            run.execution_mode = "batch"
            if fingerprints:
                run.run_snapshot = {
                    **(run.run_snapshot or {}),
                    "batch_input_fingerprints": fingerprints,
                    "batch_related_job_ids": related_ids,
                }
            now = utc_now_naive()
            for item, reason in skipped:
                item.status = "failed" if company else "excluded"
                item.error_message = reason
                item.completed_at = now
            if not count:
                db.flush()
                finalized = service._finalize_execution(run_id)
                return {**_submission_status(run_id, finalized), "submitted_items": 0}
            db.commit()
            return _BatchSubmission(operation, count, owner)
        except Exception as exc:
            stopped = _fail_submission(db, run_id, company, owner, exc)
            if stopped:
                return stopped
            raise


def _finish_submission(
    factory: Any,
    run_id: str,
    company: bool,
    submission: _BatchSubmission,
    batch_id: str | None = None,
    exc: Exception | None = None,
) -> dict[str, Any] | None:
    with factory() as db:
        if exc is not None:
            return _fail_submission(db, run_id, company, submission.owner, exc)
        run = _lock_submission(db, run_id, company)
        if not submission.owner.matches(run):
            return _submission_status(run_id, run)
        if not _submission_active(run):
            return _settle_stopped_submission(db, run, company, batch_id) or _submission_status(run_id, run)
        run.provider_batch_id = batch_id
        result = {**_submission_status(run_id, run), "submitted_items": submission.count}
        db.commit()
        return result


async def _submit_enrichment_batch(
    factory: Any, run_id: str, company: bool, adapter: Any
) -> dict[str, Any]:
    submission = await run_sync_step(_prepare_submission, factory, run_id, company, adapter)
    if not isinstance(submission, _BatchSubmission):
        return dict(submission)
    try:
        result = await _call_adapter(submission.operation)
        raw = _field(result, "provider_batch_id") or _field(result, "batch_id")
        batch_id = str(raw or "").strip()
        if not batch_id or len(batch_id) > 255:
            raise ValueError("Provider returned an invalid batch identifier")
    except Exception as exc:
        stopped = await run_sync_step(_finish_submission, factory, run_id, company, submission, exc=exc)
        if stopped:
            return dict(stopped)
        raise
    finished = await run_sync_step(_finish_submission, factory, run_id, company, submission, batch_id)
    if finished is not None:
        return dict(finished)
    return _submission_status(run_id, None)


async def _submit_owned_batch(
    factory: Any, run_id: str, *, company: bool, adapter: Any
) -> dict[str, Any]:
    # External submission is not idempotent. On cancellation let the owner
    # finish saving the provider handle before Prefect tears down this task.
    owner = asyncio.create_task(_submit_enrichment_batch(factory, run_id, company, adapter))
    result: dict[str, Any] = await await_owned(owner)
    return result


@task(name="submit-job-batch-enrichment-task", retries=1, retry_delay_seconds=15)
async def submit_job_batch_enrichment_task(
    run_id: str,
    *,
    session_factory: Any = None,
    batch_adapter: Any = None,
) -> dict[str, Any]:
    """Submit a persisted EnrichmentRun to the configured Provider Batch API."""
    return await _submit_owned_batch(
        session_factory or SessionLocal, run_id, company=False, adapter=batch_adapter,
    )



def _interactive_job_result(db, run, sync_buffer):
    # Older service implementations don't fill the buffer. Only those
    # runs need a fallback read, and only the identifiers are required.
    completed_job_ids = []
    if sync_buffer.total_flushed == 0 and sync_buffer.pending_count == 0:
        completed_job_ids = [
            str(item.job_id)
            for item in db.query(EnrichmentRunItem.job_id)
            .filter(
                EnrichmentRunItem.run_id == run.id,
                EnrichmentRunItem.status == "completed",
            )
            .all()
        ]
    status = run.status
    completed_items = int(run.completed_items or 0)
    failed_items = int(run.failed_items or 0)
    return status, completed_items, failed_items, completed_job_ids


@flow(name="job-enrichment-run-flow", log_prints=True)
async def job_enrichment_run_flow(
    run_id: str,
    execution_mode: str = "interactive",
    *,
    session_factory: Any = None,
    enrichment_service: Any = None,
    batch_adapter: Any = None,
) -> dict[str, Any]:
    """Execute a persisted Job EnrichmentRun in interactive or provider-batch mode."""
    normalized_mode = (
        "batch"
        if str(execution_mode or "").strip().lower() == "batch"
        else "interactive"
    )
    resolved_factory = session_factory or SessionLocal
    if normalized_mode == "batch":
        return await submit_job_batch_enrichment_task(
            run_id,
            session_factory=resolved_factory,
            batch_adapter=batch_adapter,
        )

    synced_chunks_count = 0
    synced_chunk_job_ids: list[str] = []
    synced_chunks_lock = threading.Lock()

    def _sync_batch_chunk(_db: Any, batch: Any) -> Any:
        nonlocal synced_chunks_count
        chunk_ids = [str(jid) for jid in batch]
        if not chunk_ids:
            return
        chunk_res = sync_meilisearch_task(chunk_ids, session_factory=resolved_factory)
        with synced_chunks_lock:
            synced_chunks_count += int((chunk_res or {}).get("synced_count") or 0)
            synced_chunk_job_ids.extend(
                str(jid) for jid in (chunk_res or {}).get("job_ids", [])
            )
        return chunk_res

    sync_buffer = BatchedMeilisearchSyncBuffer(
        batch_size=50,
        sync_fn=_sync_batch_chunk,
        manages_own_session=True,
    )

    db = resolved_factory()
    try:
        service = EnrichmentRunService(db)
        context = FlowRunContext.get()
        if context is not None and context.flow_run is not None:
            service.execution_flow_run_id = str(context.flow_run.id)
        try:
            sig = inspect.signature(service.execute_run)
            accepts_buffer = "meilisearch_sync_buffer" in sig.parameters or any(
                p.kind == inspect.Parameter.VAR_KEYWORD
                for p in sig.parameters.values()
            )
        except (TypeError, ValueError):
            accepts_buffer = False
        if accepts_buffer:
            run = await service.execute_run(
                run_id,
                enrichment_service=enrichment_service,
                meilisearch_sync_buffer=sync_buffer,
            )
        else:
            run = await service.execute_run(
                run_id, enrichment_service=enrichment_service
            )
        status, completed_items, failed_items, completed_job_ids = await run_sync_step(
            _interactive_job_result, db, run, sync_buffer,
        )
    finally:
        try:
            await run_sync_step(db.close)
        finally:
            await run_sync_step(sync_buffer.flush)

    if sync_buffer.total_flushed > 0:
        sync_summary = {
            "synced_count": synced_chunks_count,
            "job_ids": synced_chunk_job_ids,
        }
    elif completed_job_ids:
        sync_summary = await run_sync_step(
            sync_meilisearch_task, completed_job_ids, session_factory=resolved_factory
        )
    else:
        sync_summary = {"synced_count": 0, "job_ids": []}
    return {
        "run_id": run_id,
        "execution_mode": "interactive",
        "status": status,
        "completed_items": completed_items,
        "failed_items": failed_items,
        "meilisearch_sync": sync_summary,
    }


@dataclass(frozen=True)
class _ProviderBatch:
    run_id: str
    batch_id: str
    company: bool

    @property
    def model(self):
        return CompanyEnrichmentRun if self.company else EnrichmentRun


def _active_batches(factory) -> list[_ProviderBatch]:
    """Return plain identifiers. No ORM object crosses a provider wait."""
    batches: list[_ProviderBatch] = []
    with factory() as db:
        tables = runtime_table_names(db)
        if EnrichmentRun.__tablename__ in tables:
            db.rollback()  # End any schema inspection transaction before Prefect I/O.
            EnrichmentRunService(db).reconcile_terminal_stopping_runs()
        for model in (EnrichmentRun, CompanyEnrichmentRun):
            if model.__tablename__ not in tables:
                continue
            rows = (
                db.query(model.id, model.provider_batch_id)
                .filter(
                    model.execution_mode == "batch",
                    model.status == "running",
                    model.provider_batch_id.isnot(None),
                )
                .order_by(model.created_at, model.id)
            )
            batches.extend(
                _ProviderBatch(run_id, batch_id, model is CompanyEnrichmentRun)
                for run_id, batch_id in rows if batch_id
            )
    return batches


def _poll_adapter(factory, company, adapter):
    with factory() as db:
        scope = "companies" if company else "jobs"
        resolved = _resolve_batch_adapter(db, scope=scope, batch_adapter=adapter)
        status = {} if company else _resolve_batch_llm_status(db, resolved, scope=scope)
        return resolved, status


async def _call_adapter(operation, *args, **kwargs):
    """Support both asynchronous providers and blocking SDK adapters."""
    if inspect.iscoroutinefunction(operation):
        return await operation(*args, **kwargs)
    result = await run_sync_step(operation, *args, **kwargs)
    return await result if inspect.isawaitable(result) else result


def _field(value, key, default=None):
    if isinstance(value, dict):
        return value.get(key, default)
    return getattr(value, key, default)


def _index_results(results, *, company: bool) -> dict[str, Any]:
    by_id: dict[str, Any] = {}
    for entry in results:
        target = _field(entry, "custom_id") or (
            _field(entry, "canonical_employer_id") or _field(entry, "company_id")
            if company else _field(entry, "job_id")
        )
        if target:
            by_id.setdefault(str(target), entry)
    return by_id


_BATCH_COMMIT_SIZE = 25


def _settle_batch(
    factory, batch: _ProviderBatch, *, failure: str | None, results,
    llm_status, synced_job_ids, linked_companies,
) -> bool:
    """Recheck ownership after polling, then commit bounded, resumable groups."""
    model = batch.model
    item_model = CompanyEnrichmentRunItem if batch.company else EnrichmentRunItem
    company_publisher = CompanyEnrichmentService(llm=object()) if batch.company else None
    job_publisher = None if batch.company else AIEnrichmentService()
    by_id = _index_results(results, company=batch.company)
    fingerprints: dict[str, Any] | None = None
    related_ids: dict[str, Any] = {}

    while True:
        job_ids: list[str] = []
        company_ids: set = set()
        with factory() as db:
            # Another poll may have settled the run, or an operator may
            # have stopped it while this worker awaited a remote result.
            columns = [model.id, model.status]
            if not batch.company and fingerprints is None:
                columns.append(EnrichmentRun.run_snapshot)
            run = (
                db.query(model)
                .options(load_only(*columns))
                .filter(
                    model.id == batch.run_id,
                    model.execution_mode == "batch",
                    model.provider_batch_id == batch.batch_id,
                    model.status == "running",
                )
                .with_for_update(skip_locked=True)
                .one_or_none()
            )
            if run is None:
                return False
            service = CompanyEnrichmentRunService(db) if batch.company else EnrichmentRunService(db)
            if failure:
                service.mark_run_failed(batch.run_id, failure)
                db.commit()
                return True

            if not batch.company and fingerprints is None:
                snapshot = run.run_snapshot if isinstance(run.run_snapshot, dict) else {}
                fingerprints = snapshot.get("batch_input_fingerprints", {})
                related_ids = snapshot.get("batch_related_job_ids", {})
            items = (
                db.query(item_model)
                .filter(item_model.run_id == batch.run_id, item_model.status.in_(("pending", "running")))
                .order_by(item_model.position, item_model.id)
                .limit(_BATCH_COMMIT_SIZE)
                .all()
            )
            for item in items:
                target = str(item.canonical_employer_id or item.company_id) if batch.company else str(item.job_id)
                entry = by_id.get(target)
                error = _field(entry, "error") or _field(entry, "error_message")
                if entry is None:
                    kind = "company" if batch.company else "job"
                    error = f"Provider batch {batch.batch_id} returned no result for {kind} {target}"
                elif not _field(entry, "ok", True) and not error:
                    error = "Batch item failed"

                item.status = "failed"
                if not error:
                    output = _field(entry, "parsed_output", entry)
                    if batch.company:
                        assert company_publisher is not None
                        ok, error = publish_company_batch_entry(
                            resolved_factory=lambda: item_session(db),
                            company_enrichment_service=company_publisher,
                            company_id=item.company_id, canonical_employer_id=item.canonical_employer_id,
                            parsed_output=output, linked_companies=company_ids,
                        )
                        item.status = "completed" if ok else "failed"
                    else:
                        assert job_publisher is not None
                        ok, item.status, error = publish_job_batch_entry(
                            resolved_factory=lambda: item_session(db),
                            ai_service=job_publisher, job_id=item.job_id, parsed_output=output,
                            llm_status=llm_status,
                            expected_fingerprint=fingerprints.get(target) if fingerprints is not None else None,
                            frozen_related_job_ids=related_ids.get(target),
                        )
                        if ok:
                            job_ids.append(target)
                settled_at = utc_now_naive()
                item.error_message = str(error) if error else None
                if not batch.company and item.status == "failed" and not getattr(item, "error_code", None):
                    item.error_code = "batch_item_failed"
                if item.started_at is None:
                    item.started_at = settled_at
                item.completed_at = settled_at

            last = len(items) < _BATCH_COMMIT_SIZE
            if last:
                db.flush()
                service._finalize_execution(batch.run_id)
            else:
                db.commit()
            synced_job_ids.extend(job_ids)
            linked_companies.update(company_ids)
        if last:
            return True


def _sync_batch_companies(factory, company_ids):
    with factory() as db:
        CompanyEnrichmentService(llm=object())._sync_linked_company_jobs_best_effort(db, company_ids)


@flow(name="poll-batch-enrichment-runs-flow", log_prints=True)
async def poll_batch_enrichment_runs_flow(
    *,
    session_factory: Any = None,
    batch_adapter: Any = None,
    company_batch_adapter: Any = None,
) -> dict[str, Any]:
    """Poll providers outside transactions and publish only current, unsettled work."""
    factory = session_factory or SessionLocal
    settled_runs: list[str] = []
    pending_runs: list[str] = []
    settled_company_runs: list[str] = []
    pending_company_runs: list[str] = []
    synced_job_ids: list[str] = []
    linked_companies: set = set()
    adapters = {}
    sync_summary = {"synced_count": 0}
    batches = await run_sync_step(_active_batches, factory)
    first_error = None
    try:
        for batch in batches:
            llm_status: dict[str, Any] = {}
            try:
                if batch.company not in adapters:
                    supplied = (company_batch_adapter or batch_adapter) if batch.company else batch_adapter
                    adapters[batch.company] = await run_sync_step(_poll_adapter, factory, batch.company, supplied)
                adapter, llm_status = adapters[batch.company]
                poll = await _call_adapter(adapter.poll_batch, batch.batch_id)
                if _field(poll, "provider_batch_id", batch.batch_id) != batch.batch_id:
                    raise ValueError("Provider returned a different batch identifier")
                state = str(_field(poll, "status", "")).lower()
                failure = None
                results = []
                if state in {"failed", "expired", "cancelled"}:
                    failure = str(_field(poll, "error") or f"Provider batch {batch.batch_id} ended with status={state}")
                elif state == "completed":
                    results = _field(poll, "results")
                    if results is None and hasattr(adapter, "fetch_results"):
                        results = await _call_adapter(
                            _fetch_results_with_output_type, adapter, batch.batch_id,
                            output_type=CanonicalEmployerProfileOutput if batch.company else JobInsightOutput,
                            results_uri=_field(poll, "results_uri"),
                        )
                else:
                    pending_runs.append(batch.run_id)
                    if batch.company:
                        pending_company_runs.append(batch.run_id)
                    continue

                settled = await run_sync_step(
                    _settle_batch, factory, batch, failure=failure, results=results or (),
                    llm_status=llm_status, synced_job_ids=synced_job_ids,
                    linked_companies=linked_companies,
                )
                if settled:
                    settled_runs.append(batch.run_id)
                    if batch.company:
                        settled_company_runs.append(batch.run_id)
            except Exception as exc:
                # Continue independent remote batches even if one provider is down.
                logger.warning("Batch poll failed for run %s: %s", batch.run_id, safe_llm_error_message(exc))
                is_terminal_provider_error = getattr(exc, "abort_run", False) or (
                    isinstance(exc, LLMUpstreamError) and not exc.retryable
                )
                if is_terminal_provider_error:
                    try:
                        settled = await run_sync_step(
                            _settle_batch,
                            factory,
                            batch,
                            failure=safe_llm_error_message(exc),
                            results=(),
                            llm_status=llm_status,
                            synced_job_ids=synced_job_ids,
                            linked_companies=linked_companies,
                        )
                        if settled:
                            settled_runs.append(batch.run_id)
                            if batch.company:
                                settled_company_runs.append(batch.run_id)
                    except Exception:
                        logger.warning(
                            "Failed to settle terminal batch run %s",
                            batch.run_id,
                            exc_info=True,
                        )
                if first_error is None:
                    first_error = exc
        if first_error is not None:
            raise first_error
    finally:
        if synced_job_ids:
            try:
                sync_summary = await run_sync_step(
                    sync_meilisearch_task, list(dict.fromkeys(synced_job_ids)), session_factory=factory,
                )
            except Exception:
                logger.warning("Batch job search synchronization failed", exc_info=True)
        if linked_companies:
            try:
                await run_sync_step(_sync_batch_companies, factory, sorted(linked_companies, key=str))
            except Exception:
                logger.warning("Batch employer search synchronization failed", exc_info=True)
    return {
        "checked": len(batches),
        "settled_runs": settled_runs,
        "pending_runs": pending_runs,
        "settled_company_runs": settled_company_runs,
        "pending_company_runs": pending_company_runs,
        "synced_jobs": sync_summary["synced_count"],
    }


@flow(name="canonical-employer-enrichment-flow", log_prints=True)
async def canonical_employer_enrichment_flow(
    run_id: str,
    execution_mode: str = "interactive",
    *,
    session_factory: Any = None,
    enrichment_service: Any = None,
    batch_adapter: Any = None,
) -> dict[str, Any]:
    """Execute a persisted Canonical Employer / Company enrichment run."""
    normalized_mode = (
        "batch"
        if str(execution_mode or "").strip().lower() == "batch"
        else "interactive"
    )
    resolved_factory = session_factory or SessionLocal
    if normalized_mode == "batch":
        return await _submit_owned_batch(
            resolved_factory, run_id, company=True, adapter=batch_adapter,
        )

    db = resolved_factory()
    service = CompanyEnrichmentRunService(db)
    try:
        run: CompanyEnrichmentRun = await service.execute_run(
            run_id,
            enrichment_service=enrichment_service,
        )
        return {
            "run_id": run.id,
            "execution_mode": normalized_mode,
            "status": run.status,
            "completed_items": int(run.completed_items or 0),
            "failed_items": int(run.failed_items or 0),
        }
    finally:
        await run_sync_step(db.close)
