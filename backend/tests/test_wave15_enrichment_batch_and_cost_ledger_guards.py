"""Wave 15A regression tests for enrichment batch counters, usage ledgers, and partial-failure guards."""

from __future__ import annotations

import json
from typing import Any, cast
from uuid import uuid4

import httpx
from pydantic import ValidationError
import pytest
from sqlalchemy import UUID as SQLAlchemyUUID, create_engine
from sqlalchemy.dialects.postgresql import UUID as PostgreSQLUUID
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.ai.batch_adapter import (
    AnthropicBatchAdapter,
    GeminiBatchAdapter,
    _safe_non_negative_int,
    _safe_optional_non_negative_int,
)
from app.ai.system_one import (
    ChoiceQuestion,
    NativeSystemOneClient,
    SystemOneRequest,
    SystemOneUsage,
)
from app.database import Base
from app.models.canonical_employer import CanonicalEmployer, CompanyIndustry
from app.models.company import Company
from app.models.company_enrichment_run import (
    CompanyEnrichmentRun,
    CompanyEnrichmentRunItem,
)
from app.models.crawl_job import CrawlJob
from app.models.enrichment_run import EnrichmentRun, EnrichmentRunItem
from app.models.job import Job
from app.services.company_enrichment_run_service import CompanyEnrichmentRunService
from app.services.crawl_snapshots.snapshot_metrics import _to_int as _snapshot_to_int
from app.services.enrichment_run_service import EnrichmentRunService


@compiles(SQLAlchemyUUID, "sqlite")
@compiles(PostgreSQLUUID, "sqlite")
def _compile_uuid_sqlite(_type: Any, _compiler: Any, **_kwargs: Any) -> str:
    return "CHAR(32)"


def _col_uuid() -> Any:
    return uuid4()


def _create_enrichment_sqlite_factory():
    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(
        engine,
        tables=(
            CompanyIndustry.__table__,
            CanonicalEmployer.__table__,
            Company.__table__,
            Job.__table__,
            CrawlJob.__table__,
            EnrichmentRun.__table__,
            EnrichmentRunItem.__table__,
            CompanyEnrichmentRun.__table__,
            CompanyEnrichmentRunItem.__table__,
        ),
    )
    return engine, sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)


@pytest.mark.asyncio
async def test_batch_adapter_safe_counter_and_anthropic_usage_ledger_guards() -> None:
    assert _safe_non_negative_int(True) == 0
    assert _safe_non_negative_int(False) == 0
    assert _safe_non_negative_int(float("inf")) == 0
    assert _safe_non_negative_int(float("-inf")) == 0
    assert _safe_non_negative_int(float("nan")) == 0
    assert _safe_non_negative_int(-7) == 0
    assert _safe_non_negative_int("bad") == 0
    assert _safe_non_negative_int("42") == 42

    assert _safe_optional_non_negative_int(None) is None
    assert _safe_optional_non_negative_int(True) is None
    assert _safe_optional_non_negative_int(float("inf")) is None
    assert _safe_optional_non_negative_int("bad") is None
    assert _safe_optional_non_negative_int(-5) == 0
    assert _safe_optional_non_negative_int("128") == 128

    # GeminiBatchAdapter.poll_batch safely ignores bool/negative/non-numeric stats
    def _gemini_handler(request: httpx.Request) -> httpx.Response:
        assert request.method == "GET"
        return httpx.Response(
            200,
            json={
                "done": True,
                "metadata": {
                    "state": "JOB_STATE_SUCCEEDED",
                    "batchStats": {
                        "successfulRequestCount": True,
                        "failedRequestCount": "bad",
                        "requestCount": -4,
                    },
                },
                "response": {"responsesFile": "files/res-1"},
            },
        )

    gemini_adapter = GeminiBatchAdapter(
        api_key="test-key",
        http_client_factory=lambda: httpx.AsyncClient(
            transport=httpx.MockTransport(_gemini_handler)
        ),
    )
    gemini_poll = await gemini_adapter.poll_batch("batches/123")
    assert gemini_poll.status == "completed"
    assert gemini_poll.completed_count == 0
    assert gemini_poll.failed_count == 0
    assert gemini_poll.total_count == 0

    # AnthropicBatchAdapter.poll_batch reports partial failure counters accurately and rejects zero-success failures.
    anthropic_calls = 0

    def _anthropic_handler(_request: httpx.Request) -> httpx.Response:
        nonlocal anthropic_calls
        anthropic_calls += 1
        if anthropic_calls == 1:
            return httpx.Response(
                200,
                json={
                    "id": "msgbatch_partial",
                    "processing_status": "ended",
                    "results_url": "https://api.anthropic.com/v1/messages/batches/msgbatch_partial/results",
                    "request_counts": {
                        "succeeded": 2,
                        "errored": 1,
                        "canceled": 1,
                        "expired": 1,
                        "processing": 0,
                    },
                },
            )
        return httpx.Response(
            200,
            json={
                "id": "msgbatch_failed",
                "processing_status": "ended",
                "request_counts": {
                    "succeeded": 0,
                    "errored": 3,
                    "canceled": 0,
                    "expired": 0,
                    "processing": 0,
                },
            },
        )

    anthropic_adapter = AnthropicBatchAdapter(
        api_key="test-key",
        http_client_factory=lambda: httpx.AsyncClient(
            transport=httpx.MockTransport(_anthropic_handler)
        ),
    )
    partial_poll = await anthropic_adapter.poll_batch("msgbatch_partial")
    assert partial_poll.status == "completed"
    assert partial_poll.completed_count == 2
    assert partial_poll.failed_count == 3
    assert partial_poll.total_count == 5

    failed_poll = await anthropic_adapter.poll_batch("msgbatch_failed")
    assert failed_poll.status == "failed"
    assert failed_poll.completed_count == 0
    assert failed_poll.failed_count == 3

    # AnthropicBatchAdapter.parse_jsonl_results sanitizes bool/corrupted/negative token usage without failing the batch.
    jsonl_body = "\n".join(
        [
            json.dumps(
                {
                    "custom_id": "job-empty",
                    "result": {
                        "type": "succeeded",
                        "message": {
                            "content": [],
                            "usage": {
                                "cache_read_input_tokens": True,
                                "cache_creation_input_tokens": -10,
                            },
                        },
                    },
                }
            ),
            json.dumps(
                {
                    "custom_id": "job-ok",
                    "result": {
                        "type": "succeeded",
                        "message": {
                            "content": [{"type": "text", "text": "Plain summary"}],
                            "usage": {
                                "cache_read_input_tokens": "not-an-int",
                                "cache_creation_input_tokens": 250,
                            },
                        },
                    },
                }
            ),
        ]
    )
    decoded = anthropic_adapter.parse_jsonl_results(jsonl_body)
    assert len(decoded) == 2
    assert decoded[0].ok is False
    assert decoded[0].cache_read_input_tokens is None
    assert decoded[0].cache_creation_input_tokens == 0
    assert decoded[1].ok is True
    assert decoded[1].cache_read_input_tokens is None
    assert decoded[1].cache_creation_input_tokens == 250


@pytest.mark.asyncio
async def test_system_one_usage_rejects_boolean_token_and_cost_fields() -> None:
    with pytest.raises(ValidationError):
        SystemOneUsage(input_tokens=cast(Any, True), output_tokens=5)
    with pytest.raises(ValidationError):
        SystemOneUsage(input_tokens=5, output_tokens=cast(Any, False))
    with pytest.raises(ValidationError):
        SystemOneUsage(input_tokens=5, output_tokens=5, cost=cast(Any, True))
    with pytest.raises(ValidationError):
        SystemOneUsage(input_tokens=5, output_tokens=5, cost=float("nan"))
    with pytest.raises(ValidationError):
        SystemOneUsage(input_tokens=-1, output_tokens=0)

    valid = SystemOneUsage(input_tokens=120, output_tokens=45, cost=0.012)
    assert valid.input_tokens == 120

    def _bool_usage_handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "id": "sys1-bool",
                "model": "gpt-test",
                "answers": {
                    "match": {
                        "type": "choice",
                        "choice": "yes",
                        "confidence": 0.9,
                        "probabilities": {"yes": 0.9, "no": 0.1},
                    }
                },
                "usage": {
                    "input_tokens": True,
                    "output_tokens": 10,
                    "cost": 0.01,
                },
            },
        )

    client = NativeSystemOneClient(
        endpoint="https://system-one.example/v1/eval",
        api_key="test-key",
        http_client=httpx.AsyncClient(transport=httpx.MockTransport(_bool_usage_handler)),
    )
    try:
        outcome = await client.evaluate(
            SystemOneRequest(
                state={"title": "Engineer"},
                model="gpt-test",
                questions={
                    "match": ChoiceQuestion(
                        criteria={"yes": "Fits", "no": "Does not fit"}
                    )
                },
            )
        )
    finally:
        await client.aclose()
    assert outcome.status == "invalid"
    assert outcome.error_code == "invalid_response"


def test_enrichment_run_pending_gate_and_snapshot_metric_counter_guards() -> None:
    assert _snapshot_to_int(True) == 0
    assert _snapshot_to_int(False) == 0
    assert _snapshot_to_int(float("inf")) == 0
    assert _snapshot_to_int(float("-inf")) == 0
    assert _snapshot_to_int(float("nan")) == 0
    assert _snapshot_to_int("bad") == 0
    assert _snapshot_to_int("17") == 17

    assert EnrichmentRunService._safe_non_negative_int(True) == 0
    assert EnrichmentRunService._safe_non_negative_int(float("inf")) == 0
    assert EnrichmentRunService._safe_non_negative_int(-3) == 0

    run = EnrichmentRun(
        id="run-gate",
        source_type="crawl_auto",
        status="waiting",
        total_items=2,
        pending_items=2,
        completed_items=0,
        failed_items=0,
        cancelled_items=0,
        excluded_items=0,
    )
    corrupted_crawl = CrawlJob(
        id=_col_uuid(),
        source_site="jobsdb",
        status="completed",
        metrics={
            "items_emitted": True,
            "ingest_items_seen": "corrupt",
            "ingest_items_failed": float("inf"),
            "ingest_dead_lettered": -5,
        },
    )
    gate = EnrichmentRunService._evaluate_crawl_auto_pending_gate(
        run,
        runtime_ready=True,
        resolved_crawl_job=corrupted_crawl,
        settled_event_count=cast(Any, True),
    )
    assert gate == {"reason": "queued_for_execution"}

    waiting_crawl = CrawlJob(
        id=_col_uuid(),
        source_site="jobsdb",
        status="completed",
        metrics={
            "items_emitted": 5,
            "ingest_items_seen": 1,
            "ingest_items_failed": 1,
            "ingest_dead_lettered": 0,
        },
    )
    waiting_gate = EnrichmentRunService._evaluate_crawl_auto_pending_gate(
        run,
        runtime_ready=True,
        resolved_crawl_job=waiting_crawl,
        settled_event_count=0,
    )
    assert waiting_gate == {
        "reason": "waiting_for_ingest_settle",
        "emitted_items": 5,
        "settled_items": 3,
        "crawl_job_status": "completed",
    }

    # _compute_in_progress_items clamps negative drift to 0 and returns 0 when terminal
    drift_run = EnrichmentRun(
        id="run-drift",
        source_type="manual",
        status="running",
        total_items=2,
        pending_items=1,
        completed_items=2,
        failed_items=1,
        cancelled_items=0,
        excluded_items=0,
    )
    svc = EnrichmentRunService(cast(Any, object()))
    assert svc._compute_in_progress_items(drift_run) == 0
    drift_run.status = "completed_with_failures"
    assert svc._compute_in_progress_items(drift_run) == 0


def test_job_and_company_enrichment_partial_failure_ledger_and_counters() -> None:
    engine, factory = _create_enrichment_sqlite_factory()
    try:
        with factory() as db:
            co = Company(
                id=_col_uuid(),
                company_id="partial-co",
                source_site="jobsdb",
                source_company_id="partial-co",
                name="Partial Co",
            )
            db.add(co)
            db.flush()

            jobs = [
                Job(
                    id=_col_uuid(),
                    job_id=f"jobsdb:p-{idx}",
                    source_site="jobsdb",
                    source_job_id=f"p-{idx}",
                    company_id=co.id,
                    title=f"Job {idx}",
                    description="Description",
                )
                for idx in range(4)
            ]
            crawl_job = CrawlJob(
                id=_col_uuid(),
                source_site="jobsdb",
                trigger_type="manual",
                status="completed",
                request_payload={},
                metrics={},
            )
            db.add_all([*jobs, crawl_job])
            db.flush()

            run = EnrichmentRun(
                id="job-partial-run",
                source_type="crawl_auto",
                trigger_crawl_job_id=cast(Any, crawl_job.id),
                status="running",
                job_ids=[str(job.id) for job in jobs],
                total_items=4,
                pending_items=1,
                completed_items=0,
                failed_items=0,
                cancelled_items=0,
                excluded_items=0,
            )
            db.add(run)
            db.flush()
            statuses = ("completed", "failed", "excluded", "running")
            for pos, (job, status) in enumerate(zip(jobs, statuses, strict=True)):
                db.add(
                    EnrichmentRunItem(
                        id=f"item-{pos}",
                        run_id=run.id,
                        job_id=cast(Any, job.id),
                        position=pos,
                        status=status,
                        error_message="explicit err" if status == "failed" else None,
                    )
                )
            db.commit()

            service = EnrichmentRunService(db)
            settled = service._finalize_execution("job-partial-run")
            assert settled.status == "completed_with_failures"
            assert settled.completed_items == 1
            assert settled.failed_items == 2
            assert settled.excluded_items == 1
            assert settled.pending_items == 0
            assert settled.cancelled_items == 0
            assert settled.error_message == "2 item(s) failed"

            db.refresh(crawl_job)
            assert crawl_job.metrics == {
                "ai_run_id": "job-partial-run",
                "ai_total_items": 4,
                "ai_completed_items": 1,
                "ai_failed_items": 2,
            }

            # mark_run_failed preserves completed/excluded items and folds running/pending into failed.
            abort_run = EnrichmentRun(
                id="job-abort-run",
                source_type="manual",
                status="running",
                job_ids=[str(job.id) for job in jobs[:3]],
                total_items=3,
                pending_items=1,
                completed_items=1,
                failed_items=0,
                cancelled_items=0,
                excluded_items=0,
            )
            db.add(abort_run)
            db.flush()
            for pos, (job, status) in enumerate(zip(jobs[:3], ("completed", "excluded", "pending"), strict=True)):
                db.add(
                    EnrichmentRunItem(
                        id=f"abort-item-{pos}",
                        run_id=abort_run.id,
                        job_id=cast(Any, job.id),
                        position=pos,
                        status=status,
                    )
                )
            db.commit()
            aborted = service.mark_run_failed("job-abort-run", "provider 401")
            assert aborted is not None
            assert aborted.status == "completed_with_failures"
            assert aborted.completed_items == 1
            assert aborted.failed_items == 1
            assert aborted.excluded_items == 1

            # CompanyEnrichmentRunService partial failure + all-failed counter outcomes
            co_run = CompanyEnrichmentRun(
                id="co-partial-run",
                status="running",
                mode="generate_missing",
                requested_limit=2,
                total_items=2,
                pending_items=0,
                completed_items=0,
                failed_items=0,
            )
            db.add(co_run)
            db.flush()
            db.add_all(
                [
                    CompanyEnrichmentRunItem(
                        id="co-item-0",
                        run_id=co_run.id,
                        company_id=cast(Any, co.id),
                        position=0,
                        status="completed",
                    ),
                    CompanyEnrichmentRunItem(
                        id="co-item-1",
                        run_id=co_run.id,
                        company_id=cast(Any, co.id),
                        position=1,
                        status="failed",
                        error_message="quota exceeded",
                    ),
                ]
            )
            db.commit()

            co_service = CompanyEnrichmentRunService(db)
            finished_co = co_service._finalize_execution("co-partial-run")
            assert finished_co.status == "completed_with_failures"
            assert finished_co.completed_items == 1
            assert finished_co.failed_items == 1
            assert finished_co.error_message == "1 item(s) failed. First error: quota exceeded"

            co_fail_run = CompanyEnrichmentRun(
                id="co-allfail-run",
                status="running",
                mode="generate_missing",
                requested_limit=1,
                total_items=1,
                pending_items=1,
                completed_items=0,
                failed_items=0,
            )
            db.add(co_fail_run)
            db.flush()
            db.add(
                CompanyEnrichmentRunItem(
                    id="co-fail-item-0",
                    run_id=co_fail_run.id,
                    company_id=cast(Any, co.id),
                    position=0,
                    status="pending",
                )
            )
            db.commit()
            failed_co = co_service.mark_run_failed("co-allfail-run", "abort")
            assert failed_co is not None
            assert failed_co.status == "failed"
            assert failed_co.completed_items == 0
            assert failed_co.failed_items == 1
    finally:
        engine.dispose()
