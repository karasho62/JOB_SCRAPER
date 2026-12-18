"""Unit tests for Wave 10K enrichment pipeline timeout, retry, and partial-failure paths."""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta
from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID, uuid4

import pytest
from sqlalchemy import create_engine, event
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import sessionmaker
from sqlalchemy.orm.exc import NoResultFound
from sqlalchemy.pool import StaticPool

from app.database import Base
from app.models import (
    Company,
    CompanyEnrichmentRun,
    CompanyEnrichmentRunItem,
    EnrichmentRun,
    EnrichmentRunItem,
    Job,
    ManualJobEvidence,
)
from app.search.meilisearch_service import BatchedMeilisearchSyncBuffer
from app.services import ai_enrichment_service as ai_enrichment_mod
from app.services.ai_enrichment_service import (
    AIEnrichmentService,
    JobInsightValidationError,
)
from app.services.company_enrichment_run_service import CompanyEnrichmentRunService
from app.services.enrichment_run_service import (
    EnrichmentRunService,
    _run_sync_with_db_retry,
)


def _make_sqlite_factory() -> tuple[Any, sessionmaker[Any]]:
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )

    @event.listens_for(engine, "connect")
    def _enable_fk(dbapi_connection: Any, _record: Any) -> None:
        cursor = dbapi_connection.cursor()
        cursor.execute("PRAGMA foreign_keys=ON")
        cursor.close()

    Base.metadata.create_all(
        engine,
        tables=[
            table
            for table in Base.metadata.sorted_tables
            if not table.name.startswith("governance_")
        ],
    )
    return engine, sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)


def _seed_company(db: Any, suffix: str = "1") -> Company:
    company = Company(
        company_id=f"manual:wave10k-co-{suffix}",
        source_site="manual",
        source_company_id=f"manual:wave10k-co-{suffix}",
        name=f"Wave 10K Company {suffix}",
    )
    db.add(company)
    db.flush()
    return company


def _seed_manual_job(db: Any, company_id: Any, idx: int) -> Job:
    now = datetime(2026, 12, 10, 9, 0) + timedelta(minutes=idx)
    digest = f"{idx:064x}"
    job = Job(
        job_id=f"manual:wave10k-{idx}",
        source_site="manual",
        source_job_id=f"manual:wave10k-{idx}",
        company_id=company_id,
        title=f"Pipeline Engineer {idx}",
        description="Build fault-tolerant backend pipelines.",
        created_at=now,
    )
    db.add(job)
    db.flush()
    db.add(
        ManualJobEvidence(
            job_id=job.id,
            evidence_hash=digest,
            operator_authored_fields=["title", "description"],
        )
    )
    db.flush()
    return job


def test_run_sync_with_db_retry_exhausts_retryable_errors_and_stops_on_non_retryable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sleeps: list[float] = []

    async def fake_sleep(delay: float) -> None:
        sleeps.append(delay)

    monkeypatch.setattr("app.services.enrichment_run_service.asyncio.sleep", fake_sleep)

    rollbacks = 0

    def rollback() -> None:
        nonlocal rollbacks
        rollbacks += 1

    attempts = 0

    def always_deadlock() -> None:
        nonlocal attempts
        attempts += 1
        raise OperationalError("SELECT 1", {}, Exception("deadlock detected"))

    with pytest.raises(OperationalError, match="deadlock detected"):
        asyncio.run(
            _run_sync_with_db_retry(
                always_deadlock,
                rollback_fn=rollback,
                max_attempts=3,
            )
        )
    assert attempts == 3
    assert rollbacks == 3
    assert sleeps == [0.05, 0.1]

    sleeps.clear()
    rollbacks = 0
    non_retryable_attempts = 0

    def bad_value() -> None:
        nonlocal non_retryable_attempts
        non_retryable_attempts += 1
        raise ValueError("invalid payload")

    with pytest.raises(ValueError, match="invalid payload"):
        asyncio.run(
            _run_sync_with_db_retry(
                bad_value,
                rollback_fn=rollback,
                max_attempts=3,
            )
        )
    assert non_retryable_attempts == 1
    assert rollbacks == 1
    assert sleeps == []


def test_finalize_execution_settles_unsettled_items_precedence_and_promotes_waiting(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    engine, factory = _make_sqlite_factory()
    try:
        with factory() as db:
            company = _seed_company(db, "finalize")
            jobs = [_seed_manual_job(db, company.id, idx) for idx in range(1, 6)]

            partial_run = EnrichmentRun(
                id="run-partial-unsettled",
                source_type="manual_pending",
                status="running",
                job_ids=[str(job.id) for job in jobs[:3]],
                total_items=3,
                pending_items=1,
                completed_items=1,
                excluded_items=1,
            )
            exclusion_run = EnrichmentRun(
                id="run-exclusions-only",
                source_type="manual_pending",
                status="running",
                job_ids=[str(job.id) for job in jobs[3:5]],
                total_items=2,
                pending_items=0,
                completed_items=1,
                excluded_items=1,
            )
            waiting_run = EnrichmentRun(
                id="run-waiting-next",
                source_type="crawl_auto",
                status="waiting",
                job_ids=[],
                total_items=0,
                pending_items=0,
            )
            db.add_all([partial_run, exclusion_run, waiting_run])
            db.flush()

            db.add_all(
                [
                    EnrichmentRunItem(
                        run_id=partial_run.id,
                        job_id=cast(Any, jobs[0].id),
                        position=0,
                        status="completed",
                    ),
                    EnrichmentRunItem(
                        run_id=partial_run.id,
                        job_id=cast(Any, jobs[1].id),
                        position=1,
                        status="excluded",
                        error_code="JOB_NOT_FOUND",
                    ),
                    EnrichmentRunItem(
                        run_id=partial_run.id,
                        job_id=cast(Any, jobs[2].id),
                        position=2,
                        status="running",
                    ),
                    EnrichmentRunItem(
                        run_id=exclusion_run.id,
                        job_id=cast(Any, jobs[3].id),
                        position=0,
                        status="completed",
                    ),
                    EnrichmentRunItem(
                        run_id=exclusion_run.id,
                        job_id=cast(Any, jobs[4].id),
                        position=1,
                        status="excluded",
                        error_code="UNSUPPORTED_SITE",
                    ),
                ]
            )
            db.commit()

            service = EnrichmentRunService(db)
            dispatched: list[tuple[str, str]] = []

            def _fake_request(
                run_id: str,
                *,
                source_service: str = "enrichment-worker",
            ) -> bool:
                dispatched.append((run_id, source_service))
                return True

            monkeypatch.setattr(service, "request_run_execution", _fake_request)

            settled_partial = service._finalize_execution(str(partial_run.id))
            assert settled_partial.status == "completed_with_failures"
            assert settled_partial.pending_items == 0
            assert settled_partial.completed_items == 1
            assert settled_partial.failed_items == 1
            assert settled_partial.excluded_items == 1
            assert settled_partial.error_message == "1 item(s) failed"

            unsettled = (
                db.query(EnrichmentRunItem)
                .filter(
                    EnrichmentRunItem.run_id == partial_run.id,
                    EnrichmentRunItem.position == 2,
                )
                .one()
            )
            assert unsettled.status == "failed"
            assert unsettled.error_message == "Run finished with unsettled item"
            assert unsettled.error_code == "unsettled_item"

            # Still one active run (exclusion_run), so waiting_run must not promote yet.
            still_waiting = db.get(EnrichmentRun, waiting_run.id)
            assert still_waiting is not None and still_waiting.status == "waiting"
            assert dispatched == []

            settled_exclusions = service._finalize_execution(str(exclusion_run.id))
            assert settled_exclusions.status == "completed_with_exclusions"
            assert settled_exclusions.error_message is None

            promoted = db.get(EnrichmentRun, waiting_run.id)
            assert promoted is not None and promoted.status == "pending"
            assert dispatched == [(str(waiting_run.id), "enrichment-worker")]
    finally:
        engine.dispose()


def test_execute_run_flushes_sync_buffer_and_fails_run_on_abort_exception(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    engine, factory = _make_sqlite_factory()
    try:
        with factory() as db:
            company = _seed_company(db, "abort")
            job_ok = _seed_manual_job(db, company.id, 10)
            job_abort = _seed_manual_job(db, company.id, 11)
            run = EnrichmentRun(
                id="run-abort-flush",
                source_type="manual_pending",
                status="pending",
                job_ids=[str(job_ok.id), str(job_abort.id)],
                total_items=2,
                pending_items=2,
            )
            db.add(run)
            db.flush()
            db.add_all(
                [
                    EnrichmentRunItem(
                        run_id=run.id,
                        job_id=cast(Any, job_ok.id),
                        position=0,
                        status="pending",
                    ),
                    EnrichmentRunItem(
                        run_id=run.id,
                        job_id=cast(Any, job_abort.id),
                        position=1,
                        status="pending",
                    ),
                ]
            )
            db.commit()

            flushed_batches: list[list[UUID]] = []
            sync_buffer = BatchedMeilisearchSyncBuffer(
                batch_size=50,
                session_factory=None,
                sync_fn=lambda _db, ids: flushed_batches.append(list(ids)),
            )

            class _AbortError(RuntimeError):
                abort_run = True

            class _StubEnrichmentService:
                async def enrich_job_id(self, job_id: UUID) -> dict[str, object]:
                    if str(job_id) == str(job_ok.id):
                        return {"job_id": str(job_id), "status": "success"}
                    raise _AbortError("Upstream auth revoked")

            service = EnrichmentRunService(db)
            monkeypatch.setattr(service, "_resolve_run_concurrency", lambda: 1)

            with pytest.raises(_AbortError, match="Upstream auth revoked"):
                asyncio.run(
                    service.execute_run(
                        str(run.id),
                        enrichment_service=_StubEnrichmentService(),
                        meilisearch_sync_buffer=sync_buffer,
                    )
                )

            assert flushed_batches == [[UUID(str(job_ok.id))]]
            db.expire_all()
            persisted = db.get(EnrichmentRun, run.id)
            assert persisted is not None
            assert persisted.status == "completed_with_failures"
            assert persisted.completed_items == 1
            assert persisted.failed_items == 1
    finally:
        engine.dispose()


def test_execute_builtin_job_item_handles_missing_validation_sanitization_and_cancel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    engine, factory = _make_sqlite_factory()
    try:
        monkeypatch.setattr(ai_enrichment_mod, "SessionLocal", factory)
        monkeypatch.setattr(
            "app.ai.llm_client.get_llm_status",
            lambda _scope: {"provider": "test", "model": "test-model"},
        )

        with factory() as db:
            company = _seed_company(db, "builtin")
            job = _seed_manual_job(db, company.id, 20)
            db.commit()

            service = EnrichmentRunService(db)
            sync_buffer = BatchedMeilisearchSyncBuffer(batch_size=10, session_factory=None)
            sem = asyncio.Semaphore(1)

            # 1. Missing job returns deterministic error payload.
            ai_service = AIEnrichmentService()
            ai_service.insight_extractor = cast(Any, SimpleNamespace())
            missing_result = asyncio.run(
                service._execute_builtin_job_item(
                    ai_service,
                    uuid4(),
                    sync_buffer=sync_buffer,
                    cached_llm_client=None,
                    cached_llm_runtime_status=None,
                    db_semaphore=sem,
                )
            )
            assert missing_result["status"] == "error"
            assert missing_result["error"] == "job not found"

            # 2. Validation errors surface without masking.
            class _ValidationExtractor:
                async def extract_with_runtime(self, **_kwargs: Any) -> Any:
                    raise JobInsightValidationError("experience contract invalid")

            ai_service.insight_extractor = cast(Any, _ValidationExtractor())
            res_val = asyncio.run(
                service._execute_builtin_job_item(
                    ai_service,
                    UUID(str(job.id)),
                    sync_buffer=sync_buffer,
                    cached_llm_client=None,
                    cached_llm_runtime_status=None,
                    db_semaphore=sem,
                )
            )
            assert res_val["status"] == "error"
            assert res_val["error"] == "experience contract invalid"

            # 3. Unexpected exceptions are sanitized via safe_llm_error_message.
            class _LeakingExtractor:
                async def extract_with_runtime(self, **_kwargs: Any) -> Any:
                    raise RuntimeError("http://operator:supersecret@10.0.0.5/v1 timed out")

            ai_service.insight_extractor = cast(Any, _LeakingExtractor())
            res_err = asyncio.run(
                service._execute_builtin_job_item(
                    ai_service,
                    UUID(str(job.id)),
                    sync_buffer=sync_buffer,
                    cached_llm_client=None,
                    cached_llm_runtime_status=None,
                    db_semaphore=sem,
                )
            )
            assert res_err["status"] == "error"
            assert "supersecret" not in str(res_err["error"])

            # 4. CancelledError must propagate instead of returning an error dict.
            class _CancellingExtractor:
                async def extract_with_runtime(self, **_kwargs: Any) -> Any:
                    raise asyncio.CancelledError()

            ai_service.insight_extractor = cast(Any, _CancellingExtractor())
            with pytest.raises(asyncio.CancelledError):
                asyncio.run(
                    service._execute_builtin_job_item(
                        ai_service,
                        UUID(str(job.id)),
                        sync_buffer=sync_buffer,
                        cached_llm_client=None,
                        cached_llm_runtime_status=None,
                        db_semaphore=sem,
                    )
                )
    finally:
        engine.dispose()


def test_company_enrichment_run_partial_all_failed_outer_failure_and_retry_edges(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    engine, factory = _make_sqlite_factory()
    try:
        with factory() as db:
            c1 = _seed_company(db, "co-1")
            c2 = _seed_company(db, "co-2")
            c3 = _seed_company(db, "co-3")
            c4_deleted = _seed_company(db, "co-deleted")
            c4_deleted.is_deleted = True

            partial_run = CompanyEnrichmentRun(
                id="co-run-partial",
                mode="generate_missing",
                requested_limit=2,
                status="pending",
                total_items=2,
                pending_items=2,
            )
            all_failed_run = CompanyEnrichmentRun(
                id="co-run-all-failed",
                mode="generate_missing",
                requested_limit=1,
                status="running",
                total_items=1,
                pending_items=0,
                failed_items=1,
            )
            deleted_retry_run = CompanyEnrichmentRun(
                id="co-run-deleted-retry",
                mode="generate_missing",
                requested_limit=1,
                status="failed",
                total_items=1,
                pending_items=0,
                failed_items=1,
            )
            db.add_all([partial_run, all_failed_run, deleted_retry_run])
            db.flush()
            db.add_all(
                [
                    CompanyEnrichmentRunItem(
                        run_id=partial_run.id,
                        company_id=cast(Any, c1.id),
                        position=0,
                        status="pending",
                    ),
                    CompanyEnrichmentRunItem(
                        run_id=partial_run.id,
                        company_id=cast(Any, c2.id),
                        position=1,
                        status="pending",
                    ),
                    CompanyEnrichmentRunItem(
                        run_id=all_failed_run.id,
                        company_id=cast(Any, c3.id),
                        position=0,
                        status="failed",
                        error_message="TimeoutError: company LLM request timed out",
                    ),
                    CompanyEnrichmentRunItem(
                        run_id=deleted_retry_run.id,
                        company_id=cast(Any, c4_deleted.id),
                        position=0,
                        status="failed",
                        error_message="Earlier error",
                    ),
                ]
            )
            db.commit()

            service = CompanyEnrichmentRunService(db)
            monkeypatch.setattr(service, "_resolve_run_concurrency", lambda: 1)

            class _PartialCompanyService:
                async def enrich_company_id(
                    self,
                    company_id: UUID,
                    *,
                    force: bool = False,
                    web_search_enabled: bool = False,
                    **_extra: Any,
                ) -> dict[str, object]:
                    del force, web_search_enabled
                    if str(company_id) == str(c1.id):
                        return {"company_id": str(company_id)}
                    raise TimeoutError("company generation timed out")

            finished_partial = asyncio.run(
                service.execute_run(
                    str(partial_run.id),
                    enrichment_service=_PartialCompanyService(),
                )
            )
            assert finished_partial.status == "completed_with_failures"
            assert finished_partial.completed_items == 1
            assert finished_partial.failed_items == 1
            assert (finished_partial.error_message or "").startswith("1 item(s) failed. First error:")

            settled_failed = service._finalize_execution(str(all_failed_run.id))
            assert settled_failed.status == "failed"
            assert settled_failed.completed_items == 0
            assert settled_failed.failed_items == 1
            assert settled_failed.error_message == "TimeoutError: company LLM request timed out"

            # Deleted companies cannot be retried; unknown run IDs return None.
            assert service.create_retry_run_from_failed_items("missing-run") is None
            with pytest.raises(ValueError, match="has no failed items to retry"):
                service.create_retry_run_from_failed_items(str(deleted_retry_run.id))

            # Missing run during unexpected outer failure raises NoResultFound.
            monkeypatch.setattr(
                service,
                "_prepare_execution",
                lambda _run_id: (
                    None,
                    SimpleNamespace(
                        items=[SimpleNamespace(id="missing-item", company_id=uuid4(), canonical_employer_id=None)],
                        companies={},
                        names={},
                        force=False,
                        web_search_enabled=False,
                        concurrency=1,
                    ),
                ),
            )
            monkeypatch.setattr(
                service,
                "_finalize_execution",
                lambda _run_id: (_ for _ in ()).throw(RuntimeError("unexpected finalize crash")),
            )
            with pytest.raises(NoResultFound, match="Company Enrichment run not found"):
                asyncio.run(service.execute_run("missing-run-id"))
    finally:
        engine.dispose()
