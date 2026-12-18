from __future__ import annotations

import asyncio
from datetime import datetime
from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID, uuid4

import pytest
from fastapi import HTTPException
from sqlalchemy import create_engine, event
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.orm.exc import NoResultFound
from sqlalchemy.pool import StaticPool

from app.api import companies as companies_api
from app.database import Base
from app.models import CanonicalEmployer, Company
from app.models.company_enrichment_run import CompanyEnrichmentRun, CompanyEnrichmentRunItem
from app.search import meilisearch_service as meili_mod
from app.services import company_enrichment_run_service as run_service_mod
from app.services.ai_runtime_settings_service import ProfileRuntimeNotReadyError
from app.services.company_enrichment_run_service import CompanyEnrichmentRunService
from app.services.company_enrichment_service import CompanyEnrichmentService


def _make_sqlite_factory() -> tuple[Any, sessionmaker[Session]]:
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


def _seed_employer_and_company(
    db: Session,
    *,
    suffix: str,
    employer: CanonicalEmployer | None = None,
    ai_description: str | None = None,
    is_deleted: bool = False,
) -> tuple[CanonicalEmployer, Company]:
    if employer is None:
        employer = CanonicalEmployer(
            canonical_name=f"Employer {suffix}",
            normalized_key=f"employer-{suffix}",
            ai_description=ai_description,
            ai_description_updated_at=datetime(2026, 12, 1, 0, 0, 0) if ai_description else None,
        )
        db.add(employer)
        db.flush()

    company = Company(
        company_id=f"manual:wave16b-{suffix}",
        source_site="manual",
        source_company_id=f"manual:wave16b-{suffix}",
        name=f"Wave 16B Co {suffix}",
        canonical_employer_id=employer.id,
        ai_description=ai_description,
        ai_description_updated_at=datetime(2026, 12, 1, 0, 0, 0) if ai_description else None,
        is_deleted=is_deleted,
    )
    db.add(company)
    db.flush()
    return employer, company


def test_company_run_explicit_target_dedup_validation_and_empty_runs() -> None:
    engine, factory = _make_sqlite_factory()
    try:
        with factory() as db:
            emp1, co1_a = _seed_employer_and_company(db, suffix="1a")
            _, co1_b = _seed_employer_and_company(db, suffix="1b", employer=emp1)
            _, co_deleted = _seed_employer_and_company(db, suffix="del", is_deleted=True)
            _, co2 = _seed_employer_and_company(db, suffix="2")
            db.commit()

            service = CompanyEnrichmentRunService(db)

            # _explicit_targets preserves request order, filters missing/deleted,
            # deduplicates by canonical_employer_id (keeping first), and obeys limit.
            missing_id = str(uuid4())
            selected = service._explicit_targets(
                [
                    str(co1_a.id),
                    str(co1_a.id),
                    str(co1_b.id),
                    str(co_deleted.id),
                    missing_id,
                    str(co2.id),
                ],
                limit=2,
            )
            assert selected == [
                (cast(UUID, co1_a.id), cast(UUID, emp1.id)),
                (cast(UUID, co2.id), cast(UUID, co2.canonical_employer_id)),
            ]
            assert len(service._explicit_targets([str(co1_a.id), str(co2.id)], limit=1)) == 1

            # Validation errors on _eligible_company_query and create_pending_run.
            with pytest.raises(ValueError, match="Unsupported Company Enrichment mode"):
                service._eligible_company_query("bogus_mode")
            with pytest.raises(ValueError, match="requested_limit must be positive"):
                service.create_pending_run(requested_limit=0)
            with pytest.raises(ValueError, match="Unsupported execution_mode"):
                service.create_pending_run(requested_limit=5, execution_mode="streaming")

            # Empty resolved target list returns None without inserting a run.
            assert (
                service.create_pending_run(
                    requested_limit=5,
                    company_ids=[str(co_deleted.id), str(uuid4())],
                )
                is None
            )
            assert db.query(CompanyEnrichmentRun).count() == 0
    finally:
        engine.dispose()


def test_company_run_execute_run_isolates_item_failures_and_skips_inactive_context(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    engine, factory = _make_sqlite_factory()
    try:
        with factory() as db:
            _, co_fail = _seed_employer_and_company(db, suffix="fail")
            _, co_ok = _seed_employer_and_company(db, suffix="ok")
            db.commit()

            run_svc = CompanyEnrichmentRunService(db)
            run = run_svc.create_pending_run(
                requested_limit=2,
                company_ids=[str(co_fail.id), str(co_ok.id)],
            )
            assert run is not None
            run_id = str(run.id)
            db.commit()

            flushed_buffers = 0

            class _FakeBuffer:
                def __init__(self, **_kw: Any) -> None:
                    pass

                def flush(self) -> None:
                    nonlocal flushed_buffers
                    flushed_buffers += 1

            monkeypatch.setattr(meili_mod, "BatchedMeilisearchSyncBuffer", _FakeBuffer)
            monkeypatch.setattr(run_service_mod, "sync_company_ids_best_effort", lambda *_a, **_kw: None, raising=False)

            class _WorkerService:
                llm = object()

                async def enrich_company_id(
                    self,
                    company_id: UUID,
                    *,
                    force: bool = False,
                    web_search_enabled: bool = False,
                    meilisearch_sync_buffer: Any = None,
                    canonical_employer_id: UUID | None = None,
                    db_semaphore: Any = None,
                ) -> dict[str, Any]:
                    assert force is False
                    assert web_search_enabled is False
                    assert meilisearch_sync_buffer is not None
                    assert canonical_employer_id is not None
                    assert db_semaphore is not None
                    if company_id == co_fail.id:
                        raise RuntimeError("transient LLM failure")
                    return {"company_id": str(company_id), "ai_description": "Clean description"}

            finished = asyncio.run(run_svc.execute_run(run_id, enrichment_service=_WorkerService()))
            assert finished.status == "completed_with_failures"
            assert flushed_buffers == 1

            items = (
                db.query(CompanyEnrichmentRunItem)
                .filter(CompanyEnrichmentRunItem.run_id == run.id)
                .order_by(CompanyEnrichmentRunItem.position.asc())
                .all()
            )
            assert items[0].status == "failed"
            assert (
                items[0].error_message is not None
                and "RuntimeError" in items[0].error_message
            )
            assert items[1].status == "completed"
            assert items[1].error_message is None

            # Calling execute_run when _prepare_execution yields context=None returns existing run immediately.
            monkeypatch.setattr(run_svc, "_prepare_execution", lambda _rid: (finished, None))
            assert asyncio.run(run_svc.execute_run(run_id)) is finished
    finally:
        engine.dispose()


def test_company_enrichment_service_employer_dedup_mirror_reuse_and_missing_primary(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    engine, factory = _make_sqlite_factory()
    try:
        with factory() as db:
            emp_blank, co1_a = _seed_employer_and_company(db, suffix="blank-a")
            _, co1_b = _seed_employer_and_company(db, suffix="blank-b", employer=emp_blank)

            existing_desc = (
                "An established enterprise technology provider building reliable B2B data workflows "
                "and cloud analytics software across Asia Pacific markets."
            )
            emp_rich = CanonicalEmployer(
                canonical_name="Rich Employer",
                normalized_key="rich-employer",
                ai_description=existing_desc,
                ai_description_updated_at=datetime(2026, 12, 1, 0, 0, 0),
            )
            db.add(emp_rich)
            db.flush()
            # Company row itself is missing ai_description while its CanonicalEmployer already has one.
            _, co_mirror = _seed_employer_and_company(
                db, suffix="mirror", employer=emp_rich, ai_description=None
            )

            emp_orphan, _ = _seed_employer_and_company(
                db, suffix="orphan-deleted", is_deleted=True
            )
            db.commit()

            svc = CompanyEnrichmentService(llm=object())
            monkeypatch.setattr(
                svc,
                "_prepare_company_prompt",
                lambda company, _db, _ws: f"PROMPT:{company.id}",
            )

            prepared_non_force = svc._prepare_profiles(
                [co1_a, co1_b, co_mirror], db, force=False, web_search_enabled=False
            )
            # Shared canonical_employer_id only schedules prompt for the first company.
            assert prepared_non_force[0].prompt == f"PROMPT:{co1_a.id}"
            assert prepared_non_force[1].prompt is None
            # Company without description whose CanonicalEmployer already has one needs mirror only, not prompt.
            assert prepared_non_force[2].prompt is None
            assert prepared_non_force[2].needs_mirror is True

            prepared_forced = svc._prepare_profiles(
                [co_mirror], db, force=True, web_search_enabled=False
            )
            assert prepared_forced[0].prompt == f"PROMPT:{co_mirror.id}"

            # _load_primary_company_for_employer and enrich_canonical_employer raise NoResultFound if all soft-deleted.
            with pytest.raises(NoResultFound, match="No active companies linked"):
                svc._load_primary_company_for_employer(db, cast(UUID, emp_orphan.id))
            with pytest.raises(NoResultFound, match="No active companies linked"):
                asyncio.run(svc.enrich_canonical_employer(cast(UUID, emp_orphan.id), db))
    finally:
        engine.dispose()


def test_companies_api_batch_gates_dedup_and_sync_buffer_flush_on_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    engine, factory = _make_sqlite_factory()
    try:
        with factory() as db:
            # _ensure_company_web_search_available / _ensure_company_batch_mode_supported 409 gates.
            class _FakeRuntimeSettings:
                def __init__(self, _db: Session) -> None:
                    pass

                def get_profile_runtime_metadata(self, _profile: str) -> Any:
                    return SimpleNamespace(
                        web_search_available=False,
                        web_search_reason="Tavily key missing",
                    )

                def get_effective_settings(self, _profile: str) -> Any:
                    return SimpleNamespace(llm_provider="openai")

            monkeypatch.setattr(companies_api, "AIRuntimeSettingsService", _FakeRuntimeSettings)
            companies_api._ensure_company_web_search_available(db, False)
            with pytest.raises(HTTPException) as ws_exc:
                companies_api._ensure_company_web_search_available(db, True)
            assert ws_exc.value.status_code == 409
            assert "Tavily key missing" in str(ws_exc.value.detail)

            with pytest.raises(HTTPException) as ws_batch_exc:
                companies_api._ensure_company_batch_mode_supported(
                    db, execution_mode="batch", web_search_enabled=True
                )
            assert ws_batch_exc.value.status_code == 409

            with pytest.raises(HTTPException) as prov_exc:
                companies_api._ensure_company_batch_mode_supported(
                    db,
                    execution_mode="batch",
                    web_search_enabled=False,
                    effective_settings=SimpleNamespace(llm_provider="openai"),
                )
            assert prov_exc.value.status_code == 409
            assert "openai" in str(prov_exc.value.detail)

            companies_api._ensure_company_batch_mode_supported(
                db,
                execution_mode="batch",
                web_search_enabled=False,
                effective_settings=SimpleNamespace(llm_provider="gemini"),
            )

            # create_company_enrichment_run & retry_failed_company_enrichment_run slot/422/404/400 edges.
            monkeypatch.setattr(
                companies_api,
                "ensure_profile_runtime_ready",
                lambda _p: SimpleNamespace(llm_provider="gemini"),
            )
            serialized_sentinel = {"id": "active-run-stub"}
            monkeypatch.setattr(companies_api, "_serialize_run", lambda _run, _db: serialized_sentinel)

            class _SlotOccupiedRunService:
                def __init__(self, _db: Session) -> None:
                    pass

                def lock_active_slot_for_dispatch(self) -> Any:
                    return SimpleNamespace(id=uuid4())

            monkeypatch.setattr(companies_api, "CompanyEnrichmentRunService", _SlotOccupiedRunService)
            assert companies_api.create_company_enrichment_run(request=None, db=db) is serialized_sentinel
            assert companies_api.retry_failed_company_enrichment_run("any-id", db=db) is serialized_sentinel

            class _EmptySlotRunService:
                def __init__(self, _db: Session) -> None:
                    pass

                def lock_active_slot_for_dispatch(self) -> None:
                    return None

                def create_pending_run(self, **_kw: Any) -> None:
                    return None

                def get_run(self, _run_id: str) -> Any:
                    if _run_id == "missing":
                        return None
                    return SimpleNamespace(web_search_enabled=False, execution_mode="interactive")

                def create_retry_run_from_failed_items(self, _run_id: str) -> Any:
                    raise ValueError("Only partial or failed runs can retry failed items")

            monkeypatch.setattr(companies_api, "CompanyEnrichmentRunService", _EmptySlotRunService)
            with pytest.raises(HTTPException) as req_exc:
                companies_api.create_company_enrichment_run(request=None, db=db)
            assert req_exc.value.status_code == 422

            empty_resp = companies_api.create_company_enrichment_run(
                request=companies_api.CompanyEnrichmentRunRequest(mode="generate_missing", requested_limit=5),
                db=db,
            )
            assert empty_resp == {"status": "empty", "run": None}

            with pytest.raises(HTTPException) as not_found_exc:
                companies_api.retry_failed_company_enrichment_run("missing", db=db)
            assert not_found_exc.value.status_code == 404

            with pytest.raises(HTTPException) as invalid_retry_exc:
                companies_api.retry_failed_company_enrichment_run("completed-run", db=db)
            assert invalid_retry_exc.value.status_code == 400

            # _prepare_direct_company & _prepare_batch_companies validation + deduplication.
            emp_shared, co_first = _seed_employer_and_company(db, suffix="batch-1")
            _, co_dup_emp = _seed_employer_and_company(db, suffix="batch-dup", employer=emp_shared)
            rich_text = (
                "Global engineering consultancy specializing in distributed financial infrastructure, "
                "cloud security operations, and enterprise platform reliability."
            )
            _, co_already_enriched = _seed_employer_and_company(
                db, suffix="batch-rich", ai_description=rich_text
            )
            _, co_second = _seed_employer_and_company(db, suffix="batch-2")
            _, co_soft_deleted = _seed_employer_and_company(db, suffix="batch-del", is_deleted=True)
            db.commit()

            with pytest.raises(HTTPException) as direct_404:
                companies_api._prepare_direct_company(db, co_soft_deleted.id)
            assert direct_404.value.status_code == 404

            with pytest.raises(HTTPException) as batch_404:
                companies_api._prepare_batch_companies(db, [co_first.id, co_soft_deleted.id])
            assert batch_404.value.status_code == 404

            prepared_batch = companies_api._prepare_batch_companies(
                db,
                [co_first.id, co_dup_emp.id, co_already_enriched.id, co_second.id],
            )
            assert [c.id for c in prepared_batch] == [co_first.id, co_second.id]

            # batch_enrich_company_descriptions still flushes sync_buffer when enrichment raises.
            flush_count = 0

            class _RaisingBuffer:
                def __init__(self, **_kw: Any) -> None:
                    pass

                def flush(self) -> None:
                    nonlocal flush_count
                    flush_count += 1

            class _FailingBatchService:
                async def enrich_company_descriptions(self, *_a: Any, meilisearch_sync_buffer: Any = None) -> dict[str, Any]:
                    assert meilisearch_sync_buffer is not None
                    raise RuntimeError("gateway error")

            monkeypatch.setattr(meili_mod, "BatchedMeilisearchSyncBuffer", _RaisingBuffer)
            monkeypatch.setattr(companies_api, "CompanyEnrichmentService", _FailingBatchService)
            with pytest.raises(RuntimeError, match="gateway error"):
                asyncio.run(
                    companies_api.batch_enrich_company_descriptions(
                        companies_api.CompanyBatchEnrichmentRequest(
                            company_ids=[cast(UUID, co_first.id), cast(UUID, co_second.id)]
                        ),
                        db=db,
                    )
                )
            assert flush_count == 1

            # ProfileRuntimeNotReadyError surfaces as 409 via _ensure_legacy_company_ready.
            monkeypatch.setattr(
                companies_api,
                "ensure_profile_runtime_ready",
                lambda _p: (_ for _ in ()).throw(
                    ProfileRuntimeNotReadyError(
                        "companies",
                        "Missing API key",
                        code="ai_provider_unconfigured",
                    )
                ),
            )
            with pytest.raises(HTTPException) as legacy_409:
                companies_api._ensure_legacy_company_ready()
            assert legacy_409.value.status_code == 409
    finally:
        engine.dispose()
