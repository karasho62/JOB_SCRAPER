from __future__ import annotations

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any, cast
import uuid
import os

import pytest
from fastapi import HTTPException
from sqlalchemy import create_engine
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker

from tests.db_test_helpers import COMPANY_TABLES
from app.api import companies as companies_api
from app.api.companies import (
    CompanyEnrichmentRunRequest,
    _serialize_run,
    create_company_enrichment_run,
)
from app.models import Company
from app.models.app_runtime_settings import AppRuntimeSettings
from app.models.company_enrichment_run import (
    CompanyEnrichmentRun,
    CompanyEnrichmentRunItem,
)
from app.services.company_enrichment_run_service import CompanyEnrichmentRunService
from app.services.company_enrichment_service import CompanyEnrichmentService


class _EmptyJobsQuery:
    def filter(self, *_args):
        return self

    def order_by(self, *_args):
        return self

    def limit(self, _limit):
        return self

    def all(self):
        return []


class _EmptyJobsDB:
    def query(self, *_args):
        return _EmptyJobsQuery()


class _RecordingLLM:
    def __init__(self):
        self.calls = []

    async def generate(self, prompt: str, **kwargs):
        self.calls.append({"prompt": prompt, "kwargs": kwargs})
        return "A factual company description."


class _FailingLLM:
    async def generate(self, _prompt: str, **_kwargs):
        raise RuntimeError("search transport failed")


def _company():
    return SimpleNamespace(
        id=uuid.uuid4(),
        name="Example Limited",
        website=None,
        industry="Technology",
        location="Hong Kong",
        ai_description=None,
        ai_description_updated_at=None,
    )


@pytest.fixture
def company_run_db():
    database_url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not database_url:
        pytest.skip("JOB_INTELLIGENCE_TEST_DATABASE_URL is not configured")
    if not (make_url(database_url).database or "").endswith("_test"):
        pytest.fail("Company run tests require a dedicated *_test database")
    engine = create_engine(database_url)
    for table in COMPANY_TABLES:
        table.create(engine)
    AppRuntimeSettings.__table__.create(engine)
    CompanyEnrichmentRun.__table__.create(engine)
    CompanyEnrichmentRunItem.__table__.create(engine)
    db = sessionmaker(bind=engine)()
    try:
        yield db
    finally:
        db.close()
        CompanyEnrichmentRunItem.__table__.drop(engine)
        CompanyEnrichmentRun.__table__.drop(engine)
        AppRuntimeSettings.__table__.drop(engine)
        for table in reversed(COMPANY_TABLES):
            table.drop(engine)
        engine.dispose()


def _stored_company(
    db,
    *,
    identity: str,
    row_id: str,
    created_at: datetime,
    description: str | None = None,
    description_updated_at: datetime | None = None,
):
    company = Company(
        id=cast(Any, uuid.UUID(row_id)),
        company_id=identity,
        source_site="jobsdb",
        source_company_id=identity,
        name=identity,
        ai_description=description,
        ai_description_updated_at=description_updated_at,
        created_at=created_at,
        is_deleted=False,
    )
    db.add(company)
    db.flush()
    return company


async def _generate_with_search_flag(enabled: bool):
    llm = _RecordingLLM()
    service = CompanyEnrichmentService(llm=llm)
    result = await service._generate_company_description(
        _company(),
        cast(Any, _EmptyJobsDB()),
        web_search_enabled=enabled,
    )
    return llm, result


def test_company_run_request_defaults_web_search_off():
    request = CompanyEnrichmentRunRequest(requested_limit=25)
    assert request.web_search_enabled is False
    assert request.mode == "generate_missing"


def test_company_run_serializer_returns_persisted_search_mode():
    run = SimpleNamespace(
        id="run-1",
        status="pending",
        total_items=1,
        pending_items=1,
        completed_items=0,
        failed_items=0,
        web_search_enabled=True,
        started_at=None,
        completed_at=None,
        current_company_name=None,
        error_message=None,
        created_at=None,
    )

    assert _serialize_run(run)["web_search_enabled"] is True


@pytest.mark.asyncio
async def test_company_generation_never_searches_implicitly():
    llm, result = await _generate_with_search_flag(False)

    assert result == "A factual company description."
    assert llm.calls[0]["kwargs"] == {"web_search": False}
    assert "Use only the provided" in llm.calls[0]["prompt"]


@pytest.mark.asyncio
async def test_company_generation_searches_only_when_explicitly_enabled():
    llm, _result = await _generate_with_search_flag(True)

    assert llm.calls[0]["kwargs"] == {"web_search": True}
    assert "Search the web first" in llm.calls[0]["prompt"]


@pytest.mark.asyncio
async def test_company_search_failure_does_not_persist_or_fallback_description():
    company = _company()
    company.ai_description = "Existing description"
    original_timestamp = datetime(2026, 7, 1, tzinfo=timezone.utc)
    company.ai_description_updated_at = original_timestamp

    class NoWriteDB(_EmptyJobsDB):
        def commit(self):
            pytest.fail("failed generation must not commit")

        def refresh(self, _company):
            pytest.fail("failed generation must not refresh")

    db = NoWriteDB()
    service = CompanyEnrichmentService(llm=_FailingLLM())

    with pytest.raises(RuntimeError, match="search transport failed"):
        await service.enrich_company_description(
            company,
            db,
            force=True,
            web_search_enabled=True,
        )

    assert company.ai_description == "Existing description"
    assert company.ai_description_updated_at == original_timestamp


@pytest.mark.asyncio
async def test_company_generation_updates_description_and_timestamp_together():
    company = _company()

    class RecordingDB(_EmptyJobsDB):
        committed = False

        def commit(self):
            self.committed = True

        def refresh(self, _company):
            pass

    db = RecordingDB()
    result = await CompanyEnrichmentService(llm=_RecordingLLM()).enrich_company_description(
        company,
        db,
    )

    assert result["ai_description"] == "A factual company description."
    assert company.ai_description == "A factual company description."
    assert company.ai_description_updated_at is not None
    assert db.committed is True


@pytest.mark.asyncio
async def test_active_company_run_keeps_its_persisted_search_mode(monkeypatch):
    active_run = SimpleNamespace(
        id="active-run",
        status="completed",
        total_items=2,
        pending_items=0,
        completed_items=2,
        failed_items=0,
        web_search_enabled=True,
        started_at=None,
        completed_at=None,
        current_company_name=None,
        error_message=None,
        created_at=None,
    )

    class StubRunService:
        def __init__(self, _db):
            pass

        def lock_active_slot_for_dispatch(self):
            return active_run

    monkeypatch.setattr(companies_api, "ensure_profile_runtime_ready", lambda _scope: None)
    monkeypatch.setattr(companies_api, "CompanyEnrichmentRunService", StubRunService)

    result = create_company_enrichment_run(
        CompanyEnrichmentRunRequest(web_search_enabled=False, requested_limit=25),
        db=SimpleNamespace(),
    )

    assert result["id"] == "active-run"
    assert result["web_search_enabled"] is True


@pytest.mark.asyncio
async def test_company_run_rejects_unavailable_requested_search(monkeypatch):
    class StubRunService:
        def __init__(self, _db):
            pass

        def lock_active_slot_for_dispatch(self):
            return None

    class StubSettingsService:
        def __init__(self, _db):
            pass

        def get_profile_runtime_metadata(self, _scope):
            return SimpleNamespace(
                web_search_available=False,
                web_search_reason="Run the Company profile Web Search test first.",
            )

    monkeypatch.setattr(companies_api, "ensure_profile_runtime_ready", lambda _scope: None)
    monkeypatch.setattr(companies_api, "CompanyEnrichmentRunService", StubRunService)
    monkeypatch.setattr(companies_api, "AIRuntimeSettingsService", StubSettingsService)

    with pytest.raises(HTTPException) as raised:
        create_company_enrichment_run(
            CompanyEnrichmentRunRequest(web_search_enabled=True, requested_limit=25),
            db=SimpleNamespace(),
        )

    assert raised.value.status_code == 409
    assert "Web Search test" in str(raised.value.detail)


@pytest.mark.asyncio
async def test_company_run_dispatches_to_prefect_one_way(monkeypatch):
    dispatched: list[str] = []
    created_run = SimpleNamespace(
        id="run-prefect-1",
        status="pending",
        total_items=2,
        pending_items=2,
        completed_items=0,
        failed_items=0,
        mode="generate_missing",
        requested_limit=2,
        web_search_enabled=False,
        execution_mode="interactive",
        provider_batch_id=None,
        prefect_flow_run_id="flow-run-abc",
        started_at=None,
        completed_at=None,
        current_company_name=None,
        error_message=None,
        created_at=datetime(2026, 7, 1),
    )

    class StubDB:
        def commit(self):
            pass

        def refresh(self, _run):
            pass

    class StubRunService:
        def __init__(self, _db):
            pass

        def lock_active_slot_for_dispatch(self):
            return None

        def create_pending_run(self, **_kwargs):
            return created_run

        def dispatch_run_to_prefect(self, run_id):
            dispatched.append(run_id)
            return "flow-run-abc"

    monkeypatch.setattr(companies_api, "ensure_profile_runtime_ready", lambda _scope: None)
    monkeypatch.setattr(companies_api, "CompanyEnrichmentRunService", StubRunService)
    monkeypatch.setattr(companies_api, "_resolve_current_company_id", lambda _db, _run: None)

    result = create_company_enrichment_run(
        CompanyEnrichmentRunRequest(web_search_enabled=False, requested_limit=2),
        db=StubDB(),
    )

    assert dispatched == ["run-prefect-1"]
    assert result["id"] == "run-prefect-1"
    assert result["prefect_flow_run_id"] == "flow-run-abc"


@pytest.mark.integration
def test_global_company_run_keeps_missing_only_targeting_and_persists_mode(company_run_db):
    now = datetime(2026, 7, 1)
    missing_company = _stored_company(
        company_run_db,
        identity="missing",
        row_id="00000000-0000-0000-0000-000000000001",
        created_at=now,
    )
    _stored_company(
        company_run_db,
        identity="ready",
        row_id="00000000-0000-0000-0000-000000000002",
        created_at=now,
        description="Already present",
    )
    company_run_db.commit()

    run = CompanyEnrichmentRunService(company_run_db).create_pending_run(
        requested_limit=25,
        web_search_enabled=True,
    )
    company_run_db.commit()

    assert run.web_search_enabled is True
    assert run.mode == "generate_missing"
    assert run.requested_limit == 25
    assert run.total_items == 1
    assert [item.company_id for item in run.items] == [missing_company.id]


@pytest.mark.integration
def test_generate_run_has_no_product_maximum_and_orders_created_at_then_id(company_run_db):
    now = datetime(2026, 7, 1)
    newest = _stored_company(
        company_run_db,
        identity="newest",
        row_id="00000000-0000-0000-0000-000000000003",
        created_at=now + timedelta(days=1),
    )
    tie_second = _stored_company(
        company_run_db,
        identity="tie-second",
        row_id="00000000-0000-0000-0000-000000000002",
        created_at=now,
    )
    tie_first = _stored_company(
        company_run_db,
        identity="tie-first",
        row_id="00000000-0000-0000-0000-000000000001",
        created_at=now,
    )
    company_run_db.commit()

    run = CompanyEnrichmentRunService(company_run_db).create_pending_run(
        requested_limit=100_000,
    )
    company_run_db.commit()

    assert run.requested_limit == 100_000
    assert [item.company_id for item in run.items] == [
        tie_first.id,
        tie_second.id,
        newest.id,
    ]


@pytest.mark.integration
def test_regenerate_run_orders_null_then_oldest_description_timestamp(company_run_db):
    now = datetime(2026, 7, 1)
    newer = _stored_company(
        company_run_db,
        identity="newer",
        row_id="00000000-0000-0000-0000-000000000004",
        created_at=now,
        description="Newer",
        description_updated_at=now + timedelta(days=1),
    )
    oldest = _stored_company(
        company_run_db,
        identity="oldest",
        row_id="00000000-0000-0000-0000-000000000003",
        created_at=now,
        description="Oldest",
        description_updated_at=now,
    )
    null_second = _stored_company(
        company_run_db,
        identity="null-second",
        row_id="00000000-0000-0000-0000-000000000002",
        created_at=now,
        description="Legacy second",
    )
    null_first = _stored_company(
        company_run_db,
        identity="null-first",
        row_id="00000000-0000-0000-0000-000000000001",
        created_at=now,
        description="Legacy first",
    )
    company_run_db.commit()

    run = CompanyEnrichmentRunService(company_run_db).create_pending_run(
        mode="regenerate_existing",
        requested_limit=4,
    )
    company_run_db.commit()

    assert [item.company_id for item in run.items] == [
        null_first.id,
        null_second.id,
        oldest.id,
        newer.id,
    ]


@pytest.mark.integration
def test_company_run_item_reads_and_execution_tie_break_by_item_id(company_run_db):
    for index in range(1, 4):
        _stored_company(
            company_run_db,
            identity=f"company-{index}",
            row_id=f"00000000-0000-0000-0000-00000000000{index}",
            created_at=datetime(2026, 7, 1),
        )
    company_run_db.commit()
    service = CompanyEnrichmentRunService(company_run_db)
    run = service.create_pending_run(requested_limit=3)
    items = list(run.items)
    for item, item_id, position in zip(
        items,
        ["company-item-z", "company-item-a", "company-item-m"],
        [1, 2, 0],
        strict=False,
    ):
        item.id = item_id
        item.position = position
    company_run_db.commit()
    company_run_db.expire(run, ["items"])

    assert [item.id for item in service.list_run_items(run.id)] == [
        "company-item-m",
        "company-item-z",
        "company-item-a",
    ]
    for item in items:
        item.position = 0
    company_run_db.commit()
    company_run_db.expire(run, ["items"])
    expected_ids = ["company-item-a", "company-item-m", "company-item-z"]
    assert [item.id for item in run.items] == expected_ids
    assert [item.id for item in service.list_run_items(run.id)] == expected_ids

    _claimed, context = service._prepare_execution(run.id)
    assert [item.id for item in context.items] == expected_ids


@pytest.mark.integration
def test_retry_preserves_failed_company_ids_mode_limit_and_web_search(company_run_db):
    now = datetime(2026, 7, 1)
    first = _stored_company(
        company_run_db,
        identity="first",
        row_id="00000000-0000-0000-0000-000000000001",
        created_at=now,
        description="First",
    )
    second = _stored_company(
        company_run_db,
        identity="second",
        row_id="00000000-0000-0000-0000-000000000002",
        created_at=now,
        description="Second",
    )
    company_run_db.commit()
    service = CompanyEnrichmentRunService(company_run_db)
    original = service.create_pending_run(
        mode="regenerate_existing",
        requested_limit=500_000,
        web_search_enabled=True,
    )
    company_run_db.flush()
    original.items[0].status = "failed"
    original.items[1].status = "completed"
    original.status = "completed_with_failures"
    original.pending_items = 0
    original.completed_items = 1
    original.failed_items = 1
    company_run_db.commit()

    retry = service.create_retry_run_from_failed_items(original.id)
    company_run_db.commit()

    assert retry.mode == "regenerate_existing"
    assert retry.requested_limit == 500_000
    assert retry.web_search_enabled is True
    assert [item.company_id for item in retry.items] == [first.id]
    assert second.id not in [item.company_id for item in retry.items]


@pytest.mark.integration
def test_company_progress_is_owned_idempotent_and_requires_only_one_final_recount(
    company_run_db, monkeypatch
):
    db = company_run_db
    for number in range(4):
        _stored_company(
            db, identity=f"company-{number}", row_id=str(uuid.uuid4()),
            created_at=datetime(2026, 7, 1),
        )
    db.commit()
    service = CompanyEnrichmentRunService(db)
    key = service.create_pending_run(requested_limit=4).id
    db.commit()
    _, context = service._prepare_execution(key)
    a, b, c, d = context.items
    recounts = []
    count = service._count_items_by_status

    def recount(run_id):
        recounts.append(run_id)
        return count(run_id)

    monkeypatch.setattr(service, "_count_items_by_status", recount)

    def start(item):
        return service._update_item_started(key, item.id, context.names[item.company_id])

    def finish(item, error=None):
        service._update_item_finished(
            key, item.id, error_message=error, company_names_by_id=context.names,
        )

    assert start(a) and start(b)
    assert not start(a)
    finish(c, "premature")
    finish(b)
    finish(b, "late failure")
    assert not start(b)
    run = service.get_run(key)
    assert (run.pending_items, run.completed_items, run.failed_items) == (2, 1, 0)
    assert run.current_company_name == context.names[a.company_id]
    finish(a, "failed")
    assert start(c) and start(d)
    finish(c)
    finish(d)
    assert not recounts
    result = service._finalize_execution(key)
    assert result.status == "completed_with_failures"
    assert result.current_company_name is None
    assert (result.pending_items, result.completed_items, result.failed_items) == (0, 3, 1)
    assert recounts == [key]


@pytest.mark.integration
def test_stale_company_progress_and_failure_do_not_reopen_or_rewrite_a_terminal_run(company_run_db):
    db = company_run_db
    _stored_company(db, identity="finished", row_id=str(uuid.uuid4()), created_at=datetime(2026, 1, 1))
    service = CompanyEnrichmentRunService(db)
    key = service.create_pending_run(requested_limit=1).id
    db.commit()
    _, context = service._prepare_execution(key)
    item = context.items[0]
    assert service._update_item_started(key, item.id, "finished")
    stale = service.get_run(key)
    assert stale.status == "running"

    with sessionmaker(bind=db.get_bind())() as other:
        writer = CompanyEnrichmentRunService(other)
        writer._update_item_finished(key, item.id, error_message=None, company_names_by_id={})
        completed = writer._finalize_execution(key)

    result = service.mark_run_failed(key, "late error")
    assert result.status == "completed" and result.error_message is None
    db.commit()
    service._update_item_finished(key, item.id, error_message="duplicate", company_names_by_id={})
    assert not service._update_item_started(key, item.id, "unrelated")
    final = service._finalize_execution(key)
    assert final.completed_at == completed.completed_at
    assert final.completed_items == 1 and final.failed_items == 0
    assert service.list_run_items(key)[0].status == "completed"


@pytest.mark.integration
@pytest.mark.asyncio
async def test_company_claim_rolls_back_unprepared_inputs_before_any_provider_request(
    company_run_db, monkeypatch
):
    db = company_run_db
    _stored_company(db, identity="pending", row_id=str(uuid.uuid4()), created_at=datetime(2026, 1, 1))
    service = CompanyEnrichmentRunService(db)
    key = service.create_pending_run(requested_limit=1).id
    db.commit()

    def unavailable():
        raise RuntimeError("could not load settings")

    monkeypatch.setattr(service, "_resolve_run_concurrency", unavailable)
    with pytest.raises(RuntimeError, match="could not load settings"):
        await service.execute_run(key)
    assert not db.in_transaction()
    with sessionmaker(bind=db.get_bind())() as other:
        pending = other.get(CompanyEnrichmentRun, key)
        assert pending.status == "pending" and pending.started_at is None
        assert CompanyEnrichmentRunService(other).claim_run(key) is not None


@pytest.mark.integration
def test_company_run_utc_wall_times_do_not_depend_on_database_timezone(company_run_db):
    from sqlalchemy import event

    db = company_run_db
    _stored_company(db, identity="zone", row_id=str(uuid.uuid4()), created_at=datetime(2026, 1, 1))
    service = CompanyEnrichmentRunService(db)
    key = service.create_pending_run(requested_limit=1).id
    db.commit()

    @event.listens_for(db, "after_begin")
    def select_local_zone(session, transaction, connection):
        connection.exec_driver_sql("SET LOCAL TIME ZONE 'Asia/Hong_Kong'")

    before = datetime.now(timezone.utc).replace(tzinfo=None)
    _, context = service._prepare_execution(key)
    item = context.items[0]
    assert service._update_item_started(key, item.id, "zone")
    service._update_item_finished(key, item.id, error_message=None, company_names_by_id={})
    service._finalize_execution(key)
    run = service.get_run(key)
    persisted = run.items[0]
    after = datetime.now(timezone.utc).replace(tzinfo=None)
    assert before <= run.started_at <= persisted.started_at <= persisted.completed_at <= run.completed_at <= after
