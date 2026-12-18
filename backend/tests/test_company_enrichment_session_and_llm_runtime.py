"""Regression tests for CompanyEnrichmentService dynamic LLM resolution & QueuePool safety."""

from __future__ import annotations

import asyncio
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy import create_engine
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import QueuePool, StaticPool

from app.database import Base
from app.models import (
    AppRuntimeSettings,
    CanonicalEmployer,
    Company,
    CompanyEnrichmentRun,
    CompanyEnrichmentRunItem,
    CompanyIndustry,
    Job,
)
from app.services import company_enrichment_service as company_enrichment_mod
from app.services.company_enrichment_run_service import CompanyEnrichmentRunService
from app.services.company_enrichment_service import CompanyEnrichmentService


@compiles(PG_UUID, "sqlite")
def _compile_pg_uuid_sqlite(_type, _compiler, **_kwargs):
    return "CHAR(32)"


def _create_sqlite_factory(*, file_path=None):
    if file_path is None:
        engine = create_engine(
            "sqlite:///:memory:",
            connect_args={"check_same_thread": False},
            poolclass=StaticPool,
        )
    else:
        engine = create_engine(
            f"sqlite:///{file_path}",
            connect_args={"check_same_thread": False, "timeout": 30},
        )
    Base.metadata.create_all(
        engine,
        tables=(
            AppRuntimeSettings.__table__,
            CompanyIndustry.__table__,
            CanonicalEmployer.__table__,
            Company.__table__,
            Job.__table__,
            CompanyEnrichmentRun.__table__,
            CompanyEnrichmentRunItem.__table__,
        ),
    )
    return engine, sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)


@pytest.mark.asyncio
async def test_company_enrichment_service_resolves_companies_llm_dynamically(monkeypatch):
    engine, factory = _create_sqlite_factory()
    calls: list[str] = []

    class FakeClient:
        def __init__(self, label: str):
            self.label = label

        async def generate(self, _prompt: str, **_kwargs):
            calls.append(self.label)
            return f"Company profile from {self.label}."

    clients = iter([FakeClient("provider-a"), FakeClient("provider-b")])
    monkeypatch.setattr(
        company_enrichment_mod,
        "get_llm_client",
        lambda scope="companies": next(clients),
    )
    monkeypatch.setattr(
        CompanyEnrichmentService,
        "_sync_linked_company_jobs_best_effort",
        lambda *_args, **_kwargs: None,
    )

    try:
        service = CompanyEnrichmentService()
        assert service.llm is None

        with factory() as db:
            c1 = Company(
                id=uuid4(),
                company_id="dyn-co-1",
                source_site="jobsdb",
                source_company_id="dyn-co-1",
                name="Dynamic One Ltd",
            )
            c2 = Company(
                id=uuid4(),
                company_id="dyn-co-2",
                source_site="jobsdb",
                source_company_id="dyn-co-2",
                name="Dynamic Two Ltd",
            )
            db.add_all([c1, c2])
            db.commit()

            await service.enrich_company_description(c1, db)
            await service.enrich_company_description(c2, db)

            assert calls == ["provider-a", "provider-b"]
            assert c1.ai_description == "Company profile from provider-a."
            assert c2.ai_description == "Company profile from provider-b."
    finally:
        engine.dispose()


@pytest.mark.asyncio
async def test_company_enrichment_run_bounds_db_sessions_and_retries_deadlocks(
    monkeypatch, tmp_path
):
    engine, factory = _create_sqlite_factory(file_path=tmp_path / "company_resilience.db")
    try:
        with factory() as db:
            db.add(AppRuntimeSettings(company_ai_enrichment_run_concurrency=6))
            for idx in range(6):
                db.add(
                    Company(
                        id=uuid4(),
                        company_id=f"pool-co-{idx}",
                        source_site="jobsdb",
                        source_company_id=f"pool-co-{idx}",
                        name=f"Pool Co {idx}",
                    )
                )
            db.commit()
            run = CompanyEnrichmentRunService(db).create_pending_run(
                mode="generate_missing",
                requested_limit=6,
            )
            db.commit()
            assert run is not None
            run_id = run.id
            first_company_id = str(run.items[0].company_id)

        active_sessions = 0
        max_active_sessions = 0
        in_flight_llm = 0
        max_in_flight_llm = 0
        all_llm_entered = asyncio.Event()
        publish_attempts: dict[str, int] = {}

        class BoundedFactory:
            kw = {"bind": SimpleNamespace(pool=QueuePool(lambda: None, pool_size=2, max_overflow=4))}

            def __call__(self):
                nonlocal active_sessions, max_active_sessions
                active_sessions += 1
                max_active_sessions = max(max_active_sessions, active_sessions)
                session = factory()
                orig_close = session.close

                def tracked_close():
                    nonlocal active_sessions
                    active_sessions -= 1
                    return orig_close()

                session.close = tracked_close
                return session

        class ConcurrentLLM:
            async def generate_json(self, _prompt: str, **_kwargs):
                nonlocal in_flight_llm, max_in_flight_llm
                in_flight_llm += 1
                max_in_flight_llm = max(max_in_flight_llm, in_flight_llm)
                if max_in_flight_llm >= 4:
                    all_llm_entered.set()
                try:
                    try:
                        await asyncio.wait_for(all_llm_entered.wait(), timeout=2.0)
                    except TimeoutError:
                        pass
                finally:
                    in_flight_llm -= 1
                return {
                    "ai_description": "Enterprise SaaS provider in Hong Kong.",
                    "employer_kind": "direct",
                    "primary_industry_code": "tech_enterprise_saas",
                    "confidence": 0.9,
                }

        monkeypatch.setattr(company_enrichment_mod, "SessionLocal", BoundedFactory())
        monkeypatch.setattr(
            CompanyEnrichmentService,
            "_sync_linked_company_jobs_best_effort",
            lambda *_args, **_kwargs: None,
        )

        service = CompanyEnrichmentService(llm=ConcurrentLLM())
        orig_publish = service._publish_description

        def flaky_publish(company, db, prepared, generated, **kwargs):
            key = str(company.id)
            publish_attempts[key] = publish_attempts.get(key, 0) + 1
            if key == first_company_id and publish_attempts[key] == 1:
                raise OperationalError(
                    "UPDATE canonical_employers",
                    {},
                    SimpleNamespace(pgcode="40P01"),
                )
            return orig_publish(company, db, prepared, generated, **kwargs)

        monkeypatch.setattr(service, "_publish_description", flaky_publish)

        with factory() as db:
            finalized = await CompanyEnrichmentRunService(db).execute_run(
                run_id, enrichment_service=service
            )

        assert finalized.status == "completed"
        assert finalized.completed_items == 6
        assert finalized.failed_items == 0
        assert max_active_sessions <= 3
        assert max_in_flight_llm >= 4
        assert publish_attempts[first_company_id] == 2
    finally:
        engine.dispose()
