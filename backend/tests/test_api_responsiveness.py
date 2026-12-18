import asyncio
from threading import Event
from types import SimpleNamespace
from uuid import uuid4

import httpx
import pytest
from fastapi import FastAPI

from app.api.ai import router as ai_router
from app.api.companies import router as companies_router
from app.api.jobs import router as jobs_router
from app.api.stats import router as stats_router
from app.api.skills import router as skills_router
from app.api import companies as companies_api
from app.database import get_db
from app.services.enrichment_run_service import EnrichmentRunService
from app.services.company_enrichment_run_service import CompanyEnrichmentRunService
from app.services.retrieval_service import RetrievalService
from app.repositories.skill_repository import SkillRepository


@pytest.mark.asyncio
@pytest.mark.parametrize("path", [
    "/api/stats/overview", "/api/ai/overview", "/api/jobs/search", "/api/jobs/search/facets",
    "/api/companies/enrichment-runs/current",
    "/api/skills/search?q=Python", "/api/skills/categories",
])
async def test_slow_synchronous_reads_do_not_block_other_requests(monkeypatch, path):
    started, release = Event(), Event()
    counts = dict.fromkeys(
        (
            "total_jobs", "enriched_jobs", "eligible_enriched_jobs",
            "ai_eligible_jobs", "ineligible_jobs", "pending_jobs",
            "manual_pending_jobs", "needs_job_description", "running_runs",
            "active_runs", "failed_jobs", "failed_items",
        ),
        0,
    )
    counts["last_completed_run"] = None

    def slow_statistics(*_args, **_kwargs):
        started.set()
        # Bound the wait so a blocking implementation fails without hanging.
        release.wait(timeout=5.0)
        if path.startswith("/api/skills/"):
            return []
        if path.startswith("/api/companies/"):
            return None
        if path == "/api/jobs/search/facets":
            return {}
        if path == "/api/jobs/search":
            return {"jobs": [], "total": 0, "page": 1, "page_size": 20, "total_pages": 0}
        return counts

    monkeypatch.setattr(EnrichmentRunService, "get_job_queue_counts", slow_statistics)
    monkeypatch.setattr(EnrichmentRunService, "get_overview", slow_statistics)
    monkeypatch.setattr(RetrievalService, "search", slow_statistics)
    monkeypatch.setattr(RetrievalService, "facets", slow_statistics)
    monkeypatch.setattr(CompanyEnrichmentRunService, "get_current_run_with_company_identity", slow_statistics)
    monkeypatch.setattr(SkillRepository, "search_skills", slow_statistics)
    monkeypatch.setattr(SkillRepository, "get_visible_categories", slow_statistics)
    app = FastAPI()
    app.include_router(stats_router)
    app.include_router(ai_router)
    app.include_router(jobs_router, prefix="/api")
    app.include_router(companies_router, prefix="/api")
    app.include_router(skills_router, prefix="/api")
    app.dependency_overrides[get_db] = lambda: object()

    @app.get("/health")
    async def health():
        return {"status": "healthy"}

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        request = (client.post(path, json={"scope": {"layers": []}})
                   if path.startswith("/api/jobs/") else client.get(path))
        statistics = asyncio.create_task(request)
        try:
            assert await asyncio.to_thread(started.wait, 5.0)
            response = await client.get("/health")
            assert response.json() == {"status": "healthy"}
            assert not statistics.done(), "Synchronous read blocked an unrelated request"
        finally:
            release.set()
            assert (await statistics).status_code == 200


@pytest.mark.asyncio
@pytest.mark.parametrize("batch", [False, True])
async def test_company_runtime_construction_wait_does_not_block_other_requests(monkeypatch, batch):
    identity = uuid4()
    company = SimpleNamespace(id=identity, ai_description=None, canonical_employer_id=None)
    entered, release, expired = Event(), Event(), Event()

    class Query:
        def options(self, *_args):
            return self

        def filter(self, *_args):
            return self

        def first(self):
            return company

        def all(self):
            return [company]

    async def single(_company, _db, *, force):
        return {"company_id": str(identity), "ai_description": "Owned description"}

    async def multiple(_companies, _db):
        return {"processed_count": 1,
                "companies": [{"company_id": str(identity), "ai_description": "Owned description"}]}

    def create_service():
        entered.set()
        if not release.wait(5.0):
            expired.set()
        return SimpleNamespace(enrich_company_description=single,
                               enrich_company_descriptions=multiple)

    monkeypatch.setattr(companies_api, "CompanyEnrichmentService", create_service)
    monkeypatch.setattr(companies_api, "ensure_profile_runtime_ready", lambda _scope: None)
    app = FastAPI()
    app.include_router(companies_router, prefix="/api")
    app.dependency_overrides[get_db] = lambda: SimpleNamespace(
        query=lambda *_args: Query(),
        info={"migrated_schema": True},
    )

    @app.get("/ping")
    async def ping():
        return {"ok": True}

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://owned") as client:
        action = (client.post("/api/companies/enrich-descriptions", json={"company_ids": [str(identity)]})
                  if batch else client.post(f"/api/companies/{identity}/enrich-description"))
        pending = asyncio.create_task(action)
        try:
            assert await asyncio.to_thread(entered.wait, 5.0)
            assert (await client.get("/ping")).json() == {"ok": True}
            assert not expired.is_set() and not pending.done()
        finally:
            release.set()
            result = await pending
        assert result.status_code == 200, result.text
