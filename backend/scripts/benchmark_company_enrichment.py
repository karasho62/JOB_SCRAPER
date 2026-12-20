"""Manual company pipeline replay with isolated PostgreSQL and local fake search.

Run only against the disposable loopback database required by setup_replay.
All search requests use a local mock transport. No remote model or index is used.
"""

from __future__ import annotations

import asyncio
from collections import Counter
import json
import logging
from pathlib import Path
import resource
import sys
import tempfile
import time
from typing import Any
from unittest.mock import patch

import httpx
from sqlalchemy import event, select

if __package__:
    from scripts.benchmark_feed_imports import setup_replay
else:
    from benchmark_feed_imports import setup_replay  # type: ignore[import-not-found,no-redef]


DESCRIPTION = "Example builds Hong Kong digital payment systems for retail merchants."
INDUSTRY = "fintech_payments"
OVERRIDE = "tech_enterprise_saas"


class FixedModel:
    def __init__(self, scenario: str) -> None:
        self.calls = 0
        self.scenario = scenario

    async def generate_json(self, prompt: str, **kwargs: Any) -> dict:
        self.calls += 1
        assert not kwargs.get("web_search")
        assert "Example" in prompt
        await asyncio.sleep(0.06)
        confidence = 0.4 if self.scenario in {"unchanged", "new"} and "Additional facts" not in prompt else 0.95
        return {
            "ai_description": DESCRIPTION, "employer_kind": "direct",
            "primary_industry_code": INDUSTRY, "confidence": confidence,
        }


def seed(size: int, *, configure_runtime: bool = True) -> list[str]:
    from app.data.company_industries import reconcile_company_industry_taxonomy
    from app.database import SessionLocal
    from app.models import CanonicalEmployer, Company
    from app.models.app_runtime_settings import AppRuntimeSettings

    keys = []
    with SessionLocal.begin() as db:
        reconcile_company_industry_taxonomy(db)
        if configure_runtime:
            db.add(AppRuntimeSettings(company_ai_enrichment_run_concurrency=4))
        for i in range(size):
            employer = CanonicalEmployer(
                canonical_name=f"Example {i}", normalized_key=f"example{i}",
                employer_kind="agency" if i == 0 else "direct",
                industry_override_by_operator=i == 0, employer_kind_override_by_operator=i == 0,
                primary_industry_code=OVERRIDE if i == 0 else None,
            )
            db.add(employer)
            db.flush()
            for site in ("jobsdb", "ctgoodjobs"):
                company = Company(
                    company_id=f"{site}:test{i}", source_site=site, source_company_id=f"test{i}",
                    canonical_employer_id=employer.id, name=f"Example {i} Limited",
                    location="Hong Kong", website=f"https://example{i}.test",
                )
                db.add(company)
                db.flush()
                keys.append(str(company.id))
    return keys


async def exercise(keys: list[str], path: Path, trial: int, scenario: str) -> None:
    from app.ai.searxng_client import SearXNGClient
    from app.config import settings
    from app.database import engine, SessionLocal
    from app.models import CanonicalEmployer, Company
    from app.services.company_enrichment_run_service import CompanyEnrichmentRunService
    from app.services.company_enrichment_service import CompanyEnrichmentService

    size = len(keys) // 2
    statements: Counter[str] = Counter()
    model = FixedModel(scenario)
    hits = 0

    async def respond(request: httpx.Request) -> httpx.Response:
        nonlocal hits
        hits += 1
        await asyncio.sleep(0.01)
        followup = request.url.params["q"].startswith("site:")
        fresh = scenario == "new" and followup
        url = "https://example.test/payments" + ("?campaign=2" if followup else "")
        content = "Digital payments for merchants."
        if fresh:
            url = "https://example.test/evidence"
            content = "Additional facts about payment systems."
        return httpx.Response(200, json={"results": [{"url": url, "title": "Example", "content": content}]})

    search = SearXNGClient(
        base_url="http://search.invalid", transport=httpx.MockTransport(respond),
        rate_limit_per_second=1000, cache_db_path=str(path),
    )

    @event.listens_for(engine, "before_cursor_execute")
    def count_sql(_connection, _cursor, sql, *_args):
        statements[sql.split()[0].upper()] += 1

    with (
        patch.object(settings, "searxng_base_url", "http://search.invalid"),
        patch("app.ai.searxng_client.SearXNGClient", return_value=search),
        SessionLocal() as db,
    ):
        svc = CompanyEnrichmentRunService(db)
        started = time.perf_counter()
        cpu = time.process_time()
        run = svc.create_pending_run(
            mode="regenerate_existing", requested_limit=len(keys),
            company_ids=keys, web_search_enabled=scenario != "off",
        )
        assert run and run.total_items == size
        run_id = str(run.id)
        db.commit()
        selected = time.perf_counter()
        done = await svc.execute_run(run_id, CompanyEnrichmentService(llm=model))
        elapsed = time.perf_counter()-started
        cpu_ms = (time.process_time()-cpu)*1000
        event.remove(engine, "before_cursor_execute", count_sql)
        assert done.status == "completed" and done.completed_items == size, (scenario, done.status, done.failed_items)
        assert hits == ({"off": 0, "cached": 0, "uncached": size}.get(scenario, size*2)), (scenario, hits)
        assert model.calls == size * (2 if scenario == "new" else 1) or (
            scenario == "unchanged" and model.calls == size*2
        )
        db.expire_all()
        profiles = db.scalars(select(CanonicalEmployer)).all()
        assert len(profiles) == size
        assert all(row.ai_description == DESCRIPTION for row in profiles)
        assert all(
            (row.primary_industry_code, row.employer_kind) ==
            ((OVERRIDE, "agency") if row.normalized_key == "example0" else (INDUSTRY, "direct"))
            for row in profiles
        )
        linked = db.scalars(select(Company.ai_description)).all()
        assert len(linked) == len(keys) and all(text == DESCRIPTION for text in linked)
        print(json.dumps({
            "trial": trial, "scenario": scenario, "employers": size, "mirrors": len(linked),
            "search": hits, "calls": model.calls, "selection_ms": round((selected-started)*1000, 2),
            "wall_ms": round(elapsed*1000, 1), "cpu_ms": round(cpu_ms, 1), "statements": statements.total(),
            "peak_mib": round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / (1024**2 if sys.platform == "darwin" else 1024), 2),
        }), flush=True)


async def main() -> None:
    setup_replay()
    logging.disable(logging.WARNING)
    keys = seed(12)
    with tempfile.TemporaryDirectory() as folder:
        for trial in range(4):
            for scenario in ("off", "uncached", "cached", "unchanged", "new"):
                cache = "uncached" if scenario == "cached" else scenario
                await exercise(keys, Path(folder) / f"fixture-{trial}-{cache}.sqlite3", trial, scenario)


if __name__ == "__main__":
    asyncio.run(main())
