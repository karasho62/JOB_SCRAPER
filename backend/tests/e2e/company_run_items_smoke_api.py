"""Populated Company item-read canary; no worker/provider execution."""

from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from typing import Any, cast
from uuid import UUID

from pydantic import BaseModel
from sqlalchemy.engine import make_url


def create_app():
    from app.config import settings

    if not (make_url(settings.database_url).database or "").endswith("_test"):
        raise RuntimeError("Company item evidence requires a dedicated *_test database")
    from tests.e2e.company_description_update_smoke_api import create_app as company_app
    from app.database import SessionLocal
    from app.models import Company, CompanyEnrichmentRun, CompanyEnrichmentRunItem

    app = company_app(empty_companies=True)
    original_lifespan = app.router.lifespan_context
    run_id = None
    current_id = None

    @asynccontextmanager
    async def lifespan(owner):
        nonlocal run_id, current_id
        async with original_lifespan(owner):
            with SessionLocal() as db:
                companies = [
                    Company(
                        company_id=f"item-canary-{index}",
                        source_site="manual",
                        source_company_id=f"item-canary-{index}",
                        name=f"Item Company {index:05d}",
                        ai_description=f"Saved description for Item Company {index:05d}.",
                        created_at=datetime(2026, 10, 1) + timedelta(seconds=index),
                    )
                    for index in range(5000)
                ]
                db.add_all(companies)
                db.flush()
                run = CompanyEnrichmentRun(
                    status="completed_with_failures",
                    mode="regenerate_existing",
                    requested_limit=100000,
                    total_items=5000,
                    pending_items=0,
                    completed_items=4500,
                    failed_items=500,
                    completed_at=datetime(2026, 10, 2),
                )
                db.add(run)
                db.flush()
                run_id = run.id
                current_id = companies[-1].id
                db.add_all(
                    [
                        CompanyEnrichmentRunItem(
                            run_id=run.id,
                            company_id=cast(Any, UUID(str(company.id))),
                            position=index,
                            status="failed" if index % 10 == 0 else "completed",
                            error_message=f"Saved item failure {index:05d}." if index % 10 == 0 else None,
                        )
                        for index, company in enumerate(companies)
                    ]
                )
                db.commit()
            yield

    app.router.lifespan_context = lifespan

    class ReadPhase(BaseModel):
        running: bool

    @app.post("/api/test/company-item-phase")
    def phase(control: ReadPhase):
        with SessionLocal() as db:
            run = db.get(CompanyEnrichmentRun, run_id)
            item = db.query(CompanyEnrichmentRunItem).filter_by(run_id=run_id, company_id=current_id).one()
            run.status = "running" if control.running else "completed_with_failures"
            run.pending_items = 1 if control.running else 0
            run.completed_items = 4499 if control.running else 4500
            run.current_company_name = "Item Company 04999" if control.running else None
            run.completed_at = None if control.running else datetime(2026, 10, 2)
            item.status = "running" if control.running else "completed"
            item.started_at = datetime(2026, 10, 2) if control.running else None
            db.commit()
        return {"run_id": run_id, "running": control.running}

    return app
