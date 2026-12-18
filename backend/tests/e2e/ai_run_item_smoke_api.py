"""Owned PostgreSQL run history through production read-only AI routes."""

from contextlib import asynccontextmanager
from pathlib import Path
import sys

from fastapi import FastAPI
from sqlalchemy.engine import make_url
import uvicorn


def create_app(*, size=120):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
    from app.config import settings

    if not (make_url(settings.database_url).database or "").endswith("_test"):
        raise RuntimeError("AI item smoke API requires a dedicated *_test database")
    from app.api.ai import router
    from app.database import SessionLocal, engine
    from tests.e2e.job_detail_evidence_smoke_api import evidence_snapshot
    from tests.db_test_helpers import bootstrap_database
    from tests.test_ai_run_item_pagination import seed_history

    @asynccontextmanager
    async def lifespan(_app):
        bootstrap_database(db_engine=engine)  # Empty schema guard before DDL.
        with SessionLocal() as db:
            seed_history(db, size=size)
        try:
            yield
        finally:
            engine.dispose()

    app = FastAPI(lifespan=lifespan)
    app.include_router(router)

    @app.get("/api/test/history-state")
    def state():
        with SessionLocal() as db:
            return evidence_snapshot(
                db,
                (
                    "company_enrichment_runs",
                    "company_enrichment_run_items",
                    "app_runtime_settings",
                ),
            )

    @app.get("/health")
    def health():
        return {"service": "ai-run-item-smoke-api"}

    return app


if __name__ == "__main__":
    uvicorn.run(create_app(), host="127.0.0.1", port=8019, access_log=False)
