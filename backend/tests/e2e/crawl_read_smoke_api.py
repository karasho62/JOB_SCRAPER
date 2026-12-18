"""Owned PostgreSQL Crawl task reads with ordinary consumed plan authority."""

from contextlib import asynccontextmanager
from pathlib import Path
import sys

from fastapi import FastAPI
from sqlalchemy.engine import make_url


def create_app():
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
    from app.config import settings

    if not (make_url(settings.database_url).database or "").endswith("_test"):
        raise RuntimeError("Crawl read smoke API requires a dedicated *_test database")
    from app.api.crawl_jobs import router
    from app.api.crawl_control import router as control_router
    from app.database import engine
    from tests.db_test_helpers import bootstrap_database
    from sqlalchemy.orm import sessionmaker
    from tests.test_crawl_read_responsiveness import (
        crawl_read_state, seed_crawl_reads, seed_crawl_issue_examples,
    )

    factory = sessionmaker(bind=engine, expire_on_commit=False)

    @asynccontextmanager
    async def lifespan(_app):
        bootstrap_database(db_engine=engine)
        with factory() as db:
            seed_crawl_reads(db)
            seed_crawl_issue_examples(db)
        try:
            yield
        finally:
            engine.dispose()

    app = FastAPI(lifespan=lifespan)
    app.include_router(router, prefix="/api")
    app.include_router(control_router, prefix="/api")

    @app.get("/api/test/crawl-read-state")
    def state():
        with factory() as db:
            return crawl_read_state(db)

    @app.get("/health")
    async def health():
        return {"service": "crawl-read-smoke-api"}

    return app
