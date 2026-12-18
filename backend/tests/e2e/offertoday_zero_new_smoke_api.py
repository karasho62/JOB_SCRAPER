"""Owned PG actual executor outcomes for native read-only completion QA."""

from contextlib import asynccontextmanager
from pathlib import Path
import sys

from fastapi import FastAPI
from sqlalchemy.engine import make_url


def create_app():
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
    from app.config import settings

    if not (make_url(settings.database_url).database or "").endswith("_test"):
        raise RuntimeError("Zero-new smoke API requires a dedicated *_test database")
    from app.api.crawl_jobs import router
    from app.database import engine
    from tests.db_test_helpers import bootstrap_database
    from sqlalchemy.orm import sessionmaker
    from tests.test_crawl_read_responsiveness import crawl_read_state
    from tests.test_offertoday_listing_completion import seed_listing_completion

    factory = sessionmaker(bind=engine, expire_on_commit=False)

    @asynccontextmanager
    async def lifespan(_app):
        bootstrap_database(db_engine=engine)
        try:
            await seed_listing_completion(factory)
            yield
        finally:
            engine.dispose()

    app = FastAPI(lifespan=lifespan)
    app.include_router(router, prefix="/api")

    @app.get("/api/test/zero-new-state")
    def state():
        with factory() as db:
            return crawl_read_state(db)

    @app.get("/health")
    async def health():
        return {"service": "offertoday-zero-new-smoke-api"}

    return app
