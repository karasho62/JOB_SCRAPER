"""Owned actual PostgreSQL reads with bounded SQL holds and full-row evidence."""

from contextlib import asynccontextmanager
from contextvars import ContextVar
import os
from threading import Event, get_ident
from typing import Any
from uuid import uuid4

from fastapi import FastAPI
from pydantic import BaseModel
from sqlalchemy import create_engine, event, inspect, text
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker


def create_app():
    database_url = os.getenv("DATABASE_URL")
    if not database_url:
        raise RuntimeError("Search evidence requires a dedicated *_test database")
    if not (make_url(database_url).database or "").endswith("_test"):
        raise RuntimeError("Search evidence requires a dedicated *_test database")
    engine = create_engine(database_url)
    SessionLocal = sessionmaker(bind=engine)
    from app.database import Base, get_db
    from app.api import jobs, retrieval
    from app.models import Company
    from tests.test_search_export_worker_ownership import seed, snapshot

    entered, released, expired, finished = Event(), Event(), Event(), Event()
    request_path: ContextVar[str | None] = ContextVar("owned_search_path", default=None)
    request_owner: ContextVar[str | None] = ContextVar("owned_search_request", default=None)
    state: dict[str, Any] = {"path": None, "owner": None, "sql_thread": None, "loop_thread": None}
    requests = []

    def hold(_connection, _cursor, statement, _params, _context, _many):
        if request_path.get() == state["path"] and not entered.is_set() and "from jobs" in statement.lower():
            state["sql_thread"] = get_ident()
            state["owner"] = request_owner.get()
            entered.set()
            if not released.wait(15):
                expired.set()

    @asynccontextmanager
    async def lifespan(_application):
        assert not inspect(engine).get_table_names(), "Requires fresh owned schema"
        with engine.begin() as db:
            db.execute(text("CREATE EXTENSION IF NOT EXISTS vector"))
            db.execute(text("CREATE EXTENSION IF NOT EXISTS pg_trgm"))
        Base.metadata.create_all(engine)
        with SessionLocal() as db:
            seed(db)
            db.query(Company).one().ai_description = 'Saved Company 中文,\n"quoted"'
            db.commit()
        event.listen(engine, "before_cursor_execute", hold)
        try:
            yield
        finally:
            released.set()
            event.remove(engine, "before_cursor_execute", hold)
            engine.dispose()

    app = FastAPI(lifespan=lifespan)
    app.include_router(jobs.router, prefix="/api")
    app.include_router(retrieval.router, prefix="/api")

    def dependency():
        with SessionLocal() as db:
            yield db

    app.dependency_overrides[get_db] = dependency

    @app.middleware("http")
    async def record(request, call_next):
        path = request.url.path
        token = request_path.set(path)
        owner = uuid4().hex
        owner_token = request_owner.set(owner)
        if request.method == "POST" and path.endswith(("/search", "/search/export")):
            requests.append({"method": request.method, "path": path, "body": await request.json()})
        try:
            response = await call_next(request)
            if owner == state["owner"]:
                finished.set()
            return response
        finally:
            request_path.reset(token)
            request_owner.reset(owner_token)

    @app.get("/health")
    async def health():
        return {"status": "ok"}

    @app.get("/api/capabilities")
    async def capabilities():
        unavailable = {"available": False, "reason": "Owned lexical fixture; no model runtime"}
        return {"search": {"semantic": unavailable, "hybrid": unavailable}}

    class Control(BaseModel):
        path: str

    @app.post("/api/test/search-worker/hold")
    async def arm(control: Control):
        assert control.path in {"/api/jobs/search", "/api/jobs/search/export",
                                "/api/internal/jobs/search", "/api/internal/jobs/search/export"}
        assert not entered.is_set() or finished.is_set()
        entered.clear()
        released.clear()
        expired.clear()
        finished.clear()
        state.update(path=control.path, owner=None, sql_thread=None, loop_thread=get_ident())
        return {"armed": control.path}

    @app.post("/api/test/search-worker/release")
    async def release():
        released.set()
        return {"released": True}

    @app.get("/api/test/search-worker/state")
    async def held_state():
        return {**state, "entered": entered.is_set(), "released": released.is_set(),
                "expired": expired.is_set(), "finished": finished.is_set()}

    @app.get("/api/test/search-worker/ping")
    async def ping():
        return {"thread": get_ident()}

    @app.get("/api/test/search-worker/evidence")
    def evidence():
        return {"snapshot": snapshot(engine), "requests": requests}

    return app
