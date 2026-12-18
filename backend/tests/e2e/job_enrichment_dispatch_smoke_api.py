"""Hold actual Job enrichment SQL on an owned Settings/Job generation fixture."""

from contextlib import asynccontextmanager
import importlib
from threading import Event, get_ident
from typing import Any

from sqlalchemy.engine import make_url


def create_app():
    from app.config import settings

    database_url = settings.database_url
    if not (make_url(database_url).database or "").endswith("_test"):
        raise RuntimeError("Job enrichment browser fixture requires a dedicated *_test database")
    from sqlalchemy import event
    from app.database import engine
    # Legacy optional fixture module (not tracked in repo).
    base_app = importlib.import_module("insight_runtime_smoke_api").create_app

    app = base_app()
    release = Event()
    state: dict[str, Any] = {"phase": None, "entered": False, "expired": False, "locks": 0, "threads": []}

    def hold_sql(_connection, _cursor, statement, _params, _context, _many):
        if state["phase"] and "for update of jobs" in statement.lower():
            state["locks"] += 1
            if state["locks"] == (1 if state["phase"] == "capture" else 2):
                state["threads"].append(get_ident())
                state["entered"] = True
                if not release.wait(15):
                    state["expired"] = True

    original_lifespan = app.router.lifespan_context

    @asynccontextmanager
    async def lifespan(active):
        async with original_lifespan(active):
            event.listen(engine, "before_cursor_execute", hold_sql)
            try:
                yield
            finally:
                release.set()
                event.remove(engine, "before_cursor_execute", hold_sql)

    app.router.lifespan_context = lifespan

    @app.post("/api/test/enrichment/hold/{phase}")
    async def arm(phase: str):
        assert phase in {"capture", "publication"}
        release.clear()
        state.update(phase=phase, entered=False, expired=False, locks=0, threads=[])
        return {"loop_thread": get_ident()}

    @app.get("/api/test/enrichment/state")
    async def current():
        return {**state, "loop_thread": get_ident(), "released": release.is_set()}

    @app.post("/api/test/enrichment/release")
    async def finish():
        release.set()
        return {"released": True}

    return app
