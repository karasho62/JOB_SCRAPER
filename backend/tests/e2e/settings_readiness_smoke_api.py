"""Real Settings routes/persistence with deterministic external profile probes.

Startup requires an empty *_test database. No live provider request is made.
"""

import asyncio
from contextlib import asynccontextmanager
from pathlib import Path
import sys
from typing import Any, cast

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from sqlalchemy import inspect
from sqlalchemy.engine import make_url
import uvicorn


class DeterministicProfileClient:
    def __init__(self, scope, model, control, calls):
        self.scope = scope
        self.model = model
        self.control = control
        self.calls = calls

    async def _model_probe(self):
        self.calls.append({"scope": self.scope, "kind": "model"})
        await asyncio.sleep(0.02)
        if self.control.get("failed_scope") == self.scope:
            raise ValueError("Controlled model probe failure")

    async def generate_json(self, _prompt):
        await self._model_probe()
        return {"status": "ok", "items": ["alpha", "beta", "gamma"], "count": 3}

    async def generate(self, _prompt):
        await self._model_probe()
        return "OK"

    def supports_web_search(self):
        return self.control.get("search_mode") != "unsupported"

    async def probe_web_search(self, _prompt):
        self.calls.append({"scope": self.scope, "kind": "search"})
        if self.control.get("search_mode") == "failed":
            raise ValueError("Controlled search probe failure")
        return {"ok": True, "output_types": ["web_search_call", "message"]}


def seed_ready_profiles(service):
    service.update_settings(
        {
            "llm_provider": "custom",
            "custom_api_key": "isolated-settings-job-key",
            "custom_model": "settings-job-model",
            "custom_base_url": "https://settings.example.test/v1",
            "custom_api_format": "openai_chat_completions",
            "company_llm_provider": "custom",
            "company_custom_api_key": "isolated-settings-company-key",
            "company_custom_model": "settings-company-model",
            "company_custom_base_url": "https://settings.example.test/v1",
            "company_custom_api_format": "openai_chat_completions",
            "ai_enrichment_run_concurrency": 2,
            "company_ai_enrichment_run_concurrency": 1,
        }
    )
    for scope in ("jobs", "companies"):
        values = service._row_values(service.get_or_create())
        fingerprint = service.build_config_fingerprint(scope, values)
        service.record_profile_test_result(
            scope,
            ok=True,
            configured_provider="custom",
            model=f"settings-{'job' if scope == 'jobs' else 'company'}-model",
            latency_ms=1,
            config_fingerprint=fingerprint,
            error_message=None,
        )
        if scope == "companies":
            service.record_company_web_search_test_result(
                status="passed", latency_ms=1,
                config_fingerprint=fingerprint, error_message=None,
            )


def create_app():
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
    from app.config import settings

    if not (make_url(settings.database_url).database or "").endswith("_test"):
        raise RuntimeError("Settings smoke API requires a dedicated *_test database")

    from app.api import settings as settings_api
    from app.database import SessionLocal, engine
    from app.models.app_runtime_settings import AppRuntimeSettings
    from app.services.ai_runtime_settings_service import (
        AIRuntimeSettingsService, ProfileRuntimeNotReadyError,
    )

    control = {"failed_scope": None, "search_mode": "passed"}
    calls: list[dict[str, str]] = []

    def build_client(_self, scope, values):
        model = values.get("company_custom_model" if scope == "companies" else "custom_model")
        return DeterministicProfileClient(scope, model, control, calls)

    cast(Any, AIRuntimeSettingsService).build_draft_client = build_client

    @asynccontextmanager
    async def lifespan(_app):
        if inspect(engine).get_table_names():
            raise RuntimeError("Settings smoke API requires an empty test database")
        AppRuntimeSettings.__table__.create(engine)
        with SessionLocal() as db:
            seed_ready_profiles(AIRuntimeSettingsService(db))
            db.commit()
        try:
            yield
        finally:
            engine.dispose()

    app = FastAPI(lifespan=lifespan)
    app.include_router(settings_api.router)

    class ProbeControl(BaseModel):
        failed_scope: str | None = None
        search_mode: str = "passed"

    @app.post("/api/test/settings-control")
    def configure_probes(request: ProbeControl):
        if request.failed_scope not in {None, "jobs", "companies"}:
            raise HTTPException(422, "Invalid probe scope")
        if request.search_mode not in {"passed", "failed", "unsupported"}:
            raise HTTPException(422, "Invalid search mode")
        control.update(request.model_dump())
        return {"control": control, "calls": list(calls)}

    @app.get("/api/test/settings-state")
    def state():
        return {"control": control, "calls": list(calls)}

    @app.get("/api/test/settings-gate/{scope}")
    def readiness_gate(scope: str):
        if scope not in {"jobs", "companies"}:
            raise HTTPException(422, "Invalid scope")
        with SessionLocal() as db:
            try:
                AIRuntimeSettingsService(db).ensure_profile_runtime_ready(scope)
            except ProfileRuntimeNotReadyError as exc:
                raise HTTPException(409, {"code": exc.code, "reason": str(exc)}) from exc
        return {"scope": scope, "ready": True}

    @app.get("/health")
    def health():
        return {"status": "healthy", "service": "settings-readiness-smoke-api"}

    return app


if __name__ == "__main__":
    uvicorn.run(create_app(), host="0.0.0.0", port=8013)
