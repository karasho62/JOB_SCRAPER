from __future__ import annotations

import logging
import time
from dataclasses import dataclass

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, ConfigDict
from sqlalchemy.orm import Session

from app.ai.gateway import GatewayLLMClient, run_structured_output
from app.ai.llm_client import (
    LLMProfileNotReadyError,
    profile_generation,
    refresh_profile_snapshot,
    stable_profile_generation,
    reset_client,
    safe_llm_error_message,
)
from app.ai.schemas import CompaniesProbeOutput, JobsProbeOutput
from app.ai.searxng_client import SearXNGClient
from app.config import is_searxng_web_search_enabled, settings as app_settings
from app.services.runtime_capabilities_service import reset_capabilities_cache
from app.crawl_cancellation import ACTIVE_MANUAL_DETAIL_STATUSES
from app.database import get_db
from app.models.app_runtime_settings import AppRuntimeSettings
from app.repositories.crawl_job_repository import CrawlJobRepository
from app.schemas.scraper_pacing import (
    GlobalBrowserBudgetResponse,
    GlobalBrowserBudgetUpdate,
    ScraperPacingSettingsListResponse,
    ScraperPacingSettingsResponse,
    ScraperPacingSettingsUpdate,
)
from app.services.ai_provider_catalog import build_ai_provider_catalog
from app.services.ai_runtime_settings_service import (
    AIRuntimeSettingsService,
    ProfileRuntimeNotReadyError,
    RuntimeSettingsValidationError,
)
from app.services.scraper_pacing_settings_service import (
    ScraperPacingSettingsService,
    serialize_scraper_pacing_row,
)
from app.utils.async_work import run_sync_step as _run_probe_db_step
from app.utils.db_transactions import release_implicit_read

router = APIRouter(prefix="/api/settings", tags=["settings"])
logger = logging.getLogger(__name__)
MAX_AI_TEST_ERROR_MESSAGE_LENGTH = 512
DB_SESSION = Depends(get_db)


def _build_scraper_pacing_list_payload(
    db: Session,
    service: ScraperPacingSettingsService,
    rows: list,
) -> dict:
    active_detail_task_count = CrawlJobRepository().count_active_manual_detail_jobs(
        db,
        statuses=ACTIVE_MANUAL_DETAIL_STATUSES,
    )
    budget_snapshot = service.get_browser_worker_budget_snapshot()
    return {
        "items": [serialize_scraper_pacing_row(row) for row in rows],
        "active_detail_task_count": active_detail_task_count,
        **budget_snapshot,
    }


def _mirror_browser_budget_to_prefect_best_effort(budget: int) -> None:
    try:
        from app.workflows.prefect_runtime import get_prefect_orchestrator

        get_prefect_orchestrator().sync_browser_worker_concurrency_limit(budget)
    except Exception as exc:  # noqa: BLE001
        logger.warning(
            "Failed to mirror browser worker budget (%s) to Prefect (%s)",
            budget,
            type(exc).__name__,
        )
        return


@router.get("/scraper-pacing", response_model=ScraperPacingSettingsListResponse)
def get_scraper_pacing_settings(db: Session = DB_SESSION):
    service = ScraperPacingSettingsService(db)
    rows = service.list_settings()
    payload = _build_scraper_pacing_list_payload(db, service, rows)
    db.commit()
    return payload


@router.post(
    "/scraper-pacing/polite-preset",
    response_model=ScraperPacingSettingsListResponse,
)
def apply_all_polite_scraper_pacing_presets(db: Session = DB_SESSION):
    service = ScraperPacingSettingsService(db)
    rows = service.apply_polite_preset()
    db.commit()
    for row in rows:
        db.refresh(row)
    return _build_scraper_pacing_list_payload(db, service, rows)


@router.post(
    "/scraper-pacing/balanced-preset",
    response_model=ScraperPacingSettingsListResponse,
)
def apply_all_balanced_scraper_pacing_presets(db: Session = DB_SESSION):
    service = ScraperPacingSettingsService(db)
    rows = service.apply_balanced_preset()
    db.commit()
    for row in rows:
        db.refresh(row)
    return _build_scraper_pacing_list_payload(db, service, rows)


@router.put(
    "/scraper-pacing/browser-budget",
    response_model=GlobalBrowserBudgetResponse,
)
def update_global_browser_worker_budget(
    request: GlobalBrowserBudgetUpdate,
    db: Session = DB_SESSION,
):
    service = ScraperPacingSettingsService(db)
    try:
        budget = service.set_global_browser_worker_budget(
            request.global_browser_worker_budget
        )
        db.commit()
    except ValueError as exc:
        db.rollback()
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    _mirror_browser_budget_to_prefect_best_effort(budget)
    return service.get_browser_worker_budget_snapshot()


@router.put(
    "/scraper-pacing/{source_site}",
    response_model=ScraperPacingSettingsResponse,
)
def update_scraper_pacing_settings(
    source_site: str,
    request: ScraperPacingSettingsUpdate,
    db: Session = DB_SESSION,
):
    service = ScraperPacingSettingsService(db)
    try:
        row = service.update(source_site, request.model_dump(exclude_none=True))
        db.commit()
        db.refresh(row)
        return serialize_scraper_pacing_row(row)
    except ValueError as exc:
        db.rollback()
        raise HTTPException(status_code=422, detail=str(exc)) from exc


@router.post(
    "/scraper-pacing/{source_site}/reset",
    response_model=ScraperPacingSettingsResponse,
)
def reset_scraper_pacing_settings(
    source_site: str,
    db: Session = DB_SESSION,
):
    service = ScraperPacingSettingsService(db)
    try:
        row = service.reset(source_site)
        db.commit()
        db.refresh(row)
        return serialize_scraper_pacing_row(row)
    except ValueError as exc:
        db.rollback()
        raise HTTPException(status_code=422, detail=str(exc)) from exc


@router.post(
    "/scraper-pacing/{source_site}/polite-preset",
    response_model=ScraperPacingSettingsResponse,
)
def apply_source_polite_scraper_pacing_preset(
    source_site: str,
    db: Session = DB_SESSION,
):
    service = ScraperPacingSettingsService(db)
    try:
        row = service.apply_polite_preset(source_site)[0]
        db.commit()
        db.refresh(row)
        return serialize_scraper_pacing_row(row)
    except ValueError as exc:
        db.rollback()
        raise HTTPException(status_code=422, detail=str(exc)) from exc


@router.post(
    "/scraper-pacing/{source_site}/balanced-preset",
    response_model=ScraperPacingSettingsResponse,
)
def apply_source_balanced_scraper_pacing_preset(
    source_site: str,
    db: Session = DB_SESSION,
):
    service = ScraperPacingSettingsService(db)
    try:
        row = service.apply_balanced_preset(source_site)[0]
        db.commit()
        db.refresh(row)
        return serialize_scraper_pacing_row(row)
    except ValueError as exc:
        db.rollback()
        raise HTTPException(status_code=422, detail=str(exc)) from exc


class AISettingsUpdateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    llm_provider: str | None = None
    company_llm_provider: str | None = None
    ai_enrichment_run_concurrency: int | None = None
    company_ai_enrichment_run_concurrency: int | None = None
    anthropic_api_key: str | None = None
    anthropic_model: str | None = None
    anthropic_base_url: str | None = None
    company_anthropic_api_key: str | None = None
    company_anthropic_model: str | None = None
    company_anthropic_base_url: str | None = None
    gemini_api_key: str | None = None
    gemini_model: str | None = None
    company_gemini_api_key: str | None = None
    company_gemini_model: str | None = None
    custom_api_key: str | None = None
    custom_model: str | None = None
    custom_base_url: str | None = None
    custom_api_format: str | None = None
    company_custom_api_key: str | None = None
    company_custom_model: str | None = None
    company_custom_base_url: str | None = None
    company_custom_api_format: str | None = None
    zhipu_api_key: str | None = None
    company_zhipu_api_key: str | None = None
    auto_promote_high_confidence_leads: bool | None = None


class DraftProfilePayload(BaseModel):
    model_config = ConfigDict(extra="forbid")

    llm_provider: str | None = None
    anthropic_api_key: str | None = None
    anthropic_model: str | None = None
    anthropic_base_url: str | None = None
    gemini_api_key: str | None = None
    gemini_model: str | None = None
    custom_api_key: str | None = None
    custom_model: str | None = None
    custom_base_url: str | None = None
    custom_api_format: str | None = None
    zhipu_api_key: str | None = None


class AISettingsTestRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    scope: str
    profile: DraftProfilePayload


class PersistedProviderSecretConfig(BaseModel):
    has_api_key: bool
    api_key_preview: str | None = None
    api_key_unreadable: bool


class PersistedModelProviderConfig(PersistedProviderSecretConfig):
    model: str | None = None


class PersistedAnthropicConfig(PersistedModelProviderConfig):
    base_url: str | None = None


class PersistedCustomConfig(PersistedAnthropicConfig):
    api_format: str | None = None


class PersistedAISettingsConfig(BaseModel):
    llm_provider: str | None = None
    company_llm_provider: str | None = None
    ai_enrichment_run_concurrency: int | None = None
    company_ai_enrichment_run_concurrency: int | None = None
    auto_promote_high_confidence_leads: bool
    anthropic: PersistedAnthropicConfig
    gemini: PersistedModelProviderConfig
    custom: PersistedCustomConfig
    zhipu: PersistedProviderSecretConfig
    company_anthropic: PersistedAnthropicConfig
    company_gemini: PersistedModelProviderConfig
    company_custom: PersistedCustomConfig
    company_zhipu: PersistedProviderSecretConfig


class EffectiveProviderBaseConfig(BaseModel):
    has_api_key: bool


class EffectiveModelProviderConfig(EffectiveProviderBaseConfig):
    model: str | None = None


class EffectiveAnthropicConfig(EffectiveModelProviderConfig):
    base_url: str | None = None


class EffectiveCustomConfig(EffectiveAnthropicConfig):
    api_format: str | None = None


class EffectiveCompanyProviderConfig(EffectiveProviderBaseConfig):
    api_key_preview: str | None = None


class EffectiveCompanyModelConfig(EffectiveCompanyProviderConfig):
    model: str | None = None


class EffectiveCompanyAnthropicConfig(EffectiveCompanyModelConfig):
    base_url: str | None = None


class EffectiveCompanyCustomConfig(EffectiveCompanyAnthropicConfig):
    api_format: str | None = None


class EffectiveAISettingsConfig(BaseModel):
    llm_provider: str | None = None
    company_llm_provider: str | None = None
    ai_enrichment_run_concurrency: int
    company_ai_enrichment_run_concurrency: int
    auto_promote_high_confidence_leads: bool
    anthropic: EffectiveAnthropicConfig
    gemini: EffectiveModelProviderConfig
    custom: EffectiveCustomConfig
    zhipu: EffectiveProviderBaseConfig
    company_anthropic: EffectiveCompanyAnthropicConfig
    company_gemini: EffectiveCompanyModelConfig
    company_custom: EffectiveCompanyCustomConfig
    company_zhipu: EffectiveCompanyProviderConfig


class RuntimeWebSearchState(BaseModel):
    available: bool
    reason: str | None = None
    last_test_status: str | None = None
    last_tested_at: str | None = None
    last_test_error: str | None = None
    last_test_latency_ms: int | None = None
    last_test_fingerprint: str | None = None


class RuntimeProfileStatusResponse(BaseModel):
    model_config = ConfigDict(extra="allow")

    scope: str | None = None
    provider: str | None = None
    configured_provider: str | None = None
    active_provider: str | None = None
    active_model: str | None = None
    model: str | None = None
    model_version: str | None = None
    is_degraded: bool | None = None
    degradation_reason: str | None = None
    supports_web_search: bool | None = None
    web_search: RuntimeWebSearchState | None = None
    requires_test: bool | None = None
    is_ready: bool | None = None
    ready: bool | None = None
    last_test_status: str | None = None
    last_tested_at: str | None = None
    last_test_error: str | None = None
    last_test_fingerprint: str | None = None
    last_successful_test_fingerprint: str | None = None


class ProviderFieldSpec(BaseModel):
    key: str
    label: str
    request_key: str


class ProviderCatalogEntry(BaseModel):
    key: str
    label: str
    description: str
    fields: list[ProviderFieldSpec]
    secret_request_key: str | None = None


class CustomApiFormatOption(BaseModel):
    value: str
    label: str


class AIProviderCatalogResponse(BaseModel):
    providers: list[ProviderCatalogEntry]
    providers_by_key: dict[str, ProviderCatalogEntry]
    custom_api_format_options: list[CustomApiFormatOption]


class AISettingsResponse(BaseModel):
    persisted_config: PersistedAISettingsConfig
    effective_config: EffectiveAISettingsConfig
    runtime_status: RuntimeProfileStatusResponse
    company_runtime_status: RuntimeProfileStatusResponse
    provider_catalog: AIProviderCatalogResponse


class AIModelCheckResponse(BaseModel):
    ok: bool
    latency_ms: int
    response_preview: str


class AIWebSearchCheckBasicResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    attempted: bool
    supported: bool
    ok: bool
    latency_ms: int | None = None
    error_message: str | None = None


class AIWebSearchCheckWithOutputsResponse(AIWebSearchCheckBasicResponse):
    output_types: list[str]


class AISettingsJobsTestResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    ok: bool
    scope: str
    configured_provider: str | None = None
    active_provider: str | None = None
    model: str | None = None
    latency_ms: int
    config_fingerprint: str | None = None
    response_preview: str
    model_check: AIModelCheckResponse


class AISettingsCompaniesTestResponse(AISettingsJobsTestResponse):
    web_search_check: AIWebSearchCheckWithOutputsResponse | AIWebSearchCheckBasicResponse


def _format_validation_errors(exc: RuntimeSettingsValidationError) -> list[dict]:
    return [
        {
            "loc": ["body", *error["loc"]],
            "msg": error["msg"],
            "type": error["type"],
        }
        for error in exc.errors
    ]


def _read_ai_settings(service: AIRuntimeSettingsService) -> dict | None:
    generation = profile_generation()
    row = service.get_or_create()
    persisted = service.serialize_persisted_config(row)
    effective = service.serialize_effective_config(row)
    profiles = {
        scope: (
            service.get_effective_settings(scope, row),
            service.get_profile_runtime_metadata(scope, row),
        )
        for scope in ("jobs", "companies")
    }
    # Release the connection before waiting for the client locks or building providers.
    service.db.commit()
    statuses = {}
    for scope, profile in profiles.items():
        status = refresh_profile_snapshot(scope, *profile, generation)
        if status is None:
            return None
        statuses[scope] = status
    return {
        "persisted_config": persisted,
        "effective_config": effective,
        "runtime_status": statuses["jobs"],
        "company_runtime_status": statuses["companies"],
        "provider_catalog": build_ai_provider_catalog(),
    }


def _build_ai_settings_response(service: AIRuntimeSettingsService) -> dict:
    response = _read_ai_settings(service)
    if response is None:
        with stable_profile_generation():
            service.db.expire_all()
            response = _read_ai_settings(service)
            assert response is not None
    return response


def _safe_ai_test_error_message(exc: Exception) -> str:
    """Keep profile-readiness diagnostics while bounding provider failures."""
    if isinstance(exc, (ProfileRuntimeNotReadyError, LLMProfileNotReadyError)):
        message = str(exc).strip()
        if len(message) <= MAX_AI_TEST_ERROR_MESSAGE_LENGTH:
            return message
        return f"{message[:MAX_AI_TEST_ERROR_MESSAGE_LENGTH - 3]}..."
    return safe_llm_error_message(exc)


async def _run_model_probe(client, scope: str) -> dict:
    started_at = time.perf_counter()
    if scope == "jobs":
        prompt = (
            "Return a JSON object with exactly these values: "
            'status="ok", items=["alpha", "beta", "gamma"], count=3.'
        )
        probe = await run_structured_output(
            JobsProbeOutput,
            prompt,
            client=client,
            max_retries=1,
        )
        if (
            probe.status != "ok"
            or probe.items != ["alpha", "beta", "gamma"]
            or probe.count != 3
        ):
            raise ValueError("Representative JSON probe returned unexpected values")
        response_preview = '{"status":"ok","items":[...],"count":3}'
    else:
        if isinstance(client, GatewayLLMClient):
            company_probe = await run_structured_output(
                CompaniesProbeOutput,
                'Return a JSON object with status="OK".',
                client=client,
                max_retries=1,
            )
            response_preview = "OK" if company_probe.status.strip() else "<empty>"
        else:
            text = await client.generate("Reply with OK only.")
            if (text or "").strip():
                company_probe = CompaniesProbeOutput(status=text.strip())
                response_preview = "OK" if company_probe.status else "<empty>"
            else:
                response_preview = "<empty>"
    latency_ms = int((time.perf_counter() - started_at) * 1000)
    return {
        "ok": True,
        "latency_ms": latency_ms,
        "response_preview": response_preview,
    }


async def _run_web_search_probe(client) -> dict:
    if is_searxng_web_search_enabled(app_settings):
        started_at = time.perf_counter()
        try:
            probe_result = await SearXNGClient().probe()
        except Exception as exc:  # noqa: BLE001
            return {
                "attempted": True,
                "supported": True,
                "ok": False,
                "latency_ms": int((time.perf_counter() - started_at) * 1000),
                "error_message": safe_llm_error_message(exc),
            }

        latency_ms = int((time.perf_counter() - started_at) * 1000)
        return {
            "attempted": True,
            "supported": True,
            "ok": True,
            "latency_ms": latency_ms,
            "error_message": None,
            "output_types": probe_result.get("output_types", []),
        }

    if not bool(getattr(client, "supports_web_search", lambda: False)()):
        return {
            "attempted": False,
            "supported": False,
            "ok": False,
            "latency_ms": None,
            "error_message": "This provider does not support web search.",
        }

    started_at = time.perf_counter()
    try:
        probe_result = await client.probe_web_search(
            "Search the web for the official OpenAI home page and reply with OK only."
        )
    except Exception as exc:  # noqa: BLE001
        return {
            "attempted": True,
            "supported": True,
            "ok": False,
            "latency_ms": int((time.perf_counter() - started_at) * 1000),
            "error_message": safe_llm_error_message(exc),
        }

    latency_ms = int((time.perf_counter() - started_at) * 1000)
    return {
        "attempted": True,
        "supported": True,
        "ok": True,
        "latency_ms": latency_ms,
        "error_message": None,
        "output_types": probe_result.get("output_types", []),
    }


@dataclass(frozen=True)
class _ProfileProbe:
    revision: str
    fingerprint: str | None
    web_search_fingerprint: str | None = None

    def lock_current(self, service: AIRuntimeSettingsService, scope: str) -> None:
        row = service.get_or_create(for_update=True)
        if self.revision != service.profile_probe_revision(scope, row):
            service.db.rollback()
            raise HTTPException(
                status_code=409,
                detail="This profile was saved or tested while the probe was running. Test the current profile again.",
            )


def _prepare_profile_probe(
    scope: str,
    profile_payload: dict,
    service: AIRuntimeSettingsService,
) -> tuple:
    # A first-ever probe must not hold an insert lock while waiting on an LLM.
    row = service.db.get(AppRuntimeSettings, 1) or AppRuntimeSettings(id=1)
    revision = service.profile_probe_revision(scope, row)
    draft_values = service.draft_profile_values_from_payload(scope, profile_payload, row=row)
    service._validate_profile(draft_values, scope)
    effective = service._build_effective_settings(draft_values, scope)
    service._validate_effective_settings(scope, effective)
    fingerprint = service.build_config_fingerprint(scope, draft_values)
    web_search_fingerprint = (
        service.build_web_search_fingerprint(scope, draft_values)
        if scope == "companies"
        else None
    )
    release_implicit_read(service.db)
    return draft_values, effective, _ProfileProbe(revision, fingerprint, web_search_fingerprint)


async def probe_profile_configuration(
    scope: str,
    profile_payload: dict,
    service: AIRuntimeSettingsService,
) -> tuple[_ProfileProbe, dict]:
    draft_values, effective, probe = await _run_probe_db_step(
        _prepare_profile_probe, scope, profile_payload, service
    )
    try:
        client = await _run_probe_db_step(service.build_draft_client, scope, draft_values)
        model_check = await _run_model_probe(client, scope)
        result = {
            "ok": True,
            "scope": scope,
            "configured_provider": effective.llm_provider,
            "active_provider": effective.llm_provider,
            "model": getattr(client, "model", None),
            "latency_ms": model_check["latency_ms"],
            "config_fingerprint": probe.fingerprint,
            "response_preview": model_check["response_preview"],
            "model_check": model_check,
        }
        if scope == "companies":
            result["web_search_check"] = await _run_web_search_probe(client)
        return probe, result
    except RuntimeSettingsValidationError:
        raise
    except Exception as exc:
        return probe, {"ok": False, "error_message": _safe_ai_test_error_message(exc)}


@router.get("/ai", response_model=AISettingsResponse, response_model_exclude_unset=True)
def get_ai_settings(db: Session = DB_SESSION):
    return _build_ai_settings_response(AIRuntimeSettingsService(db))


@router.put("/ai", response_model=AISettingsResponse, response_model_exclude_unset=True)
def update_ai_settings(
    request: AISettingsUpdateRequest,
    db: Session = DB_SESSION,
):
    service = AIRuntimeSettingsService(db)
    try:
        values = request.model_dump(exclude_unset=True)
        if values:
            service.update_settings(values)
            db.commit()
            reset_client()
            reset_capabilities_cache()
    except RuntimeSettingsValidationError as exc:
        db.rollback()
        raise HTTPException(
            status_code=422, detail=_format_validation_errors(exc)
        ) from exc
    return _build_ai_settings_response(service)


@router.post(
    "/ai/test",
    response_model=AISettingsCompaniesTestResponse | AISettingsJobsTestResponse,
)
async def test_ai_settings_profile(
    request: AISettingsTestRequest,
    db: Session = DB_SESSION,
):
    service = AIRuntimeSettingsService(db)

    try:
        probe, result = await probe_profile_configuration(
            request.scope,
            request.profile.model_dump(exclude_unset=True),
            service,
        )
    except RuntimeSettingsValidationError as exc:
        await _run_probe_db_step(db.rollback)
        raise HTTPException(
            status_code=422, detail=_format_validation_errors(exc)
        ) from exc
    except (ProfileRuntimeNotReadyError, LLMProfileNotReadyError) as exc:
        probe = None
        result = {"ok": False, "error_message": _safe_ai_test_error_message(exc)}

    if result["ok"]:
        await _run_probe_db_step(_record_passed_profile_probe, service, db, request.scope, result, probe)
        return result

    safe_error = result["error_message"]
    fingerprint = await _run_probe_db_step(
        _record_failed_profile_probe, service, db, request, safe_error, probe,
    )
    raise HTTPException(
        status_code=422,
        detail={
            "ok": False,
            "scope": request.scope,
            "error_message": safe_error,
            "config_fingerprint": fingerprint,
        },
    )


def _record_passed_profile_probe(service, db, scope, result, probe):
    probe.lock_current(service, scope)
    service.record_profile_test_result(
        scope,
        ok=True,
        configured_provider=result.get("configured_provider"),
        model=result.get("model"),
        latency_ms=result.get("latency_ms"),
        config_fingerprint=result.get("config_fingerprint"),
        error_message=None,
    )
    if scope == "companies":
        web_search_check = result.get("web_search_check") or {}
        if web_search_check.get("ok"):
            web_search_status = "passed"
        elif web_search_check.get("attempted"):
            web_search_status = "failed"
        else:
            web_search_status = "unsupported"
        service.record_company_web_search_test_result(
            status=web_search_status,
            latency_ms=web_search_check.get("latency_ms"),
            config_fingerprint=(
                probe.web_search_fingerprint
                if getattr(probe, "web_search_fingerprint", None) is not None
                else result.get("config_fingerprint")
            ),
            error_message=web_search_check.get("error_message"),
        )
    db.commit()
    reset_client(scope)
    reset_capabilities_cache()


def _record_failed_profile_probe(service, db, request, safe_error, probe):
    if probe is not None:
        probe.lock_current(service, request.scope)
    fingerprint = probe.fingerprint if probe is not None else None
    service.record_profile_test_result(
        request.scope,
        ok=False,
        configured_provider=request.profile.llm_provider,
        model=(
            request.profile.custom_model
            or request.profile.gemini_model
            or request.profile.anthropic_model
        ),
        latency_ms=None,
        config_fingerprint=fingerprint,
        error_message=safe_error,
    )
    db.commit()
    reset_client(request.scope)
    reset_capabilities_cache()
    return fingerprint


def _build_proxy_policy_summary() -> dict:
    has_gateway = bool(app_settings.proxy_residential_gateway_url)
    sources: dict | None = None
    try:
        from app.scraper import proxy_rotation

        summary_fn = getattr(proxy_rotation, "get_proxy_policy_summary", None)
        if callable(summary_fn):
            raw_summary = summary_fn(app_settings)
            if isinstance(raw_summary, dict):
                sources = (
                    raw_summary["sources"]
                    if "sources" in raw_summary
                    and isinstance(raw_summary["sources"], dict)
                    else raw_summary
                )
    except Exception as exc:  # noqa: BLE001
        logger.warning(
            "Failed to build dynamic proxy policy summary (%s); using static defaults",
            type(exc).__name__,
        )
        sources = None

    if sources is None:
        from app.sources.registry import ALL_SOURCE_SPECS

        sources = {}
        for spec in ALL_SOURCE_SPECS:
            mode = str(
                getattr(app_settings, f"{spec.key}_proxy_mode", spec.default_proxy_mode)
                or spec.default_proxy_mode
            )
            if spec.key == "offertoday":
                configured = bool(app_settings.offertoday_static_proxy_url)
            elif spec.key == "ctgoodjobs":
                configured = bool(app_settings.ctgoodjobs_proxy_enabled or has_gateway)
            else:
                configured = bool(
                    getattr(app_settings, f"{spec.key}_proxy_url", None)
                    or (mode != "direct" and has_gateway)
                )
            entry: dict[str, object] = {
                "mode": mode,
                "configured": configured,
            }
            if spec.key == "offertoday":
                entry["rotating_pool_forbidden"] = True
            sources[spec.key] = entry

    return {
        "residential_gateway_configured": has_gateway,
        "sticky_ttl_minutes": app_settings.proxy_sticky_ttl_minutes,
        "quarantine_minutes_challenge": app_settings.proxy_quarantine_minutes_challenge,
        "quarantine_minutes_network": app_settings.proxy_quarantine_minutes_network,
        "sources": sources,
    }


class ProxyPolicyRichSourceSchema(BaseModel):
    model_config = ConfigDict(extra="forbid")

    source_site: str
    mode: str
    allowed_modes: list[str]
    configured: bool
    rotating_pool_forbidden: bool
    endpoint: str | None = None
    active_lease_count: int
    quarantined_lease_count: int
    quarantined_total: int


class ProxyPolicyOfferTodayFallbackSourceSchema(BaseModel):
    model_config = ConfigDict(extra="forbid")

    mode: str
    configured: bool
    rotating_pool_forbidden: bool


class ProxyPolicyFallbackBasicSourceSchema(BaseModel):
    model_config = ConfigDict(extra="forbid")

    mode: str
    configured: bool


class ProxyPolicySettingsResponse(BaseModel):
    residential_gateway_configured: bool
    sticky_ttl_minutes: int
    quarantine_minutes_challenge: int
    quarantine_minutes_network: int
    sources: dict[
        str,
        ProxyPolicyRichSourceSchema
        | ProxyPolicyOfferTodayFallbackSourceSchema
        | ProxyPolicyFallbackBasicSourceSchema,
    ]


@router.get("/proxy-policy", response_model=ProxyPolicySettingsResponse)
def get_proxy_policy_settings():
    return _build_proxy_policy_summary()
