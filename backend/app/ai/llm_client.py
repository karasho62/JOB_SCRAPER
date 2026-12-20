"""Slim backward-compatible LLM client facade backed by ``app.ai.gateway``."""

from __future__ import annotations

import asyncio
import importlib
import logging
from collections.abc import Callable
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from functools import wraps
from threading import RLock
from types import SimpleNamespace
from typing import Any, NoReturn, TypeVar, cast

from app.ai.gateway import (
    AUTH_CIRCUIT_BREAKER_THRESHOLD,
    CUSTOM_RETRY_DELAYS_SECONDS,
    DEFAULT_ANTHROPIC_HEADERS,
    RATE_LIMIT_RETRY_DELAYS_SECONDS,
    RETRY_DELAYS_SECONDS,
    AnthropicClient,
    GatewayLLMClient,
    GeminiClient,
    LLMCapabilityError,
    LLMClient,
    LLMProfileNotReadyError,
    LLMResponseFormatError,
    LLMResponseShapeError,
    LLMUpstreamError,
    MockClient,
    OpenAIChatCompletionsClient,
    OpenAIResponsesClient,
    ZhipuClient,
    _safe_raw_response_preview,
    build_gateway_client,
    safe_llm_error_message,
)
from app.database import SessionLocal
from app.services.ai_runtime_settings_service import (
    AIRuntimeSettingsService,
    EffectiveAIRuntimeSettings,
    ProfileRuntimeMetadata,
    get_effective_runtime_settings,
)

logger = logging.getLogger(__name__)


def _import_httpx():
    return importlib.import_module("httpx")


@dataclass(frozen=True)
class ProviderSpec:
    """Configuration for a supported LLM provider."""

    name: str
    required_settings: tuple[tuple[str, str], ...]
    builder: Callable[[EffectiveAIRuntimeSettings], LLMClient]


def _build_provider(provider: str) -> Callable[[EffectiveAIRuntimeSettings], LLMClient]:
    def _builder(runtime_settings: EffectiveAIRuntimeSettings) -> LLMClient:
        if getattr(runtime_settings, "llm_provider", None):
            return build_gateway_client(runtime_settings)
        shim = SimpleNamespace(**vars(runtime_settings), llm_provider=provider)
        return build_gateway_client(shim)  # type: ignore[arg-type]

    return _builder


_build_anthropic_client = _build_provider("anthropic")
_build_custom_client = _build_provider("custom")
_build_gemini_client = _build_provider("gemini")
_build_zhipu_client = _build_provider("zhipu")
def _build_mock_client(_runtime_settings: EffectiveAIRuntimeSettings) -> LLMClient:
    return MockClient()


PROVIDER_REGISTRY = {
    "anthropic": ProviderSpec("anthropic", (("anthropic_api_key", "ANTHROPIC_API_KEY"),), _build_anthropic_client),
    "claude": ProviderSpec("anthropic", (("anthropic_api_key", "ANTHROPIC_API_KEY"),), _build_anthropic_client),
    "custom": ProviderSpec("custom", (("custom_api_key", "CUSTOM_API_KEY"),), _build_custom_client),
    "gemini": ProviderSpec("gemini", (("gemini_api_key", "GEMINI_API_KEY"),), _build_gemini_client),
    "zhipu": ProviderSpec("zhipu", (("zhipu_api_key", "ZHIPU_API_KEY"),), _build_zhipu_client),
    "mock": ProviderSpec("mock", (), _build_mock_client),
}


def _get_missing_settings(spec: ProviderSpec, runtime_settings: EffectiveAIRuntimeSettings) -> list[str]:
    values = runtime_settings.__dict__
    return [env for attr, env in spec.required_settings if not values.get(attr)]


def _load_effective_runtime_settings(scope: str):
    try:
        return get_effective_runtime_settings(scope)
    except TypeError:
        return get_effective_runtime_settings()


def _load_profile_metadata(scope: str):
    db = SessionLocal()
    try:
        return AIRuntimeSettingsService(db).get_profile_runtime_metadata(scope)
    except Exception as exc:  # noqa: BLE001
        safe_error = safe_llm_error_message(exc)
        logger.debug("Profile metadata load failed for scope '%s': %s", scope, safe_error)
        return SimpleNamespace(
            is_ready=False, requires_test=True, last_test_status="untested",
            last_tested_at=None, last_test_error=safe_error, last_test_provider=None,
            last_test_model=None, last_test_latency_ms=None, last_test_fingerprint=None,
            last_successful_test_fingerprint=None, web_search_last_test_status="untested",
            web_search_last_tested_at=None, web_search_last_test_error=safe_error,
            web_search_last_test_latency_ms=None, web_search_last_test_fingerprint=None,
            web_search_available=False, web_search_reason=safe_error,
        )
    finally:
        db.close()


_client_instances: dict[str, LLMClient] = {}
_client_fingerprints: dict[str, str | None] = {}
_profile_generation = object()
_provider_names: dict[str, str] = {}
_configured_provider_names: dict[str, str] = {}
_active_models: dict[str, str | None] = {}
_degraded_states: dict[str, bool] = {}
_degradation_reasons: dict[str, str | None] = {}
_ready_states: dict[str, bool] = {}
_requires_test_states: dict[str, bool] = {}
_last_test_statuses: dict[str, str | None] = {}
_last_tested_at: dict[str, str | None] = {}
_last_test_errors: dict[str, str | None] = {}
_last_test_fingerprints: dict[str, str | None] = {}
_last_successful_test_fingerprints: dict[str, str | None] = {}

_ALL_STATE_MAPS = (
    _client_instances, _client_fingerprints, _provider_names, _configured_provider_names, _active_models,
    _degraded_states, _degradation_reasons, _ready_states, _requires_test_states,
    _last_test_statuses, _last_tested_at, _last_test_errors,
    _last_test_fingerprints, _last_successful_test_fingerprints,
)
_runtime_scope_locks = {"jobs": RLock(), "companies": RLock()}
_runtime_other_scope_lock = RLock()


_F = TypeVar("_F", bound=Callable[..., Any])


def _runtime_cache_locked(default_scope: str | None = "jobs") -> Callable[[_F], _F]:
    def decorate(operation: _F) -> _F:
        @wraps(operation)
        def locked(scope: str | None = default_scope) -> Any:
            scopes = ("jobs", "companies") if scope is None else (scope,)
            with ExitStack() as stack:
                for key in scopes:
                    stack.enter_context(_runtime_scope_locks.get(key, _runtime_other_scope_lock))
                return operation(scope)

        return cast(_F, locked)

    return decorate


def _sync_metadata_state(scope: str, metadata: Any) -> None:
    _ready_states[scope] = metadata.is_ready
    _requires_test_states[scope] = metadata.requires_test
    _last_test_statuses[scope] = metadata.last_test_status
    _last_tested_at[scope] = metadata.last_tested_at
    _last_test_errors[scope] = metadata.last_test_error
    _last_test_fingerprints[scope] = metadata.last_test_fingerprint
    _last_successful_test_fingerprints[scope] = metadata.last_successful_test_fingerprint


def _mark_degraded(scope: str, provider_name: str, reason: str, code: str) -> NoReturn:
    _provider_names[scope] = provider_name
    _active_models[scope] = None
    _degraded_states[scope] = True
    _degradation_reasons[scope] = reason
    raise LLMProfileNotReadyError(scope, reason, code=code)


def resolve_current_llm_runtime(
    scope: str = "jobs", *, expected_fingerprint: str | None = None,
) -> tuple[LLMClient, dict[str, Any]]:
    """Select a saved, ready profile for one generation, independent of caches."""
    db = SessionLocal()
    try:
        service = AIRuntimeSettingsService(db)
        if expected_fingerprint is not None:
            # Keep the saved row in the identity map until both metadata and
            # settings have been read, before constructing a provider client.
            row = service.get_or_create()
            if service.get_profile_runtime_metadata(scope, row).config_fingerprint != expected_fingerprint:
                raise LLMProfileNotReadyError(scope, "Jobs profile changed", code="profile_changed")
        runtime_settings = service.ensure_profile_runtime_ready(scope)
    finally:
        db.close()
    provider = (runtime_settings.llm_provider or "").lower()
    spec = PROVIDER_REGISTRY.get(provider)
    if spec is None:
        raise LLMProfileNotReadyError(
            scope, f"Unsupported LLM provider: {provider}", code="unsupported_provider"
        )
    client = spec.builder(runtime_settings)
    return client, {"active_provider": spec.name, "active_model": getattr(client, "model", None)}


@_runtime_cache_locked()
def get_llm_client(scope: str = "jobs") -> LLMClient:
    """Return the cached LLM client for ``jobs`` or ``companies``."""
    if scope not in {"jobs", "companies"}:
        raise ValueError(f"Unsupported LLM runtime scope '{scope}'")
    if scope in _client_instances:
        return _client_instances[scope]

    try:
        runtime_settings = _load_effective_runtime_settings(scope)
    except Exception as exc:  # noqa: BLE001
        _configured_provider_names[scope] = "unknown"
        _mark_degraded(scope, "", f"Runtime settings resolution failed: {safe_llm_error_message(exc)}", "runtime_settings_resolution_failed")

    return _initialize_client(scope, runtime_settings)


def _initialize_client(
    scope: str,
    runtime_settings: EffectiveAIRuntimeSettings,
    metadata: ProfileRuntimeMetadata | None = None,
) -> LLMClient:
    provider = (runtime_settings.llm_provider or "").lower()
    _configured_provider_names[scope] = provider
    if not provider:
        _mark_degraded(scope, "", "Profile is not configured", "profile_not_configured")

    if metadata is None:
        metadata = _load_profile_metadata(scope)
    _sync_metadata_state(scope, metadata)
    if metadata.requires_test or not metadata.is_ready:
        reason = metadata.last_test_error or "Profile requires a successful test before it can run"
        _mark_degraded(scope, "", reason, "profile_requires_test")

    spec = PROVIDER_REGISTRY.get(provider)
    if spec is None:
        _mark_degraded(scope, "", f"Unsupported LLM provider: {provider}", "unsupported_provider")

    missing = _get_missing_settings(spec, runtime_settings)
    if missing:
        _mark_degraded(
            scope, provider,
            f"Provider '{spec.name}' missing required settings: {', '.join(missing)}",
            "missing_required_settings",
        )

    try:
        client = spec.builder(runtime_settings)
        _client_instances[scope] = client
        _client_fingerprints[scope] = getattr(metadata, "config_fingerprint", None)
        _provider_names[scope] = spec.name
        _active_models[scope] = getattr(client, "model", None)
        _degraded_states[scope] = False
        _degradation_reasons[scope] = None
        logger.info("Initialized LLM provider '%s' with model '%s'", spec.name, _active_models[scope])
    except Exception as exc:  # noqa: BLE001
        _mark_degraded(scope, provider, f"Failed to initialize provider '{spec.name}': {safe_llm_error_message(exc)}", "provider_init_failed")
    return _client_instances[scope]


@_runtime_cache_locked()
def get_llm_status(scope: str = "jobs") -> dict[str, Any]:
    """Return runtime status diagnostics for ``jobs`` or ``companies``."""
    configured = _configured_provider_names.get(scope, "")
    if not configured:
        try:
            configured = (_load_effective_runtime_settings(scope).llm_provider or "").lower()
        except Exception:  # noqa: BLE001
            configured = ""

    try:
        metadata = _load_profile_metadata(scope)
    except Exception:  # noqa: BLE001
        metadata = None
    return _status_with_metadata(scope, configured, metadata)


def _status_with_metadata(scope: str, configured: str, metadata: ProfileRuntimeMetadata | None) -> dict[str, Any]:
    if metadata is not None:
        _sync_metadata_state(scope, metadata)

    ws_avail = bool(scope == "companies" and metadata is not None and getattr(metadata, "web_search_available", False))
    active = (
        (_provider_names.get(scope, "") or configured)
        if (_ready_states.get(scope) and not _degraded_states.get(scope, False) and not _requires_test_states.get(scope, False))
        else None
    )
    meta = metadata
    return {
        "provider": _provider_names.get(scope, "") or configured or None,
        "configured_provider": configured or None,
        "active_provider": active,
        "active_model": _active_models.get(scope),
        "model": _active_models.get(scope),
        "model_version": _active_models.get(scope),
        "is_degraded": _degraded_states.get(scope, False) or bool(_requires_test_states.get(scope)),
        "degradation_reason": _degradation_reasons.get(scope),
        "supports_web_search": ws_avail,
        "web_search": {
            "available": ws_avail,
            "reason": getattr(meta, "web_search_reason", None) if meta is not None else "Company Web Search capability is unavailable.",
            "last_test_status": getattr(meta, "web_search_last_test_status", "untested") if meta is not None else "untested",
            "last_tested_at": getattr(meta, "web_search_last_tested_at", None) if meta is not None else None,
            "last_test_error": getattr(meta, "web_search_last_test_error", None) if meta is not None else None,
            "last_test_latency_ms": getattr(meta, "web_search_last_test_latency_ms", None) if meta is not None else None,
            "last_test_fingerprint": getattr(meta, "web_search_last_test_fingerprint", None) if meta is not None else None,
        },
        "requires_test": _requires_test_states.get(scope, False),
        "is_ready": _ready_states.get(scope, False),
        "last_test_status": _last_test_statuses.get(scope),
        "last_tested_at": _last_tested_at.get(scope),
        "last_test_error": _last_test_errors.get(scope),
        "last_test_fingerprint": _last_test_fingerprints.get(scope),
        "last_successful_test_fingerprint": _last_successful_test_fingerprints.get(scope),
    }


@_runtime_cache_locked()
def refresh_llm_status(scope: str = "jobs") -> dict[str, Any]:
    """Force the runtime provider status to be recomputed from current settings."""
    reset_client(scope)
    try:
        get_llm_client(scope)
    except LLMProfileNotReadyError:
        pass
    return get_llm_status(scope)


@contextmanager
def stable_profile_generation():
    """Serialize just the retry when a settings read raced a cache reset."""
    with _runtime_scope_locks["jobs"], _runtime_scope_locks["companies"]:
        yield


def profile_generation() -> object:
    """Capture before reading settings so an older response cannot undo a reset."""
    return _profile_generation


def refresh_profile_snapshot(
    scope: str,
    settings: EffectiveAIRuntimeSettings,
    metadata: ProfileRuntimeMetadata,
    generation: object,
) -> dict[str, Any] | None:
    """Use the request's detached profile after its database transaction ends."""
    with _runtime_scope_locks[scope]:
        if generation is not _profile_generation:
            return None
        provider = (settings.llm_provider or "").lower()
        if not (
            metadata.is_ready
            and not metadata.requires_test
            and metadata.config_fingerprint
            and _client_fingerprints.get(scope) == metadata.config_fingerprint
            and _configured_provider_names.get(scope) == provider
            and scope in _client_instances
        ):
            _clear_client_state(scope)
            try:
                _initialize_client(scope, settings, metadata)
            except LLMProfileNotReadyError:
                pass
        return _status_with_metadata(scope, provider, metadata)


def _clear_client_state(scope: str | None) -> None:
    for mapping in _ALL_STATE_MAPS:
        mapping.clear() if scope is None else mapping.pop(scope, None)


@_runtime_cache_locked(default_scope=None)
def reset_client(scope: str | None = None) -> None:
    """Invalidate cached clients and pending snapshots after a save or a probe."""
    global _profile_generation
    _profile_generation = object()
    _clear_client_state(scope)


__all__ = [
    "AUTH_CIRCUIT_BREAKER_THRESHOLD",
    "CUSTOM_RETRY_DELAYS_SECONDS",
    "DEFAULT_ANTHROPIC_HEADERS",
    "PROVIDER_REGISTRY",
    "RATE_LIMIT_RETRY_DELAYS_SECONDS",
    "RETRY_DELAYS_SECONDS",
    "AnthropicClient",
    "GatewayLLMClient",
    "GeminiClient",
    "LLMCapabilityError",
    "LLMClient",
    "LLMProfileNotReadyError",
    "LLMResponseFormatError",
    "LLMResponseShapeError",
    "LLMUpstreamError",
    "MockClient",
    "OpenAIChatCompletionsClient",
    "OpenAIResponsesClient",
    "ProviderSpec",
    "SessionLocal",
    "ZhipuClient",
    "_import_httpx",
    "_safe_raw_response_preview",
    "asyncio",
    "get_llm_client",
    "get_llm_status",
    "profile_generation",
    "refresh_llm_status",
    "refresh_profile_snapshot",
    "stable_profile_generation",
    "reset_client",
    "resolve_current_llm_runtime",
    "safe_llm_error_message",
]
