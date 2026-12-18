from __future__ import annotations

from contextlib import ExitStack
import copy
import threading
import time
from typing import Any, Literal

from fastapi import APIRouter
from pydantic import BaseModel, ConfigDict

from app.ai import llm_client as _llm_client_module
from app.ai.llm_client import get_llm_status

router = APIRouter(tags=["health"])


class HealthHealthyResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    status: Literal["healthy"] = "healthy"
    service: str


class HealthDegradedResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    status: Literal["degraded"] = "degraded"
    service: str
    issues: list[str]

_HEALTH_CACHE_TTL_SECONDS = 15.0
_health_cache_lock = threading.Lock()
_health_cache_entry: tuple[float, tuple[Any, ...], dict[str, Any]] | None = None


def reset_health_cache() -> None:
    """Clear the cached /health response (used in tests and config refreshes)."""
    global _health_cache_entry
    with _health_cache_lock:
        _health_cache_entry = None


def _llm_state_fingerprint() -> tuple[Any, ...]:
    locks = (
        *tuple(_llm_client_module._runtime_scope_locks.values()),
        _llm_client_module._runtime_other_scope_lock,
    )
    with ExitStack() as stack:
        for lock in locks:
            stack.enter_context(lock)
        return (
            tuple(sorted(_llm_client_module._degraded_states.items())),
            tuple(sorted(_llm_client_module._degradation_reasons.items())),
            tuple(sorted(_llm_client_module._ready_states.items())),
            tuple(sorted(_llm_client_module._requires_test_states.items())),
            tuple(sorted(_llm_client_module._last_test_fingerprints.items())),
        )


def _health_cache_key() -> tuple[Any, ...]:
    return (get_llm_status, _llm_state_fingerprint())


@router.get("/health", response_model=HealthHealthyResponse | HealthDegradedResponse)
def health_check():
    """Health check endpoint for container orchestration."""
    global _health_cache_entry
    cache_key = _health_cache_key()
    now_mono = time.monotonic()
    with _health_cache_lock:
        if _health_cache_entry is not None:
            expires_at, cached_key, cached_payload = _health_cache_entry
            if now_mono < expires_at and cached_key == cache_key:
                return copy.deepcopy(cached_payload)

    job_llm_status = get_llm_status()
    company_llm_status = get_llm_status("companies")
    degraded_issues = []

    if job_llm_status["is_degraded"]:
        degraded_issues.append(f"Job LLM: {job_llm_status['degradation_reason']}")
    if company_llm_status["is_degraded"]:
        degraded_issues.append(f"Company LLM: {company_llm_status['degradation_reason']}")

    if degraded_issues:
        payload: dict[str, Any] = {
            "status": "degraded",
            "service": "backend-api",
            "issues": degraded_issues,
        }
    else:
        payload = {"status": "healthy", "service": "backend-api"}

    with _health_cache_lock:
        _health_cache_entry = (
            time.monotonic() + _HEALTH_CACHE_TTL_SECONDS,
            _health_cache_key(),
            copy.deepcopy(payload),
        )
    return payload
