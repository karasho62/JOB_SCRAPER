from __future__ import annotations

import copy
import logging
import threading
import time
from types import SimpleNamespace
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.exc import SQLAlchemyError

from app.config import normalize_searxng_base_url, settings
from app.database import SessionLocal
from app.models.app_runtime_settings import AppRuntimeSettings
from app.models.source_classification import SourceClassification
from app.scraper.proxy_rotation import redact_proxy_url
from app.services.ai_runtime_settings_service import AIRuntimeSettingsService
from app.services.source_sites import build_source_sites
from app.workflows.prefect_runtime import (
    CRAWLER_WORK_POOL,
    DEFAULT_WORK_POOL,
    get_prefect_runtime_status,
)

_CAPABILITIES_CACHE_TTL_SECONDS = 15.0
logger = logging.getLogger(__name__)
_capabilities_cache_lock = threading.Lock()
_capabilities_cache_entry: tuple[float, tuple[Any, ...], dict[str, Any]] | None = None


def reset_capabilities_cache() -> None:
    """Clear the short-lived runtime capabilities cache (used in tests and config refreshes)."""
    global _capabilities_cache_entry
    with _capabilities_cache_lock:
        _capabilities_cache_entry = None


def _source_classification_health() -> dict[str, dict[str, Any]]:
    source_sites = build_source_sites()
    db = SessionLocal()
    try:
        rows = db.execute(
            select(
                SourceClassification.source_site,
                func.count(SourceClassification.id),
            )
            .where(
                SourceClassification.is_top_level.is_(True),
                SourceClassification.is_active.is_(True),
            )
            .group_by(SourceClassification.source_site)
        ).all()
        counts = {str(source_site): int(count) for source_site, count in rows}
        return {
            source_site: {
                "available": True,
                "active_top_level_count": counts.get(source_site, 0),
            }
            for source_site in source_sites
        }
    except SQLAlchemyError as exc:
        return {
            source_site: {
                "available": False,
                "active_top_level_count": 0,
                "reason": "source_classifications_unavailable",
                "error_type": type(exc).__name__,
            }
            for source_site in source_sites
        }
    finally:
        db.close()


def get_profile_runtime_metadata(scope: str) -> Any:
    db = SessionLocal()
    try:
        row = (
            db.query(AppRuntimeSettings)
            .filter(AppRuntimeSettings.id == 1)
            .one_or_none()
        )
        if row is None:
            return SimpleNamespace(
                scope=scope,
                configured_provider=None,
                config_fingerprint=None,
                last_test_status="untested",
                last_tested_at=None,
                last_test_error=None,
                last_test_provider=None,
                last_test_model=None,
                last_test_latency_ms=None,
                last_test_fingerprint=None,
                last_successful_test_fingerprint=None,
                web_search_last_test_status="untested",
                web_search_last_tested_at=None,
                web_search_last_test_error=None,
                web_search_last_test_latency_ms=None,
                web_search_last_test_fingerprint=None,
                web_search_available=False,
                web_search_reason="Test the Company profile to verify Web Search support.",
                requires_test=False,
                is_ready=False,
                is_degraded=False,
                degradation_reason="profile_not_configured",
                model=None,
                active_fingerprint=None,
                last_tested_fingerprint=None,
            )
        return AIRuntimeSettingsService(db).get_profile_runtime_metadata(scope, row=row)
    finally:
        db.close()


def _runtime_status(scope: str) -> dict[str, Any]:
    metadata = get_profile_runtime_metadata(scope)
    last_tested_at = getattr(metadata, "last_tested_at", None)
    if last_tested_at and hasattr(last_tested_at, "isoformat"):
        last_tested_at = last_tested_at.isoformat()

    status = {
        "available": bool(metadata.is_ready),
        "is_ready": bool(metadata.is_ready),
        "is_degraded": bool(getattr(metadata, "is_degraded", False)),
        "requires_test": bool(metadata.requires_test),
        "provider": metadata.configured_provider,
        "model": getattr(metadata, "model", None)
        or getattr(metadata, "last_test_model", None),
        "active_fingerprint": getattr(metadata, "active_fingerprint", None)
        or getattr(metadata, "config_fingerprint", None),
        "last_tested_fingerprint": getattr(metadata, "last_tested_fingerprint", None)
        or getattr(metadata, "last_test_fingerprint", None),
        "reason": getattr(metadata, "degradation_reason", None)
        or getattr(metadata, "last_test_error", None),
        "last_tested_at": last_tested_at,
    }
    if scope == "companies":
        status["web_search"] = {
            "available": bool(
                getattr(metadata, "web_search_available", False)
            ),
            "reason": getattr(metadata, "web_search_reason", None),
            "last_test_status": getattr(
                metadata, "web_search_last_test_status", "untested"
            ),
            "last_tested_at": getattr(
                metadata, "web_search_last_tested_at", None
            ),
            "last_test_error": getattr(
                metadata, "web_search_last_test_error", None
            ),
            "last_test_latency_ms": getattr(
                metadata, "web_search_last_test_latency_ms", None
            ),
            "last_test_fingerprint": getattr(
                metadata, "web_search_last_test_fingerprint", None
            ),
        }
    return status


def _redact_service_url(value: Any) -> str | None:
    if value is None:
        return None
    raw = str(value).strip()
    if not raw:
        return ""
    return redact_proxy_url(raw).rstrip("/") or ""


def _probe_meilisearch_health() -> dict[str, Any]:
    url = str(getattr(settings, "meilisearch_url", "") or "").strip()
    if not url:
        return {
            "available": False,
            "configured": False,
            "vector_support": False,
            "reason": "meilisearch_not_configured",
        }
    try:
        from app.search.meilisearch_service import MeilisearchSyncService

        service = MeilisearchSyncService(timeout=1)
        is_default_probe = (
            getattr(MeilisearchSyncService.is_available, "__module__", None)
            == "app.search.meilisearch_service"
            and getattr(MeilisearchSyncService.is_available, "__qualname__", None)
            == "MeilisearchSyncService.is_available"
        )
        if is_default_probe:
            try:
                health_payload = service.client.health()
                healthy = bool(
                    isinstance(health_payload, dict)
                    and health_payload.get("status") == "available"
                )
            except Exception as exc:  # noqa: BLE001
                logger.warning(
                    "Meilisearch health probe failed (%s)",
                    type(exc).__name__,
                )
                healthy = False
        else:
            healthy = bool(service.is_available(force_check=False))
        return {
            "available": healthy,
            "configured": True,
            "url": _redact_service_url(service.url),
            "index_name": service.index_name,
            "embedding_backend": service.embedding_backend,
            "vector_support": bool(service.has_vector_support),
            "reason": None if healthy else "meilisearch_unavailable",
        }
    except Exception as exc:  # noqa: BLE001
        return {
            "available": False,
            "configured": True,
            "vector_support": False,
            "reason": f"meilisearch_unavailable:{type(exc).__name__}",
        }


def _in_process_capability() -> dict[str, Any]:
    health = _probe_meilisearch_health()
    return {
        "available": bool(health.get("available", False)),
        "configured": bool(health.get("configured", False)),
        "in_process": True,
        "reason": health.get("reason"),
    }


def _host_manual_action_helper_capability() -> dict[str, Any]:
    helper_url = f"http://{settings.manual_action_helper_host}:{settings.jobsdb_headed_manual_action_helper_port}"
    return {
        "available": None,
        "configured": True,
        "reachable": None,
        "reason": "health_check_required",
        "helper_url": helper_url,
        "health_url": f"{helper_url}/health",
        "manual_start_workdir": "backend",
        "manual_start_command": (
            "python3 scripts/prepare_headed_crawl_worker_host.py && "
            ".host_worker_venv/bin/python -m app.workers.run_manual_action_helper"
        ),
        "quick_start_command": (
            "python3 backend/scripts/prepare_headed_crawl_worker_host.py --serve"
        ),
        "windows_start_command": (
            "py -3 backend\\scripts\\prepare_headed_crawl_worker_host.py --serve"
        ),
        "open_browser_supported": True,
        "reuse_open_browser_supported": True,
        "close_profile_windows_supported": True,
    }


def _source_capabilities() -> dict[str, dict[str, Any]]:
    classification_health = _source_classification_health()
    capabilities = {
        source_site: {
            **entry,
            "available": True,
            "listing_supported": True,
            "detail_supported": True,
            "headless_supported": "headless" in entry["supported_crawl_modes"],
            "headed_supported": "headed" in entry["supported_crawl_modes"],
            "manual_action_supported": True,
            "source_classifications": classification_health[source_site],
        }
        for source_site, entry in build_source_sites().items()
    }
    ctgoodjobs = capabilities.get("ctgoodjobs")
    if ctgoodjobs is not None:
        ctgoodjobs["proxy_supported"] = True
        ctgoodjobs["proxy_modes_supported"] = list(ctgoodjobs["supported_crawl_modes"])
        ctgoodjobs["proxy_enabled"] = bool(settings.ctgoodjobs_proxy_enabled)
    return capabilities


def get_scheduler_runtime_status() -> dict[str, Any]:
    prefect_status = get_prefect_runtime_status()
    return {
        "engine": "prefect",
        "enabled": bool(prefect_status.get("enabled", True)),
        "available": bool(prefect_status.get("available", False)),
        "manual_run_available": True,
        "owner": "prefect-server",
        "status": prefect_status.get("status", "unknown"),
        "running": bool(prefect_status.get("running", False)),
        "api_url": _redact_service_url(prefect_status.get("api_url")),
        "ui_url": _redact_service_url(prefect_status.get("ui_url")),
        "reason": prefect_status.get("reason"),
    }


def _crawl_workers_capability(prefect_status: dict[str, Any]) -> dict[str, Any]:
    pools = prefect_status.get("work_pools") or {}
    crawler_pool = pools.get(CRAWLER_WORK_POOL) or {
        "name": CRAWLER_WORK_POOL,
        "available": False,
        "status": "unknown",
    }
    default_pool = pools.get(DEFAULT_WORK_POOL) or {
        "name": DEFAULT_WORK_POOL,
        "available": False,
        "status": "unknown",
    }
    return {
        "headed": {
            "available": bool(crawler_pool.get("available", False)),
            "status": crawler_pool.get("status", "unknown"),
            "work_pool": CRAWLER_WORK_POOL,
            "reason": (
                None
                if crawler_pool.get("available")
                else prefect_status.get("reason") or "crawler_work_pool_unavailable"
            ),
            "start_command": "docker compose --profile crawler up -d prefect-worker-crawler",
        },
        "default": default_pool,
        "crawler": crawler_pool,
    }


def _source_groups_capability() -> list[dict[str, str]]:
    from app.services.source_sites import build_source_groups

    return build_source_groups()


def _proxy_policy_capability() -> dict[str, Any]:
    has_gateway = bool(settings.proxy_residential_gateway_url)
    sources: dict[str, Any] | None = None
    try:
        from app.scraper import proxy_rotation

        summary_fn = getattr(proxy_rotation, "get_proxy_policy_summary", None)
        if callable(summary_fn):
            raw_summary = summary_fn(settings)
            if isinstance(raw_summary, dict):
                sources = (
                    raw_summary["sources"]
                    if "sources" in raw_summary and isinstance(raw_summary["sources"], dict)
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
                getattr(settings, f"{spec.key}_proxy_mode", spec.default_proxy_mode)
                or spec.default_proxy_mode
            )
            if spec.key == "offertoday":
                configured = bool(settings.offertoday_static_proxy_url)
            elif spec.key == "ctgoodjobs":
                configured = bool(settings.ctgoodjobs_proxy_enabled or has_gateway)
            else:
                configured = bool(
                    getattr(settings, f"{spec.key}_proxy_url", None)
                    or (mode != "direct" and has_gateway)
                )
            entry: dict[str, Any] = {
                "mode": mode,
                "configured": configured,
            }
            if spec.key == "offertoday":
                entry["rotating_pool_forbidden"] = True
            sources[spec.key] = entry

    return {
        "residential_gateway_configured": has_gateway,
        "sticky_ttl_minutes": settings.proxy_sticky_ttl_minutes,
        "quarantine_minutes_challenge": settings.proxy_quarantine_minutes_challenge,
        "quarantine_minutes_network": settings.proxy_quarantine_minutes_network,
        "sources": sources,
    }


def _capabilities_cache_key() -> tuple[Any, ...]:
    meili_is_available = None
    try:
        from app.search import meilisearch_service as _ms_mod

        meili_cls = getattr(_ms_mod, "MeilisearchSyncService", None)
        meili_is_available = getattr(meili_cls, "is_available", None)
    except Exception:  # noqa: BLE001
        meili_is_available = None
    return (
        _probe_meilisearch_health,
        _runtime_status,
        _source_capabilities,
        _source_classification_health,
        get_prefect_runtime_status,
        get_profile_runtime_metadata,
        SessionLocal,
        meili_is_available,
        getattr(settings, "meilisearch_url", None),
        getattr(settings, "prefect_enabled", None),
        getattr(settings, "prefect_api_url", None),
        getattr(settings, "ctgoodjobs_proxy_enabled", None),
        getattr(settings, "proxy_residential_gateway_url", None),
        getattr(settings, "retrieval_api_url", None),
        getattr(settings, "recommendation_api_url", None),
        normalize_searxng_base_url(getattr(settings, "searxng_base_url", None)),
    )


def _compute_runtime_capabilities() -> dict[str, Any]:
    meilisearch_health = _probe_meilisearch_health()
    meili_available = bool(meilisearch_health.get("available", False))
    retrieval = {
        "available": meili_available,
        "configured": bool(meilisearch_health.get("configured", False)),
        "in_process": True,
        "reason": meilisearch_health.get("reason"),
    }
    recommendations = dict(retrieval)
    orchestration = dict(get_prefect_runtime_status())
    orchestration["api_url"] = _redact_service_url(orchestration.get("api_url"))
    orchestration["ui_url"] = _redact_service_url(orchestration.get("ui_url"))
    scheduler = {
        "engine": "prefect",
        "enabled": bool(orchestration.get("enabled", True)),
        "available": bool(orchestration.get("available", False)),
        "manual_run_available": True,
        "owner": "prefect-server",
        "status": orchestration.get("status", "unknown"),
        "running": bool(orchestration.get("running", False)),
        "api_url": orchestration.get("api_url"),
        "ui_url": orchestration.get("ui_url"),
        "reason": orchestration.get("reason"),
    }

    return {
        "meilisearch": meilisearch_health,
        "search": {
            "lexical": {
                "available": True,
                "meilisearch_available": meili_available,
                "reason": None,
            },
            "semantic": dict(retrieval),
            "hybrid": dict(retrieval),
            "export": {
                "lexical": {
                    "available": True,
                    "meilisearch_available": meili_available,
                    "reason": None,
                },
                "semantic": dict(retrieval),
                "hybrid": dict(retrieval),
            },
        },
        "recommendations": {
            "similar_jobs": recommendations,
        },
        "ai": {
            "jobs": _runtime_status("jobs"),
            "companies": _runtime_status("companies"),
        },
        "orchestration": orchestration,
        "scheduler": scheduler,
        "crawl_workers": _crawl_workers_capability(orchestration),
        "manual_actions": _host_manual_action_helper_capability(),
        "sources": _source_capabilities(),
        "source_groups": _source_groups_capability(),
        "proxy_policy": _proxy_policy_capability(),
    }


def build_runtime_capabilities(*, use_cache: bool = True) -> dict[str, Any]:
    global _capabilities_cache_entry
    if not use_cache:
        return _compute_runtime_capabilities()

    cache_key = _capabilities_cache_key()
    now_mono = time.monotonic()
    with _capabilities_cache_lock:
        if _capabilities_cache_entry is not None:
            expires_at, cached_key, cached_payload = _capabilities_cache_entry
            if now_mono < expires_at and cached_key == cache_key:
                return copy.deepcopy(cached_payload)

    payload = _compute_runtime_capabilities()
    with _capabilities_cache_lock:
        _capabilities_cache_entry = (
            time.monotonic() + _CAPABILITIES_CACHE_TTL_SECONDS,
            cache_key,
            copy.deepcopy(payload),
        )
    return payload
