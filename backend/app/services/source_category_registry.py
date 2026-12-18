"""Compatibility projection of ordinary top-level Source classifications."""

from __future__ import annotations

import copy
import math
import threading
import time
import weakref
from collections.abc import Callable
from typing import Any

from sqlalchemy.orm import Session

from app.database import SessionLocal
from app.services.source_classification_registry import SourceClassificationRegistry
from app.source_classifications.domain import SUPPORTED_SOURCE_SITES

_DEFAULT_CATEGORY_CACHE_TTL_S = 60.0


def _normalize_source_site(value: str | None) -> str:
    return (value or "jobsdb").strip().lower()


def _extract_engine_from_session(db: Any) -> Any | None:
    try:
        bind = db.get_bind()
    except Exception:  # noqa: BLE001
        bind = getattr(db, "bind", None)
    if bind is None:
        return None
    return getattr(bind, "engine", bind)


def _extract_engine_from_factory(session_factory: Callable[[], Any]) -> Any | None:
    kw = getattr(session_factory, "kw", None)
    if isinstance(kw, dict):
        bind = kw.get("bind")
        if bind is not None:
            return getattr(bind, "engine", bind)
    return None


class SourceCategoryRegistry:
    def __init__(
        self,
        *,
        session_factory: Callable[[], Any] = SessionLocal,
        ctgoodjobs_ttl_s: float | None = None,
        cache_ttl_s: float = _DEFAULT_CATEGORY_CACHE_TTL_S,
    ) -> None:
        # ctgoodjobs_ttl_s kept for constructor compatibility.
        del ctgoodjobs_ttl_s
        self._session_factory = session_factory
        if isinstance(cache_ttl_s, bool):
            raise ValueError("cache_ttl_s must be a finite number")
        parsed_ttl = float(cache_ttl_s)
        if not math.isfinite(parsed_ttl):
            raise ValueError("cache_ttl_s must be a finite number")
        self._cache_ttl_s = max(parsed_ttl, 0.0)
        self._cache_lock = threading.Lock()
        self._cache_by_engine: weakref.WeakKeyDictionary[
            Any, dict[str, tuple[float, list[dict[str, Any]]]]
        ] = weakref.WeakKeyDictionary()

    def clear_cache(self) -> None:
        with self._cache_lock:
            self._cache_by_engine.clear()

    def _get_cached(self, engine: Any | None, normalized: str) -> list[dict[str, Any]] | None:
        if engine is None or self._cache_ttl_s <= 0.0:
            return None
        now = time.monotonic()
        try:
            with self._cache_lock:
                per_engine = self._cache_by_engine.get(engine)
                if per_engine is None:
                    return None
                entry = per_engine.get(normalized)
                if entry is None:
                    return None
                expires_at, categories = entry
                if now < expires_at:
                    return copy.deepcopy(categories)
                per_engine.pop(normalized, None)
        except TypeError:
            return None
        return None

    def _set_cached(
        self,
        engine: Any | None,
        normalized: str,
        categories: list[dict[str, Any]],
    ) -> None:
        if engine is None or self._cache_ttl_s <= 0.0:
            return
        expires_at = time.monotonic() + self._cache_ttl_s
        try:
            with self._cache_lock:
                per_engine = self._cache_by_engine.setdefault(engine, {})
                per_engine[normalized] = (expires_at, copy.deepcopy(categories))
        except TypeError:
            return

    def list_categories(
        self,
        *,
        source_site: str | None = None,
        db: Session | None = None,
    ) -> list[dict[str, Any]]:
        normalized = _normalize_source_site(source_site)
        if normalized not in SUPPORTED_SOURCE_SITES:
            raise ValueError(f"Unsupported Source {normalized}")

        engine = (
            _extract_engine_from_session(db)
            if db is not None
            else _extract_engine_from_factory(self._session_factory)
        )
        cached = self._get_cached(engine, normalized)
        if cached is not None:
            return cached

        owns_session = db is None
        session = self._session_factory() if db is None else db
        try:
            if engine is None:
                engine = _extract_engine_from_session(session)
                cached = self._get_cached(engine, normalized)
                if cached is not None:
                    return cached
            rows = SourceClassificationRegistry(session).list_top_level(normalized)
            result = [
                {
                    "id": (
                        row.classification_id
                        if normalized == "ctgoodjobs"
                        else row.native_id
                    ),
                    "name": row.label,
                    "slug": row.native_id,
                    "source_site": normalized,
                }
                for row in rows
            ]
            self._set_cached(engine, normalized, result)
            return result
        finally:
            if owns_session:
                session.close()


_registry: SourceCategoryRegistry | None = None


def get_source_category_registry() -> SourceCategoryRegistry:
    global _registry
    if _registry is None:
        _registry = SourceCategoryRegistry()
    return _registry


def reset_source_category_cache() -> None:
    if _registry is not None:
        _registry.clear_cache()
