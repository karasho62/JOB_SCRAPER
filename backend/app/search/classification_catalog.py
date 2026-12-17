"""Deterministic retained classification evidence and TTL cache for catalog readers."""

from __future__ import annotations

import time
import weakref
from collections.abc import Callable
from dataclasses import dataclass
from threading import Lock
from typing import Any

from sqlalchemy import and_, event, func, literal
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Query, Session

from app.database import runtime_table_names
from app.models import Job
from app.models.source_classification import SourceClassification
from app.models.source_job_attributes import (
    JobSourceClassificationPath,
    JobSourceClassificationPathNode,
)

CLASSIFICATION_CATALOG_CACHE_TTL_SECONDS = 120.0
_DIRTY_SESSION_INFO_KEY = "_classification_catalog_dirty"


@dataclass(frozen=True)
class ClassificationCatalogRow:
    """Detached, thread-safe snapshot of one source classification catalog row."""

    id: Any
    source_site: str
    source_order: int
    source_position: int
    native_depth: int
    source_classification_id: str
    label: str | None
    registry_label: str | None = None


_CACHE_LOCK = Lock()
_CATALOG_CACHE: dict[tuple[int, str], tuple[float, tuple[ClassificationCatalogRow, ...]]] = {}
_REGISTERED_FINALIZERS: set[tuple[int, str]] = set()
_INVALIDATION_LISTENERS: list[Callable[[tuple[int, str] | None], None]] = []
_SESSION_HOOKS_INSTALLED = False


def resolve_engine_cache_key(db_or_engine: Any) -> tuple[Any, tuple[int, str]] | None:
    """Resolve an isolated per-Engine cache key `(id(engine), str(engine.url))`."""
    if db_or_engine is None:
        return None
    try:
        bind = (
            db_or_engine.get_bind()
            if hasattr(db_or_engine, "get_bind")
            else db_or_engine
        )
    except (AttributeError, RuntimeError, SQLAlchemyError):
        return None
    if bind is None:
        return None
    engine = getattr(bind, "engine", bind)
    url = str(getattr(engine, "url", ""))
    return engine, (id(engine), url)


def is_classification_catalog_session_dirty(db: Session | None) -> bool:
    """Return True when the session has uncommitted flushed classification/job writes."""
    if db is None:
        return False
    info = getattr(db, "info", None)
    return bool(isinstance(info, dict) and info.get(_DIRTY_SESSION_INFO_KEY))


def register_classification_cache_invalidation_listener(
    listener: Callable[[tuple[int, str] | None], None],
) -> None:
    """Register a companion cache invalidator (e.g. registry labels) to clear in lockstep."""
    with _CACHE_LOCK:
        if listener not in _INVALIDATION_LISTENERS:
            _INVALIDATION_LISTENERS.append(listener)


def _evict_engine_key(cache_key: tuple[int, str]) -> None:
    with _CACHE_LOCK:
        _CATALOG_CACHE.pop(cache_key, None)
        _REGISTERED_FINALIZERS.discard(cache_key)
        listeners = list(_INVALIDATION_LISTENERS)
    for listener in listeners:
        listener(cache_key)


def invalidate_classification_catalog_cache(db_or_engine: Any = None) -> None:
    """Invalidate cached classification catalog rows globally or for one DB engine."""
    target_key: tuple[int, str] | None = None
    if db_or_engine is not None:
        resolved = resolve_engine_cache_key(db_or_engine)
        if resolved is None:
            return
        target_key = resolved[1]

    with _CACHE_LOCK:
        if target_key is None:
            _CATALOG_CACHE.clear()
        else:
            _CATALOG_CACHE.pop(target_key, None)
        listeners = list(_INVALIDATION_LISTENERS)

    for listener in listeners:
        listener(target_key)


def _is_classification_relevant_instance(instance: Any) -> bool:
    if isinstance(
        instance,
        (Job, JobSourceClassificationPath, JobSourceClassificationPathNode),
    ):
        return True
    return getattr(type(instance), "__tablename__", None) == "source_classifications"


def _install_session_invalidation_hooks() -> None:
    global _SESSION_HOOKS_INSTALLED
    if _SESSION_HOOKS_INSTALLED:
        return

    def _on_before_flush(session: Session, _flush_context: Any, _instances: Any) -> None:
        info = getattr(session, "info", None)
        if not isinstance(info, dict) or info.get(_DIRTY_SESSION_INFO_KEY):
            return
        mutated = tuple(session.new) + tuple(session.dirty) + tuple(session.deleted)
        if any(_is_classification_relevant_instance(obj) for obj in mutated):
            info[_DIRTY_SESSION_INFO_KEY] = True

    def _on_after_commit(session: Session) -> None:
        info = getattr(session, "info", None)
        if isinstance(info, dict) and info.pop(_DIRTY_SESSION_INFO_KEY, False):
            invalidate_classification_catalog_cache(session)

    def _on_after_rollback(session: Session, *_args: Any) -> None:
        info = getattr(session, "info", None)
        if isinstance(info, dict):
            info.pop(_DIRTY_SESSION_INFO_KEY, None)

    event.listen(Session, "before_flush", _on_before_flush)
    event.listen(Session, "after_commit", _on_after_commit)
    event.listen(Session, "after_rollback", _on_after_rollback)
    event.listen(Session, "after_soft_rollback", _on_after_rollback)
    _SESSION_HOOKS_INSTALLED = True


_install_session_invalidation_hooks()


def source_classification_catalog_query(db: Session) -> Query:
    """Return complete representative paths as ordered columns, without ORM loads."""
    catalog_order = (
        JobSourceClassificationPath.source_site,
        JobSourceClassificationPath.source_order,
        JobSourceClassificationPath.id,
        JobSourceClassificationPathNode.source_position,
    )
    retained_nodes = (
        db.query(
            JobSourceClassificationPath.id,
            JobSourceClassificationPath.source_site,
            JobSourceClassificationPath.source_order,
            JobSourceClassificationPathNode.source_position,
            JobSourceClassificationPathNode.native_depth,
            JobSourceClassificationPathNode.source_classification_id,
            JobSourceClassificationPathNode.label,
        )
        .join(
            JobSourceClassificationPathNode,
            JobSourceClassificationPathNode.path_id
            == JobSourceClassificationPath.id,
        )
        .join(Job, Job.id == JobSourceClassificationPath.job_id)
        .filter(Job.is_deleted.is_(False))
    )
    first_occurrences = retained_nodes.with_entities(
        JobSourceClassificationPath.id.label("path_id"),
        func.row_number().over(
            partition_by=JobSourceClassificationPathNode.source_classification_id,
            order_by=catalog_order,
        ).label("occurrence"),
    ).subquery()
    representative_paths = (
        db.query(first_occurrences.c.path_id)
        .filter(first_occurrences.c.occurrence == 1)
        .distinct()
    )
    # An ID's display metadata belongs to its first retained occurrence.
    # Keep every node on those paths: earlier-seen ancestors can still have
    # different labels here, and supply this occurrence's breadcrumb/parent.
    return (
        retained_nodes.filter(
            JobSourceClassificationPath.id.in_(representative_paths)
        )
        .order_by(*catalog_order)
    )


def _read_catalog_snapshot(db: Session) -> tuple[ClassificationCatalogRow, ...]:
    """Read labels only for retained paths, in the same transaction and cache."""
    query = source_classification_catalog_query(db)
    if SourceClassification.__tablename__ in runtime_table_names(db):
        query = query.outerjoin(
            SourceClassification,
            and_(
                SourceClassification.source_site == JobSourceClassificationPath.source_site,
                SourceClassification.classification_id
                == JobSourceClassificationPathNode.source_classification_id,
            ),
        ).add_columns(SourceClassification.label.label("registry_label"))
    else:
        query = query.add_columns(literal(None).label("registry_label"))
    return tuple(ClassificationCatalogRow(**row._mapping) for row in query)


def get_cached_source_classification_catalog_rows(
    db: Session,
    *,
    ttl_seconds: float = CLASSIFICATION_CATALOG_CACHE_TTL_SECONDS,
) -> tuple[ClassificationCatalogRow, ...]:
    """Fetch source classification catalog rows with a per-engine thread-safe TTL cache."""
    if is_classification_catalog_session_dirty(db) or ttl_seconds <= 0:
        return _read_catalog_snapshot(db)

    resolved = resolve_engine_cache_key(db)
    now = time.monotonic()
    if resolved is not None:
        engine, cache_key = resolved
        with _CACHE_LOCK:
            cached = _CATALOG_CACHE.get(cache_key)
            if cached is not None and cached[0] > now:
                return cached[1]
    else:
        engine = None
        cache_key = None

    rows = _read_catalog_snapshot(db)

    if cache_key is not None and engine is not None:
        expires_at = time.monotonic() + float(ttl_seconds)
        with _CACHE_LOCK:
            _CATALOG_CACHE[cache_key] = (expires_at, rows)
            if cache_key not in _REGISTERED_FINALIZERS:
                _REGISTERED_FINALIZERS.add(cache_key)
                try:
                    weakref.finalize(engine, _evict_engine_key, cache_key)
                except TypeError:
                    _REGISTERED_FINALIZERS.discard(cache_key)

    return rows


__all__ = [
    "CLASSIFICATION_CATALOG_CACHE_TTL_SECONDS",
    "ClassificationCatalogRow",
    "get_cached_source_classification_catalog_rows",
    "invalidate_classification_catalog_cache",
    "is_classification_catalog_session_dirty",
    "register_classification_cache_invalidation_listener",
    "resolve_engine_cache_key",
    "source_classification_catalog_query",
]
