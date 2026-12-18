#!/usr/bin/env python3
"""Safe Alembic migration entrypoint with legacy-schema stamping guard."""

from __future__ import annotations

import argparse
import importlib.util
import io
import logging
import os
import re
import sys
import time
from pathlib import Path
from typing import Any, cast

from alembic.config import Config
from sqlalchemy import Connection, Engine, MetaData, create_engine, inspect, text
from sqlalchemy.exc import SQLAlchemyError

from alembic import command

BACKEND_ROOT = Path(__file__).resolve().parents[1]
if str(BACKEND_ROOT) not in sys.path:
    sys.path.insert(0, str(BACKEND_ROOT))

import app.models  # noqa: E402, F401  # Register all ORM tables on Base.metadata.
from app.database import Base, engine  # noqa: E402

logger = logging.getLogger(__name__)

INITIAL_REVISION = "0001_initial"
ALEMBIC_VERSION_TABLE = "alembic_version"
MIGRATION_LOCK_KEY = 72639451028411732
DEFAULT_LOCK_TIMEOUT_MS = 30_000
DEFAULT_ADVISORY_LOCK_TIMEOUT_S = 30.0
ALEMBIC_INI_PATH = BACKEND_ROOT / "alembic.ini"
_SAFE_PG_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

# Explicit frozen table set representing the pre-Alembic 0001_initial baseline
# (before 0003 retired job_embeddings, 0004 added canonical_employers/company_industries,
# 0005 retired event_outbox, and 0006 added social_hiring_* & linkedin_keyword_* tables).
_CORE_INITIAL_TABLES: frozenset[str] = frozenset(
    {
        "app_runtime_settings",
        "automation_delete_reviews",
        "companies",
        "company_enrichment_run_items",
        "company_enrichment_runs",
        "crawl_dispatch_plan_target_rows",
        "crawl_dispatch_plan_targets",
        "crawl_dispatch_plans",
        "crawl_job_events",
        "crawl_job_executions",
        "crawl_job_listings",
        "crawl_jobs",
        "crawl_runs",
        "current_job_skill_assignments",
        "current_job_skill_mentions",
        "current_skill_candidates",
        "current_taxonomy_aliases",
        "current_taxonomy_nodes",
        "employment_types",
        "enrichment_run_items",
        "enrichment_runs",
        "governance_audit_events",
        "governance_idempotency_records",
        "job_employment_types",
        "job_related_jobs_snapshot_items",
        "job_related_jobs_snapshots",
        "job_source_attribute_projections",
        "job_source_classification_path_nodes",
        "job_source_classification_paths",
        "job_source_employment_labels",
        "jobs",
        "manual_job_evidence",
        "manual_job_mutation_receipts",
        "offertoday_keyword_csv_reviews",
        "offertoday_keyword_entries",
        "offertoday_keyword_mutation_logs",
        "offertoday_taxonomy_snapshots",
        "schedule_executions",
        "scheduler_runtime_heartbeats",
        "scrape_schedules",
        "scraper_pacing_settings",
        "source_classifications",
    }
)
INITIAL_BASELINE_TABLES: frozenset[str] = _CORE_INITIAL_TABLES | {
    "event_outbox",
    "job_embeddings",
}
_INITIAL_BASELINE_WITHOUT_EMBEDDINGS: frozenset[str] = _CORE_INITIAL_TABLES | {
    "event_outbox",
}


class DatabaseMigrationError(RuntimeError):
    """Raised when a target database cannot be safely stamped or migrated."""


def _normalize_postgres_driver_url(url: str) -> str:
    """Fall back to psycopg2 on SQLAlchemy 2.1+ when psycopg (v3) is not installed."""
    if (
        url.startswith("postgresql://")
        and importlib.util.find_spec("psycopg") is None
        and importlib.util.find_spec("psycopg2") is not None
    ):
        return url.replace("postgresql://", "postgresql+psycopg2://", 1)
    return url


def build_alembic_config(
    *,
    database_url: str | None = None,
    connection: Connection | None = None,
    metadata: MetaData | None = None,
    configure_logger: bool = False,
    output_buffer: io.TextIOBase | None = None,
) -> Config:
    """Build an Alembic Config anchored to backend/alembic.ini."""
    cfg = Config(str(ALEMBIC_INI_PATH), stdout=cast(Any, output_buffer))
    cfg.set_main_option("script_location", str(BACKEND_ROOT / "alembic"))
    cfg.attributes["configure_logger"] = configure_logger
    if output_buffer is not None:
        cfg.attributes["output_buffer"] = output_buffer
    if database_url:
        cfg.attributes["database_url"] = _normalize_postgres_driver_url(database_url)
    if connection is not None:
        cfg.attributes["connection"] = connection
    if metadata is not None:
        cfg.attributes["target_metadata"] = metadata
    return cfg


def _read_alembic_versions(connection: Connection) -> list[str]:
    rows = connection.execute(text(f"SELECT version_num FROM {ALEMBIC_VERSION_TABLE}")).scalars()
    return [str(row) for row in rows if row]


def _format_table_mismatch(expected_tables: set[str], actual_tables: set[str]) -> str:
    details: list[str] = []
    missing = sorted(expected_tables - actual_tables)
    unexpected = sorted(actual_tables - expected_tables)
    if missing:
        details.append(f"missing tables: {', '.join(missing)}")
    if unexpected:
        details.append(f"unexpected tables: {', '.join(unexpected)}")
    return "; ".join(details)


def _parse_positive_int_env(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    try:
        parsed = int(raw.strip())
    except ValueError as exc:
        raise DatabaseMigrationError(f"{name} must be a positive integer (got {raw!r})") from exc
    if parsed <= 0:
        raise DatabaseMigrationError(f"{name} must be positive (got {parsed})")
    return parsed


def _configure_lock_timeout(connection: Connection, lock_timeout_ms: int) -> None:
    if connection.dialect.name == "postgresql":
        connection.execute(text(f"SET lock_timeout = '{int(lock_timeout_ms)}'"))
        connection.commit()


def _reset_lock_timeout(connection: Connection) -> None:
    if connection.dialect.name != "postgresql":
        return
    try:
        if connection.in_transaction():
            connection.rollback()
        connection.execute(text("RESET lock_timeout"))
        connection.commit()
    except SQLAlchemyError as exc:
        logger.warning("Failed to reset PostgreSQL lock_timeout: %s", exc)


def _describe_advisory_lock_holder(connection: Connection) -> str:
    try:
        rows = connection.execute(
            text(
                "SELECT a.pid, a.state, left(coalesce(a.query, ''), 120) "
                "FROM pg_locks l "
                "JOIN pg_stat_activity a ON a.pid = l.pid "
                "WHERE l.locktype = 'advisory' AND l.granted "
                "AND ((l.classid::bigint << 32) | (l.objid::bigint & 4294967295)) = :lock_key"
            ),
            {"lock_key": MIGRATION_LOCK_KEY},
        ).all()
        if not rows:
            return "holder not visible in pg_stat_activity"
        return "; ".join(f"pid={pid} state={state} query={q!r}" for pid, state, q in rows)
    except SQLAlchemyError:
        return "holder diagnostics unavailable"


def _acquire_advisory_lock(
    connection: Connection,
    *,
    timeout_seconds: float = DEFAULT_ADVISORY_LOCK_TIMEOUT_S,
) -> None:
    if connection.dialect.name != "postgresql":
        return
    deadline = time.monotonic() + max(0.0, timeout_seconds)
    while True:
        acquired = bool(
            connection.execute(
                text("SELECT pg_try_advisory_lock(:lock_key)"),
                {"lock_key": MIGRATION_LOCK_KEY},
            ).scalar()
        )
        connection.commit()
        if acquired:
            return
        if time.monotonic() >= deadline:
            holder = _describe_advisory_lock_holder(connection)
            raise DatabaseMigrationError(
                f"Timed out waiting {timeout_seconds:.1f}s for PostgreSQL migration "
                f"advisory lock {MIGRATION_LOCK_KEY} ({holder})."
            )
        time.sleep(0.25)


def _release_advisory_lock(connection: Connection) -> None:
    if connection.dialect.name != "postgresql":
        return
    try:
        if connection.in_transaction():
            connection.rollback()
        connection.execute(text(f"SELECT pg_advisory_unlock({MIGRATION_LOCK_KEY})"))
        connection.commit()
    except SQLAlchemyError as exc:
        logger.warning("Failed to release PostgreSQL migration advisory lock: %s", exc)


def ensure_prefect_database(
    active_engine: Engine,
    *,
    database_name: str = "prefect",
) -> bool:
    """Idempotently ensure the dedicated Prefect metadata database exists on PostgreSQL.

    Docker initdb scripts only execute on empty volumes; running this inside
    ``migrate_database`` guarantees upgraded existing ``pg_data`` volumes never
    fail Prefect Server boot with ``database "prefect" does not exist``.
    """
    if active_engine.dialect.name != "postgresql":
        return False
    if not _SAFE_PG_IDENTIFIER_RE.match(database_name):
        raise ValueError(f"Unsafe PostgreSQL database identifier: {database_name!r}")

    try:
        with active_engine.connect().execution_options(
            isolation_level="AUTOCOMMIT"
        ) as conn:
            exists = conn.execute(
                text("SELECT 1 FROM pg_database WHERE datname = :db_name"),
                {"db_name": database_name},
            ).scalar()
            if exists:
                return False
            conn.execute(text(f'CREATE DATABASE "{database_name}"'))
            logger.info("Provisioned missing PostgreSQL database %r", database_name)
            return True
    except SQLAlchemyError as exc:
        # Handle benign concurrent creation races or restricted test DB roles.
        logger.warning(
            "Unable to ensure PostgreSQL database %r (continuing): %s",
            database_name,
            exc,
        )
        return False


def migrate_database(
    *,
    db_engine: Engine | None = None,
    database_url: str | None = None,
    stamp_legacy_if_matching: bool = True,
    force_stamp: bool = False,
    target_revision: str = "head",
    metadata: MetaData | None = None,
) -> str:
    """Migrate a fresh, versioned, or legacy pre-Alembic database to target_revision."""
    expected_metadata = metadata if metadata is not None else Base.metadata
    if metadata is not None:
        accepted_legacy_table_sets: tuple[set[str], ...] = (set(metadata.tables),)
        expected_tables = set(metadata.tables)
    else:
        accepted_legacy_table_sets = (
            set(INITIAL_BASELINE_TABLES),
            set(_INITIAL_BASELINE_WITHOUT_EMBEDDINGS),
            set(Base.metadata.tables),
        )
        expected_tables = set(INITIAL_BASELINE_TABLES)

    owns_engine = False
    if db_engine is not None:
        active_engine = db_engine
    elif database_url:
        active_engine = create_engine(
            _normalize_postgres_driver_url(database_url),
            pool_pre_ping=True,
        )
        owns_engine = True
    else:
        env_url = os.environ.get("DATABASE_URL", "").strip()
        if env_url:
            active_engine = create_engine(
                _normalize_postgres_driver_url(env_url),
                pool_pre_ping=True,
            )
            owns_engine = True
        else:
            active_engine = engine

    try:
        lock_timeout_ms = _parse_positive_int_env(
            "MIGRATION_LOCK_TIMEOUT_MS", DEFAULT_LOCK_TIMEOUT_MS
        )
        advisory_timeout_s = float(
            _parse_positive_int_env(
                "MIGRATION_ADVISORY_LOCK_TIMEOUT_S", int(DEFAULT_ADVISORY_LOCK_TIMEOUT_S)
            )
        )
        ensure_prefect_database(active_engine)
        with active_engine.connect() as connection:
            _acquire_advisory_lock(connection, timeout_seconds=advisory_timeout_s)
            _configure_lock_timeout(connection, lock_timeout_ms)
            try:
                all_tables = set(inspect(connection).get_table_names())
                has_version_table = ALEMBIC_VERSION_TABLE in all_tables
                recorded_versions = (
                    _read_alembic_versions(connection) if has_version_table else []
                )
                if connection.in_transaction():
                    connection.rollback()

                app_tables = all_tables - {ALEMBIC_VERSION_TABLE}
                alembic_cfg = build_alembic_config(
                    connection=connection,
                    metadata=expected_metadata,
                )

                if recorded_versions or not app_tables:
                    command.upgrade(alembic_cfg, target_revision)
                    return "upgraded"

                if any(
                    app_tables == candidate_tables
                    for candidate_tables in accepted_legacy_table_sets
                ):
                    if stamp_legacy_if_matching:
                        command.stamp(alembic_cfg, INITIAL_REVISION)
                        command.upgrade(alembic_cfg, target_revision)
                        return "stamped_and_upgraded"
                    if force_stamp:
                        command.stamp(alembic_cfg, INITIAL_REVISION)
                        command.upgrade(alembic_cfg, target_revision)
                        return "force_stamped_and_upgraded"
                    raise DatabaseMigrationError(
                        "Existing unversioned database matches the baseline schema, "
                        "but automatic legacy stamping is disabled. Run "
                        f"`alembic stamp {INITIAL_REVISION}` or pass --force-stamp."
                    )

                if force_stamp:
                    command.stamp(alembic_cfg, INITIAL_REVISION)
                    command.upgrade(alembic_cfg, target_revision)
                    return "force_stamped_and_upgraded"

                mismatch = _format_table_mismatch(expected_tables, app_tables)
                raise DatabaseMigrationError(
                    "Refusing to stamp an unversioned non-empty database whose tables "
                    f"do not match the {INITIAL_REVISION} baseline ({mismatch}). "
                    f"Inspect the schema or run `alembic stamp {INITIAL_REVISION}` / "
                    "re-run with --force-stamp if this database is known-good."
                )
            finally:
                _reset_lock_timeout(connection)
                _release_advisory_lock(connection)
    finally:
        if owns_engine:
            active_engine.dispose()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Apply Alembic migrations with safe legacy-database stamping."
    )
    parser.add_argument(
        "--database-url",
        default=None,
        help="Override DATABASE_URL / settings.database_url.",
    )
    parser.add_argument(
        "--revision",
        default="head",
        help="Target Alembic revision (default: head).",
    )
    parser.add_argument(
        "--no-stamp-legacy",
        action="store_true",
        help="Fail instead of auto-stamping a matching pre-Alembic database.",
    )
    parser.add_argument(
        "--force-stamp",
        action="store_true",
        help=f"Stamp {INITIAL_REVISION} even if existing tables differ from baseline metadata.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        action = migrate_database(
            database_url=args.database_url,
            stamp_legacy_if_matching=not args.no_stamp_legacy,
            force_stamp=args.force_stamp,
            target_revision=args.revision,
        )
    except (DatabaseMigrationError, SQLAlchemyError) as exc:
        print(f"ERROR: Database migration failed: {exc}", file=sys.stderr)
        return 1
    print(f"Database migration completed ({action} -> {args.revision}).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
