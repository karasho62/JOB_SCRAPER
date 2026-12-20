"""Alembic migration, ORM metadata, and PostgreSQL schema contract tests (Wave 12D, Refs #559)."""

from __future__ import annotations

import io
import re
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from alembic import command
from alembic.script import ScriptDirectory
from sqlalchemy import CheckConstraint
from sqlalchemy.dialects import postgresql
from sqlalchemy.schema import CreateIndex, CreateTable

import app.models  # noqa: F401
from app.database import Base
from scripts.migrate_db import (
    INITIAL_BASELINE_TABLES,
    MIGRATION_LOCK_KEY,
    DatabaseMigrationError,
    _acquire_advisory_lock,
    _normalize_postgres_driver_url,
    _parse_positive_int_env,
    _release_advisory_lock,
    build_alembic_config,
    ensure_prefect_database,
)

_PG_MAX_IDENTIFIER_BYTES = 63
_PG_URL = "postgresql://admin:dev_password@localhost:5432/jobsdb"
_RETIRED_TABLES = frozenset({"event_outbox", "job_embeddings"})


def _compile_offline_postgres_sql(
    *,
    direction: str,
) -> str:
    buffer = io.StringIO()
    cfg = build_alembic_config(
        database_url=_PG_URL,
        output_buffer=buffer,
    )
    if direction == "upgrade":
        command.upgrade(cfg, "head", sql=True)
    elif direction == "downgrade":
        command.downgrade(cfg, "head:base", sql=True)
    else:
        raise ValueError(f"Unsupported direction: {direction}")
    return buffer.getvalue()


def test_orm_metadata_and_alembic_postgres_offline_ddl_parity() -> None:
    pg_dialect = postgresql.dialect()
    upgrade_sql = _compile_offline_postgres_sql(direction="upgrade")
    downgrade_sql = _compile_offline_postgres_sql(direction="downgrade")

    created_tables = set(
        re.findall(r"CREATE TABLE ([a-z0-9_]+)\s*\(", upgrade_sql)
    )
    dropped_tables = set(
        re.findall(r"DROP TABLE (?:IF EXISTS )?([a-z0-9_]+)", downgrade_sql)
    )
    orm_tables = set(Base.metadata.tables.keys())

    assert orm_tables <= created_tables
    assert orm_tables <= dropped_tables
    assert created_tables - orm_tables == {"alembic_version"}
    assert _RETIRED_TABLES.isdisjoint(orm_tables)
    assert _RETIRED_TABLES <= dropped_tables

    created_indexes = set(
        re.findall(
            r"CREATE (?:UNIQUE )?INDEX (?:IF NOT EXISTS )?([a-z0-9_]+)\s+ON",
            upgrade_sql,
        )
    )
    orm_indexes = {
        idx.name
        for table in Base.metadata.tables.values()
        for idx in table.indexes
        if idx.name
    }
    assert orm_indexes <= created_indexes
    assert {
        "ix_crawl_jobs_updated_at",
        "ix_crawl_jobs_source_site_updated_at",
        "ix_crawl_job_executions_crawl_job_id_status",
    } <= created_indexes

    for table in Base.metadata.sorted_tables:
        ddl = str(CreateTable(table).compile(dialect=pg_dialect))
        assert f"CREATE TABLE {table.name}" in ddl
        for index in table.indexes:
            idx_ddl = str(CreateIndex(index).compile(dialect=pg_dialect))
            assert "CREATE " in idx_ddl


def test_postgres_identifier_bounds_and_uniqueness() -> None:
    seen_index_names: dict[str, str] = {}
    seen_constraint_names: dict[str, str] = {}

    for table_name, table in sorted(Base.metadata.tables.items()):
        assert len(table_name.encode("utf-8")) <= _PG_MAX_IDENTIFIER_BYTES
        for col in table.columns:
            assert len(col.name.encode("utf-8")) <= _PG_MAX_IDENTIFIER_BYTES
        for idx in table.indexes:
            assert idx.name, f"Unnamed index on {table_name}: {idx}"
            assert len(idx.name.encode("utf-8")) <= _PG_MAX_IDENTIFIER_BYTES
            assert idx.name not in seen_index_names, (
                f"Duplicate index name {idx.name!r} across "
                f"{seen_index_names[idx.name]} and {table_name}"
            )
            seen_index_names[idx.name] = table_name
        for constraint in table.constraints:
            if not isinstance(constraint.name, str) or not constraint.name:
                continue
            assert len(constraint.name.encode("utf-8")) <= _PG_MAX_IDENTIFIER_BYTES
            assert constraint.name not in seen_constraint_names, (
                f"Duplicate constraint name {constraint.name!r} across "
                f"{seen_constraint_names[constraint.name]} and {table_name}"
            )
            seen_constraint_names[constraint.name] = table_name

    upgrade_sql = _compile_offline_postgres_sql(direction="upgrade")
    ddl_identifiers = (
        re.findall(r"CREATE TABLE ([a-zA-Z0-9_]+)\s*\(", upgrade_sql)
        + re.findall(
            r"CREATE (?:UNIQUE )?INDEX (?:IF NOT EXISTS )?([a-zA-Z0-9_]+)\s+ON",
            upgrade_sql,
        )
        + re.findall(r"ADD CONSTRAINT ([a-zA-Z0-9_]+)\s+", upgrade_sql)
        + re.findall(r"CREATE TRIGGER ([a-zA-Z0-9_]+)\s+", upgrade_sql)
        + re.findall(
            r"CREATE (?:OR REPLACE )?FUNCTION ([a-zA-Z0-9_]+)\s*\(", upgrade_sql
        )
    )
    assert ddl_identifiers
    for ident in ddl_identifiers:
        assert len(ident.encode("utf-8")) <= _PG_MAX_IDENTIFIER_BYTES, (
            f"Identifier exceeds {_PG_MAX_IDENTIFIER_BYTES} bytes: {ident}"
        )


def test_foreign_key_targets_and_migration_0010_constraint_parity() -> None:
    pg_dialect = postgresql.dialect()
    for table_name, table in sorted(Base.metadata.tables.items()):
        for fk in table.foreign_keys:
            target_table = fk.column.table.name
            target_col = fk.column.name
            assert target_table in Base.metadata.tables, (
                f"{table_name}.{fk.parent.name} references unknown table {target_table}"
            )
            assert target_col in Base.metadata.tables[target_table].c, (
                f"{table_name}.{fk.parent.name} references missing column "
                f"{target_table}.{target_col}"
            )
            src_pg_type = fk.parent.type.compile(dialect=pg_dialect)
            dst_pg_type = fk.column.type.compile(dialect=pg_dialect)
            assert src_pg_type == dst_pg_type, (
                f"PostgreSQL FK type mismatch on {table_name}.{fk.parent.name} "
                f"({src_pg_type}) -> {target_table}.{target_col} ({dst_pg_type})"
            )

    scripts = ScriptDirectory.from_config(build_alembic_config())
    rev_0010 = scripts.get_revision("0010_source_site_slug_checks")
    assert rev_0010 is not None and rev_0010.module is not None
    target_constraints: tuple[tuple[str, str], ...] = rev_0010.module._TARGET_CONSTRAINTS
    for table_name, constraint_name in target_constraints:
        table = Base.metadata.tables[table_name]
        check_names = {
            c.name
            for c in table.constraints
            if isinstance(c, CheckConstraint) and c.name
        }
        assert constraint_name in check_names, (
            f"Expected {constraint_name!r} CheckConstraint on ORM table {table_name!r}"
        )


def test_migrate_database_baseline_reconciliation_and_guardrails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    migration_added_tables = {
        "company_industries",
        "canonical_employers",
        "social_hiring_posts",
        "social_hiring_leads",
        "social_post_job_evidence",
        "linkedin_keyword_entries",
        "linkedin_keyword_csv_reviews",
        "linkedin_keyword_mutation_logs",
        "browser_worker_slot_leases",
        "social_capture_configs",
        "social_capture_runs",
        "source_verifications",
        "verification_members",
        "deferred_schedules",
        "job_automation",
        "job_reservations",
        "run_measurements",
    }
    expected_head_tables = (
        set(INITIAL_BASELINE_TABLES) - _RETIRED_TABLES
    ) | migration_added_tables
    assert expected_head_tables == set(Base.metadata.tables.keys())

    pg_engine = MagicMock()
    pg_engine.dialect = SimpleNamespace(name="postgresql")
    for invalid_db_name in ("", "1invalid", "prefect; DROP TABLE jobs", "bad-name"):
        with pytest.raises(ValueError, match="Unsafe PostgreSQL database identifier"):
            ensure_prefect_database(pg_engine, database_name=invalid_db_name)

    monkeypatch.setenv("MIGRATION_LOCK_TIMEOUT_MS", "0")
    with pytest.raises(DatabaseMigrationError, match="must be positive"):
        _parse_positive_int_env("MIGRATION_LOCK_TIMEOUT_MS", 30_000)

    monkeypatch.setenv("MIGRATION_LOCK_TIMEOUT_MS", "not-an-int")
    with pytest.raises(DatabaseMigrationError, match="must be a positive integer"):
        _parse_positive_int_env("MIGRATION_LOCK_TIMEOUT_MS", 30_000)

    monkeypatch.setattr(
        "scripts.migrate_db.importlib.util.find_spec",
        lambda name: object() if name == "psycopg2" else None,
    )
    assert (
        _normalize_postgres_driver_url("postgresql://user:pass@localhost:5432/db")
        == "postgresql+psycopg2://user:pass@localhost:5432/db"
    )
    assert (
        _normalize_postgres_driver_url("sqlite:///:memory:") == "sqlite:///:memory:"
    )

    mock_conn = MagicMock()
    mock_conn.dialect = SimpleNamespace(name="postgresql")
    mock_conn.in_transaction.return_value = True
    lock_scalar = MagicMock()
    lock_scalar.scalar.return_value = False
    holder_rows = MagicMock()
    holder_rows.all.return_value = [(4242, "active", "alembic upgrade head")]
    mock_conn.execute.side_effect = [lock_scalar, holder_rows]

    with pytest.raises(
        DatabaseMigrationError,
        match=rf"{MIGRATION_LOCK_KEY}.*pid=4242 state=active",
    ):
        _acquire_advisory_lock(mock_conn, timeout_seconds=0.0)

    release_conn = MagicMock()
    release_conn.dialect = SimpleNamespace(name="postgresql")
    release_conn.in_transaction.return_value = True
    _release_advisory_lock(release_conn)
    release_conn.rollback.assert_called_once()
    release_conn.commit.assert_called_once()
