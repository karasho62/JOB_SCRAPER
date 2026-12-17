"""Shared test helpers for schema bootstrap and idempotent index creation."""

from __future__ import annotations

from sqlalchemy import Connection, Engine, MetaData, inspect, text
from sqlalchemy.types import TypeEngine

import app.models  # noqa: F401  # Register every ORM table on Base.metadata.
from app.database import Base, engine
from app.job_intelligence.source_attributes import reconcile_employment_type_registry

from app.models.canonical_employer import CanonicalEmployer, CompanyIndustry
from app.models.company import Company

ALEMBIC_VERSION_TABLE = "alembic_version"

# Partial schemas must include the referenced employers and their industry codes.
COMPANY_TABLES = (CompanyIndustry.__table__, CanonicalEmployer.__table__, Company.__table__)


class DatabaseBootstrapError(RuntimeError):
    """Raised when the target test database is not safe for empty-schema bootstrap."""


def _lock_bootstrap(connection: Connection) -> None:
    if connection.dialect.name == "postgresql":
        connection.execute(text("SELECT pg_advisory_xact_lock(72639451028411732)"))


def _table_names(connection: Connection) -> set[str]:
    return set(inspect(connection).get_table_names())


def _normalized_type_name(type_: TypeEngine, connection: Connection) -> str:
    type_name = type_.compile(dialect=connection.dialect).upper()
    # PostgreSQL reflects SQLAlchemy Float columns as DOUBLE PRECISION.
    return "FLOAT" if type_name == "DOUBLE PRECISION" else type_name


def _existing_schema_mismatches(
    connection: Connection,
    metadata: MetaData,
) -> list[str]:
    inspector = inspect(connection)
    existing_tables = _table_names(connection) - {ALEMBIC_VERSION_TABLE}
    expected_tables = set(metadata.tables)
    mismatches: list[str] = []

    missing_tables = sorted(expected_tables - existing_tables)
    unexpected_tables = sorted(existing_tables - expected_tables)
    if missing_tables:
        mismatches.append(f"missing tables: {', '.join(missing_tables)}")
    if unexpected_tables:
        mismatches.append(f"unexpected tables: {', '.join(unexpected_tables)}")

    for table_name in sorted(expected_tables & existing_tables):
        table = metadata.tables[table_name]
        actual_columns = {
            column["name"]: column for column in inspector.get_columns(table_name)
        }
        expected_columns = set(table.columns.keys())
        missing_columns = sorted(expected_columns - set(actual_columns))
        unexpected_columns = sorted(set(actual_columns) - expected_columns)
        if missing_columns:
            mismatches.append(
                f"{table_name} missing columns: {', '.join(missing_columns)}"
            )
        if unexpected_columns:
            mismatches.append(
                f"{table_name} unexpected columns: {', '.join(unexpected_columns)}"
            )

        for column in table.columns:
            actual = actual_columns.get(column.name)
            if actual is None:
                continue
            expected_type = _normalized_type_name(column.type, connection)
            actual_type = _normalized_type_name(actual["type"], connection)
            if expected_type != actual_type:
                mismatches.append(
                    f"{table_name}.{column.name} type differs "
                    f"(expected {expected_type}, found {actual_type})"
                )
            if column.nullable != actual["nullable"]:
                mismatches.append(
                    f"{table_name}.{column.name} nullability differs "
                    f"(expected nullable={column.nullable}, "
                    f"found nullable={actual['nullable']})"
                )

        expected_primary_key = tuple(table.primary_key.columns.keys())
        actual_primary_key = tuple(
            inspector.get_pk_constraint(table_name).get("constrained_columns") or ()
        )
        if expected_primary_key != actual_primary_key:
            mismatches.append(
                f"{table_name} primary key differs "
                f"(expected {expected_primary_key}, found {actual_primary_key})"
            )

    return mismatches


def bootstrap_database(
    *,
    db_engine: Engine = engine,
    metadata: MetaData = Base.metadata,
) -> None:
    """Create an empty test schema or no-op on a matching schema (ignoring alembic_version)."""
    with db_engine.begin() as connection:
        _lock_bootstrap(connection)
        existing_tables = _table_names(connection)
        if existing_tables:
            mismatches = _existing_schema_mismatches(connection, metadata)
            if mismatches:
                rendered = "; ".join(mismatches)
                raise DatabaseBootstrapError(
                    "Refusing to bootstrap a non-empty database whose schema "
                    f"does not match current metadata ({rendered})"
                )
            return

        if connection.dialect.name == "postgresql":
            connection.execute(text("CREATE EXTENSION IF NOT EXISTS vector"))
            connection.execute(text("CREATE EXTENSION IF NOT EXISTS pg_trgm"))

        metadata.create_all(bind=connection)
        created_tables = _table_names(connection) - {ALEMBIC_VERSION_TABLE}
        expected_tables = {table.name for table in metadata.tables.values()}
        if created_tables != expected_tables:
            missing = ", ".join(sorted(expected_tables - created_tables)) or "none"
            unexpected = ", ".join(sorted(created_tables - expected_tables)) or "none"
            raise DatabaseBootstrapError(
                "Current schema bootstrap did not converge exactly "
                f"(missing: {missing}; unexpected: {unexpected})"
            )
        if "employment_types" in expected_tables:
            reconcile_employment_type_registry(
                connection,
                allow_unknown_codes=False,
            )


def ensure_schema_indexes(
    db_engine: Engine = engine,
    *,
    metadata: MetaData = Base.metadata,
) -> None:
    """Idempotently ensure PostgreSQL extensions and all metadata indexes exist."""
    with db_engine.begin() as connection:
        if connection.dialect.name == "postgresql":
            connection.execute(text("CREATE EXTENSION IF NOT EXISTS vector"))
            connection.execute(text("CREATE EXTENSION IF NOT EXISTS pg_trgm"))
        existing_tables = _table_names(connection)
        for table in metadata.sorted_tables:
            if table.name not in existing_tables:
                continue
            for index in table.indexes:
                index.create(bind=connection, checkfirst=True)
