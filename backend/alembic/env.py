"""Alembic migration environment bound to app.database.Base.metadata."""

from __future__ import annotations

import importlib.util
import os
import sys
from logging.config import fileConfig
from pathlib import Path

from sqlalchemy import Connection, MetaData, create_engine, pool

from alembic import context

BACKEND_ROOT = Path(__file__).resolve().parents[1]
if str(BACKEND_ROOT) not in sys.path:
    sys.path.insert(0, str(BACKEND_ROOT))

import app.models  # noqa: F401, E402  # Register all 44 ORM tables on Base.metadata.
from app.config import settings  # noqa: E402
from app.database import Base  # noqa: E402

config = context.config

if config.config_file_name is not None and config.attributes.get("configure_logger", True):
    fileConfig(config.config_file_name, disable_existing_loggers=False)


def _resolve_target_metadata() -> MetaData:
    configured = config.attributes.get("target_metadata")
    if isinstance(configured, MetaData):
        return configured
    return Base.metadata


def _normalize_postgres_driver_url(url: str) -> str:
    """Fall back to psycopg2 on SQLAlchemy 2.1+ when psycopg (v3) is not installed."""
    if (
        url.startswith("postgresql://")
        and importlib.util.find_spec("psycopg") is None
        and importlib.util.find_spec("psycopg2") is not None
    ):
        return url.replace("postgresql://", "postgresql+psycopg2://", 1)
    return url


def _resolve_database_url() -> str:
    attribute_url = config.attributes.get("database_url")
    if isinstance(attribute_url, str) and attribute_url.strip():
        return _normalize_postgres_driver_url(attribute_url.strip())

    configured_url = config.get_main_option("sqlalchemy.url")
    if configured_url and configured_url.strip():
        return _normalize_postgres_driver_url(configured_url.strip())

    env_url = os.environ.get("DATABASE_URL", "").strip()
    if env_url:
        return _normalize_postgres_driver_url(env_url)

    return _normalize_postgres_driver_url(settings.database_url)


target_metadata = _resolve_target_metadata()


def run_migrations_offline() -> None:
    """Run migrations in 'offline' mode without opening a live DB connection."""
    url = _resolve_database_url()
    output_buffer = config.attributes.get("output_buffer") or config.stdout
    context.configure(
        url=url,
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
        compare_type=True,
        compare_server_default=True,
        output_buffer=output_buffer,
    )

    with context.begin_transaction():
        context.run_migrations()


def _run_migrations_with_connection(connection: Connection) -> None:
    context.configure(
        connection=connection,
        target_metadata=target_metadata,
        compare_type=True,
        compare_server_default=True,
    )

    with context.begin_transaction():
        context.run_migrations()


def run_migrations_online() -> None:
    """Run migrations in 'online' mode using an existing or fresh connection."""
    provided_connection = config.attributes.get("connection")
    if provided_connection is not None:
        _run_migrations_with_connection(provided_connection)
        return

    connectable = create_engine(_resolve_database_url(), poolclass=pool.NullPool)
    try:
        with connectable.connect() as connection:
            _run_migrations_with_connection(connection)
    finally:
        connectable.dispose()


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
