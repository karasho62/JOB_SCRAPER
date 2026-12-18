"""Tests for Alembic baseline migration 0001_initial and scripts/migrate_db.py."""

from __future__ import annotations

import io
import os
from uuid import uuid4

import pytest
from alembic.script import ScriptDirectory
from sqlalchemy import (
    Column,
    Index,
    Integer,
    MetaData,
    String,
    Table,
    create_engine,
    inspect,
    text,
)
from sqlalchemy.engine import make_url
from sqlalchemy.exc import IntegrityError

import app.models  # noqa: F401
from alembic import command
from app.database import Base
from app.job_intelligence.source_attributes import EMPLOYMENT_TYPE_SEEDS
from app.models.source_job_attributes import EmploymentType
from scripts.migrate_db import (
    ALEMBIC_VERSION_TABLE,
    INITIAL_REVISION,
    DatabaseMigrationError,
    build_alembic_config,
    migrate_database,
)
from tests.db_test_helpers import bootstrap_database, ensure_schema_indexes

HEAD_REVISION = "0016_ai_pending_perf_indexes"
assert len(HEAD_REVISION) <= 32  # alembic_version.version_num is VARCHAR(32) on PostgreSQL

RETIRED_UPGRADE_INDEX_NAMES = (
    "ix_enrichment_runs_terminal_completed",
    "ix_enrichment_run_items_excluded_run_position",
    "ix_enrichment_run_items_run_status_position",
    "ix_enrichment_run_items_active_job",
    "ix_enrichment_run_items_failed_job",
    "ix_enrichment_run_items_job_latest",
    "ix_company_enrichment_run_items_run_position",
    "ix_company_enrichment_run_items_running_identity",
    "ix_companies_pending_created",
    "ix_companies_ready_created",
    "ix_jobs_description_trgm",
    "ix_jobs_posted_date_active",
    "ix_jobs_ai_enriched_at_active",
)


def _sqlite_migration_metadata() -> MetaData:
    metadata = MetaData()
    EmploymentType.__table__.to_metadata(metadata)
    probe = Table(
        "migration_probe",
        metadata,
        Column("id", Integer, primary_key=True),
        Column("label", String(64), nullable=False),
    )
    Index("ix_migration_probe_label", probe.c.label)
    return metadata


def _read_versions(engine) -> list[str]:
    with engine.connect() as connection:
        return list(
            connection.execute(
                text(f"SELECT version_num FROM {ALEMBIC_VERSION_TABLE}")
            ).scalars()
        )


def test_alembic_config_and_initial_revision_are_valid() -> None:
    cfg = build_alembic_config()
    scripts = ScriptDirectory.from_config(cfg)

    assert scripts.get_heads() == [HEAD_REVISION]
    assert scripts.get_bases() == [INITIAL_REVISION]
    initial = scripts.get_revision(INITIAL_REVISION)
    assert initial is not None
    assert initial.revision == INITIAL_REVISION
    assert initial.down_revision is None
    assert len(Base.metadata.tables) == 53
    assert "browser_worker_slot_leases" in Base.metadata.tables
    assert "job_embeddings" not in Base.metadata.tables
    assert "event_outbox" not in Base.metadata.tables
    assert "canonical_employers" in Base.metadata.tables
    assert "company_industries" in Base.metadata.tables
    assert "social_hiring_posts" in Base.metadata.tables
    assert "social_hiring_leads" in Base.metadata.tables
    assert "social_post_job_evidence" in Base.metadata.tables
    assert "social_capture_configs" in Base.metadata.tables
    assert "social_capture_runs" in Base.metadata.tables
    assert "linkedin_keyword_entries" in Base.metadata.tables
    assert "linkedin_keyword_csv_reviews" in Base.metadata.tables
    assert "linkedin_keyword_mutation_logs" in Base.metadata.tables


def test_initial_migration_offline_sql_covers_all_44_tables_extensions_and_indexes() -> None:
    upgrade_buffer = io.StringIO()
    upgrade_cfg = build_alembic_config(
        database_url="postgresql://admin:dev_password@localhost:5432/jobsdb",
        output_buffer=upgrade_buffer,
    )
    command.upgrade(upgrade_cfg, "head", sql=True)
    upgrade_sql = upgrade_buffer.getvalue()

    assert "CREATE EXTENSION IF NOT EXISTS vector" in upgrade_sql
    assert "CREATE EXTENSION IF NOT EXISTS pg_trgm" in upgrade_sql
    assert "ix_crawl_job_listings_job_source_rank" in upgrade_sql
    assert "ix_crawl_job_listings_job_status_source" in upgrade_sql
    for table_name in Base.metadata.tables:
        assert f"CREATE TABLE {table_name}" in upgrade_sql
    for index_name in RETIRED_UPGRADE_INDEX_NAMES:
        assert index_name in upgrade_sql

    downgrade_buffer = io.StringIO()
    downgrade_cfg = build_alembic_config(
        database_url="postgresql://admin:dev_password@localhost:5432/jobsdb",
        output_buffer=downgrade_buffer,
    )
    command.downgrade(downgrade_cfg, f"{HEAD_REVISION}:base", sql=True)
    downgrade_sql = downgrade_buffer.getvalue()
    assert "DROP INDEX IF EXISTS ix_crawl_job_listings_job_source_rank" in downgrade_sql
    for table_name in Base.metadata.tables:
        assert f"DROP TABLE {table_name}" in downgrade_sql


def test_migrate_database_fresh_db_creates_tables_seeds_employment_types_and_downgrades() -> None:
    engine = create_engine("sqlite:///:memory:")
    metadata = _sqlite_migration_metadata()

    action = migrate_database(db_engine=engine, metadata=metadata)
    rerun_action = migrate_database(db_engine=engine, metadata=metadata)

    assert action == "upgraded"
    assert rerun_action == "upgraded"
    assert set(inspect(engine).get_table_names()) == {
        *metadata.tables.keys(),
        ALEMBIC_VERSION_TABLE,
    }
    assert _read_versions(engine) == [HEAD_REVISION]

    table = metadata.tables["employment_types"]
    with engine.connect() as connection:
        rows = [
            tuple(row)
            for row in connection.execute(
                table.select().order_by(table.c.sort_order)
            ).all()
        ]
    assert rows == list(EMPLOYMENT_TYPE_SEEDS)

    with engine.connect() as connection:
        downgrade_cfg = build_alembic_config(connection=connection, metadata=metadata)
        command.downgrade(downgrade_cfg, "base")

    remaining = set(inspect(engine).get_table_names()) - {ALEMBIC_VERSION_TABLE}
    assert remaining == set()
    assert _read_versions(engine) == []


def test_migrate_database_stamps_matching_legacy_schema_without_alembic_version() -> None:
    engine = create_engine("sqlite:///:memory:")
    metadata = _sqlite_migration_metadata()
    metadata.create_all(engine)
    probe = metadata.tables["migration_probe"]
    with engine.begin() as connection:
        connection.execute(probe.insert(), {"id": 1, "label": "preserved-legacy-row"})

    assert ALEMBIC_VERSION_TABLE not in inspect(engine).get_table_names()

    action = migrate_database(db_engine=engine, metadata=metadata)

    assert action == "stamped_and_upgraded"
    assert _read_versions(engine) == [HEAD_REVISION]
    with engine.connect() as connection:
        labels = list(
            connection.execute(probe.select().with_only_columns(probe.c.label)).scalars()
        )
    assert labels == ["preserved-legacy-row"]


def test_migrate_database_rejects_mismatched_legacy_schema_unless_force_stamp() -> None:
    engine = create_engine("sqlite:///:memory:")
    metadata = _sqlite_migration_metadata()
    with engine.begin() as connection:
        connection.execute(text('CREATE TABLE "stray_legacy_table" (id INTEGER PRIMARY KEY)'))

    with pytest.raises(DatabaseMigrationError, match="missing tables.*unexpected tables"):
        migrate_database(db_engine=engine, metadata=metadata)

    assert ALEMBIC_VERSION_TABLE not in inspect(engine).get_table_names()

    action = migrate_database(
        db_engine=engine,
        metadata=metadata,
        force_stamp=True,
    )
    assert action == "force_stamped_and_upgraded"
    assert _read_versions(engine) == [HEAD_REVISION]


def test_migrate_database_refuses_legacy_stamp_when_auto_stamp_disabled() -> None:
    engine = create_engine("sqlite:///:memory:")
    metadata = _sqlite_migration_metadata()
    metadata.create_all(engine)

    with pytest.raises(DatabaseMigrationError, match="automatic legacy stamping is disabled"):
        migrate_database(
            db_engine=engine,
            metadata=metadata,
            stamp_legacy_if_matching=False,
        )

    assert ALEMBIC_VERSION_TABLE not in inspect(engine).get_table_names()


def test_bootstrap_helper_ignores_alembic_version_and_ensure_schema_indexes_is_idempotent() -> None:
    engine = create_engine("sqlite:///:memory:")
    metadata = _sqlite_migration_metadata()

    migrate_database(db_engine=engine, metadata=metadata)
    bootstrap_database(db_engine=engine, metadata=metadata)

    with engine.begin() as connection:
        connection.execute(text("DROP INDEX IF EXISTS ix_migration_probe_label"))
    before_indexes = {idx["name"] for idx in inspect(engine).get_indexes("migration_probe")}
    assert "ix_migration_probe_label" not in before_indexes

    ensure_schema_indexes(engine, metadata=metadata)
    ensure_schema_indexes(engine, metadata=metadata)

    after_indexes = {idx["name"] for idx in inspect(engine).get_indexes("migration_probe")}
    assert "ix_migration_probe_label" in after_indexes


@pytest.mark.integration
def test_disposable_postgres_migrate_fresh_and_legacy_stamp() -> None:
    database_url = (
        os.getenv("SCHEMA_BOOTSTRAP_POSTGRES_TEST_URL", "").strip()
        or os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL", "").strip()
    )
    if not database_url:
        pytest.skip("No disposable *_test PostgreSQL URL is configured")
    database_name = make_url(database_url).database
    if database_name is None or not database_name.endswith("_test"):
        raise RuntimeError("PostgreSQL migration test requires a *_test database")

    engine = create_engine(database_url, pool_pre_ping=True)
    try:
        with engine.begin() as connection:
            connection.execute(text("DROP SCHEMA public CASCADE"))
            connection.execute(text("CREATE SCHEMA public"))

        action = migrate_database(db_engine=engine)
        assert action == "upgraded"
        assert set(inspect(engine).get_table_names()) == {
            *Base.metadata.tables.keys(),
            ALEMBIC_VERSION_TABLE,
        }
        assert _read_versions(engine) == [HEAD_REVISION]

        with engine.connect() as connection:
            extensions = set(
                connection.execute(
                    text(
                        "SELECT extname FROM pg_extension "
                        "WHERE extname IN ('vector', 'pg_trgm')"
                    )
                ).scalars()
            )
            employment_rows = [
                tuple(row)
                for row in connection.execute(
                    EmploymentType.__table__.select().order_by(
                        EmploymentType.__table__.c.sort_order
                    )
                ).all()
            ]
        assert extensions == {"vector", "pg_trgm"}
        assert employment_rows == list(EMPLOYMENT_TYPE_SEEDS)

        with engine.begin() as connection:
            connection.execute(text(f"DROP TABLE {ALEMBIC_VERSION_TABLE}"))

        legacy_action = migrate_database(db_engine=engine)
        assert legacy_action == "stamped_and_upgraded"
        assert _read_versions(engine) == [HEAD_REVISION]

        with engine.connect() as connection:
            downgrade_cfg = build_alembic_config(connection=connection)
            command.downgrade(downgrade_cfg, "base")
        assert set(inspect(engine).get_table_names()) - {ALEMBIC_VERSION_TABLE} == set()
    finally:
        with engine.begin() as connection:
            connection.execute(text("DROP SCHEMA public CASCADE"))
            connection.execute(text("CREATE SCHEMA public"))
        engine.dispose()


@pytest.mark.integration
def test_upgrade_0012_preserves_historical_items_and_waits_for_captures():
    from app.models.canonical_employer import CanonicalEmployer
    from app.models.company import Company
    from app.models.company_enrichment_run import CompanyEnrichmentRun, CompanyEnrichmentRunItem
    from app.models.social_hiring import SocialCaptureRun

    url = os.getenv("SCHEMA_BOOTSTRAP_POSTGRES_TEST_URL") or os.getenv(
        "JOB_INTELLIGENCE_TEST_DATABASE_URL"
    )
    if not url:
        pytest.skip("No disposable *_test PostgreSQL URL is configured")
    if not (make_url(url).database or "").endswith("_test"):
        raise RuntimeError("Migration lifecycle requires a *_test database")

    engine = create_engine(url)
    assert not inspect(engine).get_table_names(), "Expected an empty migration database"
    previous = "0012_crawl_perf_indexes"
    employer = uuid4()
    companies = [uuid4(), uuid4()]
    run_id = str(uuid4())
    captures = [uuid4(), uuid4()]
    try:
        migrate_database(db_engine=engine)
        with engine.connect() as connection:
            command.downgrade(build_alembic_config(connection=connection), previous)
        assert _read_versions(engine) == [previous]
        index_name = "ix_crawl_job_listings_job_source_rank"
        assert not inspect(engine).has_index("crawl_job_listings", index_name)
        assert inspect(engine).has_index("crawl_job_listings", "ix_crawl_job_listings_job_status")
        assert not inspect(engine).has_index("crawl_job_listings", "ix_crawl_job_listings_job_status_source")
        old_items = Table("company_enrichment_run_items", MetaData(), autoload_with=engine)
        assert "canonical_employer_id" not in old_items.c

        with engine.begin() as conn:
            conn.execute(CanonicalEmployer.__table__.insert(), {
                "id": employer, "canonical_name": "Example Ltd", "normalized_key": "example",
            })
            for source, identity in zip(("jobsdb", "ctgoodjobs"), companies, strict=True):
                conn.execute(Company.__table__.insert(), {
                    "id": identity, "company_id": str(identity), "source_site": source,
                    "source_company_id": str(identity), "canonical_employer_id": employer,
                    "name": "Example Ltd",
                })
            conn.execute(CompanyEnrichmentRun.__table__.insert(), {
                "id": run_id, "execution_mode": "batch", "provider_batch_id": "old-batch",
                "requested_limit": 2, "total_items": 2, "pending_items": 2,
            })
            for pos, identity in enumerate(companies):
                conn.execute(old_items.insert().values(
                    id=str(uuid4()), run_id=run_id, position=pos, company_id=identity,
                    status="pending", created_at=text("CURRENT_TIMESTAMP"),
                ))
            conn.execute(SocialCaptureRun.__table__.insert(), [
                {"id": captures[0], "status": "running"}, {"id": captures[1], "status": "queued"},
            ])

        with pytest.raises(RuntimeError, match="Multiple social captures"):
            migrate_database(db_engine=engine)
        assert _read_versions(engine) == [previous]
        index_name = "ix_crawl_job_listings_job_source_rank"
        assert not inspect(engine).has_index("crawl_job_listings", index_name)
        assert inspect(engine).has_index("crawl_job_listings", "ix_crawl_job_listings_job_status")
        assert not inspect(engine).has_index("crawl_job_listings", "ix_crawl_job_listings_job_status_source")
        with engine.begin() as conn:
            assert conn.scalar(text("SELECT count(*) FROM social_capture_runs")) == 2
            conn.execute(text("UPDATE social_capture_runs SET status='completed' WHERE status='running'"))

        migrate_database(db_engine=engine)
        migrate_database(db_engine=engine)
        assert _read_versions(engine) == [HEAD_REVISION]
        indexes = {i["name"]: i["column_names"] for i in inspect(engine).get_indexes("crawl_job_listings")}
        assert indexes[index_name] == ["crawl_job_id", "source_site", "listing_rank"]
        assert indexes["ix_crawl_job_listings_job_status_source"] == [
            "crawl_job_id", "detail_status", "source_site",
        ]
        assert "ix_crawl_job_listings_job_status" not in indexes
        with engine.begin() as conn:
            assert conn.scalar(text("SELECT provider_batch_id FROM company_enrichment_runs")) == "old-batch"
            rows = conn.execute(text(
                "SELECT company_id, canonical_employer_id FROM company_enrichment_run_items ORDER BY position"
            )).all()
            assert rows == [(identity, None) for identity in companies]
            with pytest.raises(IntegrityError, match="uq_social_capture_runs_active"), conn.begin_nested():
                conn.execute(SocialCaptureRun.__table__.insert().values(status="running"))
            for position, identity in enumerate(companies):
                stmt = CompanyEnrichmentRunItem.__table__.insert().values(
                    run_id=run_id, position=position + 2, company_id=identity,
                    canonical_employer_id=employer,
                )
                if position == 0:
                    conn.execute(stmt)
                else:
                    with pytest.raises(IntegrityError, match="uq_company_enrichment_run_employer"), conn.begin_nested():
                        conn.execute(stmt)
    finally:
        with engine.begin() as conn:
            conn.execute(text("DROP SCHEMA public CASCADE"))
            conn.execute(text("CREATE SCHEMA public"))
        engine.dispose()
