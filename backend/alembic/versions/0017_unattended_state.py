"""Stage durable crawl recovery, AI admissions and aggregate counters. No new work is enabled."""

from __future__ import annotations

import sqlalchemy as sa
from alembic import context, op

revision = "0017_unattended_state"
down_revision = "0016_ai_pending_perf_indexes"
branch_labels = None
depends_on = None

_TABLES = (
    "source_verifications",
    "verification_members",
    "deferred_schedules",
    "job_automation",
    "job_reservations",
    "run_measurements",
)


def _included() -> bool:
    metadata = op.get_context().opts.get("target_metadata")
    return not isinstance(metadata, sa.MetaData) or "job_automation" in metadata.tables


def upgrade() -> None:
    # 0001 also creates current metadata on fresh installs.
    if not _included():
        return
    op.create_table(
        "deferred_schedules",
        sa.Column("schedule_id", sa.Uuid(), nullable=False),
        sa.Column("source_site", sa.String(length=32), nullable=False),
        sa.Column("crawl_phase", sa.String(length=32), nullable=False),
        sa.Column("triggered_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("consumed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("crawl_job_id", sa.Uuid(), nullable=True),
        sa.PrimaryKeyConstraint("schedule_id"),
        if_not_exists=True,
    )
    op.create_index(
        op.f("ix_deferred_schedules_source_site"),
        "deferred_schedules",
        ["source_site"],
        unique=False,
        if_not_exists=True,
    )
    op.create_table(
        "job_automation",
        sa.Column("id", sa.Integer(), autoincrement=False, nullable=False),
        sa.Column("enabled", sa.Boolean(), nullable=False),
        sa.Column("paused", sa.Boolean(), nullable=False),
        sa.Column("source_sites", sa.JSON(), nullable=False),
        sa.Column("daily_limit", sa.Integer(), nullable=False),
        sa.Column("batch_size", sa.Integer(), nullable=False),
        sa.Column("concurrency", sa.Integer(), nullable=False),
        sa.Column("profile_fingerprint", sa.String(length=128), nullable=True),
        sa.Column("blocked_reason", sa.String(length=64), nullable=True),
        sa.Column("last_outcome", sa.String(length=64), nullable=True),
        sa.Column("last_tick_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("next_check_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
        sa.CheckConstraint(
            "daily_limit >= 0 AND batch_size > 0 AND concurrency > 0",
            name="ck_job_automation_limits",
        ),
        sa.CheckConstraint("id = 1", name="ck_job_automation_singleton"),
        sa.PrimaryKeyConstraint("id"),
        if_not_exists=True,
    )
    op.create_table(
        "job_reservations",
        sa.Column("run_id", sa.String(length=36), nullable=False),
        sa.Column("quota_date", sa.Date(), nullable=False),
        sa.Column("reserved", sa.Integer(), nullable=False),
        sa.Column("recent", sa.Integer(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.CheckConstraint(
            "reserved > 0 AND recent >= 0 AND recent <= reserved", name="ck_job_reservations_count"
        ),
        sa.PrimaryKeyConstraint("run_id"),
        if_not_exists=True,
    )
    op.create_index(
        op.f("ix_job_reservations_quota_date"),
        "job_reservations",
        ["quota_date"],
        unique=False,
        if_not_exists=True,
    )
    op.create_table(
        "run_measurements",
        sa.Column("workload", sa.String(length=16), nullable=False),
        sa.Column("run_id", sa.String(length=36), nullable=False),
        sa.Column("counters", sa.JSON(), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
        sa.PrimaryKeyConstraint("workload", "run_id"),
        if_not_exists=True,
    )
    op.create_table(
        "source_verifications",
        sa.Column("source_site", sa.String(length=32), nullable=False),
        sa.Column("owner_job_id", sa.Uuid(), nullable=False),
        sa.Column("event_sequence", sa.Integer(), nullable=False),
        sa.Column("phase", sa.String(length=16), nullable=False),
        sa.Column("opened_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
        sa.PrimaryKeyConstraint("source_site"),
        if_not_exists=True,
    )
    op.create_table(
        "verification_members",
        sa.Column("crawl_job_id", sa.Uuid(), nullable=False),
        sa.Column("source_site", sa.String(length=32), nullable=False),
        sa.Column("event_sequence", sa.Integer(), nullable=True),
        sa.Column("joined_at", sa.DateTime(timezone=True), nullable=False),
        sa.PrimaryKeyConstraint("crawl_job_id"),
        if_not_exists=True,
    )
    op.create_index(
        op.f("ix_verification_members_source_site"),
        "verification_members",
        ["source_site"],
        unique=False,
        if_not_exists=True,
    )


def downgrade() -> None:
    if not _included():
        return
    # Never lose holds, missed schedules, quota history or operator settings.
    # Production rolls back code only to a schema-compatible version.
    for name in _TABLES:
        if context.is_offline_mode():
            op.execute(f"""DO $$ BEGIN IF EXISTS (SELECT FROM {name}) THEN
              RAISE EXCEPTION 'Preserve populated unattended state';
              END IF; END $$""")
        elif op.get_bind().execute(sa.text(f"SELECT 1 FROM {name} LIMIT 1")).first():
            raise RuntimeError("Preserve populated unattended state. Use compatible code.")
    for name in _TABLES:
        op.drop_table(name, if_exists=True)
