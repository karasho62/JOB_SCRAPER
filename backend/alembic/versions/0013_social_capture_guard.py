"""Allow one queued or running social capture across API and crawler workers."""

from alembic import context, op
import sqlalchemy as sa

revision = "0013_social_capture_guard"
down_revision = "0012_crawl_perf_indexes"
branch_labels = None
depends_on = None


def upgrade() -> None:
    if not context.is_offline_mode():
        connection = op.get_bind()
        if not sa.inspect(connection).has_table("social_capture_runs"):
            return
        active = connection.scalar(sa.text(
            "SELECT count(*) FROM social_capture_runs WHERE status IN ('queued', 'running')"
        ))
        if active > 1:
            raise RuntimeError(
                "Multiple social captures are active. Let them finish before upgrading."
            )
    op.execute(
        "CREATE UNIQUE INDEX IF NOT EXISTS uq_social_capture_runs_active "
        "ON social_capture_runs ((1)) WHERE status IN ('queued', 'running')"
    )


def downgrade() -> None:
    op.execute("DROP INDEX IF EXISTS uq_social_capture_runs_active")
