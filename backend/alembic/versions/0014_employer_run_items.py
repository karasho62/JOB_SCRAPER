"""Freeze Canonical Employer identity for new company enrichment items.

Existing items retain their original Source Company identity and provider IDs.
"""

import sqlalchemy as sa
from alembic import context, op

revision = "0014_employer_run_items"
down_revision = "0013_social_capture_guard"
branch_labels = None
depends_on = None

_TABLE = "company_enrichment_run_items"
_INDEX = "uq_company_enrichment_run_employer"


def upgrade() -> None:
    # The baseline creates today's metadata on fresh installations.
    if context.is_offline_mode() or op.get_bind().dialect.name == "postgresql":
        op.execute(
            f"ALTER TABLE {_TABLE} ADD COLUMN IF NOT EXISTS canonical_employer_id "
            "UUID REFERENCES canonical_employers(id)"
        )
    else:
        inspector = sa.inspect(op.get_bind())
        if not inspector.has_table(_TABLE):
            return
        if "canonical_employer_id" not in {c["name"] for c in inspector.get_columns(_TABLE)}:
            op.execute(
                f"ALTER TABLE {_TABLE} ADD COLUMN canonical_employer_id "
                "CHAR(32) REFERENCES canonical_employers(id)"
            )
    op.execute(
        f"CREATE UNIQUE INDEX IF NOT EXISTS {_INDEX} "
        f"ON {_TABLE} (run_id, canonical_employer_id) WHERE canonical_employer_id IS NOT NULL"
    )


def downgrade() -> None:
    op.execute(f"DROP INDEX IF EXISTS {_INDEX}")
    if context.is_offline_mode() or op.get_bind().dialect.name == "postgresql":
        op.execute(f"ALTER TABLE {_TABLE} DROP COLUMN IF EXISTS canonical_employer_id")
    elif sa.inspect(op.get_bind()).has_table(_TABLE):
        op.drop_column(_TABLE, "canonical_employer_id")
