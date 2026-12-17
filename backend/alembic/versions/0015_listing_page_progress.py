"""Index the rank lookup and status counts performed on each listing page."""

from alembic import context, op
import sqlalchemy as sa

revision = "0015_listing_page_progress"
down_revision = "0014_employer_run_items"
branch_labels = None
depends_on = None

_TABLE = "crawl_job_listings"
_RANK = "ix_crawl_job_listings_job_source_rank"
_STATUS = "ix_crawl_job_listings_job_status_source"
_PREVIOUS = "ix_crawl_job_listings_job_status"


def _table_exists() -> bool:
    return context.is_offline_mode() or sa.inspect(op.get_bind()).has_table(_TABLE)


def upgrade() -> None:
    if not _table_exists():
        return
    # Keep the old status index's leading columns. Status changes no longer
    # touch the rank index, and the status count can use an index-only scan.
    op.create_index(
        _RANK, _TABLE, ["crawl_job_id", "source_site", "listing_rank"], if_not_exists=True,
    )
    op.create_index(
        _STATUS, _TABLE, ["crawl_job_id", "detail_status", "source_site"], if_not_exists=True,
    )
    op.drop_index(_PREVIOUS, table_name=_TABLE, if_exists=True)


def downgrade() -> None:
    if not _table_exists():
        return
    op.create_index(
        _PREVIOUS, _TABLE, ["crawl_job_id", "detail_status"], if_not_exists=True,
    )
    op.drop_index(_STATUS, table_name=_TABLE, if_exists=True)
    op.drop_index(_RANK, table_name=_TABLE, if_exists=True)
