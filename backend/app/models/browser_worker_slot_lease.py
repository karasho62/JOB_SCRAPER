from __future__ import annotations

from sqlalchemy import CheckConstraint, Column, DateTime, Index, Integer, String

from app.database import Base
from app.utils.time import utc_now_naive


class BrowserWorkerSlotLease(Base):
    """Atomic lease tracking active and queued Global Browser Worker Budget slots."""

    __tablename__ = "browser_worker_slot_leases"
    __table_args__ = (
        CheckConstraint(
            "status IN ('active', 'queued')",
            name="ck_browser_worker_slot_leases_status",
        ),
        CheckConstraint(
            "worker_index >= 1",
            name="ck_browser_worker_slot_leases_worker_index",
        ),
        Index(
            "ix_browser_worker_slot_leases_status_expires",
            "status",
            "expires_at",
        ),
    )

    lease_id = Column(String(64), primary_key=True)
    crawl_job_id = Column(String(64), nullable=False, index=True)
    source_site = Column(String(32), nullable=False, index=True)
    worker_index = Column(Integer, nullable=False, default=1)
    status = Column(String(16), nullable=False, default="active")
    acquired_at = Column(DateTime, nullable=False, default=utc_now_naive)
    heartbeat_at = Column(DateTime, nullable=False, default=utc_now_naive)
    expires_at = Column(DateTime, nullable=False, index=True)
