from sqlalchemy import Boolean, CheckConstraint, Column, DateTime, Float, Integer, String, text

from app.database import Base
from app.utils.time import utc_now_naive


class ScraperPacingSettings(Base):
    """Persisted Listing and Detail pacing for one supported scraper source."""

    __tablename__ = "scraper_pacing_settings"
    __table_args__ = (
        CheckConstraint(
            "interval_min_seconds >= 0.1 AND interval_min_seconds <= 60",
            name="ck_scraper_pacing_interval_min",
        ),
        CheckConstraint(
            "interval_max_seconds >= 0.1 AND interval_max_seconds <= 60",
            name="ck_scraper_pacing_interval_max",
        ),
        CheckConstraint(
            "interval_min_seconds <= interval_max_seconds",
            name="ck_scraper_pacing_interval_order",
        ),
        CheckConstraint(
            "burst_size >= 1 AND burst_size <= 1000",
            name="ck_scraper_pacing_burst_size",
        ),
        CheckConstraint(
            "burst_pause_seconds >= 0 AND burst_pause_seconds <= 3600",
            name="ck_scraper_pacing_burst_pause",
        ),
        CheckConstraint(
            "listing_interval_min_seconds >= 0.1 AND listing_interval_min_seconds <= 120",
            name="ck_scraper_pacing_listing_interval_min",
        ),
        CheckConstraint(
            "listing_interval_max_seconds >= 0.1 AND listing_interval_max_seconds <= 120",
            name="ck_scraper_pacing_listing_interval_max",
        ),
        CheckConstraint(
            "listing_interval_min_seconds <= listing_interval_max_seconds",
            name="ck_scraper_pacing_listing_interval_order",
        ),
        CheckConstraint(
            "listing_burst_size >= 1 AND listing_burst_size <= 1000",
            name="ck_scraper_pacing_listing_burst_size",
        ),
        CheckConstraint(
            "listing_burst_pause_seconds >= 0 AND listing_burst_pause_seconds <= 3600",
            name="ck_scraper_pacing_listing_burst_pause",
        ),
        CheckConstraint(
            "listing_concurrency >= 1 AND listing_concurrency <= 10",
            name="ck_scraper_pacing_listing_concurrency",
        ),
        CheckConstraint(
            "detail_concurrency >= 1 AND detail_concurrency <= 10",
            name="ck_scraper_pacing_detail_concurrency",
        ),
    )

    source_site = Column(String(32), primary_key=True)
    interval_min_seconds = Column(Float, nullable=False)
    interval_max_seconds = Column(Float, nullable=False)
    burst_size = Column(Integer, nullable=False)
    burst_pause_seconds = Column(Float, nullable=False)
    listing_interval_min_seconds = Column(Float, nullable=False, default=3.0)
    listing_interval_max_seconds = Column(Float, nullable=False, default=6.0)
    listing_burst_size = Column(Integer, nullable=False, default=15)
    listing_burst_pause_seconds = Column(Float, nullable=False, default=30.0)
    listing_concurrency = Column(Integer, nullable=False, default=1)
    detail_concurrency = Column(Integer, nullable=False, default=1)
    lightweight_page_mode = Column(
        Boolean,
        nullable=False,
        default=False,
        server_default=text("false"),
    )
    updated_at = Column(
        DateTime,
        default=utc_now_naive,
        onupdate=utc_now_naive,
        nullable=False,
    )
