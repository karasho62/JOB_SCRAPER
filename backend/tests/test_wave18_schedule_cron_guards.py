"""Wave 18B regression tests for cron/timezone DST boundaries and capture/throttle interval guards (Refs #634)."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any, cast
from unittest.mock import Mock
from zoneinfo import ZoneInfo

import pytest
from pydantic import ValidationError
from sqlalchemy import create_engine, event
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from app.crawl_control.automation_contracts import AutomationConfigurationV1
from app.crawl_control.contracts import AuthoredCrawlScopeV1, ListingSettingsV1
from app.database import Base
from app.leads.capture_service import SocialCaptureError, SocialCaptureService, _float_attr
from app.services.crawl_job_dispatch_service import (
    CrawlJobDispatchService,
    reset_orphan_reconcile_throttle,
)
from app.services.scraper_pacing_settings_service import (
    ScraperPacingSettingsService,
    clamp_global_browser_worker_budget,
    clamp_worker_concurrency,
)
from app.services.source_category_registry import SourceCategoryRegistry
from app.workflows.schedule_sync import compute_next_run_at, validate_cron_expression


def _make_sqlite_session() -> tuple[Any, sessionmaker[Session]]:
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )

    @event.listens_for(engine, "connect")
    def _enable_fk(dbapi_connection: Any, _record: Any) -> None:
        cursor = dbapi_connection.cursor()
        cursor.execute("PRAGMA foreign_keys=ON")
        cursor.close()

    Base.metadata.create_all(
        engine,
        tables=[
            table
            for table in Base.metadata.sorted_tables
            if not table.name.startswith("governance_")
        ],
    )
    return engine, sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)


def test_cron_validation_and_next_run_dst_and_type_boundaries() -> None:
    # Spring-forward skipped 02:30 wall clock advances cleanly to 03:00 EDT.
    spring_ref = datetime(2026, 3, 8, 6, 30, tzinfo=UTC)  # 01:30 EST
    spring_next = compute_next_run_at("30 2 * * *", "America/New_York", now=spring_ref)
    assert spring_next.tzinfo == ZoneInfo("America/New_York")
    assert spring_next.hour == 3 and spring_next.minute == 0
    assert spring_next.astimezone(UTC) == datetime(2026, 3, 8, 7, 0, tzinfo=UTC)

    # Fall-back repeated 01:30 wall clock fires fold=0 then fold=1 cleanly.
    fall_ref = datetime(2026, 11, 1, 5, 15, tzinfo=UTC)  # 01:15 EDT
    first = compute_next_run_at("30 1 * * *", "America/New_York", now=fall_ref)
    second = compute_next_run_at("30 1 * * *", "America/New_York", now=first)
    assert first.astimezone(UTC) == datetime(2026, 11, 1, 5, 30, tzinfo=UTC)
    assert second.astimezone(UTC) == datetime(2026, 11, 1, 6, 30, tzinfo=UTC)

    # Non-string, impossible date, macro alias, and overflow bounds reject cleanly.
    for bad_cron in (True, 123, None, "@daily", "0 0 * * * *", "0 0 31 2 *"):
        with pytest.raises(ValueError):
            validate_cron_expression(cast(Any, bad_cron), "UTC")

    with pytest.raises(ValueError):
        validate_cron_expression("0 * * * *", cast(Any, True))

    with pytest.raises(ValueError, match="datetime"):
        compute_next_run_at("0 * * * *", "UTC", now=cast(Any, "2026-01-01T00:00:00Z"))

    with pytest.raises(ValueError, match="no next run"):
        compute_next_run_at("0 0 1 1 *", "UTC", now=datetime(9999, 12, 31, 0, 0, tzinfo=UTC))


def test_automation_configuration_rejects_invalid_timezone_keys() -> None:
    scope = AuthoredCrawlScopeV1(source_site="jobsdb", mode="all")
    listing = ListingSettingsV1(crawl_mode="headless", page_depth=1, run_page_cap=1)
    with pytest.raises(ValidationError, match="Invalid timezone"):
        AutomationConfigurationV1(
            name="Nightly",
            cron_expression="0 4 * * *",
            timezone="Invalid/ZoneName",
            scope=scope,
            listing_settings=listing,
        )


def test_social_capture_update_config_rejects_bool_nan_inf_and_blank_timezone() -> None:
    assert _float_attr(True, 2.5) == 2.5
    assert _float_attr(float("nan"), 2.5) == 2.5
    assert _float_attr(float("inf"), 2.5) == 2.5
    assert _float_attr("not-a-float", 2.5) == 2.5
    assert _float_attr("3.5", 2.5) == 3.5

    engine, factory = _make_sqlite_session()
    try:
        with factory() as db:
            service = SocialCaptureService(db)
            service.get_or_create_config()

            for bad_int in (True, 1.5, "abc", 0, 99):
                with pytest.raises(SocialCaptureError) as exc_info:
                    service.update_config({"max_runs_per_day": bad_int}, sync_prefect=False)
                assert exc_info.value.status_code == 422
                assert exc_info.value.code == "INVALID_PACING_LIMIT"

            for bad_float in (True, float("nan"), float("inf"), float("-inf"), "bad", 0.5):
                with pytest.raises(SocialCaptureError) as scroll_exc:
                    service.update_config({"scroll_delay_min_s": bad_float}, sync_prefect=False)
                assert scroll_exc.value.status_code == 422
                assert scroll_exc.value.code == "INVALID_SCROLL_DELAY"

                with pytest.raises(SocialCaptureError) as query_exc:
                    service.update_config({"query_delay_min_s": bad_float}, sync_prefect=False)
                assert query_exc.value.status_code == 422
                assert query_exc.value.code == "INVALID_QUERY_DELAY"

            for bad_tz in ("", "   ", 123, True, "Mars/Olympus"):
                with pytest.raises(SocialCaptureError) as tz_exc:
                    service.update_config({"timezone": bad_tz}, sync_prefect=False)
                assert tz_exc.value.status_code == 422
                assert tz_exc.value.code == "INVALID_TIMEZONE"
    finally:
        engine.dispose()


def test_dispatch_throttle_registry_ttl_and_pacing_clamps_reject_bool_and_non_finite() -> None:
    reset_orphan_reconcile_throttle()
    dispatch = CrawlJobDispatchService()
    mock_db = cast(Session, Mock())

    for bad_interval in (True, -1.0, float("nan"), float("inf"), float("-inf")):
        with pytest.raises(ValueError, match="min_interval_seconds"):
            dispatch.reconcile_orphaned_active_jobs_throttled(
                mock_db,
                min_interval_seconds=cast(Any, bad_interval),
            )

    for bad_ttl in (True, float("nan"), float("inf"), float("-inf")):
        with pytest.raises(ValueError, match="cache_ttl_s"):
            SourceCategoryRegistry(cache_ttl_s=cast(Any, bad_ttl))

    assert clamp_worker_concurrency(True, default=3) == 3
    assert clamp_worker_concurrency(float("nan"), default=3) == 3
    assert clamp_worker_concurrency(2.7, default=3) == 3
    assert clamp_global_browser_worker_budget(True, default=4) == 4
    assert clamp_global_browser_worker_budget(float("inf"), default=4) == 4

    engine, factory = _make_sqlite_session()
    try:
        with factory() as db:
            pacing_svc = ScraperPacingSettingsService(db)
            with pytest.raises(ValueError, match="global_browser_worker_budget"):
                pacing_svc.set_global_browser_worker_budget(cast(Any, True))
    finally:
        engine.dispose()
