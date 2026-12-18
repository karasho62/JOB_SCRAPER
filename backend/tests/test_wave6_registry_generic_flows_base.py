"""Wave 6 regression tests for registry invariants, connectors/base guards, and generic_source_flows recovery."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any, cast
from uuid import uuid4

import httpx
import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.database import Base
from app.models.crawl_job_listing import CrawlJobListing
from app.scraper.manual_action import ManualActionRequiredError
from app.scraper.proxy_rotation import ProxyLeaseUnavailableError
from app.sources.connectors.base import (
    BaseSourceConnector,
    ConnectorCategory,
    ListingCard,
    ListingPageResult,
    detect_waf_or_block,
    raise_for_browser_status,
)
from app.sources.registry import ALL_SOURCE_SPECS
from app.workflows.generic_source_flows import generic_source_crawl_flow


def _make_session_factory():
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    sqlite_safe_tables = [
        table
        for table in Base.metadata.sorted_tables
        if not any("~" in str(getattr(c, "sqltext", "")) for c in table.constraints)
    ]
    Base.metadata.create_all(bind=engine, tables=sqlite_safe_tables)
    return sessionmaker(bind=engine, autocommit=False, autoflush=False)


def test_registry_specs_satisfy_mode_agency_and_url_invariants() -> None:
    keys = [spec.key for spec in ALL_SOURCE_SPECS]
    assert len(keys) == len(set(keys)) == 30
    for spec in ALL_SOURCE_SPECS:
        assert spec.default_proxy_mode in spec.resolved_allowed_proxy_modes
        assert spec.default_crawl_mode in spec.resolved_supported_crawl_modes
        assert spec.is_agency is (spec.group == "agencies")
        assert spec.base_job_url
        assert spec.default_blocked_url


def test_base_browser_status_allows_none_and_detect_waf_preserves_reason() -> None:
    raise_for_browser_status("cyberport", "https://www.cyberport.hk/jobs", None)
    with pytest.raises(httpx.HTTPStatusError):
        raise_for_browser_status("cyberport", "https://www.cyberport.hk/jobs", 404)

    blocked = detect_waf_or_block(
        source_site="cpjobs",
        status_code=429,
        url="https://www.cpjobs.com/hk/en",
        body="Too many requests: rate limit exceeded",
    )
    assert blocked is not None
    assert blocked.classification == "ip_blocked"
    assert blocked.evidence.get("reason") in {"too_many_requests", "rate_limit_exceeded"}


@pytest.mark.asyncio
async def test_generic_detail_propagates_manual_action_instead_of_marking_failed() -> None:
    session_factory = _make_session_factory()
    listing_id = uuid4()
    with session_factory() as db:
        db.add(
            CrawlJobListing(
                id=cast(Any, listing_id),
                crawl_job_id=cast(Any, uuid4()),
                source_site="cpjobs",
                source_job_id="cp-1",
                source_url="https://www.cpjobs.com/hk/en/job/cp-1",
                listing_page=1,
                listing_rank=1,
                listing_payload={
                    "source_job_id": "cp-1",
                    "source_url": "https://www.cpjobs.com/hk/en/job/cp-1",
                    "title": "Engineer",
                },
                detail_status="pending",
            )
        )
        db.commit()

    class _ManualActionConnector(BaseSourceConnector):
        source_site = "cpjobs"

        def categories(self):
            return (ConnectorCategory(native_id="it", label="IT"),)

        async def fetch_listing_page(self, client, target, page, *, browser_runner=None):
            return ListingPageResult(cards=[])

        async def fetch_job_detail(self, client, card, *, browser_runner=None):
            raise ManualActionRequiredError(
                source_site="cpjobs",
                stage="headed_display_unavailable",
                blocked_url="https://www.cpjobs.com/hk/en",
                message="Headed display missing",
            )

    with pytest.raises(ManualActionRequiredError) as raised:
        await generic_source_crawl_flow.fn(
            source_site="cpjobs",
            crawl_phase="detail",
            crawl_job_id=None,
            connector=_ManualActionConnector(),
            session_factory=session_factory,
            sync_meilisearch=False,
            enable_pacing=False,
        )

    assert raised.value.stage == "headed_display_unavailable"
    with session_factory() as db:
        row = db.get(CrawlJobListing, listing_id)
        assert row is not None
        assert row.detail_status == "manual_action_required"


@pytest.mark.asyncio
async def test_generic_listing_preserves_checkpoint_on_manual_action_and_converts_proxy_exhaustion() -> None:
    session_factory = _make_session_factory()

    class _PauseOnSecondTarget(BaseSourceConnector):
        source_site = "cpjobs"

        def categories(self):
            return (
                ConnectorCategory(native_id="t1", label="T1"),
                ConnectorCategory(native_id="t2", label="T2"),
            )

        async def fetch_listing_page(self, client, target, page, *, browser_runner=None):
            if target["native_id"] == "t2":
                raise ManualActionRequiredError(
                    source_site="cpjobs",
                    stage="browser_profile_in_use",
                    blocked_url="https://www.cpjobs.com/hk/en",
                    message="Profile locked",
                )
            return ListingPageResult(
                cards=[
                    ListingCard(
                        source_job_id="cp-100",
                        source_url="https://www.cpjobs.com/hk/en/job/cp-100",
                        title="Backend Dev",
                    )
                ],
                has_more=False,
            )

    with pytest.raises(ManualActionRequiredError) as raised:
        await generic_source_crawl_flow.fn(
            source_site="cpjobs",
            crawl_phase="listing",
            query_targets=[{"native_id": "t1"}, {"native_id": "t2"}],
            connector=_PauseOnSecondTarget(),
            session_factory=session_factory,
            sync_meilisearch=False,
            enable_pacing=False,
        )
    assert raised.value.stage == "browser_profile_in_use"
    assert "listing_checkpoint" in raised.value.resume_context

    class _ExhaustedProxyRuntime:
        enabled = True
        request_timeout_s = 10.0

        async def acquire_lease(self):
            raise ProxyLeaseUnavailableError("no healthy proxies")

    dummy_connector = SimpleNamespace(
        payload_hydrates_detail=False,
        categories=lambda: (ConnectorCategory(native_id="t1", label="T1"),),
    )
    with pytest.raises(ManualActionRequiredError) as proxy_raised:
        await generic_source_crawl_flow.fn(
            source_site="cpjobs",
            crawl_phase="listing",
            query_targets=[{"native_id": "t1"}],
            connector=cast(Any, dummy_connector),
            proxy_runtime=cast(Any, _ExhaustedProxyRuntime()),
            session_factory=session_factory,
            sync_meilisearch=False,
            enable_pacing=False,
        )
    assert proxy_raised.value.stage == "proxy_unavailable"
