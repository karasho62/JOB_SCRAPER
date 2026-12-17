"""Concurrency, cancellation and bounded SQL for the single social capture slot."""

import asyncio
from concurrent.futures import ThreadPoolExecutor
import os
from threading import Barrier

from filelock import FileLock
import pytest
from sqlalchemy import create_engine, event
from sqlalchemy.engine import make_url
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.config import settings
from app.database import Base
from app.leads.capture_service import SocialCaptureError, SocialCaptureService
from app.leads.cdp_provider import LinkedInSocialBrowserUnavailableError, _exclusive_social_tab
from app.leads.discovery import DiscoveredSocialPost
from app.leads.triage_service import SocialHiringTriageService
from app.models.social_hiring import SocialCaptureConfig, SocialCaptureRun, SocialHiringPost

TABLES = [SocialCaptureConfig.__table__, SocialCaptureRun.__table__, SocialHiringPost.__table__]


@pytest.fixture
def factory():
    engine = create_engine(
        "sqlite://",
        poolclass=StaticPool,
        connect_args={"check_same_thread": False},
    )
    Base.metadata.create_all(engine, tables=TABLES)
    try:
        yield sessionmaker(engine)
    finally:
        engine.dispose()


def test_two_reservations_and_daily_budget_are_serialized_on_postgres():
    url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not url:
        pytest.skip("Requires a dedicated PostgreSQL database")
    if not (make_url(url).database or "").endswith("_test"):
        pytest.fail("Must use a dedicated *_test database")
    engine = create_engine(url)
    Base.metadata.create_all(engine, tables=TABLES)
    create = sessionmaker(engine)
    try:
        start = Barrier(4)

        def reserve():
            with create() as db:
                start.wait(timeout=10)
                try:
                    return SocialCaptureService(db).create_capture_run().id
                except SocialCaptureError as exc:
                    assert not db.in_transaction()
                    return exc.code

        with ThreadPoolExecutor(max_workers=4) as tasks:
            results = [f.result(timeout=15) for f in [tasks.submit(reserve) for _ in range(4)]]
        assert results.count("CAPTURE_RUN_ALREADY_ACTIVE") == 3
        with create() as db:
            assert db.query(SocialCaptureRun).count() == 1
            # Even a writer not using the service cannot reserve the second slot.
            db.add(SocialCaptureRun(status="running", provider="linkedin_cdp", config_snapshot={}))
            with pytest.raises(IntegrityError, match="uq_social_capture_runs_active"):
                db.commit()
            db.rollback()
            db.query(SocialCaptureRun).one().status = "completed"
            db.get(SocialCaptureConfig, 1).max_runs_per_day = 1
            db.commit()
        with ThreadPoolExecutor(max_workers=4) as tasks:
            results = [f.result(timeout=15) for f in [tasks.submit(reserve) for _ in range(4)]]
        assert results == ["DAILY_CAPTURE_BUDGET_EXHAUSTED"] * 4
    finally:
        Base.metadata.drop_all(engine, tables=TABLES)
        engine.dispose()


async def test_duplicate_dispatch_does_not_execute_twice_and_cancel_releases_slot(factory):
    entered = asyncio.Event()

    class Blocked:
        calls = 0

        async def discover(self, *args, **kwargs):
            self.calls += 1
            entered.set()
            await asyncio.Future()

    provider = Blocked()
    with factory() as first, factory() as second:
        service = SocialCaptureService(first)
        run_id = service.create_capture_run().id
        task = asyncio.create_task(service.execute_capture_run(run_id, provider_instance=provider))
        try:
            await asyncio.wait_for(entered.wait(), timeout=5)
            duplicate = await SocialCaptureService(second).execute_capture_run(
                run_id, provider_instance=provider
            )
            assert duplicate["status"] == "running"
            assert provider.calls == 1
        finally:
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        assert second.get(SocialCaptureRun, run_id).status == "failed"
        assert SocialCaptureService(second).create_capture_run().id != run_id


async def test_failed_post_rolls_back_before_next_triage(factory, monkeypatch):
    class TwoPosts:
        async def discover(self, *args, **kwargs):
            return [
                DiscoveredSocialPost(
                    activity_urn=f"urn:li:activity:{n}",
                    provider="linkedin_cdp",
                    post_url=f"https://www.linkedin.com/posts/test-{n}",
                )
                for n in (1, 2)
            ]

    visited = []

    async def triage(self, post_id, **kwargs):
        visited.append(post_id)
        if len(visited) == 1:
            self.db.add(
                SocialHiringPost(
                    activity_urn="urn:li:activity:1", post_url="x", provider="linkedin_cdp"
                )
            )
            self.db.flush()
        assert self.db.get(SocialHiringPost, post_id) is not None
        return {"leads_created": 1}

    monkeypatch.setattr(SocialHiringTriageService, "triage_post", triage)
    with factory() as db:
        service = SocialCaptureService(db)
        run_id = service.create_capture_run().id
        state = await service.execute_capture_run(run_id, provider_instance=TwoPosts())
        assert state["status"] == "completed" and state["leads_created"] == 1
        assert len(set(visited)) == len(visited) == 2
        assert state["error"].startswith("1 post(s) failed")


def test_duplicate_lookup_never_reads_all_history(factory):
    with factory() as db:
        service = SocialCaptureService(db)
        db.add(
            SocialHiringPost(
                activity_urn="urn:li:activity:1001", post_url="x", provider="linkedin_cdp"
            )
        )
        db.commit()
        reads = []

        def observe(_conn, _cursor, sql, params, *_args):
            if "social_hiring_posts" in sql:
                reads.append((sql, params))

        event.listen(db.get_bind(), "before_cursor_execute", observe)
        assert service._existing_urns([f"urn:li:activity:{n}" for n in range(1200)]) == {
            "urn:li:activity:1001",
        }
        assert [len(params) for _, params in reads] == [500, 500, 200]
        assert all(" IN (" in sql for sql, _ in reads)
        assert not db.in_transaction()


async def test_social_tab_lock_fails_closed_across_workers_and_releases_on_exit(
    tmp_path, monkeypatch
):
    state = str(tmp_path / "registry.json")
    monkeypatch.setattr(settings, "manual_action_registry_state_path", state)
    external = FileLock(state + ".social.lock", timeout=0)
    with external:
        with pytest.raises(LinkedInSocialBrowserUnavailableError, match="profile_in_use"):
            async with _exclusive_social_tab("profile"):
                pytest.fail("a second worker entered")
    with pytest.raises(asyncio.CancelledError):
        async with _exclusive_social_tab("profile"):
            raise asyncio.CancelledError
    with external:
        assert external.is_locked
