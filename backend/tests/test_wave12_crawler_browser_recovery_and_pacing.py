"""Unit tests for Wave 12B browser recovery, retry-after pacing, budget leases, and manual-action registry."""

from __future__ import annotations

import asyncio
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
import io
import json
import math
import os
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Iterator
import urllib.error

import httpx
import pytest
from sqlalchemy import create_engine
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.database import Base
from app.manual_actions.live_browser_registry import (
    LiveBrowserRegistry,
    LiveBrowserSession,
)
from app.models.app_runtime_settings import AppRuntimeSettings
from app.models.browser_worker_slot_lease import BrowserWorkerSlotLease
from app.scraper import browser_profile_recovery as recovery_mod
from app.scraper import browser_worker_budget as budget_mod
from app.scraper.browser_profile_recovery import (
    LIVENESS_DEAD,
    LIVENESS_LIVE,
    LIVENESS_UNKNOWN,
    PROFILE_SCOPE_FIXED,
    PROFILE_SCOPE_FRESH,
    PROFILE_SCOPE_OPERATION,
    cleanup_orphan_profiles,
    fresh_profile_path,
    inspect_profile,
    operation_profile_path,
    reset_profile,
)
from app.scraper.browser_worker_budget import (
    BrowserWorkerLeaseLost,
    GlobalBrowserWorkerBudgetCoordinator,
    browser_worker_scope,
    should_consume_browser_budget,
)
from app.scraper.manual_action import (
    derive_source_browser_profile_path,
    normalize_manual_action_payload,
)
from app.scraper.retry_after import (
    RetryAfterTooLong,
    RetryWindow,
    manual_retry_deadline,
    retry_after_seconds,
    server_wait_message,
)


def _budget_session_factory(*, create_lease_table: bool = True) -> tuple[Any, sessionmaker[Any]]:
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    tables = [AppRuntimeSettings.__table__]
    if create_lease_table:
        tables.append(BrowserWorkerSlotLease.__table__)
    Base.metadata.create_all(engine, tables=tables)
    return engine, sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)


def test_retry_after_parsing_deadlines_and_window_hooks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    anchor = datetime(2026, 12, 18, 12, 0, 0, tzinfo=UTC)
    assert retry_after_seconds("42", now=anchor) == 42.0
    assert retry_after_seconds("  ", now=anchor) is None
    assert retry_after_seconds("invalid-date", now=anchor) is None
    assert retry_after_seconds("Fri, 18 Dec 2026 12:01:30 GMT", now=anchor) == 90.0
    assert retry_after_seconds("Fri, 18 Dec 2026 11:59:00 GMT", now=anchor) == 0.0
    assert math.isinf(retry_after_seconds("9" * 500, now=anchor) or 0.0)

    naive_deadline = manual_retry_deadline({"evidence": {"retry_after_utc": "2026-12-18T12:05:00"}})
    assert naive_deadline is None
    aware_deadline = manual_retry_deadline(
        {"evidence": {"retry_after_utc": "2099-12-18T12:05:00+00:00"}}
    )
    assert aware_deadline is not None and aware_deadline.tzinfo == UTC
    msg = server_wait_message({"evidence": {"retry_after_utc": "2099-12-18T12:05:00+00:00"}})
    assert msg is not None and "Retry after" in msg
    assert server_wait_message({"evidence": {"retry_after_utc": "2020-01-01T00:00:00+00:00"}}) is None

    clock_now = 100.0
    monkeypatch.setattr("app.scraper.retry_after.time.monotonic", lambda: clock_now)
    window = RetryWindow("jobsdb")
    assert window.resume_deadline() is None
    window.defer(10.0)
    window.observe("5")  # Must not shrink existing 10s deadline.
    assert window.remaining() == 10.0
    saved = window.resume_deadline()
    assert saved is not None

    restored = RetryWindow("jobsdb")
    restored.restore_deadline(saved)
    assert 8.0 <= restored.remaining() <= 11.0
    restored.restore_deadline("not-an-iso-timestamp")

    window.defer(3605.0)
    with pytest.raises(RetryAfterTooLong, match="over one hour"):
        asyncio.run(window.wait())

    # HTTPX event hooks record Retry-After from response and wait before next request.
    sleep_calls: list[float] = []

    async def fake_sleep(delay: float) -> None:
        nonlocal clock_now
        sleep_calls.append(delay)
        clock_now += delay

    monkeypatch.setattr("app.scraper.retry_after.asyncio.sleep", fake_sleep)
    hook_window = RetryWindow("offertoday")
    calls = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            return httpx.Response(429, headers={"Retry-After": "3"})
        return httpx.Response(200, json={"ok": True})

    async def _exercise_client() -> None:
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            hook_window.watch(client)
            first = await client.get("https://example.test/1")
            assert first.status_code == 429
            assert hook_window.remaining() == 3.0
            second = await client.get("https://example.test/2")
            assert second.status_code == 200

    asyncio.run(_exercise_client())
    assert sleep_calls == [3.0]


def test_browser_worker_budget_leases_heartbeat_loss_and_isolated_scope() -> None:
    assert should_consume_browser_budget("linkedin") is False
    assert should_consume_browser_budget("jobsdb") is True

    # 1. Missing lease table degrades gracefully without failing worker slot acquisition.
    missing_engine, missing_factory = _budget_session_factory(create_lease_table=False)
    try:
        missing_coord = GlobalBrowserWorkerBudgetCoordinator(session_factory=missing_factory)

        async def _use_missing_table() -> str | None:
            async with missing_coord.acquire_slot(source_site="jobsdb", crawl_job_id="job-1") as lease:
                return lease

        assert asyncio.run(_use_missing_table()) is None
    finally:
        missing_engine.dispose()

    # 2. Active lease lifecycle, HTTP-only bypass, heartbeat loss, and transient heartbeat error.
    engine, factory = _budget_session_factory(create_lease_table=True)
    try:
        with factory() as db:
            db.add(AppRuntimeSettings(global_browser_worker_budget=2))
            db.commit()

        now = datetime(2026, 12, 18, 12, 0, 0)
        coord = GlobalBrowserWorkerBudgetCoordinator(
            session_factory=factory,
            lease_ttl_seconds=15.0,
            heartbeat_interval_seconds=0.5,
            poll_interval_seconds=0.02,
            clock=lambda: now,
        )

        async def _acquire_http_and_browser() -> None:
            async with coord.acquire_slot(source_site="linkedin", crawl_job_id="li-1") as li_lease:
                assert li_lease is None

            async with coord.acquire_slot(source_site="jobsdb", crawl_job_id="jb-1") as jb_lease:
                assert jb_lease is not None
                assert coord.snapshot_sync()["active_browser_workers"] == 1
                assert coord._heartbeat_sync(jb_lease) is True
                coord._release_sync(jb_lease)
                assert coord._heartbeat_sync(jb_lease) is False

            assert coord.snapshot_sync()["active_browser_workers"] == 0

        asyncio.run(_acquire_http_and_browser())

        # Losing lease while heartbeat runs cancels the active slot task with BrowserWorkerLeaseLost.
        async def _lose_lease_mid_flight() -> None:
            fast_coord = GlobalBrowserWorkerBudgetCoordinator(
                session_factory=factory,
                lease_ttl_seconds=5.0,
                heartbeat_interval_seconds=0.5,
                clock=lambda: now,
            )
            async with fast_coord.acquire_slot(source_site="jobsdb", crawl_job_id="jb-lost") as lease_id:
                assert lease_id is not None
                fast_coord._release_sync(lease_id)
                await asyncio.sleep(1.5)

        with pytest.raises(BrowserWorkerLeaseLost, match="Browser worker lease lost"):
            asyncio.run(_lose_lease_mid_flight())

        # Transient SQLAlchemyError during heartbeat returns None instead of False.
        def _broken_factory() -> Any:
            raise OperationalError("SELECT 1", {}, Exception("temporary connection blip"))

        err_coord = GlobalBrowserWorkerBudgetCoordinator(session_factory=_broken_factory)
        with pytest.raises(OperationalError):
            err_coord._heartbeat_sync("lease-missing")

        class _FailUpdateSession:
            def get_bind(self) -> Any:
                return engine

            def query(self, *_args: Any) -> Any:
                raise OperationalError("UPDATE", {}, Exception("transient lock timeout"))

            def rollback(self) -> None:
                return None

            def close(self) -> None:
                return None

        transient_coord = GlobalBrowserWorkerBudgetCoordinator(
            session_factory=lambda: _FailUpdateSession(),  # type: ignore[arg-type,return-value]
        )
        transient_coord._is_postgresql = False
        assert transient_coord._heartbeat_sync("lease-any") is None

        # browser_worker_scope releases only its own prefixed leases, preserving sibling leases.
        with factory() as db:
            db.add(
                BrowserWorkerSlotLease(
                    lease_id="rotherotherotherotherotherother1:w1:abc",
                    crawl_job_id="shared-job",
                    source_site="jobsdb",
                    worker_index=1,
                    acquired_at=now,
                    status="active",
                    heartbeat_at=now,
                    expires_at=now + timedelta(seconds=60),
                )
            )
            db.commit()

        orig_get = budget_mod.get_browser_worker_budget_coordinator
        budget_mod._DEFAULT_COORDINATOR = coord
        try:
            with browser_worker_scope("shared-job") as owner:
                with factory() as db:
                    db.add(
                        BrowserWorkerSlotLease(
                            lease_id=f"r{owner}:w1:mine",
                            crawl_job_id="shared-job",
                            source_site="jobsdb",
                            worker_index=1,
                            acquired_at=now,
                            status="active",
                            heartbeat_at=now,
                            expires_at=now + timedelta(seconds=60),
                        )
                    )
                    db.commit()
            with factory() as db:
                remaining_ids = [row.lease_id for row in db.query(BrowserWorkerSlotLease).all()]
            assert remaining_ids == ["rotherotherotherotherotherother1:w1:abc"]
        finally:
            budget_mod._DEFAULT_COORDINATOR = None
            assert callable(orig_get)
    finally:
        engine.dispose()


def test_profile_recovery_cdp_probes_reset_fences_and_orphan_ttl_cleanup(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    profile_root = tmp_path / "profiles"
    registry = LiveBrowserRegistry(storage_path=tmp_path / "registry.json")
    op_dir = operation_profile_path(
        "op-1",
        configured_path=str(profile_root),
        browser_channel="chrome",
    )
    fresh_dir = fresh_profile_path(
        "task-1",
        configured_path=str(profile_root),
        browser_channel="chrome",
    )
    registry.register(
        browser_channel="chrome",
        browser_profile_path=str(op_dir),
        blocked_url="https://hk.jobsdb.com",
        debug_port=47661,
    )

    # 1. Process lister / registry exceptions yield LIVENESS_UNKNOWN.
    unknown_proc = inspect_profile(
        op_dir,
        browser_channel="chrome",
        process_lister=lambda: (_ for _ in ()).throw(RuntimeError("ps unavailable")),
        registry=registry,
    )
    assert unknown_proc.state == LIVENESS_UNKNOWN
    assert unknown_proc.reason == "browser_process_inspection_unavailable"

    class _BrokenRegistry:
        def get(self, _path: str) -> Any:
            raise OSError("corrupt json")

    unknown_reg = inspect_profile(
        op_dir,
        browser_channel="chrome",
        process_lister=lambda: [],
        registry=_BrokenRegistry(),
    )
    assert unknown_reg.state == LIVENESS_UNKNOWN
    assert unknown_reg.reason == "live_browser_registry_unavailable"

    # 2. CDP probe classifications: reachable live, timeout/unknown, connection refused/dead.
    @contextmanager
    def _cdp_ok(_url: str, *, timeout: float = 1.0) -> Iterator[io.BytesIO]:
        del timeout
        yield io.BytesIO(json.dumps({"Browser": "Chrome/130"}).encode("utf-8"))

    monkeypatch.setattr(recovery_mod, "_open_cdp_url", _cdp_ok)
    live_res = inspect_profile(op_dir, browser_channel="chrome", process_lister=lambda: [], registry=registry)
    assert live_res.state == LIVENESS_LIVE
    assert live_res.reason == "reachable_live_browser_session"

    # Cannot reset a live profile.
    blocked_reset = reset_profile(
        op_dir,
        profile_scope=PROFILE_SCOPE_OPERATION,
        configured_path=str(profile_root),
        browser_channel="chrome",
        process_lister=lambda: [],
        registry=registry,
    )
    assert blocked_reset.available is False
    assert blocked_reset.reason == "profile_is_in_use"

    def _cdp_timeout(_url: str, *, timeout: float = 1.0) -> Any:
        del timeout
        raise TimeoutError("cdp timed out")

    monkeypatch.setattr(recovery_mod, "_open_cdp_url", _cdp_timeout)
    timeout_res = inspect_profile(op_dir, browser_channel="chrome", process_lister=lambda: [], registry=registry)
    assert timeout_res.state == LIVENESS_UNKNOWN
    assert timeout_res.reason == "browser_session_reachability_unknown"

    def _cdp_refused(_url: str, *, timeout: float = 1.0) -> Any:
        del timeout
        raise urllib.error.URLError(ConnectionRefusedError("refused"))

    monkeypatch.setattr(recovery_mod, "_open_cdp_url", _cdp_refused)
    dead_res = inspect_profile(op_dir, browser_channel="chrome", process_lister=lambda: [], registry=registry)
    assert dead_res.state == LIVENESS_DEAD
    assert dead_res.reason == "stale_browser_session"

    # Unowned path rejected cleanly; stale owned operation path resets and removes registry entry.
    unowned_reset = reset_profile(
        tmp_path / "outside",
        profile_scope=PROFILE_SCOPE_FRESH,
        configured_path=str(profile_root),
        browser_channel="chrome",
        process_lister=lambda: [],
        registry=registry,
    )
    assert unowned_reset.available is False
    assert unowned_reset.reason == "temporary_profile_not_owned"

    unconfigured_fixed = reset_profile(
        profile_root,
        profile_scope=PROFILE_SCOPE_FIXED,
        configured_path=None,
        browser_channel="chrome",
        process_lister=lambda: [],
        registry=registry,
    )
    assert unconfigured_fixed.available is False
    assert unconfigured_fixed.reason == "fixed_profile_not_configured"

    op_dir.mkdir(parents=True, exist_ok=True)
    (op_dir / "stale.txt").write_text("leftover", encoding="utf-8")
    good_reset = reset_profile(
        op_dir,
        profile_scope=PROFILE_SCOPE_OPERATION,
        configured_path=str(profile_root),
        browser_channel="chrome",
        process_lister=lambda: [],
        registry=registry,
    )
    assert good_reset.available is True
    assert good_reset.recreated is True
    assert not (op_dir / "stale.txt").exists()
    assert registry.get(str(op_dir)) is None

    # 3. cleanup_orphan_profiles deletes only expired dead owned directories, sparing fresh & live.
    fresh_dir.mkdir(parents=True, exist_ok=True)
    expired_task_dir = fresh_profile_path(
        "task-expired",
        configured_path=str(profile_root),
        browser_channel="chrome",
    )
    expired_task_dir.mkdir(parents=True, exist_ok=True)
    live_expired_dir = operation_profile_path(
        "op-live-old",
        configured_path=str(profile_root),
        browser_channel="chrome",
    )
    live_expired_dir.mkdir(parents=True, exist_ok=True)
    now_epoch = 2_000_000.0
    os.utime(expired_task_dir, (now_epoch - 90_000, now_epoch - 90_000))
    os.utime(live_expired_dir, (now_epoch - 90_000, now_epoch - 90_000))
    os.utime(fresh_dir, (now_epoch - 60, now_epoch - 60))

    removed = cleanup_orphan_profiles(
        configured_path=str(profile_root),
        browser_channel="chrome",
        ttl=timedelta(hours=24),
        now=now_epoch,
        process_lister=lambda: [
            {
                "pid": 777,
                "name": "Google Chrome",
                "cmdline": ["chrome", f"--user-data-dir={live_expired_dir}"],
            }
        ],
    )
    assert removed == (str(expired_task_dir.resolve()),)
    assert not expired_task_dir.exists()
    assert fresh_dir.exists()
    assert live_expired_dir.exists()


def test_manual_action_contracts_and_registry_corrupt_reload_and_revalidate(
    tmp_path: Path,
) -> None:
    # Source-isolated browser profile path derivation.
    assert derive_source_browser_profile_path("ctgoodjobs", None) is None
    derived_ct = derive_source_browser_profile_path(
        "ctgoodjobs",
        "/tmp/profiles/jobsdb-browser-profile",
    )
    assert derived_ct is not None and Path(derived_ct).name == "ctgoodjobs-browser-profile"

    normalized = normalize_manual_action_payload(
        {"classification": "auth_expired"},
        source_site="offertoday",
        request_payload={"crawl_phase": "listing", "crawl_mode": "headed"},
    )
    assert normalized["action_type"] == "session_recovery"
    assert normalized["resume_supported"] is True
    assert normalized["code"] == 1002
    assert normalized["stage"] == "listing"
    assert normalized["crawl_mode"] == "headed"
    assert normalized["blocked_url"] is not None
    assert "OfferToday" in str(normalized["message"])
    assert normalized["instructions"]

    # LiveBrowserRegistry strict corrupt JSON fails closed on writes while reads return [].
    corrupt_path = tmp_path / "corrupt_sessions.json"
    corrupt_path.write_text("{corrupt-json", encoding="utf-8")
    corrupt_registry = LiveBrowserRegistry(storage_path=corrupt_path)
    assert corrupt_registry.list_sessions() == []
    with pytest.raises(ValueError):
        corrupt_registry.register(
            browser_channel="chrome",
            browser_profile_path="/tmp/p1",
            blocked_url="https://example.test/1",
            debug_port=47671,
        )

    registry = LiveBrowserRegistry(storage_path=tmp_path / "live_sessions.json")
    s1 = registry.register(
        browser_channel="chrome",
        browser_profile_path="/tmp/p1",
        blocked_url="https://example.test/1",
        debug_port=47671,
    )
    assert s1.status == "live"
    assert registry.mark_stale("/tmp/p1") is not None
    touched = registry.touch("/tmp/p1", status="live")
    assert touched is not None and touched.status == "live"
    assert registry.touch("/tmp/does-not-exist") is None

    # If session is replaced while a slow probe runs, revalidate skips overwriting it.
    def _replace_during_probe(_session: LiveBrowserSession) -> bool:
        registry.register(
            browser_channel="chrome",
            browser_profile_path="/tmp/p1",
            blocked_url="https://example.test/1",
            debug_port=47672,
            status="live",
        )
        return False

    summary = registry.revalidate(_replace_during_probe)
    assert summary == {"total_sessions": 1, "live_sessions": 1, "stale_sessions": 0}
    latest = registry.get("/tmp/p1")
    assert latest is not None and latest.debug_port == 47672 and latest.status == "live"


def test_probe_registry_session_remote_connrefused_is_unknown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session = SimpleNamespace(debug_port=47800)

    def _refuse(_url: str, *, timeout: float = 1.0) -> Any:
        del timeout
        raise urllib.error.URLError(ConnectionRefusedError("refused"))

    monkeypatch.setattr(recovery_mod, "_open_cdp_url", _refuse)

    # Loopback ECONNREFUSED remains LIVENESS_DEAD.
    monkeypatch.setattr(
        recovery_mod,
        "resolve_manual_action_cdp_connect_host",
        lambda _host: "127.0.0.1",
    )
    assert recovery_mod._probe_registry_session(session) == LIVENESS_DEAD

    # Remote bridge/container ECONNREFUSED must classify as LIVENESS_UNKNOWN.
    for remote_host in ("172.17.0.1", "host.docker.internal"):
        monkeypatch.setattr(
            recovery_mod,
            "resolve_manual_action_cdp_connect_host",
            lambda _host, value=remote_host: value,
        )
        assert recovery_mod._probe_registry_session(session) == LIVENESS_UNKNOWN
