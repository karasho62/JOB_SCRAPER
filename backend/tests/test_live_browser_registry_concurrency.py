"""Concurrent host helper and worker access to the shared session file."""

from concurrent.futures import ProcessPoolExecutor
from multiprocessing import get_context
from pathlib import Path
from types import SimpleNamespace

import pytest

from app.manual_actions.browser_tabs import linkedin_tab
from app.manual_actions.live_browser_registry import (
    LiveBrowserRegistry,
    normalize_browser_profile_path,
)


def _register_profiles(state: Path, worker: int):
    registry = LiveBrowserRegistry(storage_path=state)
    for n in range(8):
        register(registry, f"worker-{worker}-{n}", 44000 + 10 * worker + n)


def register(registry, profile, port):
    registry.register(
        browser_channel="chromium",
        browser_profile_path=profile,
        debug_port=port,
        blocked_url="https://example.test/",
    )


def test_shared_registry_keeps_every_concurrent_update(tmp_path):
    state = tmp_path / "shared" / "sessions.json"
    with ProcessPoolExecutor(max_workers=4, mp_context=get_context("spawn")) as workers:
        futures = [workers.submit(_register_profiles, state, i) for i in range(4)]
        for future in futures:
            future.result(timeout=25)
    sessions = LiveBrowserRegistry(storage_path=state).list_sessions()
    assert len(sessions) == 32
    assert {s.debug_port for s in sessions} == {
        44000 + 10 * i + n for i in range(4) for n in range(8)
    }
    assert not list(state.parent.glob("*.tmp"))


def test_slow_probe_cannot_mark_a_replaced_browser_stale(tmp_path):
    state = tmp_path / "sessions.json"
    registry = LiveBrowserRegistry(storage_path=state)
    register(registry, "worker", 44000)

    def slow_probe(_session):
        register(LiveBrowserRegistry(storage_path=state), "worker", 44001)
        return False

    assert registry.revalidate(slow_probe)["live_sessions"] == 1
    assert registry.get("worker").debug_port == 44001


def test_failed_write_preserves_prior_snapshot(monkeypatch, tmp_path):
    state = tmp_path / "sessions.json"
    registry = LiveBrowserRegistry(storage_path=state)
    register(registry, "worker", 44000)
    original = state.read_bytes()

    def fail(*_args):
        raise OSError("write failed")

    monkeypatch.setattr(Path, "replace", fail)
    with pytest.raises(OSError, match="write failed"):
        register(registry, "other", 44001)
    assert state.read_bytes() == original
    assert not list(tmp_path.glob("*.tmp"))


def test_registry_rejects_empty_profile_and_invalid_ports(tmp_path):
    assert normalize_browser_profile_path("/") == ""
    assert normalize_browser_profile_path("\\") == ""

    state = tmp_path / "sessions.json"
    registry = LiveBrowserRegistry(storage_path=state)
    for bad_profile in ("", "   ", "/", "\\"):
        with pytest.raises(ValueError, match="browser_profile_path"):
            registry.register(
                browser_channel="chromium",
                browser_profile_path=bad_profile,
                blocked_url="https://example.test/",
                debug_port=44000,
            )
    for bad_port in (0, -1, 65536):
        with pytest.raises(ValueError, match="debug_port"):
            registry.register(
                browser_channel="chromium",
                browser_profile_path="/tmp/valid-profile",
                blocked_url="https://example.test/",
                debug_port=bad_port,
            )
    assert registry.list_sessions() == []


def test_linkedin_tab_handles_uppercase_trailing_dot_and_skips_userinfo():
    userinfo_tab = SimpleNamespace(
        url="https://:secret@www.linkedin.com/feed/",
        is_closed=lambda: False,
    )
    valid_tab = SimpleNamespace(
        url="https://WWW.LINKEDIN.COM./feed/",
        is_closed=lambda: False,
    )
    context = SimpleNamespace(pages=[userinfo_tab, valid_tab])
    assert linkedin_tab(context, "social") is valid_tab


def test_registry_enforces_unique_live_port_and_retires_stale_port_collision(tmp_path):
    state = tmp_path / "sessions.json"
    registry = LiveBrowserRegistry(storage_path=state)
    register(registry, "/tmp/profile-a", 47800)

    # Active live collision across distinct profiles is rejected.
    with pytest.raises(ValueError, match="already owned by live profile"):
        register(registry, "/tmp/profile-b", 47800)
    assert registry.get("/tmp/profile-a").debug_port == 47800
    assert registry.get("/tmp/profile-b") is None

    # Stale collision on the recycled port is retired atomically.
    registry.mark_stale("/tmp/profile-a")
    register(registry, "/tmp/profile-b", 47800)
    assert registry.get("/tmp/profile-a") is None
    profile_b = registry.get("/tmp/profile-b")
    assert profile_b is not None
    assert profile_b.debug_port == 47800
    assert profile_b.status == "live"


def test_registry_revalidate_never_resurrects_stale_session(tmp_path):
    state = tmp_path / "sessions.json"
    registry = LiveBrowserRegistry(storage_path=state)
    register(registry, "/tmp/profile-stale", 47801)
    registry.mark_stale("/tmp/profile-stale")

    probed_ports: list[int] = []

    def always_true_probe(session):
        probed_ports.append(session.debug_port)
        return True

    summary = registry.revalidate(always_true_probe)
    assert probed_ports == []
    assert summary == {"total_sessions": 1, "live_sessions": 0, "stale_sessions": 1}
    assert registry.get("/tmp/profile-stale").status == "stale"


def test_registry_rejects_colliding_starting_port_across_distinct_profiles(tmp_path):
    state = tmp_path / "sessions.json"
    registry = LiveBrowserRegistry(storage_path=state)
    registry.register(
        browser_channel="chromium",
        browser_profile_path="/tmp/profile-starting",
        debug_port=47802,
        blocked_url="https://example.test/",
        status="starting",
    )

    with pytest.raises(ValueError, match="already owned"):
        register(registry, "/tmp/profile-other", 47802)
    assert registry.get("/tmp/profile-other") is None
    assert registry.get("/tmp/profile-starting").debug_port == 47802
