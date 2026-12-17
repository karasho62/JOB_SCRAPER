"""Concurrent host helper and worker access to the shared session file."""

from concurrent.futures import ProcessPoolExecutor
from multiprocessing import get_context
from pathlib import Path

import pytest

from app.manual_actions.live_browser_registry import LiveBrowserRegistry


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
