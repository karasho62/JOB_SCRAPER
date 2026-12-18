"""Wave 13E regression tests for browser registry, profile recovery, and Prefect runtime guards (Refs #574)."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from http.client import RemoteDisconnected
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import httpx
import pytest

from app.host_manual_action_helper import probe_live_browser_session
from app.manual_actions.live_browser_registry import LiveBrowserRegistry
from app.scraper import browser_profile_recovery
from app.workflows.prefect_runtime import PrefectOrchestrator


class _FakeHttpResponse:
    def __init__(self, body: bytes) -> None:
        self._body = body

    def __enter__(self) -> _FakeHttpResponse:
        return self

    def __exit__(self, *_args: object) -> None:
        return None

    def read(self) -> bytes:
        return self._body


def test_live_browser_registry_handles_null_sessions_and_cleans_failed_save_tmp(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    for payload in ({"sessions": None}, {"sessions": "corrupt"}, {"sessions": 42}):
        state_file = tmp_path / "registry_null.json"
        state_file.write_text(json.dumps(payload), encoding="utf-8")
        registry = LiveBrowserRegistry(storage_path=state_file)
        assert registry.list_sessions() == []

    state_file = tmp_path / "registry_fail.json"
    registry = LiveBrowserRegistry(storage_path=state_file)

    def _failing_dump(*_args: object, **_kwargs: object) -> None:
        raise OSError("simulated disk full")

    monkeypatch.setattr("app.manual_actions.live_browser_registry.json.dump", _failing_dump)

    with pytest.raises(OSError, match="simulated disk full"):
        registry.register(
            browser_channel="chrome",
            browser_profile_path=str(tmp_path / "profile-a"),
            blocked_url="https://example.com",
            debug_port=9222,
        )

    leftover_tmp = list(tmp_path.glob("registry_fail.json.*.tmp"))
    assert leftover_tmp == []


def test_cdp_probes_handle_non_dict_json_bool_ports_and_http_disconnects(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert probe_live_browser_session(SimpleNamespace(debug_port=True)) is False

    class _MockOpener:
        def __init__(self, responder: Any) -> None:
            self._responder = responder

        def open(self, *_args: object, **_kwargs: object) -> _FakeHttpResponse:
            return _FakeHttpResponse(self._responder())

    monkeypatch.setattr(
        "app.host_manual_action_helper._LOOPBACK_HTTP_OPENER",
        _MockOpener(lambda: b"[]"),
    )
    assert probe_live_browser_session(SimpleNamespace(debug_port=9222)) is False

    def _raise_disconnect() -> bytes:
        raise RemoteDisconnected("remote closed without response")

    monkeypatch.setattr(
        "app.host_manual_action_helper._LOOPBACK_HTTP_OPENER",
        _MockOpener(_raise_disconnect),
    )
    assert probe_live_browser_session(SimpleNamespace(debug_port=9222)) is False

    monkeypatch.setattr(
        browser_profile_recovery,
        "_open_cdp_url",
        lambda *_args, **_kwargs: _FakeHttpResponse(b"null"),
    )
    assert (
        browser_profile_recovery._probe_registry_session(SimpleNamespace(debug_port=9222))
        == browser_profile_recovery.LIVENESS_DEAD
    )

    def _open_disconnect(*_args: object, **_kwargs: object) -> _FakeHttpResponse:
        raise RemoteDisconnected("chrome closed mid-handshake")

    monkeypatch.setattr(browser_profile_recovery, "_open_cdp_url", _open_disconnect)
    assert (
        browser_profile_recovery._probe_registry_session(SimpleNamespace(debug_port=9222))
        == browser_profile_recovery.LIVENESS_UNKNOWN
    )


def test_cleanup_orphan_profiles_prunes_stale_registry_entries(tmp_path: Path) -> None:
    profile_root = tmp_path / "profiles"
    orphan_dir = profile_root / "tasks" / "stale-job-1"
    orphan_dir.mkdir(parents=True)

    registry = LiveBrowserRegistry(storage_path=tmp_path / "live-browsers.json")
    registry.register(
        browser_channel="chrome",
        browser_profile_path=str(orphan_dir),
        blocked_url="https://example.com/challenge",
        debug_port=9233,
    )
    assert registry.get(str(orphan_dir)) is not None

    future_now = datetime.now(timezone.utc).timestamp() + 48 * 3600
    removed = browser_profile_recovery.cleanup_orphan_profiles(
        configured_path=str(profile_root),
        browser_channel="chrome",
        ttl=timedelta(hours=24),
        now=future_now,
        process_lister=lambda: [],
        registry=registry,
    )

    assert str(orphan_dir.resolve(strict=False)) in removed
    assert not orphan_dir.exists()
    assert registry.get(str(orphan_dir)) is None


def test_pause_crawl_flow_run_clamps_excessive_timeout_without_overflow() -> None:
    captured_payloads: list[dict[str, Any]] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        captured_payloads.append(json.loads(request.content.decode("utf-8")))
        return httpx.Response(200, json={"status": "ACCEPT"})

    client = httpx.Client(transport=httpx.MockTransport(_handler))
    orchestrator = PrefectOrchestrator(
        api_url="http://prefect.local/api",
        enabled=True,
        http_client=client,
    )
    try:
        paused = orchestrator.pause_crawl_flow_run(
            "flow-run-123",
            timeout_seconds=10**12,
        )
    finally:
        client.close()

    assert paused is True
    assert len(captured_payloads) == 1
    details = captured_payloads[0]["state"]["state_details"]
    pause_timeout = datetime.fromisoformat(details["pause_timeout"])
    assert pause_timeout - datetime.now(timezone.utc) <= timedelta(days=31)
