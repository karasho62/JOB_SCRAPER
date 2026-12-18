from __future__ import annotations

import threading
from types import SimpleNamespace
from typing import Any, cast
from pathlib import Path
from uuid import UUID

from fastapi import HTTPException
from fastapi.testclient import TestClient
import pytest

import app.host_manual_action_helper as helper_module
from app.host_manual_action_helper import (
    _default_browser_executable,
    _matching_profile_process_pids,
    _resolve_host_browser_profile_path,
    launch_browser_process,
)
from app.manual_actions.live_browser_registry import LiveBrowserRegistry
from app.workers.run_manual_action_helper import resolve_host_database_url


def _make_executable(path: Path) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.touch()
    path.chmod(0o755)
    return path


def test_host_helper_translates_docker_database_url(monkeypatch) -> None:
    monkeypatch.delenv("MANUAL_ACTION_HELPER_DATABASE_URL", raising=False)

    assert resolve_host_database_url(
        "postgresql://admin:dev_password@postgres-db:5432/jobsdb"
    ) == "postgresql://admin:dev_password@127.0.0.1:5433/jobsdb"


def test_host_helper_database_override_wins(monkeypatch) -> None:
    override = "postgresql://admin:custom@db.example.test:6543/jobsdb"
    monkeypatch.setenv("MANUAL_ACTION_HELPER_DATABASE_URL", override)

    assert resolve_host_database_url(
        "postgresql://admin:dev_password@postgres-db:5432/jobsdb"
    ) == override


def test_macos_resolves_chromium_app(monkeypatch, tmp_path: Path) -> None:
    monkeypatch.setattr(Path, "home", staticmethod(lambda: tmp_path))
    executable = _make_executable(
        tmp_path
        / "Applications"
        / "Chromium.app"
        / "Contents"
        / "MacOS"
        / "Chromium"
    )

    assert _default_browser_executable("chromium", platform_name="darwin") == str(executable)


def test_container_profile_path_maps_to_bind_mounted_host_profile() -> None:
    resolved = _resolve_host_browser_profile_path(
        "/app/.host_browser_profiles/chromium"
    )

    assert resolved == Path(__file__).resolve().parents[1] / ".host_browser_profiles" / "chromium"


def test_chromium_launch_uses_resolved_executable_and_registers_session(monkeypatch) -> None:
    calls: list[list[str]] = []
    registry = LiveBrowserRegistry()

    monkeypatch.setattr(
        "app.host_manual_action_helper._resolve_browser_executable",
        lambda *_args, **_kwargs: "/Applications/Chromium.app/Contents/MacOS/Chromium",
    )
    monkeypatch.setattr(
        "app.host_manual_action_helper.settings.jobsdb_headed_browser_user_data_dir",
        "/tmp/jobsdb-profile",
    )

    def fake_launcher(command, **_kwargs):
        calls.append(command)
        return object()

    result = launch_browser_process(
        browser_channel="chromium",
        browser_profile_path="/tmp/jobsdb-profile",
        blocked_url="https://hk.jobsdb.com/",
        live_browser_registry=registry,
        port_reserver=lambda: 47801,
        process_launcher=fake_launcher,
    )

    assert calls == [
        [
            "/Applications/Chromium.app/Contents/MacOS/Chromium",
            f"--user-data-dir={Path('/tmp/jobsdb-profile')}",
            "--remote-debugging-address=127.0.0.1",
            "--remote-debugging-port=47801",
            "--no-first-run",
            "--no-default-browser-check",
            "--new-window",
            "https://hk.jobsdb.com/",
        ]
    ]
    assert result["browser_channel"] == "chromium"
    assert result["debug_port"] == 47801


def test_chromium_process_name_matches_profile() -> None:
    assert _matching_profile_process_pids(
        browser_channel="chromium",
        browser_profile_path="/tmp/jobsdb-profile",
        processes=[
            {
                "pid": 42,
                "name": "Chromium",
                "command_line": "Chromium --user-data-dir=/tmp/jobsdb-profile",
            },
            {
                "pid": 43,
                "name": "Google Chrome",
                "command_line": "Google Chrome --user-data-dir=/tmp/other-profile",
            },
        ],
    ) == [42]


def test_open_browser_runs_sync_launcher_outside_async_event_loop(monkeypatch) -> None:
    orig_wait = helper_module._wait_for_live_browser_session_ready
    monkeypatch.setattr(
        helper_module,
        "_wait_for_live_browser_session_ready",
        lambda **kwargs: orig_wait(
            **kwargs,
            timeout_seconds=0.02,
            poll_interval_seconds=0.01,
        ),
    )
    launcher_threads: list[int] = []
    main_thread = threading.get_ident()
    crawl_job_id = UUID("a7abf015-dffc-415a-80b4-aca43114daad")

    class _Repository:
        @staticmethod
        def get_crawl_job_by_id(_db, _crawl_job_id):
            return SimpleNamespace(
                status="manual_action_required",
                source_site="jobsdb",
                request_payload={},
            )

        @staticmethod
        def get_latest_manual_action_event(_db, _crawl_job_id):
            return SimpleNamespace(
                payload={
                    "manual_action": {
                        "source_site": "jobsdb",
                        "stage": "detail_page",
                        "classification": "waf_challenge",
                        "blocked_url": "https://hk.jobsdb.com/job/93444650",
                        "browser_channel": "chromium",
                        "browser_profile_path": "/tmp/jobsdb-profile",
                        "resume_supported": True,
                    }
                }
            )

    class _Session:
        def close(self):
            return None

    def fake_launcher(**kwargs):
        launcher_threads.append(threading.get_ident())
        return {
            "browser_channel": kwargs["browser_channel"],
            "browser_profile_path": kwargs["browser_profile_path"],
            "blocked_url": kwargs["blocked_url"],
            "debug_port": 47825,
            "status": "live",
        }

    registry = LiveBrowserRegistry()
    app = helper_module.build_host_manual_action_helper_app(
        session_factory=cast(Any, lambda: _Session()),
        crawl_job_repository=cast(Any, _Repository()),
        browser_launcher=fake_launcher,
        live_browser_registry=registry,
        session_reachability_probe=lambda _session: False,
    )

    response = TestClient(app).post(
        "/manual-actions/open-browser",
        json={"crawl_job_id": str(crawl_job_id)},
    )

    assert response.status_code == 200
    assert launcher_threads and launcher_threads[0] != main_thread
    assert response.json()["browser_channel"] == "chromium"


@pytest.mark.parametrize("path", [
    r"C:\Users\user\AppData\Local\Google\Chrome\User Data\Default",
    r"C:\Users\user\AppData\Local\Microsoft\Edge\User Data\Profile 3",
    "/Users/user/Library/Application Support/Google/Chrome",
    "/Users/user/Library/Application Support/Microsoft Edge/Default",
    "/home/user/.config/google-chrome/Profile 2",
    "/home/user/.config/microsoft-edge/Default",
    "/home/user/.config/chromium/linkedin-social-browser-profile",
])
def test_reject_os_profile_and_descendants(path):
    assert helper_module._is_default_browser_profile_path(path)
    assert not helper_module._is_default_browser_profile_path("/tmp/runtime/chrome-for-jobs")


def test_existing_parent_and_symlink_cannot_escape_profile_roots(monkeypatch, tmp_path):
    managed = tmp_path / "managed"
    other = tmp_path / "personal"
    managed.mkdir()
    other.mkdir()
    (managed / "link").symlink_to(other, target_is_directory=True)
    monkeypatch.setattr(helper_module, "_allowed_host_browser_profile_roots", lambda: (managed,))
    monkeypatch.setattr(helper_module.settings, "jobsdb_headed_browser_user_data_dir", str(tmp_path / "custom"))
    for path in (other / "profile", managed / "link" / "profile", tmp_path / "unrelated"):
        with pytest.raises(HTTPException) as exc:
            helper_module._require_host_browser_profile_parent(path)
        assert exc.value.status_code == 409
    helper_module._require_host_browser_profile_parent(managed / "ok")
    helper_module._require_host_browser_profile_parent(tmp_path / "custom-w2")


@pytest.mark.parametrize("endpoint", ["open-browser", "capture-screenshot"])
def test_helper_does_not_open_site_during_server_wait(monkeypatch, endpoint):
    def refuse(**kwargs):
        pytest.fail("Loading the blocked URL during a server wait is not allowed")

    monkeypatch.setattr(helper_module, "_load_manual_action_payload", lambda *args, **kwargs: {
        "evidence": {"retry_after_utc": "2999-07-02T00:00:00+00:00"},
        "blocked_url": "https://example.test/jobs",
        "browser_channel": "chromium",
        "source_site": "hkstp",
        "browser_profile_path": "/tmp/qa-profile",
    })
    app = helper_module.build_host_manual_action_helper_app(
        session_factory=lambda: SimpleNamespace(close=lambda: None),
        browser_launcher=refuse, screenshot_capturer=refuse,
    )
    response = TestClient(app).post(
        f"/manual-actions/{endpoint}", json={"crawl_job_id": str(UUID(int=33))},
    )
    assert response.status_code == 409
    assert "Retry after 2999-07-02" in response.json()["detail"]


@pytest.mark.parametrize(
    "bad_url",
    [
        "file:///etc/passwd",
        "javascript:alert(1)",
        "--gpu-launcher=id",
        "https://hk.jobsdb.com/job/1 --headless",
        "ftp://hk.jobsdb.com/file",
        "",
    ],
)
def test_helper_rejects_disallowed_blocked_urls_before_launch_or_cdp(
    monkeypatch, bad_url: str
) -> None:
    monkeypatch.setattr(
        helper_module,
        "_resolve_browser_executable",
        lambda *_args, **_kwargs: "/usr/bin/chromium",
    )
    monkeypatch.setattr(
        helper_module.settings,
        "jobsdb_headed_browser_user_data_dir",
        "/tmp/jobsdb-profile",
    )

    def forbid_launch(*_args, **_kwargs):
        pytest.fail("Process launcher must never be invoked for disallowed blocked_url")

    with pytest.raises(HTTPException) as exc:
        launch_browser_process(
            browser_channel="chromium",
            browser_profile_path="/tmp/jobsdb-profile",
            blocked_url=bad_url,
            live_browser_registry=LiveBrowserRegistry(),
            port_reserver=lambda: 47802,
            process_launcher=forbid_launch,
        )
    assert exc.value.status_code == 409

    assert (
        helper_module._open_url_in_live_browser_session(
            SimpleNamespace(debug_port=47802), bad_url
        )
        is False
    )

    monkeypatch.setattr(
        helper_module,
        "_load_manual_action_payload",
        lambda *_args, **_kwargs: {
            "blocked_url": bad_url,
            "browser_channel": "chromium",
            "source_site": "jobsdb",
            "browser_profile_path": "/tmp/jobsdb-profile",
        },
    )
    app = helper_module.build_host_manual_action_helper_app(
        session_factory=cast(Any, lambda: SimpleNamespace(close=lambda: None)),
        browser_launcher=forbid_launch,
        screenshot_capturer=forbid_launch,
    )
    resp = TestClient(app).post(
        "/manual-actions/open-browser",
        json={"crawl_job_id": str(UUID(int=44))},
    )
    assert resp.status_code == 409


def test_unready_launch_is_marked_stale_in_registry(monkeypatch) -> None:
    registry = LiveBrowserRegistry()
    monkeypatch.setattr(
        helper_module,
        "_wait_for_live_browser_session_ready",
        lambda **_kwargs: None,
    )
    monkeypatch.setattr(
        helper_module,
        "_load_manual_action_payload",
        lambda *_args, **_kwargs: {
            "blocked_url": "https://hk.jobsdb.com/",
            "browser_channel": "chromium",
            "source_site": "jobsdb",
            "browser_profile_path": "/tmp/jobsdb-profile",
        },
    )
    monkeypatch.setattr(
        helper_module.settings,
        "jobsdb_headed_browser_user_data_dir",
        "/tmp/jobsdb-profile",
    )

    def fake_launcher(**kwargs):
        session = registry.register(
            browser_channel=kwargs["browser_channel"],
            browser_profile_path=kwargs["browser_profile_path"],
            blocked_url=kwargs["blocked_url"],
            debug_port=47899,
            status="live",
        )
        return session.to_dict()

    app = helper_module.build_host_manual_action_helper_app(
        session_factory=cast(Any, lambda: SimpleNamespace(close=lambda: None)),
        browser_launcher=fake_launcher,
        live_browser_registry=registry,
        session_reachability_probe=lambda _s: False,
    )
    resp = TestClient(app).post(
        "/manual-actions/open-browser",
        json={"crawl_job_id": str(UUID(int=55))},
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "stale"
    assert body["ready_workers"] == 0
    persisted = registry.get("/tmp/jobsdb-profile")
    assert persisted is not None
    assert persisted.status == "stale"


def test_capture_screenshot_skips_closed_pages_and_closes_temp_page_and_cdp_browser(
    monkeypatch,
) -> None:
    from unittest.mock import MagicMock

    closed_page = MagicMock()
    closed_page.is_closed.return_value = True
    temp_page = MagicMock()
    temp_page.is_closed.return_value = False
    temp_page.screenshot.return_value = b"png-bytes"

    context = SimpleNamespace(pages=[closed_page], new_page=MagicMock(return_value=temp_page))
    cdp_browser = SimpleNamespace(contexts=[context], close=MagicMock())

    fake_playwright = MagicMock()
    fake_playwright.chromium.connect_over_cdp.return_value = cdp_browser
    fake_sync_pw = MagicMock()
    fake_sync_pw.return_value.start.return_value = fake_playwright
    monkeypatch.setattr("playwright.sync_api.sync_playwright", fake_sync_pw)

    registry = LiveBrowserRegistry()
    registry.register(
        browser_channel="chromium",
        browser_profile_path="/tmp/jobsdb-profile",
        blocked_url="https://hk.jobsdb.com/",
        debug_port=47888,
        status="live",
    )

    payload = helper_module.capture_manual_action_screenshot(
        browser_channel="chromium",
        browser_profile_path="/tmp/jobsdb-profile",
        blocked_url="https://hk.jobsdb.com/job/123",
        resume_strategy=helper_module.RESUME_STRATEGY_REUSE_OPEN_BROWSER,
        live_browser_registry=registry,
        session_reachability_probe=lambda _s: True,
    )
    assert payload["content_type"] == "image/png"
    closed_page.goto.assert_not_called()
    temp_page.goto.assert_called_once_with(
        "https://hk.jobsdb.com/job/123", wait_until="domcontentloaded", timeout=30_000
    )
    temp_page.close.assert_called_once()
    cdp_browser.close.assert_called_once()
    fake_playwright.stop.assert_called_once()


def test_list_browser_processes_falls_back_to_ps_when_psutil_incomplete(monkeypatch) -> None:
    import types

    fake_psutil = types.SimpleNamespace(
        AccessDenied=RuntimeError,
        NoSuchProcess=LookupError,
        process_iter=lambda _attrs: [
            SimpleNamespace(
                info={
                    "pid": 100,
                    "name": "Google Chrome",
                    "cmdline": ["Google Chrome", "--user-data-dir=/tmp/personal"],
                }
            ),
            SimpleNamespace(
                info={
                    "pid": 200,
                    "name": "Chromium",
                    "cmdline": [],  # triggers psutil_incomplete=True
                }
            ),
        ],
    )
    monkeypatch.setitem(__import__("sys").modules, "psutil", fake_psutil)
    monkeypatch.setattr(helper_module.os, "name", "posix")

    ps_stdout = (
        "100 Google Chrome S Google Chrome --user-data-dir=/tmp/personal\n"
        "200 Chromium S /usr/bin/chromium --user-data-dir=/tmp/jobsdb-profile\n"
    )
    procs = helper_module._list_browser_processes(
        process_runner=cast(
            Any,
            lambda *_args, **_kwargs: SimpleNamespace(returncode=0, stdout=ps_stdout),
        )
    )
    pids_by_pid = {proc["pid"]: proc for proc in procs}
    assert set(pids_by_pid) == {100, 200}
    assert "--user-data-dir=/tmp/jobsdb-profile" in pids_by_pid[200]["command_line"]


def test_helper_loopback_cdp_probes_bypass_proxy_env(monkeypatch) -> None:
    import json
    import threading
    from http.server import BaseHTTPRequestHandler, HTTPServer

    opened_paths: list[str] = []

    class _Handler(BaseHTTPRequestHandler):
        def do_GET(self):  # noqa: N802
            opened_paths.append(f"GET {self.path}")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps({"webSocketDebuggerUrl": "ws://127.0.0.1/dev"}).encode())

        def do_PUT(self):  # noqa: N802
            opened_paths.append(f"PUT {self.path}")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(b"{}")

        def log_message(self, *_args):
            return None

    server = HTTPServer(("127.0.0.1", 0), _Handler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        monkeypatch.setenv("ALL_PROXY", "socks5h://127.0.0.1:1")
        monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:1")
        monkeypatch.setenv("HTTPS_PROXY", "http://127.0.0.1:1")

        session = SimpleNamespace(debug_port=port)
        assert helper_module.probe_live_browser_session(session) is True
        assert (
            helper_module._open_url_in_live_browser_session(
                session,
                "https://www.linkedin.com/feed/",
            )
            is True
        )
        assert any(path == "GET /json/version" for path in opened_paths)
        assert any(path.startswith("PUT /json/new?") for path in opened_paths)
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)
