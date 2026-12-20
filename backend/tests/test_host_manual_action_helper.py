from __future__ import annotations

import threading
from types import SimpleNamespace
from typing import Any, TypeVar, cast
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


_T = TypeVar("_T")


def _record_success(events: list[_T], value: _T) -> bool:
    events.append(value)
    return True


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


def test_port_range_config_validation_and_allocator_range_and_fallback(monkeypatch) -> None:
    from app.config import Settings

    with pytest.raises(ValueError, match="must not overlap"):
        Settings(
            _env_file=None,
            manual_action_cdp_port_range_start=47650,
            manual_action_cdp_port_range_end=47660,
        )
    with pytest.raises(ValueError, match="1024 <= start <= end <= 65535"):
        Settings(
            _env_file=None,
            manual_action_cdp_port_range_start=47900,
            manual_action_cdp_port_range_end=47800,
        )

    import socket

    s1 = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s1.bind(("127.0.0.1", 0))
    busy_port = int(s1.getsockname()[1])
    s1.listen(1)
    s2 = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s2.bind(("127.0.0.1", 0))
    free_port = int(s2.getsockname()[1])
    s2.close()
    try:
        monkeypatch.setattr(helper_module.settings, "manual_action_cdp_port_range_start", busy_port)
        monkeypatch.setattr(helper_module.settings, "manual_action_cdp_port_range_end", busy_port)
        registry = LiveBrowserRegistry()
        allocator = helper_module._PortAllocator()
        # Range exhausted -> falls back to ephemeral port.
        fallback_port, bridge_sock = allocator.reserve(registry, None)
        assert 1024 <= fallback_port <= 65535
        assert fallback_port != busy_port
        assert bridge_sock is None
        allocator.release(fallback_port)

        # Range with available port -> chooses within configured range and avoids duplicates.
        monkeypatch.setattr(helper_module.settings, "manual_action_cdp_port_range_start", free_port)
        monkeypatch.setattr(helper_module.settings, "manual_action_cdp_port_range_end", free_port)
        allocated, _ = allocator.reserve(registry, None)
        assert allocated == free_port
        # Second reservation while pending must not return the same port.
        other, _ = allocator.reserve(registry, None)
        assert other != free_port
        allocator.release(allocated)
        allocator.release(other)
    finally:
        s1.close()


def test_concurrent_open_browser_serializes_same_profile_and_avoids_duplicate_ports(
    monkeypatch,
) -> None:
    import time
    from concurrent.futures import ThreadPoolExecutor

    crawl_job_id = UUID("11111111-1111-1111-1111-111111111111")
    monkeypatch.setattr(
        helper_module.settings,
        "jobsdb_headed_browser_user_data_dir",
        "/tmp/jobsdb-profile",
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
        helper_module,
        "_resolve_browser_executable",
        lambda *_args, **_kwargs: "/usr/bin/chromium",
    )
    launch_count = 0
    launch_lock = threading.Lock()
    launched_ports: list[int] = []
    registry = LiveBrowserRegistry()

    def fake_popen(cmd, **_kwargs):
        nonlocal launch_count
        time.sleep(0.05)
        with launch_lock:
            launch_count += 1
            for token in cmd:
                if token.startswith("--remote-debugging-port="):
                    launched_ports.append(int(token.split("=", 1)[1]))
        return object()

    def _managed_launcher(
        *,
        browser_channel: str,
        browser_profile_path: str,
        blocked_url: str,
        live_browser_registry: LiveBrowserRegistry,
        source_site: str | None = None,
        port_reserver=helper_module.reserve_remote_debugging_port,
        initial_status: str = "live",
    ) -> dict[str, Any]:
        return helper_module.launch_browser_process(
            browser_channel=browser_channel,
            browser_profile_path=browser_profile_path,
            blocked_url=blocked_url,
            source_site=source_site,
            live_browser_registry=live_browser_registry,
            port_reserver=port_reserver,
            process_launcher=cast(Any, fake_popen),
            initial_status=initial_status,
        )

    app = helper_module.build_host_manual_action_helper_app(
        session_factory=cast(Any, lambda: SimpleNamespace(close=lambda: None)),
        browser_launcher=_managed_launcher,
        live_browser_registry=registry,
        session_reachability_probe=lambda session: session.debug_port in launched_ports,
    )
    client = TestClient(app)

    def _open_once(_idx: int):
        return client.post(
            "/manual-actions/open-browser",
            json={"crawl_job_id": str(crawl_job_id)},
        )

    with ThreadPoolExecutor(max_workers=2) as pool:
        responses = list(pool.map(_open_once, range(2)))

    assert all(r.status_code == 200 for r in responses)
    assert launch_count == 1
    assert responses[0].json()["debug_port"] == responses[1].json()["debug_port"]


def test_bridge_failure_marks_slot_unavailable_and_preserves_healthy_partial_workers(
    monkeypatch,
) -> None:
    crawl_job_id = UUID("22222222-2222-2222-2222-222222222222")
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

    class _SelectiveBridge:
        enabled = True
        bind_host = "172.17.0.1"

        def __init__(self, failing_ports: set[int]) -> None:
            self.failing_ports = failing_ports
            self.active_ports: set[int] = set()
            self.failed_ports: dict[str, str] = {}

        def start(self) -> None:
            return None

        def stop(self) -> None:
            return None

        def ensure_port(self, debug_port: int, *, prebound_sock=None) -> tuple[bool, str | None]:
            if prebound_sock is not None:
                prebound_sock.close()
            if debug_port in self.failing_ports:
                msg = f"bind failed on {debug_port}"
                self.failed_ports[str(debug_port)] = msg
                self.active_ports.discard(debug_port)
                return False, msg
            self.active_ports.add(debug_port)
            self.failed_ports.pop(str(debug_port), None)
            return True, None

        def remove_port(self, debug_port: int) -> None:
            self.active_ports.discard(debug_port)
            self.failed_ports.pop(str(debug_port), None)

        def sync_ports(self, live_ports, *, keep_ports=()) -> dict[str, Any]:
            desired = set(live_ports) | set(keep_ports)
            self.active_ports &= desired
            self.failed_ports = {
                k: v for k, v in self.failed_ports.items() if int(k) in desired
            }
            for port in desired:
                self.ensure_port(port)
            return self.status()

        def is_port_bridged(self, debug_port: int) -> bool:
            return debug_port in self.active_ports

        def port_error(self, debug_port: int) -> str | None:
            return self.failed_ports.get(str(debug_port))

        def status(self) -> dict[str, Any]:
            return {
                "enabled": True,
                "bind_host": self.bind_host,
                "allowed_cidrs": ["172.16.0.0/12"],
                "active_ports": sorted(self.active_ports),
                "failed_ports": dict(self.failed_ports),
            }

    # Case 1: Single worker bridge fails -> ready_workers=0, available=False, cdp_bridge_unavailable.
    reg1 = LiveBrowserRegistry()
    reg1.register(
        browser_channel="chromium",
        browser_profile_path="/tmp/jobsdb-profile",
        blocked_url="https://hk.jobsdb.com/",
        debug_port=47810,
        status="live",
    )
    bridge1 = _SelectiveBridge({47810})
    app1 = helper_module.build_host_manual_action_helper_app(
        session_factory=cast(Any, lambda: SimpleNamespace(close=lambda: None)),
        live_browser_registry=reg1,
        session_reachability_probe=lambda _s: True,
        cdp_bridge=cast(Any, bridge1),
    )
    reuse1 = TestClient(app1).post(
        "/manual-actions/reuse-status",
        json={"crawl_job_id": str(crawl_job_id)},
    )
    assert reuse1.status_code == 200
    body1 = reuse1.json()
    assert body1["available"] is False
    assert body1["reason"] == "cdp_bridge_unavailable"
    assert body1["ready_workers"] == 0
    assert "bind failed on 47810" in body1["bridge_error"]
    stored_session = reg1.get("/tmp/jobsdb-profile")
    assert stored_session is not None and stored_session.status == "stale"

    # Case 2: Multi-worker partial failure preserves healthy slot.
    reg2 = LiveBrowserRegistry()
    reg2.register(
        browser_channel="chromium",
        browser_profile_path="/tmp/jobsdb-profile",
        blocked_url="https://hk.jobsdb.com/",
        debug_port=47811,
        status="live",
    )
    reg2.register(
        browser_channel="chromium",
        browser_profile_path="/tmp/jobsdb-profile-w2",
        blocked_url="https://hk.jobsdb.com/",
        debug_port=47812,
        status="live",
    )
    bridge2 = _SelectiveBridge({47811})
    app2 = helper_module.build_host_manual_action_helper_app(
        session_factory=cast(Any, lambda: SimpleNamespace(close=lambda: None)),
        live_browser_registry=reg2,
        session_reachability_probe=lambda _s: True,
        cdp_bridge=cast(Any, bridge2),
    )
    open2 = TestClient(app2).post(
        "/manual-actions/open-browser",
        json={"crawl_job_id": str(crawl_job_id), "worker_count": 2},
    )
    assert open2.status_code == 200
    body2 = open2.json()
    assert body2["ready_workers"] == 1
    assert body2["requested_workers"] == 2
    assert body2["debug_port"] == 47812
    assert body2["bridge_ready"] is True
    assert "bind failed on 47811" in body2["bridge_error"]
    stored_session = reg2.get("/tmp/jobsdb-profile")
    assert stored_session is not None and stored_session.status == "stale"
    stored_session = reg2.get("/tmp/jobsdb-profile-w2")
    assert stored_session is not None and stored_session.status == "live"


def test_health_is_fast_and_coalesced_across_10_slow_sessions() -> None:
    import time

    registry = LiveBrowserRegistry()
    for i in range(10):
        registry.register(
            browser_channel="chromium",
            browser_profile_path=f"/tmp/slow-profile-{i}",
            blocked_url="https://hk.jobsdb.com/",
            debug_port=47820 + i,
            status="live",
        )

    def slow_probe(_session) -> bool:
        time.sleep(1.5)
        return True

    app = helper_module.build_host_manual_action_helper_app(
        live_browser_registry=registry,
        session_reachability_probe=slow_probe,
    )
    client = TestClient(app)
    start = time.monotonic()
    resp = client.get("/health")
    elapsed = time.monotonic() - start
    assert resp.status_code == 200
    assert elapsed < 1.2
    payload = resp.json()
    assert payload["status"] == "ok"
    assert payload["total_sessions"] == 10
    assert "checked_at" in payload
    assert payload["cdp_bridge_enabled"] is False
    assert payload["cdp_bridge_active_ports"] == []
    assert payload["cdp_bridge_errors"] == {}
    app.state.reconciler.stop()


def test_helper_server_bridges_existing_live_ports_and_rolls_back_on_uvicorn_failure(
    monkeypatch,
) -> None:
    import socket

    from app.manual_actions.cdp_bridge import LoopbackCdpBridgeManager, parse_allowed_bridge_cidrs

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        live_port = int(s.getsockname()[1])

    registry = LiveBrowserRegistry()
    registry.register(
        browser_channel="chromium",
        browser_profile_path="/tmp/preexisting-live",
        blocked_url="https://hk.jobsdb.com/",
        debug_port=live_port,
        status="live",
    )
    bridge = LoopbackCdpBridgeManager(
        bind_host="127.0.0.1",
        allowed_cidrs=parse_allowed_bridge_cidrs("127.0.0.0/8", allow_loopback=True),
        allow_loopback_bind=True,
    )

    # Occupy helper port so uvicorn fails to bind.
    blocker = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    blocker.bind(("127.0.0.1", 0))
    blocker.listen(1)
    helper_port = int(blocker.getsockname()[1])
    seen_bridged_before_fail: list[bool] = []

    orig_sync = bridge.sync_ports

    def spy_sync(ports, *, keep_ports=()):
        res = orig_sync(ports, keep_ports=keep_ports)
        seen_bridged_before_fail.append(bridge.is_port_bridged(live_port))
        return res

    monkeypatch.setattr(bridge, "sync_ports", spy_sync)
    try:
        server = helper_module.HostManualActionHelperServer(
            host="127.0.0.1",
            port=helper_port,
            live_browser_registry=registry,
            session_reachability_probe=lambda _s: True,
            cdp_bridge=bridge,
        )
        with pytest.raises(RuntimeError, match="failed to start"):
            server.start()
        assert seen_bridged_before_fail == [True]
        # Rollback stopped the bridge cleanly.
        assert bridge.is_port_bridged(live_port) is False
        assert bridge.status()["active_ports"] == []
    finally:
        blocker.close()


def test_periodic_reconciler_tears_down_externally_closed_browser_listener() -> None:
    import socket
    import time

    from app.manual_actions.cdp_bridge import LoopbackCdpBridgeManager, parse_allowed_bridge_cidrs

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        live_port = int(s.getsockname()[1])

    registry = LiveBrowserRegistry()
    registry.register(
        browser_channel="chromium",
        browser_profile_path="/tmp/external-close-profile",
        blocked_url="https://hk.jobsdb.com/",
        debug_port=live_port,
        status="live",
    )
    bridge = LoopbackCdpBridgeManager(
        bind_host="127.0.0.1",
        allowed_cidrs=parse_allowed_bridge_cidrs("127.0.0.0/8", allow_loopback=True),
        allow_loopback_bind=True,
    )
    browser_alive = {"value": True}
    reconciler = helper_module._SessionReconciler(
        registry=registry,
        cdp_bridge=bridge,
        reachability_probe=lambda _s: browser_alive["value"],
        interval_seconds=0.5,
    )
    try:
        bridge.start()
        reconciler.refresh_sync()
        assert bridge.is_port_bridged(live_port) is True
        reconciler.start_periodic()

        browser_alive["value"] = False
        deadline = time.monotonic() + 2.5
        while time.monotonic() < deadline and bridge.is_port_bridged(live_port):
            time.sleep(0.05)

        assert bridge.is_port_bridged(live_port) is False
        stored_session = registry.get("/tmp/external-close-profile")
        assert stored_session is not None and stored_session.status == "stale"
    finally:
        reconciler.stop()
        bridge.stop()


def test_concurrent_distinct_profiles_allocate_distinct_ports_in_range(monkeypatch) -> None:
    from concurrent.futures import ThreadPoolExecutor

    job_a = UUID("33333333-3333-3333-3333-333333333333")
    job_b = UUID("44444444-4444-4444-4444-444444444444")
    monkeypatch.setattr(
        helper_module.settings,
        "jobsdb_headed_browser_user_data_dir",
        "/tmp/jobsdb-profile",
    )
    monkeypatch.setattr(
        helper_module.settings,
        "manual_action_cdp_port_range_start",
        47800,
    )
    monkeypatch.setattr(
        helper_module.settings,
        "manual_action_cdp_port_range_end",
        47899,
    )
    monkeypatch.setattr(
        helper_module,
        "_resolve_browser_executable",
        lambda *_args, **_kwargs: "/usr/bin/chromium",
    )

    def _fake_load(_db, *, crawl_job_id, **_kwargs):
        profile = "/tmp/jobsdb-profile" if crawl_job_id == job_a else "/tmp/jobsdb-profile-w2"
        return {
            "blocked_url": "https://hk.jobsdb.com/",
            "browser_channel": "chromium",
            "source_site": "jobsdb",
            "browser_profile_path": profile,
        }

    monkeypatch.setattr(helper_module, "_load_manual_action_payload", _fake_load)
    barrier = threading.Barrier(2, timeout=3.0)
    launched_ports: list[int] = []
    launch_lock = threading.Lock()
    registry = LiveBrowserRegistry()

    def _fake_popen(cmd, **_kwargs):
        port = next(
            int(tok.split("=", 1)[1])
            for tok in cmd
            if tok.startswith("--remote-debugging-port=")
        )
        with launch_lock:
            launched_ports.append(port)
        barrier.wait()
        return object()

    def _managed_launcher(
        *,
        browser_channel: str,
        browser_profile_path: str,
        blocked_url: str,
        live_browser_registry: LiveBrowserRegistry,
        source_site: str | None = None,
        port_reserver=helper_module.reserve_remote_debugging_port,
        initial_status: str = "live",
    ) -> dict[str, Any]:
        return helper_module.launch_browser_process(
            browser_channel=browser_channel,
            browser_profile_path=browser_profile_path,
            blocked_url=blocked_url,
            source_site=source_site,
            live_browser_registry=live_browser_registry,
            port_reserver=port_reserver,
            process_launcher=cast(Any, _fake_popen),
            initial_status=initial_status,
        )

    app = helper_module.build_host_manual_action_helper_app(
        session_factory=cast(Any, lambda: SimpleNamespace(close=lambda: None)),
        browser_launcher=_managed_launcher,
        live_browser_registry=registry,
        session_reachability_probe=lambda session: session.debug_port in launched_ports,
    )
    client = TestClient(app)

    with ThreadPoolExecutor(max_workers=2) as pool:
        resp_a, resp_b = list(
            pool.map(
                lambda cid: client.post(
                    "/manual-actions/open-browser",
                    json={"crawl_job_id": str(cid)},
                ),
                (job_a, job_b),
            )
        )

    assert resp_a.status_code == 200
    assert resp_b.status_code == 200
    port_a = resp_a.json()["debug_port"]
    port_b = resp_b.json()["debug_port"]
    assert port_a != port_b
    assert 47800 <= port_a <= 47899
    assert 47800 <= port_b <= 47899


def test_profile_removed_before_touch_live_tears_down_bridge_and_returns_stale(
    monkeypatch,
) -> None:
    crawl_job_id = UUID("55555555-5555-5555-5555-555555555555")
    monkeypatch.setattr(
        helper_module.settings,
        "jobsdb_headed_browser_user_data_dir",
        "/tmp/jobsdb-profile",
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

    removed_ports: list[int] = []

    class _TrackingBridge:
        enabled = True
        bind_host = "172.17.0.1"

        def ensure_port(self, debug_port: int, *, prebound_sock=None) -> tuple[bool, str | None]:
            if prebound_sock is not None:
                prebound_sock.close()
            return True, None

        def remove_port(self, debug_port: int) -> None:
            removed_ports.append(debug_port)

        def sync_ports(self, _live_ports, *, keep_ports=()) -> dict[str, Any]:
            return self.status()

        def status(self) -> dict[str, Any]:
            return {
                "enabled": True,
                "bind_host": self.bind_host,
                "allowed_cidrs": ["172.16.0.0/12"],
                "active_ports": [],
                "failed_ports": {},
            }

    registry = LiveBrowserRegistry()

    def _fake_launcher(
        *,
        browser_channel: str,
        browser_profile_path: str,
        blocked_url: str,
        live_browser_registry: LiveBrowserRegistry,
        initial_status: str = "starting",
    ) -> dict[str, Any]:
        return live_browser_registry.register(
            browser_channel=browser_channel,
            browser_profile_path=browser_profile_path,
            blocked_url=blocked_url,
            debug_port=47855,
            status=initial_status,
        ).to_dict()

    def _probe_then_delete(session) -> bool:
        if session.debug_port == 47855:
            # Remove concurrently right after readiness probe succeeds? Remove inside touch hook.
            return True
        return False

    orig_touch = registry.touch

    def _touch_missing(profile_path: str, *, status: str = "live"):
        if status == "live":
            registry.remove(profile_path)
            return None
        return orig_touch(profile_path, status=status)

    monkeypatch.setattr(registry, "touch", _touch_missing)

    app = helper_module.build_host_manual_action_helper_app(
        session_factory=cast(Any, lambda: SimpleNamespace(close=lambda: None)),
        browser_launcher=_fake_launcher,
        live_browser_registry=registry,
        session_reachability_probe=_probe_then_delete,
        cdp_bridge=cast(Any, _TrackingBridge()),
    )
    resp = TestClient(app).post(
        "/manual-actions/open-browser",
        json={"crawl_job_id": str(crawl_job_id)},
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "stale"
    assert body["bridge_ready"] is False
    assert body["ready_workers"] == 0
    assert removed_ports == [47855]


def test_linkedin_social_ignores_stale_alias_and_reports_aliased_bridge_failure(
    monkeypatch,
    tmp_path: Path,
) -> None:
    social_dir = tmp_path / "runtime" / "manual_actions" / "linkedin-social-browser-profile"
    social_dir.mkdir(parents=True)
    alias_path = "/app/runtime/manual_actions/linkedin-social-browser-profile"
    monkeypatch.setattr(
        helper_module.settings,
        "linkedin_social_browser_user_data_dir",
        str(social_dir),
    )
    monkeypatch.setattr(
        helper_module.settings,
        "linkedin_social_browser_channel",
        "chromium",
    )

    class _FailBridge:
        enabled = True
        bind_host = "172.17.0.1"

        def __init__(self) -> None:
            self.ensured_ports: list[int] = []

        def ensure_port(self, debug_port: int, *, prebound_sock=None) -> tuple[bool, str | None]:
            if prebound_sock is not None:
                prebound_sock.close()
            self.ensured_ports.append(debug_port)
            return False, f"bridge down for {debug_port}"

        def remove_port(self, _debug_port: int) -> None:
            return None

        def sync_ports(self, _live_ports, *, keep_ports=()) -> dict[str, Any]:
            return self.status()

        def status(self) -> dict[str, Any]:
            return {
                "enabled": True,
                "bind_host": self.bind_host,
                "allowed_cidrs": ["172.16.0.0/12"],
                "active_ports": [],
                "failed_ports": {},
            }

    # Case 1: Stale alias must NOT be reused/probed/bridged on open-browser.
    reg_stale = LiveBrowserRegistry()
    reg_stale.register(
        browser_channel="chromium",
        browser_profile_path=alias_path,
        blocked_url="https://www.linkedin.com/feed/",
        debug_port=47861,
        status="stale",
    )
    launched: list[str] = []
    probed: list[int] = []
    bridge1 = _FailBridge()

    def _launch_fresh(**kwargs):
        launched.append(kwargs["browser_profile_path"])
        return {
            "browser_channel": kwargs["browser_channel"],
            "browser_profile_path": kwargs["browser_profile_path"],
            "blocked_url": kwargs["blocked_url"],
            "debug_port": 47862,
            "status": "starting",
        }

    app1 = helper_module.build_host_manual_action_helper_app(
        browser_launcher=_launch_fresh,
        live_browser_registry=reg_stale,
        session_reachability_probe=lambda s: _record_success(probed, s.debug_port),
        cdp_bridge=cast(Any, bridge1),
    )
    monkeypatch.setattr(
        helper_module,
        "_wait_for_live_browser_session_ready",
        lambda **_kwargs: None,
    )
    resp1 = TestClient(app1).post("/manual-actions/linkedin-social/open-browser")
    assert resp1.status_code == 200
    assert 47861 not in probed
    assert 47861 not in bridge1.ensured_ports
    assert launched == [str(social_dir)]

    # Case 2: Aliased live session bridge failure is surfaced on GET status.
    reg_live = LiveBrowserRegistry()
    reg_live.register(
        browser_channel="chromium",
        browser_profile_path=alias_path,
        blocked_url="https://www.linkedin.com/feed/",
        debug_port=47863,
        status="live",
    )
    bridge2 = _FailBridge()
    monkeypatch.setattr(
        "app.leads.cdp_session._fetch_cdp_json",
        lambda url, **_kwargs: (
            {"Browser": "Chrome/130"}
            if url.endswith("/json/version")
            else [{"type": "page", "url": "https://www.linkedin.com/feed/", "title": "Feed"}]
        ),
    )
    app2 = helper_module.build_host_manual_action_helper_app(
        live_browser_registry=reg_live,
        cdp_bridge=cast(Any, bridge2),
    )
    resp2 = TestClient(app2).get("/manual-actions/linkedin-social/status")
    assert resp2.status_code == 200
    body2 = resp2.json()
    assert body2["available"] is False
    assert body2["ready_for_capture"] is False
    assert body2["bridge_ready"] is False
    assert "bridge down for 47863" in body2["bridge_error"]
    stored_session = reg_live.get(alias_path)
    assert stored_session is not None and stored_session.status == "stale"


def test_extra_cors_origins_rejects_wildcard_and_malformed_entries(monkeypatch) -> None:
    monkeypatch.setattr(helper_module.settings, "cors_origins", "https://nas.tailnet.ts.net")
    monkeypatch.setattr(
        helper_module.settings,
        "manual_action_helper_extra_cors_origins",
        "*, not-a-url, ftp://bad.example.test, http://127.0.0.1:8080/path, http://127.0.0.1:8080, https://user:pass@example.test",
    )
    origins = helper_module._resolve_cors_origins()
    assert origins == ["https://nas.tailnet.ts.net", "http://127.0.0.1:8080"]


def test_matching_profile_process_pids_matches_across_chromium_family_channels() -> None:
    processes = [
        {
            "pid": 101,
            "name": "chrome",
            "command_line": "/usr/bin/google-chrome --user-data-dir=/tmp/jobsdb-profile",
        },
        {
            "pid": 102,
            "name": "chromium",
            "command_line": "/usr/bin/chromium --user-data-dir=/tmp/jobsdb-profile",
        },
        {
            "pid": 103,
            "name": "msedge",
            "command_line": "msedge --user-data-dir=/tmp/jobsdb-profile",
        },
        {
            "pid": 104,
            "name": "chrome",
            "command_line": "/usr/bin/google-chrome --user-data-dir=/tmp/other-profile",
        },
        {
            "pid": 105,
            "name": "python3",
            "command_line": "python3 helper.py --user-data-dir=/tmp/jobsdb-profile",
        },
    ]

    assert _matching_profile_process_pids(
        browser_channel="msedge",
        browser_profile_path="/tmp/jobsdb-profile",
        processes=processes,
    ) == [101, 102, 103]
    assert _matching_profile_process_pids(
        browser_channel="chrome",
        browser_profile_path="/tmp/jobsdb-profile",
        processes=processes,
    ) == [101, 102, 103]
    assert _matching_profile_process_pids(
        browser_channel="",
        browser_profile_path="/tmp/jobsdb-profile",
        processes=processes,
    ) == [101, 102, 103]


@pytest.mark.parametrize(
    ("command_input", "expected"),
    [
        ("/usr/bin/google-chrome --remote-debugging-port=34883", 34883),
        ('"/usr/bin/google-chrome" "--remote-debugging-port=34883"', 34883),
        ('/usr/bin/google-chrome --remote-debugging-port="34883"', 34883),
        (["/usr/bin/google-chrome", "--remote-debugging-port", "34883"], 34883),
        (["/usr/bin/google-chrome", "--remote-debugging-port=34883"], 34883),
        ("/usr/bin/google-chrome --remote-debugging-port 34883", 34883),
        ("/usr/bin/google-chrome --remote-debugging-port=0", None),
        ("/usr/bin/google-chrome --remote-debugging-port=65536", None),
        ("/usr/bin/google-chrome --remote-debugging-port=-1", None),
        ("/usr/bin/google-chrome --remote-debugging-port=abc", None),
        ("/usr/bin/google-chrome --user-data-dir=/tmp/jobsdb-profile", None),
    ],
)
def test_extract_remote_debugging_port_argument_parses_and_validates_ports(
    command_input: str | list[str],
    expected: int | None,
) -> None:
    assert helper_module._extract_remote_debugging_port_argument(command_input) == expected


def test_discover_running_profile_browser_prefers_main_process_with_valid_port() -> None:
    profile = "/tmp/jobsdb-profile"
    assert helper_module._discover_running_profile_browser(
        "msedge",
        profile,
        processes=[
            {
                "pid": 200,
                "name": "chrome",
                "cmdline": [
                    "/usr/bin/google-chrome",
                    "--type=renderer",
                    f"--user-data-dir={profile}",
                    "--remote-debugging-port=34881",
                ],
            },
            {
                "pid": 201,
                "name": "chrome",
                "cmdline": [
                    "/usr/bin/google-chrome",
                    f"--user-data-dir={profile}",
                    "--remote-debugging-port=34883",
                ],
            },
        ],
    ) == (201, 34883)

    assert helper_module._discover_running_profile_browser(
        "msedge",
        profile,
        processes=[
            {
                "pid": 202,
                "name": "chrome",
                "cmdline": [
                    "/usr/bin/google-chrome",
                    "--type=utility",
                    f"--user-data-dir={profile}",
                    "--remote-debugging-port=34885",
                ],
            }
        ],
    ) == (202, 34885)

    assert helper_module._discover_running_profile_browser(
        "msedge",
        profile,
        processes=[
            {
                "pid": 203,
                "name": "chrome",
                "cmdline": [
                    "/usr/bin/google-chrome",
                    "--type=renderer",
                    f"--user-data-dir={profile}",
                ],
            },
            {
                "pid": 204,
                "name": "chrome",
                "cmdline": [
                    "/usr/bin/google-chrome",
                    f"--user-data-dir={profile}",
                ],
            },
        ],
    ) == (204, None)

    assert (
        helper_module._discover_running_profile_browser(
            "msedge",
            profile,
            processes=[
                {
                    "pid": 205,
                    "name": "chrome",
                    "cmdline": [
                        "/usr/bin/google-chrome",
                        "--user-data-dir=/tmp/other-profile",
                        "--remote-debugging-port=34889",
                    ],
                }
            ],
        )
        is None
    )


def test_close_profile_windows_with_msedge_channel_closes_linux_chrome_and_removes_registry(
    monkeypatch,
    tmp_path: Path,
) -> None:
    profile_path = tmp_path / "jobsdb-profile"
    profile_path.mkdir()
    crawl_job_id = UUID("66666666-6666-6666-6666-666666666666")
    monkeypatch.setattr(
        helper_module.settings,
        "jobsdb_headed_browser_user_data_dir",
        str(profile_path),
    )
    monkeypatch.setattr(
        helper_module,
        "_load_manual_action_payload",
        lambda *_args, **_kwargs: {
            "blocked_url": "https://hk.jobsdb.com/",
            "browser_channel": "msedge",
            "source_site": "jobsdb",
            "browser_profile_path": str(profile_path),
        },
    )

    registry = LiveBrowserRegistry()
    registry.register(
        browser_channel="chrome",
        browser_profile_path=str(profile_path),
        blocked_url="https://hk.jobsdb.com/",
        debug_port=34883,
        status="live",
    )
    killed_pids: list[int] = []
    running = [
        {
            "pid": 9001,
            "name": "chrome",
            "cmdline": [
                "/usr/bin/google-chrome",
                f"--user-data-dir={profile_path}",
                "--remote-debugging-port=34883",
            ],
        },
        {
            "pid": 9002,
            "name": "chrome",
            "cmdline": [
                "/usr/bin/google-chrome",
                "--user-data-dir=/tmp/unrelated-profile",
            ],
        },
    ]

    def fake_killer(pid: int) -> bool:
        killed_pids.append(pid)
        running[:] = [proc for proc in running if proc["pid"] != pid]
        return True

    app = helper_module.build_host_manual_action_helper_app(
        session_factory=cast(Any, lambda: SimpleNamespace(close=lambda: None)),
        process_lister=lambda: list(running),
        process_killer=fake_killer,
        live_browser_registry=registry,
    )
    response = TestClient(app).post(
        "/manual-actions/close-profile-windows",
        json={"crawl_job_id": str(crawl_job_id)},
    )

    assert response.status_code == 200
    assert response.json() == {"matched_processes": 1, "closed_processes": 1}
    assert killed_pids == [9001]
    assert registry.get(str(profile_path)) is None


def test_open_browser_adopts_reachable_running_chrome_without_launching_and_bridges_port(
    monkeypatch,
    tmp_path: Path,
) -> None:
    profile_path = tmp_path / "jobsdb-profile"
    profile_path.mkdir()
    crawl_job_id = UUID("77777777-7777-7777-7777-777777777777")
    monkeypatch.setattr(
        helper_module.settings,
        "jobsdb_headed_browser_user_data_dir",
        str(profile_path),
    )
    monkeypatch.setattr(
        helper_module,
        "_load_manual_action_payload",
        lambda *_args, **_kwargs: {
            "blocked_url": "https://hk.jobsdb.com/job/999",
            "browser_channel": "msedge",
            "source_site": "jobsdb",
            "browser_profile_path": str(profile_path),
        },
    )

    opened_urls: list[tuple[int, str]] = []
    monkeypatch.setattr(
        helper_module,
        "_open_url_in_live_browser_session",
        lambda session, url: _record_success(opened_urls, (int(session.debug_port), url)),
    )

    allocator = helper_module._PortAllocator()
    pending_during_bridge: list[set[int]] = []
    ensured_ports: list[int] = []

    class _TrackingBridge:
        enabled = True
        bind_host = "172.17.0.1"

        def ensure_port(self, debug_port: int, *, prebound_sock=None) -> tuple[bool, str | None]:
            if prebound_sock is not None:
                prebound_sock.close()
            ensured_ports.append(debug_port)
            pending_during_bridge.append(allocator.pending_ports_snapshot())
            return True, None

        def remove_port(self, _debug_port: int) -> None:
            return None

        def sync_ports(self, _live_ports, *, keep_ports=()) -> dict[str, Any]:
            return self.status()

        def status(self) -> dict[str, Any]:
            return {
                "enabled": True,
                "bind_host": self.bind_host,
                "allowed_cidrs": ["172.16.0.0/12"],
                "active_ports": sorted(ensured_ports),
                "failed_ports": {},
            }

    registry = LiveBrowserRegistry()
    registry.register(
        browser_channel="msedge",
        browser_profile_path=str(profile_path),
        blocked_url="https://hk.jobsdb.com/old",
        debug_port=34800,
        status="stale",
    )

    def forbid_launch(**_kwargs):
        pytest.fail("browser_launcher must not be called when adopting a reachable browser")

    app = helper_module.build_host_manual_action_helper_app(
        session_factory=cast(Any, lambda: SimpleNamespace(close=lambda: None)),
        browser_launcher=forbid_launch,
        process_lister=lambda: [
            {
                "pid": 4321,
                "name": "chrome",
                "cmdline": [
                    "/usr/bin/google-chrome",
                    f"--user-data-dir={profile_path}",
                    "--remote-debugging-port=34883",
                ],
            }
        ],
        live_browser_registry=registry,
        session_reachability_probe=lambda s: int(s.debug_port) == 34883,
        cdp_bridge=cast(Any, _TrackingBridge()),
        port_allocator=allocator,
    )

    response = TestClient(app).post(
        "/manual-actions/open-browser",
        json={"crawl_job_id": str(crawl_job_id)},
    )

    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "live"
    assert body["debug_port"] == 34883
    assert body["ready_workers"] == 1
    assert body["bridge_ready"] is True
    assert body["bridge_error"] is None
    assert ensured_ports == [34883]
    assert pending_during_bridge == [{34883}]
    assert allocator.pending_ports_snapshot() == set()
    assert opened_urls == [(34883, "https://hk.jobsdb.com/job/999")]
    persisted = registry.get(str(profile_path))
    assert persisted is not None
    assert persisted.status == "live"
    assert persisted.debug_port == 34883


@pytest.mark.parametrize(
    ("cmdline_tail", "probe_result"),
    [
        ([], False),
        (["--remote-debugging-port=34883"], False),
    ],
)
def test_open_browser_rejects_running_profile_without_reachable_debug_port_with_409(
    monkeypatch,
    tmp_path: Path,
    cmdline_tail: list[str],
    probe_result: bool,
) -> None:
    profile_path = tmp_path / "jobsdb-profile"
    profile_path.mkdir()
    crawl_job_id = UUID("88888888-8888-8888-8888-888888888888")
    monkeypatch.setattr(
        helper_module.settings,
        "jobsdb_headed_browser_user_data_dir",
        str(profile_path),
    )
    monkeypatch.setattr(
        helper_module,
        "_load_manual_action_payload",
        lambda *_args, **_kwargs: {
            "blocked_url": "https://hk.jobsdb.com/",
            "browser_channel": "msedge",
            "source_site": "jobsdb",
            "browser_profile_path": str(profile_path),
        },
    )

    def forbid_launch(**_kwargs):
        pytest.fail("browser_launcher must not be called when profile is already locked")

    app = helper_module.build_host_manual_action_helper_app(
        session_factory=cast(Any, lambda: SimpleNamespace(close=lambda: None)),
        browser_launcher=forbid_launch,
        process_lister=lambda: [
            {
                "pid": 5678,
                "name": "chrome",
                "cmdline": ["/usr/bin/google-chrome", f"--user-data-dir={profile_path}", *cmdline_tail],
            }
        ],
        live_browser_registry=LiveBrowserRegistry(),
        session_reachability_probe=lambda _s: probe_result,
    )

    response = TestClient(app).post(
        "/manual-actions/open-browser",
        json={"crawl_job_id": str(crawl_job_id)},
    )

    assert response.status_code == 409
    detail = response.json()["detail"]
    assert "5678" in detail
    assert "Close Browser Windows" in detail


def test_open_browser_adoption_handles_port_conflict_and_bridge_failure(
    monkeypatch,
    tmp_path: Path,
) -> None:
    profile_path = tmp_path / "jobsdb-profile"
    profile_path.mkdir()
    crawl_job_id = UUID("99999999-9999-9999-9999-999999999999")
    monkeypatch.setattr(
        helper_module.settings,
        "jobsdb_headed_browser_user_data_dir",
        str(profile_path),
    )
    monkeypatch.setattr(
        helper_module,
        "_load_manual_action_payload",
        lambda *_args, **_kwargs: {
            "blocked_url": "https://hk.jobsdb.com/job/777",
            "browser_channel": "msedge",
            "source_site": "jobsdb",
            "browser_profile_path": str(profile_path),
        },
    )
    opened_urls: list[tuple[int, str]] = []
    monkeypatch.setattr(
        helper_module,
        "_open_url_in_live_browser_session",
        lambda session, url: _record_success(opened_urls, (int(session.debug_port), url)),
    )

    def forbid_launch(**_kwargs):
        pytest.fail("browser_launcher must not be called on adoption conflict or bridge failure")

    # Case 1: Port 34883 already owned by another live profile -> HTTP 409.
    reg_conflict = LiveBrowserRegistry()
    reg_conflict.register(
        browser_channel="chrome",
        browser_profile_path=str(tmp_path / "other-profile"),
        blocked_url="https://hk.jobsdb.com/",
        debug_port=34883,
        status="live",
    )
    app_conflict = helper_module.build_host_manual_action_helper_app(
        session_factory=cast(Any, lambda: SimpleNamespace(close=lambda: None)),
        browser_launcher=forbid_launch,
        process_lister=lambda: [
            {
                "pid": 6001,
                "name": "chrome",
                "cmdline": [
                    "/usr/bin/google-chrome",
                    f"--user-data-dir={profile_path}",
                    "--remote-debugging-port=34883",
                ],
            }
        ],
        live_browser_registry=reg_conflict,
        session_reachability_probe=lambda s: int(s.debug_port) == 34883,
    )
    resp_conflict = TestClient(app_conflict).post(
        "/manual-actions/open-browser",
        json={"crawl_job_id": str(crawl_job_id)},
    )
    assert resp_conflict.status_code == 409
    assert opened_urls == []

    # Case 2: Bridge failure marks adopted session stale and returns bridge_ready=False.
    class _FailBridge:
        enabled = True
        bind_host = "172.17.0.1"

        def ensure_port(self, debug_port: int, *, prebound_sock=None) -> tuple[bool, str | None]:
            if prebound_sock is not None:
                prebound_sock.close()
            return False, f"bridge failed on {debug_port}"

        def remove_port(self, _debug_port: int) -> None:
            return None

        def sync_ports(self, _live_ports, *, keep_ports=()) -> dict[str, Any]:
            return self.status()

        def status(self) -> dict[str, Any]:
            return {
                "enabled": True,
                "bind_host": self.bind_host,
                "allowed_cidrs": ["172.16.0.0/12"],
                "active_ports": [],
                "failed_ports": {},
            }

    reg_bridge_fail = LiveBrowserRegistry()
    app_bridge_fail = helper_module.build_host_manual_action_helper_app(
        session_factory=cast(Any, lambda: SimpleNamespace(close=lambda: None)),
        browser_launcher=forbid_launch,
        process_lister=lambda: [
            {
                "pid": 6002,
                "name": "chrome",
                "cmdline": [
                    "/usr/bin/google-chrome",
                    f"--user-data-dir={profile_path}",
                    "--remote-debugging-port=34883",
                ],
            }
        ],
        live_browser_registry=reg_bridge_fail,
        session_reachability_probe=lambda s: int(s.debug_port) == 34883,
        cdp_bridge=cast(Any, _FailBridge()),
    )
    resp_bridge_fail = TestClient(app_bridge_fail).post(
        "/manual-actions/open-browser",
        json={"crawl_job_id": str(crawl_job_id)},
    )
    assert resp_bridge_fail.status_code == 200
    body = resp_bridge_fail.json()
    assert body["status"] == "stale"
    assert body["bridge_ready"] is False
    assert body["ready_workers"] == 0
    assert "bridge failed on 34883" in body["bridge_error"]
    assert opened_urls == []
    stored_session = reg_bridge_fail.get(str(profile_path))
    assert stored_session is not None and stored_session.status == "stale"


def test_linkedin_social_open_browser_adopts_reachable_running_chrome_without_launching(
    monkeypatch,
    tmp_path: Path,
) -> None:
    social_dir = tmp_path / "runtime" / "manual_actions" / "linkedin-social-browser-profile"
    social_dir.mkdir(parents=True)
    monkeypatch.setattr(
        helper_module.settings,
        "linkedin_social_browser_user_data_dir",
        str(social_dir),
    )
    monkeypatch.setattr(
        helper_module.settings,
        "linkedin_social_browser_channel",
        "msedge",
    )
    monkeypatch.setattr(
        "app.leads.cdp_session._fetch_cdp_json",
        lambda url, **_kwargs: (
            {"Browser": "Chrome/130"}
            if url.endswith("/json/version")
            else [{"type": "page", "url": "https://www.linkedin.com/feed/", "title": "Feed"}]
        ),
    )
    opened_urls: list[tuple[int, str]] = []
    monkeypatch.setattr(
        helper_module,
        "_open_url_in_live_browser_session",
        lambda session, url: _record_success(opened_urls, (int(session.debug_port), url)),
    )

    def forbid_launch(**_kwargs):
        pytest.fail("browser_launcher must not be called when adopting running social browser")

    registry = LiveBrowserRegistry()
    app = helper_module.build_host_manual_action_helper_app(
        browser_launcher=forbid_launch,
        process_lister=lambda: [
            {
                "pid": 7001,
                "name": "chrome",
                "cmdline": [
                    "/usr/bin/google-chrome",
                    f"--user-data-dir={social_dir}",
                    "--remote-debugging-port=34884",
                ],
            }
        ],
        live_browser_registry=registry,
        session_reachability_probe=lambda s: int(s.debug_port) == 34884,
    )

    response = TestClient(app).post("/manual-actions/linkedin-social/open-browser")
    assert response.status_code == 200
    body = response.json()
    assert body["available"] is True
    assert body["debug_port"] == 34884
    assert body["bridge_ready"] is True
    assert opened_urls == [(34884, "https://www.linkedin.com/feed/")]
