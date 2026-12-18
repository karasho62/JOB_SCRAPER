from __future__ import annotations

import builtins
import errno
import json
import logging
import subprocess
import threading
import urllib.error
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID, uuid4

import httpx
import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, event, func, select
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import sessionmaker

import app.host_manual_action_helper as helper_module
from app.config import settings
from app.manual_actions.live_browser_registry import LiveBrowserRegistry
from app.models.offertoday_coverage import (
    OFFERTODAY_COVERAGE_TABLES,
    OfferTodayKeywordMutationLog,
    OfferTodayTaxonomySnapshot,
)
from app.models.scraper_pacing_settings import ScraperPacingSettings
from app.models.source_classification import (
    SOURCE_CLASSIFICATION_TABLES,
    SourceClassification,
)
from app.scraper import browser_profile_recovery
from app.scraper.category_scraper import (
    CategoryListScraper,
    _VerifiedBrowserCDPListingClient,
)
from app.scraper.ctgoodjobs_browser_page_scraper import CTGoodJobsBrowserPageScraper
from app.scraper.manual_action import (
    ManualActionRequiredError,
    RESUME_STRATEGY_FRESH_PROFILE,
    RESUME_STRATEGY_REUSE_OPEN_BROWSER,
    derive_source_browser_profile_path,
    normalize_manual_action_payload,
)
from app.scraper.offertoday_browser_runtime import OfferTodayBrowserRuntime
from app.scraper.proxy_rotation import (
    InMemoryProxyHealthService,
    ProxyLease,
    ProxyPoolApiProvider,
    ProxySelectionPolicy,
    SourceProxyRuntime,
    StaticProxyProvider,
    StickySessionLease,
    get_proxy_policy_summary,
    redact_proxy_url,
)
from app.services.offertoday_keyword_catalog import (
    OFFERTODAY_KEYWORD_CSV_COLUMNS,
    OfferTodayKeywordCatalog,
    OfferTodayKeywordCatalogError,
)
from app.services.offertoday_taxonomy_resolver import OfferTodayTaxonomyResolver
from app.services.scraper_pacing_settings_service import ScraperPacingSettingsService
from app.source_classifications.adapters.offertoday import (
    OfferTodaySourceClassificationAdapter,
)
from app.source_classifications.domain import SourceQueryTarget
from app.sources.ctgoodjobs.parsers import parse_category_page
from app.sources.offertoday.listing.condition_executor import execute_listing_condition
from app.sources.offertoday.listing.models import (
    ListingRetryPolicy,
    ListingRunState,
    ListingStopPolicy,
    OfferTodayListingCondition,
)
from app.services.crawl_cancellation_token import CrawlCancellationRequested
from scripts import ctgoodjobs_standalone_crawl as ct_crawl
from scripts import jobsdb_standalone_crawl as jobsdb_crawl
from scripts import offertoday_standalone_crawl as ot_crawl
from scripts import prepare_headed_crawl_worker_host as host_prep


@compiles(PG_UUID, "sqlite")
def _compile_uuid_for_sqlite(_type, _compiler, **_kwargs):
    return "CHAR(32)"


@pytest.fixture
def sqlite_db():
    engine = create_engine("sqlite:///:memory:")

    @event.listens_for(engine, "connect")
    def enable_foreign_keys(dbapi_connection, _connection_record):
        cursor = dbapi_connection.cursor()
        cursor.execute("PRAGMA foreign_keys=ON")
        cursor.close()

    tables = (
        *SOURCE_CLASSIFICATION_TABLES,
        *OFFERTODAY_COVERAGE_TABLES,
        ScraperPacingSettings.__table__,
    )
    SourceClassification.metadata.create_all(engine, tables=tables)
    db = sessionmaker(bind=engine)()
    try:
        yield db
    finally:
        db.close()
        engine.dispose()


# ---------------------------------------------------------------------------
# 1. Host Manual Action Helper & prepare_headed_crawl_worker_host
# ---------------------------------------------------------------------------


def test_extract_user_data_dir_handles_windows_whole_token_and_posix_quotes() -> None:
    win_whole = (
        r'"C:\Program Files\Microsoft\Edge\Application\msedge.exe" '
        r'"--user-data-dir=C:\Users\First Last\AppData\Local\job_scraper\jobsdb-browser-profile" '
        r"--remote-debugging-port=47800"
    )
    win_value = r'msedge.exe --user-data-dir="C:\Users\First Last\profile" --new-window'
    win_unquoted = r"msedge.exe --user-data-dir=C:\Profiles\jobsdb --new-window"
    posix_single = "Chromium '--user-data-dir=/Users/First Last/jobsdb-browser-profile' --new-window"
    token_list = [
        "Chromium",
        "--user-data-dir=/Users/First Last/jobsdb-browser-profile",
    ]

    assert helper_module._extract_user_data_dir_argument(win_whole) == (
        r"c:\users\first last\appdata\local\job_scraper\jobsdb-browser-profile"
    )
    assert helper_module._extract_user_data_dir_argument(win_value) == (
        r"c:\users\first last\profile"
    )
    assert helper_module._extract_user_data_dir_argument(win_unquoted) == (
        r"c:\profiles\jobsdb"
    )
    assert helper_module._extract_user_data_dir_argument(posix_single) == (
        r"\users\first last\jobsdb-browser-profile"
    )
    assert helper_module._extract_user_data_dir_argument(token_list) == (
        r"\users\first last\jobsdb-browser-profile"
    )


def test_list_browser_processes_windows_guards_and_posix_ps_fallback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(helper_module.os, "name", "nt")

    def raising_runner(*_args, **_kwargs):
        raise OSError("powershell missing")

    assert helper_module._list_browser_processes(process_runner=raising_runner) == []

    def bad_json_runner(*_a, **_k):
        return subprocess.CompletedProcess(
            args=[], returncode=0, stdout="{not-json", stderr=""
        )

    assert helper_module._list_browser_processes(process_runner=bad_json_runner) == []

    def partial_runner(*_a, **_k):
        return subprocess.CompletedProcess(
            args=[],
            returncode=0,
            stdout=json.dumps(
                [
                    {"ProcessId": None, "Name": "msedge.exe", "CommandLine": "ignored"},
                    {
                        "ProcessId": 1234,
                        "Name": "msedge.exe",
                        "CommandLine": '"--user-data-dir=C:\\Users\\First Last\\profile"',
                    },
                ]
            ),
            stderr="",
        )

    rows = helper_module._list_browser_processes(process_runner=partial_runner)
    assert rows == [
        {
            "pid": 1234,
            "name": "msedge.exe",
            "command_line": '"--user-data-dir=C:\\Users\\First Last\\profile"',
        }
    ]

    # POSIX fallback when psutil is absent
    monkeypatch.setattr(helper_module.os, "name", "posix")
    real_import = builtins.__import__

    def block_psutil(name, *args, **kwargs):
        if name == "psutil":
            raise ImportError("no psutil")
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", block_psutil)
    ps_stdout = "\n".join(
        [
            " 101 python3 S python3 -m app.main",
            " 202 chromium S /usr/bin/chromium --user-data-dir='/tmp/My Profile' --new-window",
            " 303 chrome Z /usr/bin/chrome --user-data-dir=/tmp/zombie",
        ]
    )
    def ps_runner(*_a, **_k):
        return subprocess.CompletedProcess(
            args=[], returncode=0, stdout=ps_stdout, stderr=""
        )

    posix_rows = helper_module._list_browser_processes(process_runner=ps_runner)
    assert len(posix_rows) == 1
    assert posix_rows[0]["pid"] == 202
    assert helper_module._extract_user_data_dir_argument(posix_rows[0]["cmdline"]) == (
        r"\tmp\my profile"
    )


def test_resolve_browser_executable_windows_chromium_fallback_and_offertoday_override(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    monkeypatch.setattr(helper_module, "_playwright_chromium_executable", lambda: None)

    def fake_default(channel: str, *, platform_name: str | None = None):
        if channel == "msedge" and platform_name == "win32":
            return r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe"
        return None

    monkeypatch.setattr(helper_module, "_default_browser_executable", fake_default)
    resolved = helper_module._resolve_browser_executable(
        "chromium",
        platform_name="win32",
    )
    assert resolved == r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe"

    ot_exe = tmp_path / "ot-browser.exe"
    ot_exe.write_text("", encoding="utf-8")
    monkeypatch.setattr(
        settings,
        "offertoday_headed_browser_executable_path",
        str(ot_exe),
    )
    assert helper_module._configured_executable_path_for_source("offertoday") == str(
        ot_exe
    )


def test_host_profile_parent_creates_missing_allowed_subdirs_and_rejects_traversal(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    allowed_root = tmp_path / ".host_browser_profiles"
    allowed_root.mkdir()
    monkeypatch.setattr(
        helper_module,
        "_allowed_host_browser_profile_roots",
        lambda: (allowed_root.resolve(strict=False),),
    )

    nested_task_profile = allowed_root / "chromium" / "tasks" / "task-123"
    assert not nested_task_profile.parent.exists()
    helper_module._require_host_browser_profile_parent(nested_task_profile)
    assert nested_task_profile.parent.is_dir()

    traversal = allowed_root / "chromium" / ".." / ".." / "outside" / "victim"
    with pytest.raises(HTTPException) as exc_info:
        helper_module._require_host_browser_profile_parent(traversal)
    assert exc_info.value.status_code == 409

    outside = tmp_path / "unregistered_root" / "deep" / "profile"
    with pytest.raises(HTTPException) as outside_exc:
        helper_module._require_host_browser_profile_parent(outside)
    assert outside_exc.value.status_code == 409


def test_open_browser_reuses_live_session_and_opens_new_blocked_url_and_offloads_close(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    crawl_job_id = uuid4()
    profile_path = str(tmp_path / "linkedin-browser-profile")
    Path(profile_path).mkdir()
    registry = LiveBrowserRegistry()
    registry.register(
        browser_channel="msedge",
        browser_profile_path=profile_path,
        blocked_url="https://www.linkedin.com/jobs/search?page=1",
        debug_port=47888,
        status="live",
    )

    opened_urls: list[tuple[int, str]] = []

    def _open_url(session: Any, url: str) -> bool:
        opened_urls.append((session.debug_port, url))
        return True

    monkeypatch.setattr(
        helper_module,
        "_open_url_in_live_browser_session",
        _open_url,
    )

    close_threads: list[int] = []
    main_thread = threading.get_ident()

    def fake_close(**_kwargs):
        close_threads.append(threading.get_ident())
        return {"matched_processes": 1, "closed_processes": 1}

    class _Repo:
        @staticmethod
        def get_crawl_job_by_id(_db, _cid):
            return SimpleNamespace(
                status="manual_action_required",
                source_site="linkedin",
                request_payload={},
            )

        @staticmethod
        def get_latest_manual_action_event(_db, _cid):
            return SimpleNamespace(
                payload={
                    "manual_action": {
                        "source_site": "linkedin",
                        "stage": "listing",
                        "classification": "waf_challenge",
                        "blocked_url": "https://www.linkedin.com/jobs/search?page=2",
                        "browser_channel": "msedge",
                        "browser_profile_path": profile_path,
                        "resume_supported": True,
                    }
                }
            )

    class _Session:
        def close(self):
            return None

    app = helper_module.build_host_manual_action_helper_app(
        session_factory=cast(Any, lambda: _Session()),
        crawl_job_repository=cast(Any, _Repo()),
        close_profile_windows=fake_close,
        live_browser_registry=registry,
        session_reachability_probe=lambda _session: True,
    )

    client = TestClient(app)
    resp = client.post(
        "/manual-actions/open-browser",
        json={"crawl_job_id": str(crawl_job_id)},
    )
    assert resp.status_code == 200
    assert opened_urls == [(47888, "https://www.linkedin.com/jobs/search?page=2")]
    assert resp.json()["blocked_url"] == "https://www.linkedin.com/jobs/search?page=2"

    close_resp = client.post(
        "/manual-actions/close-profile-windows",
        json={"crawl_job_id": str(crawl_job_id)},
    )
    assert close_resp.status_code == 200
    assert close_threads and close_threads[0] != main_thread


def test_host_helper_cors_origins_stripped_and_include_5174(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        settings,
        "cors_origins",
        " http://localhost:3000 , http://localhost:5173 ",
    )
    origins = helper_module._resolve_cors_origins()
    assert "http://localhost:3000" in origins
    assert "http://localhost:5173" in origins
    assert "http://localhost:5174" in origins
    assert "http://127.0.0.1:5174" in origins
    assert all(o == o.strip() for o in origins)


def test_prepare_headed_host_includes_linkedin_and_exports_offertoday_and_executable(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    assert "linkedin-browser-profile" in host_prep.MANUAL_ACTION_PROFILE_DIRS

    captured_cmd: list[list[str]] = []
    captured_env: dict[str, str] = {}

    def fake_run(cmd, **kwargs):
        captured_cmd.append(list(cmd))
        if "env" in kwargs:
            captured_env.update(kwargs["env"])
        return subprocess.CompletedProcess(args=cmd, returncode=0)

    monkeypatch.setattr(host_prep.subprocess, "run", fake_run)
    dummy_py = tmp_path / "python.exe"
    dummy_py.write_text("", encoding="utf-8")
    assert host_prep._python_has_headed_host_packages(dummy_py) is True
    assert "pydantic_settings" in captured_cmd[0][2]
    assert "playwright" in captured_cmd[0][2]

    runtime_paths = host_prep.resolve_runtime_paths(repo_root=tmp_path, browser_channel="msedge")
    monkeypatch.setattr(host_prep, "resolve_runtime_paths", lambda **_k: runtime_paths)
    monkeypatch.setattr(host_prep, "ensure_headed_host_runtime", lambda p: p)
    monkeypatch.setattr(
        host_prep,
        "_detect_browser_executable",
        lambda *_a, **_k: ("msedge", r"C:\Edge\msedge.exe"),
    )
    monkeypatch.delenv("OFFERTODAY_HEADED_BROWSER_CHANNEL", raising=False)
    monkeypatch.delenv("JOBSDB_HEADED_BROWSER_EXECUTABLE_PATH", raising=False)

    assert host_prep.main(["--serve"]) == 0
    assert captured_env["OFFERTODAY_HEADED_BROWSER_CHANNEL"] == "msedge"
    assert captured_env["JOBSDB_HEADED_BROWSER_EXECUTABLE_PATH"] == r"C:\Edge\msedge.exe"


# ---------------------------------------------------------------------------
# 2. browser_profile_recovery.py
# ---------------------------------------------------------------------------


def test_probe_registry_session_detects_urlerror_connection_refused_as_dead(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session = SimpleNamespace(debug_port=47999)

    def raise_refused(*_args, **_kwargs):
        raise urllib.error.URLError(ConnectionRefusedError(errno.ECONNREFUSED, "refused"))

    monkeypatch.setattr(browser_profile_recovery, "urlopen", raise_refused)
    assert (
        browser_profile_recovery._probe_registry_session(session)
        == browser_profile_recovery.LIVENESS_DEAD
    )

    def raise_timeout(*_args, **_kwargs):
        raise urllib.error.URLError(TimeoutError("timed out"))

    monkeypatch.setattr(browser_profile_recovery, "urlopen", raise_timeout)
    assert (
        browser_profile_recovery._probe_registry_session(session)
        == browser_profile_recovery.LIVENESS_UNKNOWN
    )


def test_default_process_lister_subprocess_fallback_and_fail_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    real_import = builtins.__import__

    def block_psutil(name, *args, **kwargs):
        if name == "psutil":
            raise ImportError("no psutil")
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", block_psutil)
    monkeypatch.setattr(browser_profile_recovery.os, "name", "nt")

    profile = r"C:\Users\First Last\jobsdb-browser-profile"
    monkeypatch.setattr(
        browser_profile_recovery.subprocess,
        "run",
        lambda *_a, **_k: subprocess.CompletedProcess(
            args=[],
            returncode=0,
            stdout=json.dumps(
                {
                    "ProcessId": 777,
                    "Name": "msedge.exe",
                    "CommandLine": f'"C:\\Program Files\\msedge.exe" "--user-data-dir={profile}"',
                }
            ),
            stderr="",
        ),
    )
    liveness = browser_profile_recovery.inspect_profile(
        profile,
        browser_channel="msedge",
        registry=SimpleNamespace(get=lambda _p: None),
    )
    assert liveness.state == browser_profile_recovery.LIVENESS_LIVE
    assert liveness.matching_processes == (777,)

    # Process inspection failure MUST fail closed to LIVENESS_UNKNOWN
    monkeypatch.setattr(
        browser_profile_recovery.subprocess,
        "run",
        lambda *_a, **_k: subprocess.CompletedProcess(
            args=[], returncode=1, stdout="", stderr="failed"
        ),
    )
    unknown = browser_profile_recovery.inspect_profile(
        profile,
        browser_channel="msedge",
        registry=SimpleNamespace(get=lambda _p: None),
    )
    assert unknown.state == browser_profile_recovery.LIVENESS_UNKNOWN


# ---------------------------------------------------------------------------
# 3. manual_action.py — All 5 sources supported cleanly
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("source_site", "expected_dir"),
    [
        ("jobsdb", "jobsdb-browser-profile"),
        ("jobstreet_sg", "jobstreet-sg-browser-profile"),
        ("ctgoodjobs", "ctgoodjobs-browser-profile"),
        ("offertoday", "offertoday-browser-profile"),
        ("linkedin", "linkedin-browser-profile"),
    ],
)
def test_derive_source_browser_profile_and_reuse_for_all_five_sources(
    source_site: str,
    expected_dir: str,
) -> None:
    shared_base = str(Path("backend/runtime/manual_actions/jobsdb-browser-profile"))
    derived = derive_source_browser_profile_path(source_site, shared_base)
    assert derived is not None
    assert Path(derived).name == expected_dir

    normalized = normalize_manual_action_payload(
        {
            "source_site": source_site,
            "classification": "waf_challenge",
            "resume_supported": True,
        },
        source_site=source_site,
        default_browser_channel="msedge",
        default_browser_profile_path=shared_base,
    )
    assert normalized["reuse_open_browser_supported"] is True
    assert Path(normalized["browser_profile_path"]).name == expected_dir

    # Even if caller passes reuse_open_browser_supported=True, missing browser fields forces False
    missing_fields = normalize_manual_action_payload(
        {
            "source_site": source_site,
            "classification": "waf_challenge",
            "resume_supported": True,
            "reuse_open_browser_supported": True,
        },
        source_site=source_site,
        default_browser_channel=None,
        default_browser_profile_path=None,
    )
    assert missing_fields["reuse_open_browser_supported"] is False
    assert missing_fields["preferred_resume_strategy"] == RESUME_STRATEGY_FRESH_PROFILE


# ---------------------------------------------------------------------------
# 4. Proxy Policy & Scraper Pacing Settings Service
# ---------------------------------------------------------------------------


def test_redact_proxy_url_handles_hash_question_passwords_and_query_keys() -> None:
    tricky = "http://user:p#ss?word@proxy.example.com:8443/path?api_key=secret#frag"
    redacted = redact_proxy_url(tricky)
    assert redacted == "http://***@proxy.example.com:8443/path"
    assert "p#ss" not in redacted
    assert "api_key" not in redacted
    assert "secret" not in redacted
    assert "frag" not in redacted


@pytest.mark.asyncio
async def test_proxy_deprioritize_fallback_quarantine_expiry_redacted_warning_and_bounded_cache(
    caplog: pytest.LogCaptureFixture,
) -> None:
    health = InMemoryProxyHealthService(quarantine_minutes_challenge=1)
    provider = StaticProxyProvider(
        proxy_url="http://user:supersecret@10.0.0.1:8080",
        identity="proxy-1",
    )
    lease = await provider.acquire_lease()
    base_time = datetime(2026, 7, 1, 12, 0, tzinfo=timezone.utc)
    # Record 4 non-quarantining 5xx failures so should_deprioritize() becomes True
    for idx in range(4):
        health.record_http_failure(lease, status_code=502, now=base_time + timedelta(seconds=idx))
    assert health.should_deprioritize("proxy-1") is True

    # Must NOT livelock: returns deprioritized fallback lease
    policy = ProxySelectionPolicy(max_provider_attempts=3, source_site="ctgoodjobs")
    acquired = await policy.acquire_lease(provider, health, now=base_time + timedelta(seconds=10))
    assert acquired.identity == "proxy-1"

    # Quarantine then expire -> stale recent_outcomes cleared
    health.record_challenge(lease, now=base_time + timedelta(seconds=20), immediate=True)
    assert health.is_quarantined("proxy-1", now=base_time + timedelta(seconds=30)) is True
    assert health.is_quarantined("proxy-1", now=base_time + timedelta(minutes=5)) is False
    assert health.should_deprioritize("proxy-1") is False

    # Quarantine API failure logs warning with exception type only (no secret URL)
    class _FailingQuarantineProvider(StaticProxyProvider):
        async def quarantine(self, _lease: ProxyLease) -> None:
            raise httpx.ConnectError("http://user:supersecret@10.0.0.1:8080?token=raw")

    runtime = SourceProxyRuntime(
        source_site="ctgoodjobs",
        mode="rotating_request",
        provider=_FailingQuarantineProvider(
            proxy_url="http://user:supersecret@10.0.0.1:8080",
            identity="proxy-fail",
        ),
    )
    with caplog.at_level(logging.WARNING, logger="app.scraper.proxy_rotation"):
        await runtime._handle_quarantine(lease=lease, should_quarantine=True)
    assert any("Proxy quarantine API failed (ConnectError)" in r.getMessage() for r in caplog.records)
    assert "supersecret" not in "\n".join(r.getMessage() for r in caplog.records)

    # Bounded OrderedDict cache in ProxyPoolApiProvider
    def pool_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, request=request, json={"proxy": "127.0.0.1:8080"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(pool_handler)) as client:
        pool = ProxyPoolApiProvider(api_base_url="http://pool.test", client=client)
        pool.MAX_CACHED_RAW_PROXIES = 5
        for _ in range(8):
            await pool.acquire_lease()
        assert len(pool._raw_proxies_by_lease_id) == 5


def test_proxy_policy_summary_expired_sticky_zero_active_and_rotating_forbidden() -> None:
    now = datetime(2026, 7, 1, 12, 0, tzinfo=timezone.utc)
    sticky_runtime = SourceProxyRuntime(
        source_site="jobsdb",
        mode="sticky_session",
        provider=StaticProxyProvider(proxy_url="http://10.0.0.2:8080", identity="sticky-1"),
    )
    expired_lease = StickySessionLease(
        proxy_url="http://10.0.0.2:8080",
        provider_name="sticky_session",
        identity="sticky-1",
        session_id="sess-1",
        source_site="jobsdb",
        expires_at=now - timedelta(minutes=1),
    )
    sticky_runtime._active_sticky_lease = expired_lease
    sticky_runtime.health_service.record_success(expired_lease, now=now - timedelta(minutes=2))

    summary = get_proxy_policy_summary(
        SimpleNamespace(
            jobsdb_proxy_mode="sticky_session",
            jobsdb_proxy_url="http://10.0.0.2:8080",
            offertoday_proxy_mode="direct_or_static_only",
            offertoday_static_proxy_url=None,
            ctgoodjobs_proxy_mode="direct",
            jobstreet_sg_proxy_mode="direct",
            linkedin_proxy_mode="direct",
        ),
        runtimes={"jobsdb": sticky_runtime},
        now=now,
    )
    assert summary["jobsdb"]["active_lease_count"] == 0
    assert summary["jobsdb"]["rotating_pool_forbidden"] is False
    assert summary["offertoday"]["rotating_pool_forbidden"] is True


def test_scraper_pacing_service_rejects_empty_source_and_recovers_integrity_error(
    sqlite_db,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    service = ScraperPacingSettingsService(sqlite_db)
    for invalid in ("", "   "):
        with pytest.raises(ValueError, match="cannot be empty"):
            service.normalize_supported_source(invalid)

    # Pre-seed row so nested insert triggers IntegrityError, proving recovery via re-fetch
    seeded = ScraperPacingSettings(
        source_site="jobsdb",
        interval_min_seconds=cast(Any, 2.0),
        interval_max_seconds=cast(Any, 4.0),
        burst_size=15,
        burst_pause_seconds=cast(Any, 45.0),
    )
    sqlite_db.add(seeded)
    sqlite_db.commit()
    # Simulate a competing transaction. The row exists in the database but
    # this session should not already hold an object with that primary key.
    sqlite_db.expunge(seeded)

    recovered = service._get_or_create("jobsdb", None)
    assert recovered.source_site == "jobsdb"
    assert recovered.interval_min_seconds is not None
    assert float(recovered.interval_min_seconds) == 2.0


# ---------------------------------------------------------------------------
# 5. Standalone Crawlers, CTgoodjobs Parser/Scraper & JobsDB CDP Reuse
# ---------------------------------------------------------------------------


def test_all_three_standalone_crawlers_thread_listing_resume_and_detail_pacing() -> None:
    resume_ctx = SimpleNamespace(
        resume_strategy=RESUME_STRATEGY_REUSE_OPEN_BROWSER,
        browser_channel="msedge",
        browser_profile_path="C:/profiles/source-profile",
        detail_statuses=("pending",),
    )
    listing_plan = SimpleNamespace(
        source_site="jobstreet_sg",
        targets=(SimpleNamespace(classification_id="jobstreet_sg:6281"),),
        page_depth=3,
        crawl_mode="headed",
        resume_context=resume_ctx,
        audit_payload=lambda: {"dispatch_plan_id": "plan-1"},
    )
    pacing_payload = {
        "interval_min_seconds": 4.0,
        "interval_max_seconds": 8.0,
        "burst_size": 10,
        "burst_pause_seconds": 60.0,
    }
    detail_plan = SimpleNamespace(
        source_site="jobstreet_sg",
        classification_ids=("jobstreet_sg:6281",),
        crawl_mode="headed",
        complete_run_cap=25,
        source_listing_crawl_job_id="batch-1",
        backlog_scope_kind="listing_batch",
        resume_statuses=("pending",),
        resume_context=resume_ctx,
        detail_pacing=pacing_payload,
        audit_payload=lambda: {"dispatch_plan_id": "plan-2"},
    )

    for module in (jobsdb_crawl, ct_crawl, ot_crawl):
        args = SimpleNamespace(
            crawl_job_id="job-1",
            source_site="jobsdb",
            category_ids="",
            keywords="",
            max_pages=1,
            detail_limit=10,
            detail_statuses="pending",
            source_listing_crawl_job_id="",
            crawl_mode="headless",
            headed=False,
            crawl_phase="full",
            skip_existing=True,
            is_resume=False,
            resume_strategy=RESUME_STRATEGY_FRESH_PROFILE,
            detail_pacing=None,
            manual_action_browser_channel="",
            manual_action_browser_profile_path="",
        )
        module._apply_listing_runtime_plan(args, listing_plan)
        assert args.is_resume is True
        assert args.resume_strategy == RESUME_STRATEGY_REUSE_OPEN_BROWSER
        assert args.manual_action_browser_channel == "msedge"
        assert args.manual_action_browser_profile_path == "C:/profiles/source-profile"

        module._apply_detail_runtime_plan(args, detail_plan)
        assert args.detail_pacing == pacing_payload
        assert args.manual_action_browser_channel == "msedge"
        assert args.manual_action_browser_profile_path == "C:/profiles/source-profile"

    # OfferToday detail runtime payload keeps detail_pacing
    ot_args = SimpleNamespace(
        crawl_job_id="job-ot",
        detail_runtime_plan=detail_plan,
        listing_runtime_plan=None,
        detail_pacing=pacing_payload,
    )
    ot_payload = ot_crawl._build_runtime_request_payload(
        ot_args,
        crawl_phase="detail",
        source_listing_crawl_job_id="batch-1",
    )
    assert ot_payload["detail_pacing"] == pacing_payload

    # CTgoodjobs browser request payload keeps is_resume and resume_strategy with listing_runtime_plan
    ct_args = SimpleNamespace(
        crawl_job_id="job-ct",
        listing_runtime_plan=listing_plan,
        is_resume=True,
        resume_strategy=RESUME_STRATEGY_REUSE_OPEN_BROWSER,
    )
    ct_browser_payload = ct_crawl._build_browser_request_payload(ct_args)
    assert ct_browser_payload["is_resume"] is True
    assert ct_browser_payload["resume_strategy"] == RESUME_STRATEGY_REUSE_OPEN_BROWSER


@pytest.mark.asyncio
async def test_jobsdb_category_scraper_reuses_verified_cdp_session_and_raises_when_missing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    empty_registry = LiveBrowserRegistry()
    client_missing = _VerifiedBrowserCDPListingClient(
        source_site="jobstreet_sg",
        base_url="https://sg.jobstreet.com",
        browser_channel="msedge",
        browser_profile_path="C:/profiles/jobstreet-sg-browser-profile",
        registry=empty_registry,
    )
    with pytest.raises(ManualActionRequiredError) as exc_info:
        async with client_missing:
            pass
    assert exc_info.value.source_site == "jobstreet_sg"
    assert exc_info.value.stage == "browser_session"

    # Successful reuse via injected CDP client factory
    calls: list[dict[str, object]] = []

    class _FakeCDPClient:
        def __init__(self, **kwargs):
            calls.append(kwargs)

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return None

        async def get(self, url, *, params=None, headers=None):
            return httpx.Response(
                200,
                headers={"content-type": "application/json"},
                json={"totalCount": 1, "data": [{"id": "sg-verified-1"}]},
                request=httpx.Request("GET", url),
            )

    scraper = CategoryListScraper(
        source_site="jobstreet_sg",
        resume_strategy=RESUME_STRATEGY_REUSE_OPEN_BROWSER,
        browser_channel="msedge",
        browser_profile_path="C:/profiles/jobstreet-sg-browser-profile",
        cdp_client_factory=_FakeCDPClient,
    )
    result = await scraper.scrape_category(6281, max_pages=1)
    assert result["job_ids"] == ["sg-verified-1"]
    assert calls[0]["browser_profile_path"] == "C:/profiles/jobstreet-sg-browser-profile"


@pytest.mark.asyncio
async def test_verified_browser_cdp_listing_client_prefers_same_origin_page_fetch() -> None:
    context_request_calls: list[dict[str, object]] = []
    evaluate_urls: list[str] = []

    class _FakePage:
        url = "https://hk.jobsdb.com/jobs-in-information-communication-technology"

        async def evaluate(self, _script: str, target_url: str):
            evaluate_urls.append(target_url)
            return {
                "status": 200,
                "url": target_url,
                "contentType": "application/json",
                "cfMitigated": "",
                "text": json.dumps({"totalCount": 1, "data": [{"id": "hk-1"}]}),
            }

    class _FakeRequest:
        async def get(self, url, *, params=None, headers=None, timeout=None):
            context_request_calls.append({"url": url, "params": params, "headers": headers})
            raise AssertionError("context.request.get should not be called when same-origin tab fetch succeeds")

    client = _VerifiedBrowserCDPListingClient(
        source_site="jobsdb",
        base_url="https://hk.jobsdb.com",
        browser_channel="chromium",
        browser_profile_path="/app/.host_browser_profiles/chromium",
    )
    client._context = cast(Any, SimpleNamespace(pages=[_FakePage()], request=_FakeRequest()))

    resp = await client.get(
        "https://hk.jobsdb.com/api/jobsearch/v5/search",
        params={"classification": 6281, "page": 1},
        headers={"User-Agent": "RandomSpoofedUA/1.0", "Accept": "application/json"},
    )
    assert resp.status_code == 200
    assert resp.json()["data"][0]["id"] == "hk-1"
    assert evaluate_urls == ["https://hk.jobsdb.com/api/jobsearch/v5/search?classification=6281&page=1"]
    assert context_request_calls == []


@pytest.mark.asyncio
async def test_verified_browser_cdp_listing_client_fallback_strips_spoofed_ua_headers() -> None:
    captured_headers: list[dict[str, str] | None] = []

    class _FakeAPIResponse:
        status = 200
        url = "https://hk.jobsdb.com/api/jobsearch/v5/search"
        headers = {"content-type": "application/json"}

        async def body(self) -> bytes:
            return b'{"totalCount": 0, "data": []}'

    class _FakeRequest:
        async def get(self, _url, *, params=None, headers=None, timeout=None):
            captured_headers.append(headers)
            return _FakeAPIResponse()

    client = _VerifiedBrowserCDPListingClient(
        source_site="jobsdb",
        base_url="https://hk.jobsdb.com",
        browser_channel="chromium",
        browser_profile_path="/app/.host_browser_profiles/chromium",
    )
    client._context = cast(Any, SimpleNamespace(pages=[], request=_FakeRequest()))

    resp = await client.get(
        "https://hk.jobsdb.com/api/jobsearch/v5/search",
        params={"classification": 6281},
        headers={
            "User-Agent": "RandomSpoofedUA/1.0",
            "sec-ch-ua": '"Fake";v="1"',
            "sec-ch-ua-mobile": "?0",
            "sec-ch-ua-platform": '"Windows"',
            "Accept": "application/json",
            "Referer": "https://hk.jobsdb.com/",
        },
    )
    assert resp.status_code == 200
    assert captured_headers == [{"Accept": "application/json", "Referer": "https://hk.jobsdb.com/"}]


@pytest.mark.asyncio
async def test_verified_browser_cdp_listing_skips_devtools_and_parses_apollo_v7_forward() -> None:
    from app.sources.seek.parsers import (
        build_seek_browser_listing_payload,
        parse_seek_total_count_text,
        transform_seek_job,
    )

    assert parse_seek_total_count_text("3,705 information & communication technology jobs in Hong Kong") == 3705

    apollo_cache = {
        "ROOT_QUERY": {
            'jobSearchV7({"params":{"responseConfig":{"page":1,"pageSize":30},"searchIntent":{"filter":{"categoryId":["6281"]}}}})': {
                "results": {
                    "pagination": {"page": 1, "pageSize": 30, "resultCount": 60},
                    "jobs": [{"__ref": "JobSearchV7Job:95861695"}],
                }
            }
        },
        "JobSearchV7Job:95861695": {
            "id": "95861695",
            "title": "ERP Business Analyst",
            "abstract": "ERP Business Analyst focusing on Supply Chain",
            "advertiser": {"id": "62854152", "name": "INRO HONG KONG LIMITED"},
            "organisation": {"__ref": "JobSearchV7JobOrganisation:3152629"},
            "categories": [
                {"__ref": "SeekClassification:6283"},
                {"__ref": "SeekClassification:6281"},
            ],
            "location": {"__ref": "JobSearchV7JobLocation:52028"},
            "workArrangements": [{"__ref": "JobSearchV7WorkArrangements:1"}],
            "cjs": {
                "workTypes": [{"sourceId": "242", 'name({"locale":"en-HK"})': "Full time"}],
                "salary": {"hideSalary": False, "displayValue": "$50,000 – $55,000 per month"},
                "product": {
                    "bullets": ["Oracle EBS Implementation"],
                    "branding": {"companyLogoURL": "https://example.com/logo.png"},
                },
            },
            "listedAt": {
                "dateTimeUtc": "2026-11-12T10:49:36.000Z",
                'label({"context":"JOB_POSTED"})': "18d ago",
            },
        },
        "JobSearchV7JobOrganisation:3152629": {"id": "3152629", "name": "Inro Hong Kong Limited"},
        "JobSearchV7JobLocation:52028": {
            "id": "52028",
            "countryCode": "HK",
            "displayName": {"text": "Hong Kong Island"},
        },
        "SeekClassification:6281": {"id": "6281", 'label({"locale":"en-HK"})': "Information & Communication Technology"},
        "SeekClassification:6283": {"id": "6283", 'label({"locale":"en-HK"})': "Business/Systems Analysts"},
        "JobSearchV7WorkArrangements:1": {"id": "1", "label": {"text": "On-site"}},
    }
    dom_cards = [
        {"id": "95861695", "title": "ERP Business Analyst", "company": "INRO HONG KONG LIMITED"},
        {
            "id": "96200567",
            "title": "Analyst Programmer",
            "company": "Swing Consulting Limited",
            "location": "Kwai Hing",
            "salary": "$45,000 – $65,000 per month",
            "listingDate": "8h ago",
        },
    ]
    payload = build_seek_browser_listing_payload(
        apollo_cache=apollo_cache,
        dom_cards=dom_cards,
        total_count_hint=3705,
        classification_id=6281,
        page=1,
        site_config="jobsdb",
    )
    assert payload["totalCount"] == 60
    assert payload["pageSize"] == 30
    assert [item["id"] for item in payload["data"]] == ["95861695", "96200567"]

    transformed_apollo = transform_seek_job(payload["data"][0], site_config="jobsdb")
    assert transformed_apollo["external_id"] == "95861695"
    assert transformed_apollo["company_name"] == "INRO HONG KONG LIMITED"
    assert transformed_apollo["location"] == "Hong Kong Island"
    assert transformed_apollo["work_types"] == ["Full time"]
    assert transformed_apollo["work_arrangements"] == ["On-site"]
    assert transformed_apollo["salary_label"] == "$50,000 – $55,000 per month"

    transformed_dom = transform_seek_job(payload["data"][1], site_config="jobsdb")
    assert transformed_dom["external_id"] == "96200567"
    assert transformed_dom["company_name"] == "Swing Consulting Limited"

    # Verify _pick_reusable_page skips devtools:// tabs and selects hk.jobsdb.com tab
    devtools_tab = SimpleNamespace(url="devtools://devtools/bundled/devtools_app.html")
    jobsdb_tab = SimpleNamespace(url="https://hk.jobsdb.com/jobs-in-information-communication-technology")
    cdp_client = _VerifiedBrowserCDPListingClient(
        source_site="jobsdb",
        base_url="https://hk.jobsdb.com",
        browser_channel="msedge",
        browser_profile_path="/app/.host_browser_profiles/chromium",
    )
    cdp_client._context = cast(Any, SimpleNamespace(pages=[devtools_tab, jobsdb_tab]))
    picked = await cdp_client._pick_reusable_page()
    assert picked is jobsdb_tab

    # Verify CategoryListScraper walks forward (1 -> 2) with browser-page client
    requested_pages: list[tuple[int, str]] = []

    class _FakeBrowserPageClient:
        def __init__(self, **_kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return None

        async def fetch_category_page(self, *, classification_id: int, page: int, page_url: str):
            requested_pages.append((page, page_url))
            return {
                "totalCount": 60,
                "pageSize": 30,
                "hasNextPage": page == 1,
                "data": [{"id": f"job-p{page}"}],
            }

    async def _no_sleep(_seconds: float) -> None:
        return None

    staged: list[tuple[int, list[str]]] = []

    async def _stage_page(*, page: int, jobs: list[dict[str, object]], **_kwargs) -> None:
        staged.append((page, [str(j["id"]) for j in jobs]))

    scraper = CategoryListScraper(
        source_site="jobsdb",
        resume_strategy=RESUME_STRATEGY_REUSE_OPEN_BROWSER,
        cdp_client_factory=_FakeBrowserPageClient,
        sleep=_no_sleep,
    )
    result = await scraper.scrape_category(6281, max_pages=5, page_sink=_stage_page)
    assert [p for p, _ in requested_pages] == [1, 2]
    assert "sortmode=ListedDate" in requested_pages[0][1]
    assert "page=2" in requested_pages[1][1]
    assert staged == [(1, ["job-p1"]), (2, ["job-p2"])]
    assert result["job_ids"] == ["job-p1", "job-p2"]


@pytest.mark.asyncio
async def test_fetch_category_page_ignores_passive_precursor_script_on_200_with_cards() -> None:
    class _FakeResponse:
        status = 200

        async def all_headers(self):
            return {"content-type": "text/html; charset=UTF-8"}

    class _FakeTab:
        url = "https://hk.jobsdb.com/jobs-in-information-communication-technology?sortmode=ListedDate"

        async def goto(self, _url, **_kwargs):
            return _FakeResponse()

        async def wait_for_selector(self, _sel, **_kwargs):
            return None

        async def title(self):
            return "Information & Communication Technology Jobs in Hong Kong | Jobsdb"

        async def content(self):
            return '<html><head><script src="https://hk.jobsdb.com/cdn-cgi/challenge-platform/scripts/precursor/main.js"></script></head><body>3,705 jobs</body></html>'

        async def evaluate(self, _script):
            return {
                "apolloCache": None,
                "domCards": [{"id": "95861695", "title": "ERP Business Analyst", "company": "INRO"}],
                "bodyText": "3,705 jobs ERP Business Analyst",
                "totalCountText": "3,705 information & communication technology jobs",
                "hasNextPage": True,
            }

    client = _VerifiedBrowserCDPListingClient(
        source_site="jobsdb",
        base_url="https://hk.jobsdb.com",
        browser_channel="msedge",
        browser_profile_path="/app/.host_browser_profiles/chromium",
    )
    client._context = cast(Any, SimpleNamespace(pages=[_FakeTab()]))
    payload = await client.fetch_category_page(
        classification_id=6281,
        page=1,
        page_url="https://hk.jobsdb.com/jobs-in-information-communication-technology?sortmode=ListedDate",
    )
    assert payload["totalCount"] == 3705
    assert [j["id"] for j in payload["data"]] == ["95861695"]

    # Real Cloudflare 403 / empty challenge page must still raise ManualActionRequiredError
    class _BlockedResponse:
        status = 403

        async def all_headers(self):
            return {"cf-mitigated": "challenge"}

    class _BlockedTab(_FakeTab):
        async def goto(self, _url, **_kwargs):
            return _BlockedResponse()

        async def title(self):
            return "Just a moment..."

        async def evaluate(self, _script):
            return {"apolloCache": None, "domCards": [], "bodyText": "Verify you are human", "totalCountText": "", "hasNextPage": False}

    client._context = cast(Any, SimpleNamespace(pages=[_BlockedTab()]))
    with pytest.raises(ManualActionRequiredError) as exc_info:
        await client.fetch_category_page(
            classification_id=6281,
            page=1,
            page_url="https://hk.jobsdb.com/jobs-in-information-communication-technology?sortmode=ListedDate",
        )
    assert exc_info.value.classification == "waf_challenge"


def test_ctgoodjobs_parsers_deduplicate_job_id_and_url_pairs_together() -> None:
    json_ld = json.dumps(
        {
            "@context": "https://schema.org",
            "@type": "ItemList",
            "numberOfItems": 2,
            "itemListElement": [
                {"@type": "ListItem", "url": "https://jobs.ctgoodjobs.hk/jobs/not-a-job-id"},
                {"@type": "ListItem", "url": "https://jobs.ctgoodjobs.hk/job/11111111/software-engineer"},
                {"@type": "ListItem", "url": "https://jobs.ctgoodjobs.hk/job/11111111/software-engineer-dup"},
                {"@type": "ListItem", "url": "https://jobs.ctgoodjobs.hk/job/22222222/data-engineer"},
            ],
        }
    )
    html = f"""
    <html>
      <head>
        <title>IT Jobs</title>
        <script type="application/ld+json">{json_ld}</script>
      </head>
      <body>
        <a href="https://jobs.ctgoodjobs.hk/job/11111111/software-engineer-alt">Job 1 Alt</a>
      </body>
    </html>
    """
    parsed = parse_category_page(
        html,
        category_slug="information-technology",
        source_classification_id="ctgoodjobs:04100",
        source_classification_name="IT",
        page=1,
        url="https://jobs.ctgoodjobs.hk/jobs/jobs-in-information-technology",
    )
    assert parsed["job_ids"] == ["11111111", "22222222"]
    assert len(parsed["job_urls"]) == len(parsed["job_ids"])
    assert parsed["job_urls"][0] == "https://jobs.ctgoodjobs.hk/job/11111111/software-engineer"
    assert parsed["job_urls"][1] == "https://jobs.ctgoodjobs.hk/job/22222222/data-engineer"


@pytest.mark.asyncio
async def test_ctgoodjobs_scraper_defaults_profile_and_preserves_fresh_profile_on_manual_action(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    default_scraper = CTGoodJobsBrowserPageScraper()
    assert Path(str(default_scraper.user_data_dir)).name == "ctgoodjobs-browser-profile"

    deleted: list[Path] = []
    monkeypatch.setattr(
        "app.scraper.ctgoodjobs_browser_page_scraper.delete_owned_profile",
        lambda path, **_k: deleted.append(Path(path)),
    )
    task_profile = tmp_path / "tasks" / "ct-job-1"
    task_profile.mkdir(parents=True)

    # Simulate ManualActionRequiredError raised inside fetch_page_html and caught by caller
    scraper = CTGoodJobsBrowserPageScraper(
        request_payload={"crawl_job_id": "ct-job-1", "crawl_mode": "headless"},
        user_data_dir=str(tmp_path),
    )
    scraper._executor = ThreadPoolExecutor(max_workers=1)
    scraper._resolved_user_data_dir = task_profile
    scraper._profile_scope = browser_profile_recovery.PROFILE_SCOPE_FRESH
    scraper._manual_action_raised = True
    monkeypatch.setattr(scraper, "_stop_sync_runtime", lambda: None)

    await scraper.__aexit__(None, None, None)
    assert deleted == []

    # CTgoodjobs manual action payload preserves exc.resume_context profile path
    exc = ManualActionRequiredError(
        source_site="ctgoodjobs",
        stage="detail_page",
        blocked_url="https://jobs.ctgoodjobs.hk/job/123",
        message="blocked",
        resume_context={"browser_profile_path": str(task_profile)},
    )
    payload = ct_crawl._build_manual_action_payload(
        SimpleNamespace(
            crawl_mode="headed",
            category_ids=[],
            skip_existing=True,
            resume_strategy=RESUME_STRATEGY_FRESH_PROFILE,
        ),
        exc,
        crawl_phase="detail",
        source_listing_crawl_job_id="batch-1",
    )
    assert payload["browser_profile_path"] == str(task_profile)


# ---------------------------------------------------------------------------
# 6. OfferToday Runtime, Adapter, Taxonomy Fallback, Condition Executor & Catalog
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_offertoday_runtime_closes_attached_page_and_maps_profile_lock(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    closed_pages: list[str] = []
    closed_contexts: list[str] = []

    class _FakePage:
        async def close(self):
            closed_pages.append("page")

    class _FakeContext:
        async def close(self):
            closed_contexts.append("context")

    runtime = OfferTodayBrowserRuntime(headed=True)
    runtime._page = cast(Any, _FakePage())
    runtime._context = cast(Any, _FakeContext())
    runtime._owns_context = False
    runtime._owns_browser = False
    await runtime.stop()
    assert closed_pages == ["page"]
    assert closed_contexts == []

    async def failing_launch(*_args, **_kwargs):
        raise RuntimeError(
            "BrowserType.launch_persistent_context: Failed to create a ProcessSingleton "
            "for your profile directory"
        )

    monkeypatch.setattr(
        "app.scraper.offertoday_browser_runtime.launch_persistent_context_with_fallback_async",
        failing_launch,
    )
    locked_runtime = OfferTodayBrowserRuntime(headed=True)
    locked_runtime._playwright = cast(Any, SimpleNamespace(chromium=object()))
    with pytest.raises(ManualActionRequiredError) as lock_exc:
        await locked_runtime._launch_fresh_profile()
    assert lock_exc.value.stage == "browser_profile_in_use"
    assert lock_exc.value.source_site == "offertoday"


@pytest.mark.asyncio
async def test_offertoday_adapter_smoke_requires_code_zero() -> None:
    adapter = OfferTodaySourceClassificationAdapter(live_discovery=False)
    target = SourceQueryTarget(
        adapter="offertoday.category",
        classification_id="offertoday:118000",
        payload={
            "category_code": 118000,
            "endpoint": "browse",
            "keyword": "",
            "rcd_type": 7,
        },
    )

    class _Runtime:
        def __init__(self, code: int):
            self._code = code

        async def fetch_listing_page(self, *_args, **_kwargs):
            return SimpleNamespace(payload={"code": self._code, "data": {}}, http_status=200)

    failed = await adapter._smoke_with_runtime(target, _Runtime(code=1002))
    assert failed["status"] == "failed"

    passed = await adapter._smoke_with_runtime(target, _Runtime(code=0))
    assert passed["status"] == "passed"


def test_offertoday_taxonomy_resolver_bundled_seed_fallback_enables_bootstrap(
    sqlite_db,
) -> None:
    def fail_live():
        raise RuntimeError("ALB 400 Bad Request")

    failing_adapter = OfferTodaySourceClassificationAdapter(
        live_discovery=True,
        taxonomy_payload_provider=fail_live,
    )
    resolved = OfferTodayTaxonomyResolver(
        sqlite_db,
        adapter=failing_adapter,
    ).refresh_or_last_verified(refresh=True, allow_bundled_seed_fallback=True)

    assert resolved.freshness == "stale"
    assert resolved.catalog.provenance["discovery"] == "bundled_seed_fallback"
    snapshot = sqlite_db.scalar(select(OfferTodayTaxonomySnapshot))
    assert snapshot is not None
    assert snapshot.provenance["discovery"] == "bundled_seed_fallback"
    assert OfferTodayKeywordCatalog(sqlite_db).bootstrap_initial_it_pack() == 127


@pytest.mark.asyncio
async def test_condition_executor_computes_cross_condition_duplicate_rate() -> None:
    run_state = ListingRunState()
    run_state.ordered_job_ids = ["100", "200"]
    run_state.ordered_job_id_set = {"100", "200"}

    class _FakeObservationSink:
        async def record_page_attempt(self, _obs) -> None:
            return None

        async def record_condition_outcome(self, _outcome) -> None:
            return None

    class _FakeStagingSink:
        async def stage_page(self, **_kwargs) -> None:
            return None

        async def defer_identity_conflict(self, **_kwargs) -> None:
            return None

    class _FakeTransport:
        async def fetch_listing_json(self, payload, *, listing_url=None):
            page = int(payload.get("page") or 1)
            if page == 1:
                return {
                    "code": 0,
                    "data": {
                        "resultList": [
                            {"cardType": 0, "jobId": "100", "encryptJobId": "enc-100"},
                            {"cardType": 0, "jobId": "300", "encryptJobId": "enc-300"},
                        ],
                        "suppleRcdList": [],
                        "hasMore": False,
                    },
                }
            return {
                "code": 0,
                "data": {"resultList": [], "suppleRcdList": [], "hasMore": False},
            }

    condition = OfferTodayListingCondition(
        search_family="keyword",
        category_id=118000,
        keyword="Python",
        endpoint="search",
        rcd_type=7,
    )
    outcome = await execute_listing_condition(
        condition=condition,
        transport=_FakeTransport(),
        observation_sink=_FakeObservationSink(),
        staging_sink=_FakeStagingSink(),
        session_mode="headless",
        run_state=run_state,
        retry_policy=ListingRetryPolicy(),
        stop_policy=ListingStopPolicy(max_pages_per_condition=2),
        sleep=lambda _s: _noop_async(),
    )
    assert outcome.distinct_job_id_count == 2
    assert outcome.newly_contributed_job_id_count == 1
    assert outcome.duplicate_rate == pytest.approx(0.5)


async def _noop_async() -> None:
    return None


def test_offertoday_keyword_catalog_hardening(sqlite_db, monkeypatch: pytest.MonkeyPatch) -> None:
    resolved = OfferTodayTaxonomyResolver(sqlite_db).refresh_or_last_verified(
        refresh=False,
        allow_bundled_seed_fallback=True,
    )
    assert resolved.freshness == "stale"
    catalog = OfferTodayKeywordCatalog(sqlite_db)

    # 1. Normalized length > 255 rejected (ß expands to ss on casefold: 130 * 2 = 260 > 255)
    with pytest.raises(OfferTodayKeywordCatalogError) as long_exc:
        catalog.create_entry(
            classification_id="offertoday:118000",
            keyword="ß" * 130,
            actor="tester",
        )
    assert long_exc.value.code == "VALUE_TOO_LONG"

    # 2. Create entry + short-circuit no-op PATCH leaves mutation log count unchanged
    created = catalog.create_entry(
        classification_id="offertoday:118000",
        keyword="Rust",
        enabled=True,
        notes="initial",
        actor="tester",
    )
    entry_id = UUID(created["entry"]["id"])
    before_logs = sqlite_db.scalar(select(func.count(OfferTodayKeywordMutationLog.id)))
    noop = catalog.update_entry(
        entry_id,
        keyword="Rust",
        enabled=True,
        notes="initial",
        actor="tester",
    )
    after_logs = sqlite_db.scalar(select(func.count(OfferTodayKeywordMutationLog.id)))
    assert noop["action"] == "update"
    assert after_logs == before_logs

    # 3. Truncated CSV row rejected as CSV_ROW_INVALID & stripped classification_id accepted
    header = ",".join(OFFERTODAY_KEYWORD_CSV_COLUMNS)
    truncated_csv = f"{header}\noffertoday:118000,IT,Go\n".encode("utf-8")
    preview_truncated = catalog.preview_csv(truncated_csv, actor="tester")
    assert preview_truncated.valid is False
    assert preview_truncated.errors[0].code == "CSV_ROW_INVALID"

    padded_csv = f"{header}\n offertoday:118000 ,IT,GoLang,true,note,,,\n".encode("utf-8")
    preview_padded = catalog.preview_csv(padded_csv, actor="tester")
    assert preview_padded.valid is True
    assert preview_padded.diff[0]["classification_id"] == "offertoday:118000"

    # 4. IntegrityError during flush maps cleanly to KEYWORD_DUPLICATE
    original_flush = sqlite_db.flush

    def raise_integrity(*args, **kwargs):
        if sqlite_db.new:
            raise IntegrityError("INSERT", {}, Exception("UNIQUE constraint failed"))
        return original_flush(*args, **kwargs)

    monkeypatch.setattr(sqlite_db, "flush", raise_integrity)
    with pytest.raises(OfferTodayKeywordCatalogError) as dup_exc:
        catalog.create_entry(
            classification_id="offertoday:118000",
            keyword="Zig",
            actor="tester",
        )
    assert dup_exc.value.code == "KEYWORD_DUPLICATE"
    monkeypatch.setattr(sqlite_db, "flush", original_flush)

    # 5. Inactive classification rejected on update_entry
    root = sqlite_db.scalar(
        select(SourceClassification).where(
            SourceClassification.classification_id == "offertoday:118000"
        )
    )
    root.is_active = False
    sqlite_db.commit()
    with pytest.raises(OfferTodayKeywordCatalogError) as inactive_exc:
        catalog.update_entry(entry_id, notes="changed", actor="tester")
    assert inactive_exc.value.code == "CLASSIFICATION_INVALID"


@pytest.mark.asyncio
async def test_offertoday_standalone_profile_exit_codes_detail_skip_and_cancel_ack(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    exc = ManualActionRequiredError(
        source_site="offertoday",
        stage="listing",
        blocked_url="https://www.offertoday.com/hk/search",
        message="waf",
    )
    payload = ot_crawl._build_manual_action_payload(
        SimpleNamespace(
            headed=True,
            category_ids="offertoday:118000",
            keywords="",
            max_pages=1,
            detail_limit=10,
            detail_statuses="pending",
            skip_existing=True,
            resume_strategy=RESUME_STRATEGY_FRESH_PROFILE,
        ),
        exc,
        crawl_phase="listing",
        source_listing_crawl_job_id=None,
    )
    assert payload["browser_profile_path"] == settings.offertoday_headed_browser_user_data_dir
    assert payload["browser_channel"] == settings.offertoday_headed_browser_channel

    # Cancellation acknowledgement & int return code in offertoday_standalone_crawl.main()
    acked: list[str] = []

    class _FakeCancelService:
        def acknowledge_cancelled(self, **kwargs):
            acked.append(str(kwargs["crawl_job_id"]))
            return True

    monkeypatch.setattr(ot_crawl, "CrawlJobCancellationService", _FakeCancelService)
    monkeypatch.setattr(
        ot_crawl,
        "_load_runtime_input",
        lambda _cid: SimpleNamespace(
            request_payload={"crawl_phase": "detail"},
            listing_runtime_plan=None,
            detail_runtime_plan=None,
        ),
    )

    def fail_if_called(_val):
        raise AssertionError("_resolve_listing_category_ids must be skipped in detail phase")

    monkeypatch.setattr(ot_crawl, "_resolve_listing_category_ids", fail_if_called)

    class _CancelledToken:
        def __init__(self, **_kwargs):
            pass

        def raise_if_cancelled(self):
            raise CrawlCancellationRequested("cancelled")

    monkeypatch.setattr(ot_crawl, "CrawlCancellationToken", _CancelledToken)
    monkeypatch.setattr(
        "app.database.SessionLocal",
        lambda: SimpleNamespace(close=lambda: None),
    )
    exit_code = await ot_crawl.main(["--crawl-job-id", "ot-cancel-1"])
    assert exit_code == 0
    assert acked == ["ot-cancel-1"]


@pytest.mark.asyncio
async def test_jobsdb_and_ctgoodjobs_acknowledge_cancelled_and_sync_meilisearch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # JobsDB & CTgoodjobs cancellation acknowledgement
    acked: list[tuple[str, str]] = []

    class _FakeCancelService:
        def acknowledge_cancelled(self, **kwargs):
            acked.append((str(kwargs["emitted_by"]), str(kwargs["crawl_job_id"])))
            return True

    monkeypatch.setattr(jobsdb_crawl, "CrawlJobCancellationService", _FakeCancelService)
    monkeypatch.setattr(ct_crawl, "CrawlJobCancellationService", _FakeCancelService)
    jobsdb_crawl._acknowledge_cancelled_best_effort(
        SimpleNamespace(crawl_job_id="j-1", execution_generation="gen-1"),
        source_site="jobstreet_sg",
    )
    ct_crawl._acknowledge_cancelled_best_effort(
        SimpleNamespace(crawl_job_id="ct-1", execution_generation="gen-2"),
    )
    assert acked == [("jobstreet_sg-crawl", "j-1"), ("ctgoodjobs-crawl", "ct-1")]

    # CTgoodjobs _persist_ctgoodjobs_job calls sync_job_id_best_effort after commit
    synced_ids: list[str] = []

    class _FakeDB:
        def commit(self):
            return None

        def rollback(self):
            return None

        def close(self):
            return None

    class _FakeIngest:
        def _build_job_data(self, canonical, company_id):
            return {"source_job_id": canonical["source_job_id"], "company_id": company_id}

        def project_source_attributes(self, _db, _job, _canonical):
            return None

    monkeypatch.setattr(ct_crawl, "SessionLocal", lambda: _FakeDB())
    monkeypatch.setattr(ct_crawl, "_validate_ctgoodjobs_storage_contract", lambda _db, _c: None)
    monkeypatch.setattr(ct_crawl, "_build_ctgoodjobs_company_data", lambda _i, _c: {})
    monkeypatch.setattr(ct_crawl, "JobIngestService", _FakeIngest)
    monkeypatch.setattr(
        ct_crawl,
        "CompanyRepository",
        lambda: SimpleNamespace(upsert_company=lambda *_a, **_k: (SimpleNamespace(id="co-1"), True)),
    )
    monkeypatch.setattr(
        ct_crawl,
        "JobRepository",
        lambda: SimpleNamespace(
            upsert_source_job=lambda *_a, **_k: (SimpleNamespace(id="job-uuid-1"), True)
        ),
    )
    def _sync_job(_db: Any, job_id: Any) -> bool:
        synced_ids.append(str(job_id))
        return True

    monkeypatch.setattr(
        ct_crawl,
        "sync_job_id_best_effort",
        _sync_job,
    )
    saved_id = await ct_crawl._persist_ctgoodjobs_job(
        canonical_job={"source_job_id": "12345"}
    )
    assert saved_id == "job-uuid-1"
    assert synced_ids == ["job-uuid-1"]


def test_host_helper_cors_auto_8080_and_opt_out(monkeypatch: pytest.MonkeyPatch) -> None:
    tailscale_origin = "https://nas.tailnet.ts.net"
    monkeypatch.setattr(settings, "cors_origins", tailscale_origin)
    monkeypatch.setattr(
        settings,
        "manual_action_helper_extra_cors_origins",
        "http://127.0.0.1:8080,http://localhost:8080",
    )
    app = helper_module.build_host_manual_action_helper_app()
    client = TestClient(app)

    for allowed in ("http://127.0.0.1:8080", "http://localhost:8080", tailscale_origin):
        resp = client.options(
            "/health",
            headers={
                "Origin": allowed,
                "Access-Control-Request-Method": "GET",
            },
        )
        assert resp.headers.get("access-control-allow-origin") == allowed

    rejected = client.options(
        "/health",
        headers={
            "Origin": "https://evil.example.test",
            "Access-Control-Request-Method": "GET",
        },
    )
    assert rejected.headers.get("access-control-allow-origin") is None

    monkeypatch.setattr(settings, "manual_action_helper_extra_cors_origins", "")
    origins_no_extra = helper_module._resolve_cors_origins()
    assert tailscale_origin in origins_no_extra
    assert "http://127.0.0.1:8080" not in origins_no_extra
    assert "http://localhost:8080" not in origins_no_extra


async def test_cdp_listing_client_rejects_stale_and_logs_sanitized_attach_failure(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    from unittest.mock import AsyncMock

    # 1. Stale session is rejected before invoking Playwright.
    pw_started = False

    def _forbid_pw():
        nonlocal pw_started
        pw_started = True
        return SimpleNamespace(start=AsyncMock())

    monkeypatch.setattr("playwright.async_api.async_playwright", _forbid_pw)
    stale_registry = SimpleNamespace(
        get=lambda _path: SimpleNamespace(status="stale", debug_port=47800)
    )
    stale_client = _VerifiedBrowserCDPListingClient(
        source_site="jobsdb",
        base_url="https://hk.jobsdb.com",
        browser_profile_path="/tmp/jobsdb-profile",
        registry=stale_registry,
    )
    with pytest.raises(ManualActionRequiredError):
        await stale_client.__aenter__()
    assert pw_started is False

    # 2. Live session attach failure logs structured event with redacted ws:// URL.
    driver = SimpleNamespace(
        chromium=SimpleNamespace(
            connect_over_cdp=AsyncMock(
                side_effect=RuntimeError(
                    "connect failed ws://172.17.0.1:47800/devtools/browser/secret-token-123"
                )
            )
        ),
        stop=AsyncMock(),
    )
    monkeypatch.setattr(
        "playwright.async_api.async_playwright",
        lambda: SimpleNamespace(start=AsyncMock(return_value=driver)),
    )
    monkeypatch.setattr(settings, "manual_action_cdp_host", "host.docker.internal")
    live_registry = SimpleNamespace(
        get=lambda _path: SimpleNamespace(status="live", debug_port=47800)
    )
    live_client = _VerifiedBrowserCDPListingClient(
        source_site="jobsdb",
        base_url="https://hk.jobsdb.com",
        browser_profile_path="/tmp/jobsdb-profile",
        registry=live_registry,
    )
    caplog.set_level(logging.INFO, logger="app.scraper.category_scraper")
    with pytest.raises(ManualActionRequiredError):
        await live_client.__aenter__()

    messages = [record.getMessage() for record in caplog.records]
    assert any("manual_action_attach_attempt" in m and "debug_port=47800" in m for m in messages)
    failure_logs = [
        record
        for record in caplog.records
        if "manual_action_attach_failure" in record.getMessage()
    ]
    assert len(failure_logs) == 1
    assert failure_logs[0].levelno == logging.WARNING
    assert "error_type=RuntimeError" in failure_logs[0].getMessage()
    assert "secret-token-123" not in failure_logs[0].getMessage()
    assert "[redacted-ws-url]" in failure_logs[0].getMessage()


