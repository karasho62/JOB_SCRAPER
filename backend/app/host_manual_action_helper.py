from __future__ import annotations

from contextlib import suppress
import base64
import inspect
import json
import logging
import os
import re
import shlex
import shutil
import signal
import sys
from collections.abc import Sequence
from pathlib import Path, PureWindowsPath
import socket
import subprocess
import threading
import time
from typing import Any, Callable, cast
from http.client import HTTPException as HTTPClientException
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlsplit
from urllib.request import ProxyHandler, Request, build_opener
from uuid import UUID

from fastapi import Body, FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field
from sqlalchemy.orm import Session

from app.config import settings
from app.database import SessionLocal
from app.manual_actions.browser_tabs import page_is_closed
from app.manual_actions.live_browser_registry import (
    LiveBrowserRegistry,
    get_live_browser_registry,
    normalize_browser_profile_path,
)
from app.repositories.crawl_job_repository import CrawlJobRepository
from app.scraper.isolated_worker_pool import (
    MAX_ISOLATED_WORKERS,
    clamp_worker_count,
    derive_worker_profile_paths,
    strip_worker_profile_suffix,
)
from app.scraper.retry_after import server_wait_message
from app.scraper.manual_action import (
    RESUME_STRATEGY_FRESH_PROFILE,
    SOURCE_BROWSER_PROFILE_DIR_NAMES,
    RESUME_STRATEGY_REUSE_OPEN_BROWSER,
    derive_source_browser_profile_path,
    normalize_manual_action_payload,
)


logger = logging.getLogger(__name__)
_LOOPBACK_HTTP_OPENER = build_opener(ProxyHandler({}))


class ManualActionRequest(BaseModel):
    crawl_job_id: UUID
    worker_count: int | None = Field(default=None, ge=1, le=MAX_ISOLATED_WORKERS)


class LinkedInSocialBrowserActionRequest(BaseModel):
    browser_profile_path: str | None = None
    browser_channel: str | None = None


OPTIONAL_LINKEDIN_SOCIAL_BODY = Body(default=None)


_CONTROL_OR_WHITESPACE_RE = re.compile(r"[\x00-\x1f\x7f\s]")


def _validate_manual_action_url(raw_url: str) -> str:
    cleaned = str(raw_url or "").strip()
    if (
        not cleaned
        or cleaned.startswith("-")
        or _CONTROL_OR_WHITESPACE_RE.search(cleaned)
    ):
        raise HTTPException(
            status_code=409,
            detail="Manual action blocked_url must be a valid http(s) URL",
        )
    try:
        parsed = urlsplit(cleaned)
    except ValueError as exc:
        raise HTTPException(
            status_code=409,
            detail="Manual action blocked_url must be a valid http(s) URL",
        ) from exc
    if parsed.scheme.lower() not in {"http", "https"} or not parsed.netloc or not parsed.hostname:
        raise HTTPException(
            status_code=409,
            detail="Manual action blocked_url must be a valid http(s) URL",
        )
    return cleaned


def reserve_remote_debugging_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _is_default_browser_profile_path(browser_profile_path: str) -> bool:
    normalized = normalize_browser_profile_path(browser_profile_path)
    if not normalized:
        return True

    parts = PureWindowsPath(normalized).parts
    # Reject the whole OS-managed tree, including named profiles and nested
    # directories. The helper may receive either host or container paths.
    roots = (
        ("google", "chrome", "user data"),
        ("microsoft", "edge", "user data"),
        ("chromium", "user data"),
        ("library", "application support", "google", "chrome"),
        ("library", "application support", "microsoft edge"),
        ("library", "application support", "chromium"),
        (".config", "google-chrome"),
        (".config", "microsoft-edge"),
        (".config", "chromium"),
    )
    return any(
        parts[index:index + len(root)] == root
        for root in roots
        for index in range(len(parts) - len(root) + 1)
    )


def probe_live_browser_session(session: Any) -> bool:
    debug_port = getattr(session, "debug_port", None)
    if not debug_port or isinstance(debug_port, bool):
        return False

    try:
        with _LOOPBACK_HTTP_OPENER.open(
            f"http://127.0.0.1:{int(debug_port)}/json/version",
            timeout=1.0,
        ) as response:
            payload = json.loads(response.read().decode("utf-8"))
    except (OSError, URLError, HTTPClientException, ValueError, TimeoutError):
        return False

    return isinstance(payload, dict) and bool(
        payload.get("webSocketDebuggerUrl") or payload.get("Browser")
    )


def _ensure_non_default_browser_profile(browser_profile_path: str) -> None:
    if _is_default_browser_profile_path(browser_profile_path):
        raise HTTPException(
            status_code=409,
            detail="Remote debugging requires a non-default automation browser profile",
        )


def _allowed_host_browser_profile_roots() -> tuple[Path, ...]:
    roots: list[Path] = []
    seen: set[Path] = set()
    for base in (Path.cwd(), Path(__file__).resolve().parents[1]):
        for marker in (".host_browser_profiles", "runtime"):
            candidate = (base / marker).resolve(strict=False)
            if candidate not in seen:
                seen.add(candidate)
                roots.append(candidate)
    return tuple(roots)


def _is_within_allowed_profile_roots(profile_path: Path) -> bool:
    if ".." in profile_path.parts:
        return False
    resolved = profile_path.expanduser().resolve(strict=False)
    for allowed_root in _allowed_host_browser_profile_roots():
        if resolved != allowed_root and resolved.is_relative_to(allowed_root):
            return True
    # A configured profile authorizes that directory and its worker slots.
    # Its parent can be a shared location such as the operator's home directory.
    base = Path(strip_worker_profile_suffix(str(resolved)))
    for configured in (
        settings.jobsdb_headed_browser_user_data_dir,
        settings.offertoday_headed_browser_user_data_dir,
        settings.linkedin_social_browser_user_data_dir,
    ):
        if not configured:
            continue
        allowed = Path(configured).expanduser().resolve(strict=False)
        if base == allowed or resolved.is_relative_to(allowed):
            return True
        if configured == settings.jobsdb_headed_browser_user_data_dir and (
            base.parent == allowed.parent
            and base.name in {*SOURCE_BROWSER_PROFILE_DIR_NAMES.values(), "linkedin-social-browser-profile"}
        ):
            return True
    return False


def _resolve_host_browser_profile_path(browser_profile_path: str) -> Path:
    """Translate a container bind-mount path to the local host path.

    The API worker sees the repository's backend directory as ``/app`` while
    the host helper sees it as ``<repo>/backend``. Keep the API-visible path
    in the registry, but pass the local path to the browser process.
    """

    raw_path = Path(str(browser_profile_path or "").strip()).expanduser()
    if ".." in raw_path.parts:
        return raw_path
    if raw_path.exists() or raw_path.parent.exists():
        return raw_path

    fallback_candidate: Path | None = None
    for marker in (".host_browser_profiles", "runtime"):
        try:
            marker_index = raw_path.parts.index(marker)
        except ValueError:
            continue

        suffix = raw_path.parts[marker_index + 1:]
        if not suffix or ".." in suffix:
            continue
        for root in (Path.cwd(), Path(__file__).resolve().parents[1]):
            marker_root = (root / marker).resolve(strict=False)
            candidate = root / marker / Path(*suffix)
            resolved_candidate = candidate.resolve(strict=False)
            if resolved_candidate == marker_root or not resolved_candidate.is_relative_to(marker_root):
                continue
            if candidate.exists() or candidate.parent.exists():
                return candidate
            if fallback_candidate is None and (
                marker_root.exists() or root == Path(__file__).resolve().parents[1]
            ):
                fallback_candidate = candidate
    return fallback_candidate or raw_path


def _require_host_browser_profile_parent(profile_path: Path) -> None:
    if ".." in profile_path.parts:
        raise HTTPException(
            status_code=409,
            detail="Browser profile path contains invalid traversal segments.",
        )
    resolved = profile_path.expanduser().resolve(strict=False)
    _ensure_non_default_browser_profile(str(resolved))
    if _is_within_allowed_profile_roots(profile_path):
        profile_path.parent.mkdir(parents=True, exist_ok=True)
        return
    raise HTTPException(
        status_code=409,
        detail=(
            "Browser profile path is not available on the helper host. "
            "Set JOBSDB_HEADED_BROWSER_USER_DATA_DIR to the host-side path "
            "for the shared automation profile."
        ),
    )


def _get_db_session():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


def _load_manual_action_payload(
    db: Session,
    *,
    crawl_job_id: UUID,
    crawl_job_repository: CrawlJobRepository,
) -> dict[str, Any]:
    crawl_job = crawl_job_repository.get_crawl_job_by_id(db, crawl_job_id)
    if crawl_job is None:
        raise HTTPException(status_code=404, detail=f"Crawl job not found: {crawl_job_id}")
    if crawl_job.status != "manual_action_required":
        raise HTTPException(
            status_code=409,
            detail=f"Crawl job must be manual_action_required (got {crawl_job.status})",
        )

    latest_event = crawl_job_repository.get_latest_manual_action_event(db, crawl_job_id)
    if latest_event is None:
        raise HTTPException(status_code=409, detail="Crawl job has no resumable manual action payload")

    latest_event_payload = dict(latest_event.payload or {})
    normalized_source = str(crawl_job.source_site or "").strip().lower()
    default_profile_path = (
        settings.offertoday_headed_browser_user_data_dir
        if normalized_source == "offertoday"
        else derive_source_browser_profile_path(
            normalized_source,
            settings.jobsdb_headed_browser_user_data_dir,
        )
    )
    default_channel = (
        settings.offertoday_headed_browser_channel
        if normalized_source == "offertoday"
        else settings.jobsdb_headed_browser_channel
    )
    effective_request_payload = (
        latest_event_payload.get("request_payload")
        or crawl_job.request_payload
        or {}
    )
    source_site_str = normalized_source or str(crawl_job.source_site or "")
    manual_action = normalize_manual_action_payload(
        latest_event_payload.get("manual_action"),
        source_site=source_site_str,
        request_payload=effective_request_payload,
        default_browser_channel=default_channel,
        default_browser_profile_path=default_profile_path,
    )
    if not manual_action:
        raise HTTPException(status_code=409, detail="Manual action payload is empty")

    crawl_phase = str(effective_request_payload.get("crawl_phase") or "").strip().lower()
    worker_count = 1
    if crawl_phase == "detail":
        worker_count = clamp_worker_count(
            effective_request_payload.get("detail_concurrency"),
            default=1,
        )
    elif crawl_phase == "listing":
        raw_categories = effective_request_payload.get("category_ids") or []
        if isinstance(raw_categories, (list, tuple)) and len(raw_categories) > 1:
            try:
                from app.services.scraper_pacing_settings_service import (
                    ScraperPacingSettingsService,
                )

                configured_listing = ScraperPacingSettingsService(
                    db
                ).resolve_concurrency(source_site_str, phase="listing")
                worker_count = clamp_worker_count(
                    min(configured_listing, len(raw_categories)),
                    default=1,
                )
            except Exception:  # noqa: BLE001
                worker_count = 1
    manual_action["worker_count"] = worker_count
    return manual_action


def _normalize_browser_channel(browser_channel: str | None) -> str:
    normalized = str(browser_channel or "").strip().lower()
    return "msedge" if normalized == "edge" else normalized


def _default_browser_executable(
    browser_channel: str,
    *,
    platform_name: str | None = None,
) -> str | None:
    """Find a locally installed branded browser on any supported host OS.

    Playwright's channel names are not executable names on macOS.  In
    particular, the ``chromium`` channel is commonly the bundled Playwright
    browser and has no ``chromium`` app in ``/Applications``.  That bundled
    fallback is resolved separately by :func:`_playwright_chromium_executable`
    so this function remains a cheap, deterministic system lookup.
    """

    normalized = _normalize_browser_channel(browser_channel)
    platform_name = platform_name or sys.platform
    command_names: dict[str, tuple[str, ...]] = {
        "chromium": ("chromium", "chromium-browser"),
        "chrome": ("google-chrome", "google-chrome-stable", "chrome"),
        "msedge": ("microsoft-edge", "msedge"),
    }
    app_names: dict[str, tuple[str, ...]] = {
        "chromium": ("Chromium.app",),
        "chrome": ("Google Chrome.app",),
        "msedge": ("Microsoft Edge.app",),
    }

    if platform_name.startswith("win"):
        windows_candidates = {
            "msedge": (
                r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
                r"C:\Program Files\Microsoft\Edge\Application\msedge.exe",
            ),
            "chrome": (
                r"C:\Program Files (x86)\Google\Chrome\Application\chrome.exe",
                r"C:\Program Files\Google\Chrome\Application\chrome.exe",
            ),
            "chromium": (),
        }
        candidates = windows_candidates.get(normalized, ())
    elif platform_name == "darwin":
        candidates = tuple(
            str(Path(root) / app_name / "Contents" / "MacOS" / app_name.removesuffix(".app"))
            for root in ("/Applications", str(Path.home() / "Applications"))
            for app_name in app_names.get(normalized, ())
        )
    else:
        linux_candidates = {
            "chromium": ("/usr/bin/chromium", "/usr/bin/chromium-browser"),
            "chrome": ("/usr/bin/google-chrome", "/usr/bin/google-chrome-stable"),
            "msedge": ("/usr/bin/microsoft-edge", "/usr/bin/microsoft-edge-stable"),
        }
        candidates = linux_candidates.get(normalized, ())

    for candidate in candidates:
        path = Path(candidate).expanduser()
        if path.is_file() and os.access(path, os.X_OK):
            return str(path)

    for command_name in command_names.get(normalized, ()):
        resolved = shutil.which(command_name)
        if resolved:
            return resolved
    return None


def _playwright_chromium_executable() -> str | None:
    """Return the installed Playwright Chromium binary, when available."""

    try:
        from playwright.sync_api import sync_playwright

        playwright = sync_playwright().start()
        try:
            executable_path = str(playwright.chromium.executable_path or "").strip()
        finally:
            playwright.stop()
    except Exception as exc:  # pragma: no cover - depends on host installation
        logger.debug("Unable to resolve Playwright Chromium executable: %s", type(exc).__name__)
        return None

    path = Path(executable_path).expanduser()
    if path.is_file() and os.access(path, os.X_OK):
        return str(path)
    return None


def _resolve_browser_executable(
    browser_channel: str,
    *,
    configured_executable_path: str | None = None,
    platform_name: str | None = None,
) -> str | None:
    configured = str(configured_executable_path or "").strip()
    if configured:
        path = Path(configured).expanduser()
        return str(path) if path.is_file() and os.access(path, os.X_OK) else None

    resolved_platform = platform_name or sys.platform
    executable_path = _default_browser_executable(
        browser_channel,
        platform_name=resolved_platform,
    )
    if executable_path:
        return executable_path
    if _normalize_browser_channel(browser_channel) == "chromium":
        playwright_executable = _playwright_chromium_executable()
        if playwright_executable:
            return playwright_executable
        if resolved_platform.startswith("win") or (platform_name is None and os.name == "nt"):
            for fallback_channel in ("msedge", "chrome"):
                fallback_executable = _default_browser_executable(
                    fallback_channel,
                    platform_name=resolved_platform,
                )
                if fallback_executable:
                    return fallback_executable
    return None


def _configured_executable_path_for_source(source_site: str | None) -> str | None:
    normalized_source = str(source_site or "").strip().lower()
    if normalized_source == "offertoday":
        return (
            settings.offertoday_headed_browser_executable_path
            or settings.jobsdb_headed_browser_executable_path
        )
    return settings.jobsdb_headed_browser_executable_path


def launch_browser_process(
    *,
    browser_channel: str,
    browser_profile_path: str,
    blocked_url: str,
    source_site: str | None = None,
    live_browser_registry: LiveBrowserRegistry | None = None,
    port_reserver: Callable[[], int] = reserve_remote_debugging_port,
    process_launcher: Callable[..., subprocess.Popen] = subprocess.Popen,
) -> dict[str, Any]:
    validated_url = _validate_manual_action_url(blocked_url)
    host_profile_path = _resolve_host_browser_profile_path(browser_profile_path)
    _require_host_browser_profile_parent(host_profile_path)
    executable_path = _resolve_browser_executable(
        browser_channel,
        configured_executable_path=_configured_executable_path_for_source(source_site),
    )
    if not executable_path:
        raise HTTPException(
            status_code=409,
            detail=(
                f"Unsupported or unavailable browser channel: {browser_channel}. "
                "Install the browser or set JOBSDB_HEADED_BROWSER_EXECUTABLE_PATH "
                "to its executable."
            ),
        )
    _ensure_non_default_browser_profile(browser_profile_path)

    debug_port = int(port_reserver())
    logger.info(
        "manual_action_browser_launch",
        extra={
            "source_site": source_site,
            "browser_channel": browser_channel,
            "browser_profile_path": browser_profile_path,
            "blocked_url": validated_url,
            "debug_port": debug_port,
        },
    )

    process_launcher(
        [
            executable_path,
            f"--user-data-dir={host_profile_path}",
            "--remote-debugging-address=127.0.0.1",
            f"--remote-debugging-port={debug_port}",
            "--no-first-run",
            "--no-default-browser-check",
            "--new-window",
            validated_url,
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        stdin=subprocess.DEVNULL,
        close_fds=True,
    )
    registry = live_browser_registry or get_live_browser_registry()
    session = registry.register(
        browser_channel=browser_channel,
        browser_profile_path=browser_profile_path,
        blocked_url=validated_url,
        debug_port=debug_port,
        status="live",
    )
    return session.to_dict()


def _build_screenshot_payload(screenshot_bytes: bytes) -> dict[str, Any]:
    encoded_image = base64.b64encode(screenshot_bytes).decode("ascii")
    filename = f"manual-action-{int(time.time())}.png"
    return {
        "filename": filename,
        "content_type": "image/png",
        "image_base64": encoded_image,
    }


def capture_manual_action_screenshot(
    *,
    browser_channel: str,
    browser_profile_path: str,
    blocked_url: str,
    source_site: str | None = None,
    crawl_job_id: UUID | None = None,
    resume_strategy: str | None = None,
    live_browser_registry: LiveBrowserRegistry | None = None,
    session_reachability_probe: Callable[[Any], bool] = probe_live_browser_session,
) -> dict[str, Any]:
    from playwright.sync_api import sync_playwright

    validated_url = _validate_manual_action_url(blocked_url)
    registry = live_browser_registry or get_live_browser_registry()
    selected_strategy = str(resume_strategy or "").strip() or RESUME_STRATEGY_FRESH_PROFILE
    playwright = sync_playwright().start()
    try:
        if selected_strategy == RESUME_STRATEGY_REUSE_OPEN_BROWSER:
            live_session = _get_reusable_live_browser_session(
                registry=registry,
                browser_profile_path=browser_profile_path,
                reachability_probe=session_reachability_probe,
            )
            if live_session is not None:
                logger.info(
                    "manual_action_registry_reuse_hit",
                    extra={
                        "crawl_job_id": crawl_job_id,
                        "strategy": selected_strategy,
                        "browser_channel": browser_channel,
                        "browser_profile_path": browser_profile_path,
                        "debug_port": live_session.debug_port,
                    },
                )
                logger.info(
                    "manual_action_screenshot_attach_attempt",
                    extra={
                        "crawl_job_id": crawl_job_id,
                        "strategy": selected_strategy,
                        "browser_channel": browser_channel,
                        "browser_profile_path": browser_profile_path,
                        "debug_port": live_session.debug_port,
                    },
                )
                browser = None
                page = None
                created_page = False
                try:
                    browser = playwright.chromium.connect_over_cdp(
                        f"http://127.0.0.1:{live_session.debug_port}"
                    )
                    context = browser.contexts[0] if browser.contexts else None
                    if context is None:
                        raise RuntimeError("Attached browser exposes no reusable context")
                    open_page = next(
                        (
                            candidate
                            for candidate in (getattr(context, "pages", ()) or ())
                            if not page_is_closed(candidate)
                        ),
                        None,
                    )
                    if open_page is None:
                        page = context.new_page()
                        created_page = True
                    else:
                        page = open_page
                    page.goto(validated_url, wait_until="domcontentloaded", timeout=30_000)
                    page.wait_for_timeout(1500)
                    screenshot_bytes = page.screenshot(type="png", full_page=True)
                    logger.info(
                        "manual_action_screenshot_attach_success",
                        extra={
                            "crawl_job_id": crawl_job_id,
                            "strategy": selected_strategy,
                            "browser_channel": browser_channel,
                            "browser_profile_path": browser_profile_path,
                            "debug_port": live_session.debug_port,
                        },
                    )
                    return _build_screenshot_payload(screenshot_bytes)
                except Exception as exc:
                    logger.info(
                        "manual_action_screenshot_attach_failure",
                        extra={
                            "crawl_job_id": crawl_job_id,
                            "strategy": selected_strategy,
                            "browser_channel": browser_channel,
                            "browser_profile_path": browser_profile_path,
                            "debug_port": live_session.debug_port,
                            "error": str(exc),
                        },
                    )
                finally:
                    if created_page and page is not None:
                        with suppress(Exception):
                            page.close()
                    if browser is not None and hasattr(browser, "close"):
                        with suppress(Exception):
                            browser.close()

            logger.info(
                "manual_action_screenshot_fallback_selected",
                extra={
                    "crawl_job_id": crawl_job_id,
                    "strategy": selected_strategy,
                    "browser_channel": browser_channel,
                    "browser_profile_path": browser_profile_path,
                },
            )

        launch_kwargs: dict[str, Any] = {
            "user_data_dir": str(_resolve_host_browser_profile_path(browser_profile_path)),
            "headless": True,
        }
        _require_host_browser_profile_parent(Path(launch_kwargs["user_data_dir"]))
        if browser_channel:
            launch_kwargs["channel"] = browser_channel
        executable_path = _configured_executable_path_for_source(source_site)
        if executable_path:
            launch_kwargs["executable_path"] = executable_path

        context = playwright.chromium.launch_persistent_context(**launch_kwargs)
        try:
            page = context.pages[0] if context.pages else context.new_page()
            page.goto(validated_url, wait_until="domcontentloaded", timeout=30_000)
            screenshot_bytes = page.screenshot(type="png", full_page=True)
        finally:
            context.close()
        return _build_screenshot_payload(screenshot_bytes)
    finally:
        playwright.stop()


def _list_browser_processes(
    *,
    process_runner: Callable[..., subprocess.CompletedProcess] = subprocess.run,
) -> list[dict[str, Any]]:
    browser_names = {
        "chrome",
        "google chrome",
        "google chrome for testing",
        "chromium",
        "chromium-browser",
        "msedge",
        "microsoft edge",
    }
    if os.name == "nt":
        try:
            result = process_runner(
                [
                    "powershell",
                    "-NoProfile",
                    "-Command",
                    (
                        "Get-CimInstance Win32_Process -Filter "
                        "\"Name='msedge.exe' OR Name='chrome.exe' OR Name='chromium.exe'\" | "
                        "Select-Object ProcessId,Name,CommandLine | ConvertTo-Json -Compress"
                    ),
                ],
                capture_output=True,
                text=True,
                check=False,
            )
        except OSError:
            logger.warning("Windows browser process listing failed due to OSError")
            return []
        if result.returncode != 0 or not (result.stdout or "").strip():
            return []

        try:
            payload = json.loads(result.stdout)
        except (json.JSONDecodeError, ValueError, TypeError):
            logger.warning("Windows browser process listing returned invalid JSON")
            return []
        if isinstance(payload, dict):
            payload = [payload]
        if not isinstance(payload, list):
            return []

        processes: list[dict[str, Any]] = []
        for row in payload:
            if not isinstance(row, dict) or row.get("ProcessId") is None:
                continue
            try:
                pid = int(row["ProcessId"])
            except (TypeError, ValueError):
                continue
            processes.append(
                {
                    "pid": pid,
                    "name": str(row.get("Name") or ""),
                    "command_line": str(row.get("CommandLine") or ""),
                }
            )
        return processes

    psutil_mod: Any
    try:
        import psutil as _psutil

        psutil_mod = _psutil
    except ImportError:
        psutil_mod = None

    processes = []
    if psutil_mod is not None:
        psutil_incomplete = False
        for process in psutil_mod.process_iter(["pid", "name", "cmdline"]):
            try:
                info = process.info
            except (psutil_mod.AccessDenied, psutil_mod.NoSuchProcess):
                psutil_incomplete = True
                continue
            name = str(info.get("name") or "")
            if name.lower().removesuffix(".app") not in browser_names:
                continue
            command_line = info.get("cmdline")
            if not command_line:
                # On macOS, transient or sandboxed browser helper processes can report
                # an empty/None cmdline via psutil; skip them rather than crashing.
                psutil_incomplete = True
                continue
            raw_pid = info.get("pid")
            if raw_pid is None:
                continue
            cmdline_tokens = [str(item) for item in command_line]
            processes.append(
                {
                    "pid": int(raw_pid),
                    "name": name,
                    "cmdline": cmdline_tokens,
                    "command_line": shlex.join(cmdline_tokens),
                }
            )
        if not psutil_incomplete:
            return processes

    try:
        result = process_runner(
            ["ps", "-eo", "pid=,comm=,stat=,args="],
            capture_output=True,
            text=True,
            check=False,
        )
    except OSError:
        logger.warning("POSIX browser process listing failed due to OSError")
        return processes
    if result.returncode != 0 or not (result.stdout or "").strip():
        return processes

    seen_pids = {int(proc["pid"]) for proc in processes}
    for raw_line in result.stdout.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        parts = line.split(None, 3)
        if len(parts) < 3:
            continue
        try:
            pid = int(parts[0])
        except ValueError:
            continue
        comm = Path(parts[1]).name
        stat = parts[2]
        if stat.upper().startswith("Z"):
            continue
        args_str = parts[3] if len(parts) > 3 else ""
        # On macOS, app paths like "/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge"
        # contain spaces in `comm`, so also detect browser names directly from the full line.
        try:
            cmdline_tokens = shlex.split(args_str) if args_str else []
        except ValueError:
            cmdline_tokens = args_str.split()
        exe_name = Path(cmdline_tokens[0]).name if cmdline_tokens else comm
        matched_name = next(
            (
                candidate
                for candidate in (comm, exe_name)
                if candidate.lower().removesuffix(".app") in browser_names
            ),
            None,
        )
        if matched_name is None:
            lowered_line = line.lower()
            matched_name = next(
                (name for name in browser_names if f"/{name}" in lowered_line or f"{name}.app" in lowered_line),
                None,
            )
            if matched_name is not None and "--user-data-dir" in line:
                args_str = line[line.find("/"):] if "/" in line else args_str
                try:
                    cmdline_tokens = shlex.split(args_str)
                except ValueError:
                    cmdline_tokens = args_str.split()
        if matched_name is None or pid in seen_pids:
            continue
        seen_pids.add(pid)
        processes.append(
            {
                "pid": pid,
                "name": matched_name,
                "cmdline": cmdline_tokens,
                "command_line": args_str,
            }
        )
    return processes


def _kill_process(
    pid: int,
    *,
    process_runner: Callable[..., subprocess.CompletedProcess] = subprocess.run,
) -> bool:
    if os.name == "nt":
        result = process_runner(
            ["taskkill", "/PID", str(pid), "/F"],
            capture_output=True,
            text=True,
            check=False,
        )
        return bool(result.returncode == 0)

    try:
        os.kill(int(pid), signal.SIGTERM)
    except ProcessLookupError:
        return True
    except OSError:
        return False
    return True


def _extract_user_data_dir_argument(command_line: str | Sequence[str]) -> str | None:
    if isinstance(command_line, (list, tuple)):
        tokens = [str(item) for item in command_line]
        for index, token in enumerate(tokens):
            stripped = token.strip().strip('"').strip("'")
            if stripped.lower().startswith("--user-data-dir="):
                raw_value = stripped.split("=", 1)[1].strip().strip('"').strip("'")
                normalized = normalize_browser_profile_path(raw_value)
                return normalized or None
            if stripped.lower() == "--user-data-dir" and index + 1 < len(tokens):
                raw_value = tokens[index + 1].strip().strip('"').strip("'")
                normalized = normalize_browser_profile_path(raw_value)
                return normalized or None
        return None

    raw = str(command_line or "")
    match = re.search(
        r'"--user-data-dir=([^"]+)"|\'--user-data-dir=([^\']+)\'|--user-data-dir=(?:"([^"]+)"|\'([^\']+)\'|([^\s"\']+))',
        raw,
        re.IGNORECASE,
    )
    if match:
        raw_value = next(group for group in match.groups() if group is not None)
    else:
        space_match = re.search(
            r'--user-data-dir\s+(?:"([^"]+)"|\'([^\']+)\'|([^\s"\']+))',
            raw,
            re.IGNORECASE,
        )
        if not space_match:
            return None
        raw_value = next(group for group in space_match.groups() if group is not None)
    normalized = normalize_browser_profile_path(raw_value)
    return normalized or None


def _matching_profile_process_pids(
    *,
    browser_channel: str,
    browser_profile_path: str,
    processes: list[dict[str, Any]],
) -> list[int]:
    normalized_channel = str(browser_channel or "").strip().lower()
    normalized_profile = normalize_browser_profile_path(browser_profile_path)
    if not normalized_profile:
        raise HTTPException(status_code=409, detail="Manual action is missing browser_profile_path")

    chromium_names = {
        "chromium",
        "chromium-browser",
        "chrome",
        "google chrome",
        "google chrome for testing",
    }
    if os.name == "nt":
        chromium_names = chromium_names | {"msedge", "microsoft edge"}

    matched_pids: list[int] = []
    for process in processes:
        process_name = str(process.get("name") or "").strip().lower()
        process_name = process_name.removesuffix(".exe").removesuffix(".app")
        channel_names = {
            "msedge": {"msedge", "microsoft edge"},
            "chrome": {"chrome", "google chrome", "google chrome for testing"},
            "chromium": chromium_names,
        }.get(_normalize_browser_channel(normalized_channel))
        if channel_names is not None and process_name not in channel_names:
            continue
        command_input = process.get("cmdline") or str(process.get("command_line") or "")
        user_data_dir = _extract_user_data_dir_argument(command_input)
        if user_data_dir == normalized_profile:
            matched_pids.append(int(process["pid"]))
    return matched_pids


def close_profile_windows(
    *,
    browser_channel: str,
    browser_profile_path: str,
    live_browser_registry: LiveBrowserRegistry | None = None,
    process_lister: Callable[[], list[dict[str, Any]]] | None = None,
    process_killer: Callable[[int], bool] | None = None,
) -> dict[str, int]:
    process_lister = process_lister or _list_browser_processes
    process_killer = process_killer or _kill_process
    host_profile_path = _resolve_host_browser_profile_path(browser_profile_path)
    _require_host_browser_profile_parent(host_profile_path)

    matched_pids = _matching_profile_process_pids(
        browser_channel=browser_channel,
        browser_profile_path=str(host_profile_path),
        processes=process_lister(),
    )

    for pid in matched_pids:
        process_killer(pid)

    remaining_pids: set[int] = set(matched_pids)
    deadline = time.monotonic() + 2.0
    while remaining_pids and time.monotonic() < deadline:
        remaining_pids = set(
            _matching_profile_process_pids(
                browser_channel=browser_channel,
                browser_profile_path=str(host_profile_path),
                processes=process_lister(),
            )
        )
        if remaining_pids:
            time.sleep(0.1)
    closed_count = len([pid for pid in matched_pids if pid not in remaining_pids])

    registry = live_browser_registry or get_live_browser_registry()
    if not remaining_pids:
        registry.remove(browser_profile_path)

    return {
        "matched_processes": len(matched_pids),
        "closed_processes": closed_count,
    }


def _get_reusable_live_browser_session(
    *,
    registry: LiveBrowserRegistry,
    browser_profile_path: str,
    reachability_probe: Callable[[Any], bool],
):
    session = registry.get(browser_profile_path)
    if session is None:
        return None
    if reachability_probe(session):
        registry.touch(browser_profile_path, status="live")
        return registry.get(browser_profile_path)
    registry.mark_stale(browser_profile_path)
    return None


def _open_url_in_live_browser_session(
    session: Any,
    blocked_url: str,
) -> bool:
    debug_port = getattr(session, "debug_port", None)
    if not debug_port:
        return False
    try:
        target_url = _validate_manual_action_url(blocked_url)
    except HTTPException:
        return False
    encoded_url = quote(target_url, safe=":/?#[]@!$&'()*+,;=%")
    endpoint = f"http://127.0.0.1:{int(debug_port)}/json/new?{encoded_url}"
    for method in ("PUT", "GET"):
        try:
            request = Request(endpoint, method=method)
            with _LOOPBACK_HTTP_OPENER.open(request, timeout=2.0) as response:
                response.read()
            return True
        except HTTPError as exc:
            if method == "PUT" and exc.code == 405:
                continue
            logger.debug("Unable to open URL in live browser session via %s: HTTP %s", method, exc.code)
            return False
        except (OSError, URLError, ValueError, TimeoutError) as exc:
            logger.debug("Unable to open URL in live browser session via %s: %s", method, type(exc).__name__)
            return False
    return False


def _wait_for_live_browser_session_ready(
    *,
    registry: LiveBrowserRegistry,
    browser_profile_path: str,
    reachability_probe: Callable[[Any], bool],
    timeout_seconds: float = 10.0,
    poll_interval_seconds: float = 0.1,
):
    deadline = time.time() + max(float(timeout_seconds), 0.0)
    while time.time() < deadline:
        session = registry.get(browser_profile_path)
        if session is not None and reachability_probe(session):
            registry.touch(browser_profile_path, status="live")
            return registry.get(browser_profile_path)
        time.sleep(max(float(poll_interval_seconds), 0.01))
    return None


def _register_launch_result(
    *,
    registry: LiveBrowserRegistry,
    browser_channel: str,
    browser_profile_path: str,
    blocked_url: str,
    launch_result: dict[str, Any],
) -> dict[str, Any]:
    existing = registry.get(browser_profile_path)
    if existing is not None and int(existing.debug_port) == int(launch_result.get("debug_port") or 0):
        return existing.to_dict()

    session = registry.register(
        browser_channel=str(launch_result.get("browser_channel") or browser_channel),
        browser_profile_path=str(launch_result.get("browser_profile_path") or browser_profile_path),
        blocked_url=str(launch_result.get("blocked_url") or blocked_url),
        debug_port=int(launch_result.get("debug_port") or 0),
        status=str(launch_result.get("status") or "live"),
    )
    return session.to_dict()


def _resolve_cors_origins() -> list[str]:
    origins = [
        origin.strip()
        for origin in str(settings.cors_origins or "").split(",")
        if origin.strip()
    ]
    if not origins:
        origins = [
            "http://localhost:3000",
            "http://127.0.0.1:3000",
            "http://localhost:5173",
            "http://127.0.0.1:5173",
            "http://localhost:5174",
            "http://127.0.0.1:5174",
        ]
    elif any(origin in {"http://localhost:5173", "http://127.0.0.1:5173"} for origin in origins):
        for fallback_origin in ("http://localhost:5174", "http://127.0.0.1:5174"):
            if fallback_origin not in origins:
                origins.append(fallback_origin)
    return origins


def _callable_accepts_kwarg(func: Callable[..., Any], name: str) -> bool:
    try:
        params = inspect.signature(func).parameters
    except (TypeError, ValueError):
        return False
    return name in params or any(
        param.kind == inspect.Parameter.VAR_KEYWORD for param in params.values()
    )


def build_host_manual_action_helper_app(
    *,
    session_factory: Callable[[], Session] = SessionLocal,
    crawl_job_repository: CrawlJobRepository | None = None,
    browser_launcher: Callable[..., dict[str, Any]] = launch_browser_process,
    close_profile_windows: Callable[..., dict[str, int]] = close_profile_windows,
    screenshot_capturer: Callable[..., dict[str, Any]] = capture_manual_action_screenshot,
    process_lister: Callable[[], list[dict[str, Any]]] | None = None,
    process_killer: Callable[[int], bool] | None = None,
    live_browser_registry: LiveBrowserRegistry | None = None,
    session_reachability_probe: Callable[[Any], bool] = probe_live_browser_session,
) -> FastAPI:
    crawl_job_repository = crawl_job_repository or CrawlJobRepository()
    live_browser_registry = live_browser_registry or get_live_browser_registry()
    app = FastAPI(title="Headed Manual Action Helper", docs_url=None, redoc_url=None)
    app.add_middleware(
        CORSMiddleware,
        allow_origins=_resolve_cors_origins(),
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    # All helper operations are synchronous (database, process, file and CDP I/O).
    # FastAPI runs regular def routes on its worker pool, keeping each Session
    # on one thread and keeping the event loop available for other requests.
    def read_manual_action(request: ManualActionRequest):
        db = session_factory()
        try:
            return _load_manual_action_payload(
                db,
                crawl_job_id=request.crawl_job_id,
                crawl_job_repository=crawl_job_repository,
            )
        finally:
            db.close()

    @app.get("/health")
    def health():
        sessions = live_browser_registry.list_sessions()
        return {
            "status": "ok",
            "total_sessions": len(sessions),
            "live_sessions": len([session for session in sessions if session.status == "live"]),
            "stale_sessions": len([session for session in sessions if session.status == "stale"]),
        }

    @app.post("/manual-actions/open-browser")
    def open_browser(request: ManualActionRequest):
        manual_action = read_manual_action(request)
        if wait_message := server_wait_message(manual_action):
            raise HTTPException(status_code=409, detail=wait_message)

        blocked_url = _validate_manual_action_url(str(manual_action.get("blocked_url") or ""))
        browser_channel = str(manual_action.get("browser_channel") or "").strip()
        browser_profile_path = str(manual_action.get("browser_profile_path") or "").strip()
        source_site = str(manual_action.get("source_site") or "").strip().lower() or None
        if not browser_channel or not browser_profile_path:
            raise HTTPException(status_code=409, detail="Manual action is missing browser launch fields")
        requested_workers = clamp_worker_count(
            request.worker_count or manual_action.get("worker_count"),
            default=1,
        )
        profile_paths = derive_worker_profile_paths(browser_profile_path, requested_workers)
        for slot_profile in profile_paths:
            _ensure_non_default_browser_profile(slot_profile)

        sessions_payload: list[dict[str, Any]] = []
        for slot_profile in profile_paths:
            existing_session = _get_reusable_live_browser_session(
                registry=live_browser_registry,
                browser_profile_path=slot_profile,
                reachability_probe=session_reachability_probe,
            )
            if existing_session is not None:
                if str(existing_session.blocked_url or "").strip() != blocked_url:
                    _open_url_in_live_browser_session(
                        existing_session,
                        blocked_url,
                    )
                    existing_session = live_browser_registry.register(
                        browser_channel=existing_session.browser_channel or browser_channel,
                        browser_profile_path=slot_profile,
                        blocked_url=blocked_url,
                        debug_port=existing_session.debug_port,
                        status="live",
                    )
                logger.info(
                    "manual_action_registry_reuse_hit",
                    extra={
                        "crawl_job_id": request.crawl_job_id,
                        "strategy": RESUME_STRATEGY_REUSE_OPEN_BROWSER,
                        "source_site": source_site,
                        "browser_channel": browser_channel,
                        "browser_profile_path": slot_profile,
                        "debug_port": existing_session.debug_port,
                    },
                )
                sessions_payload.append(existing_session.to_dict())
                continue

            launcher_kwargs: dict[str, Any] = {
                "browser_channel": browser_channel,
                "browser_profile_path": slot_profile,
                "blocked_url": blocked_url,
                "live_browser_registry": live_browser_registry,
            }
            if _callable_accepts_kwarg(browser_launcher, "source_site"):
                launcher_kwargs["source_site"] = source_site
            launch_result = browser_launcher(
                **launcher_kwargs,
            )
            launch_payload = _register_launch_result(
                registry=live_browser_registry,
                browser_channel=browser_channel,
                browser_profile_path=slot_profile,
                blocked_url=blocked_url,
                launch_result=launch_result,
            )
            ready_session = _wait_for_live_browser_session_ready(
                registry=live_browser_registry,
                browser_profile_path=slot_profile,
                reachability_probe=session_reachability_probe,
            )
            if ready_session is None:
                stale_session = live_browser_registry.mark_stale(slot_profile)
                if stale_session is not None:
                    launch_payload = stale_session.to_dict()
                else:
                    launch_payload["status"] = "stale"
            sessions_payload.append(
                ready_session.to_dict() if ready_session is not None else launch_payload
            )

        primary_payload = dict(sessions_payload[0])
        primary_payload["requested_workers"] = requested_workers
        primary_payload["ready_workers"] = len(
            [
                s
                for s in sessions_payload
                if str(s.get("status") or "").lower() == "live"
                and int(s.get("debug_port") or 0) > 0
            ]
        )
        primary_payload["sessions"] = sessions_payload
        return primary_payload

    @app.post("/manual-actions/reuse-status")
    def reuse_status(request: ManualActionRequest):
        manual_action = read_manual_action(request)

        browser_profile_path = str(manual_action.get("browser_profile_path") or "").strip()
        if not browser_profile_path:
            raise HTTPException(status_code=409, detail="Manual action is missing browser_profile_path")
        requested_workers = clamp_worker_count(
            request.worker_count or manual_action.get("worker_count"),
            default=1,
        )
        profile_paths = derive_worker_profile_paths(browser_profile_path, requested_workers)
        for slot_profile in profile_paths:
            _ensure_non_default_browser_profile(slot_profile)

        live_sessions = []
        any_registered = False
        for slot_profile in profile_paths:
            if live_browser_registry.get(slot_profile) is not None:
                any_registered = True
            existing_session = _get_reusable_live_browser_session(
                registry=live_browser_registry,
                browser_profile_path=slot_profile,
                reachability_probe=session_reachability_probe,
            )
            if existing_session is not None:
                live_sessions.append(existing_session)

        if not live_sessions:
            reason = "live_browser_unreachable" if any_registered else "live_browser_not_found"
            return {
                "available": False,
                "reason": reason,
                "requested_workers": requested_workers,
                "ready_workers": 0,
                "sessions": [],
            }

        payload = live_sessions[0].to_dict()
        payload["available"] = True
        payload["requested_workers"] = requested_workers
        payload["ready_workers"] = len(live_sessions)
        payload["sessions"] = [session.to_dict() for session in live_sessions]
        return payload

    @app.post("/manual-actions/close-profile-windows")
    def close_windows(request: ManualActionRequest):
        manual_action = read_manual_action(request)

        browser_channel = str(manual_action.get("browser_channel") or "").strip()
        browser_profile_path = str(manual_action.get("browser_profile_path") or "").strip()
        if not browser_channel or not browser_profile_path:
            raise HTTPException(status_code=409, detail="Manual action is missing profile recovery fields")
        requested_workers = clamp_worker_count(
            request.worker_count or manual_action.get("worker_count"),
            default=1,
        )
        target_profiles = derive_worker_profile_paths(browser_profile_path, requested_workers)
        for extra_profile in derive_worker_profile_paths(browser_profile_path, MAX_ISOLATED_WORKERS)[
            requested_workers:
        ]:
            if live_browser_registry.get(extra_profile) is not None:
                target_profiles.append(extra_profile)

        if len(target_profiles) == 1:
            return close_profile_windows(
                browser_channel=browser_channel,
                browser_profile_path=target_profiles[0],
                live_browser_registry=live_browser_registry,
                process_lister=process_lister,
                process_killer=process_killer,
            )

        total_matched = 0
        total_closed = 0
        for slot_profile in target_profiles:
            result = close_profile_windows(
                browser_channel=browser_channel,
                browser_profile_path=slot_profile,
                live_browser_registry=live_browser_registry,
                process_lister=process_lister,
                process_killer=process_killer,
            )
            total_matched += int(result.get("matched_processes") or 0)
            total_closed += int(result.get("closed_processes") or 0)
        return {
            "matched_processes": total_matched,
            "closed_processes": total_closed,
        }

    @app.post("/manual-actions/capture-screenshot")
    def capture_screenshot(request: ManualActionRequest):
        manual_action = read_manual_action(request)
        if wait_message := server_wait_message(manual_action):
            raise HTTPException(status_code=409, detail=wait_message)

        blocked_url = _validate_manual_action_url(str(manual_action.get("blocked_url") or ""))
        browser_channel = str(manual_action.get("browser_channel") or "").strip()
        browser_profile_path = str(manual_action.get("browser_profile_path") or "").strip()
        source_site = str(manual_action.get("source_site") or "").strip().lower() or None
        if not browser_channel or not browser_profile_path:
            raise HTTPException(status_code=409, detail="Manual action is missing screenshot capture fields")
        screenshot_kwargs: dict[str, Any] = {
            "browser_channel": browser_channel,
            "browser_profile_path": browser_profile_path,
            "blocked_url": blocked_url,
            "crawl_job_id": request.crawl_job_id,
            "resume_strategy": str(
                manual_action.get("preferred_resume_strategy") or RESUME_STRATEGY_FRESH_PROFILE
            ),
            "live_browser_registry": live_browser_registry,
            "session_reachability_probe": session_reachability_probe,
        }
        if _callable_accepts_kwarg(screenshot_capturer, "source_site"):
            screenshot_kwargs["source_site"] = source_site
        return screenshot_capturer(
            **screenshot_kwargs,
        )

    def _resolve_social_request_profile_and_channel(
        request: LinkedInSocialBrowserActionRequest | None,
    ) -> tuple[str, str]:
        from app.leads.cdp_session import (
            LINKEDIN_SOCIAL_PROFILE_DIR_NAME,
            resolve_linkedin_social_browser_channel,
            resolve_linkedin_social_browser_profile_path,
        )

        requested_profile = (
            str(request.browser_profile_path or "").strip() if request is not None else ""
        )
        if requested_profile:
            if (
                PureWindowsPath(normalize_browser_profile_path(requested_profile)).name.lower()
                != LINKEDIN_SOCIAL_PROFILE_DIR_NAME
            ):
                raise HTTPException(
                    status_code=409,
                    detail=(
                        "LinkedIn Social browser endpoint only accepts the isolated "
                        f"'{LINKEDIN_SOCIAL_PROFILE_DIR_NAME}' profile."
                    ),
                )
            browser_profile_path = requested_profile
        else:
            browser_profile_path = resolve_linkedin_social_browser_profile_path() or ""

        requested_channel = (
            str(request.browser_channel or "").strip() if request is not None else ""
        )
        browser_channel = requested_channel or resolve_linkedin_social_browser_channel()
        if not browser_profile_path or not browser_channel:
            raise HTTPException(
                status_code=409,
                detail="LinkedIn Social browser profile configuration is missing",
            )
        _ensure_non_default_browser_profile(browser_profile_path)
        host_profile = _resolve_host_browser_profile_path(browser_profile_path)
        _require_host_browser_profile_parent(host_profile)
        configured = resolve_linkedin_social_browser_profile_path()
        if not configured or host_profile.resolve(strict=False) != (
            _resolve_host_browser_profile_path(configured).resolve(strict=False)
        ):
            raise HTTPException(status_code=409, detail="LinkedIn Social profile is not configured")
        return browser_profile_path, browser_channel

    @app.post("/manual-actions/linkedin-social/open-browser")
    def open_linkedin_social_browser(
        request: LinkedInSocialBrowserActionRequest | None = OPTIONAL_LINKEDIN_SOCIAL_BODY,
    ):
        from app.leads.cdp_session import (
            LINKEDIN_SOCIAL_ENTRY_URL,
            find_linkedin_social_live_session,
            probe_linkedin_social_browser_status,
        )

        browser_profile_path, browser_channel = _resolve_social_request_profile_and_channel(
            request
        )

        existing_session = _get_reusable_live_browser_session(
            registry=live_browser_registry,
            browser_profile_path=browser_profile_path,
            reachability_probe=session_reachability_probe,
        )
        if existing_session is None:
            matched_alias = find_linkedin_social_live_session(
                live_browser_registry,
                browser_profile_path,
            )
            if matched_alias is not None and session_reachability_probe(
                matched_alias,
            ):
                existing_session = matched_alias
                browser_profile_path = matched_alias.browser_profile_path

        if existing_session is None:
            launcher_kwargs: dict[str, Any] = {
                "browser_channel": browser_channel,
                "browser_profile_path": browser_profile_path,
                "blocked_url": LINKEDIN_SOCIAL_ENTRY_URL,
                "live_browser_registry": live_browser_registry,
            }
            if _callable_accepts_kwarg(browser_launcher, "source_site"):
                launcher_kwargs["source_site"] = "linkedin_social"
            launch_result = browser_launcher(
                **launcher_kwargs,
            )
            _register_launch_result(
                registry=live_browser_registry,
                browser_channel=browser_channel,
                browser_profile_path=browser_profile_path,
                blocked_url=LINKEDIN_SOCIAL_ENTRY_URL,
                launch_result=launch_result,
            )
            ready_social = _wait_for_live_browser_session_ready(
                registry=live_browser_registry,
                browser_profile_path=browser_profile_path,
                reachability_probe=session_reachability_probe,
            )
            if ready_social is None:
                live_browser_registry.mark_stale(browser_profile_path)

        status_snapshot = probe_linkedin_social_browser_status(
            registry=live_browser_registry,
            profile_path=browser_profile_path,
            cdp_host="127.0.0.1",
        )
        payload = status_snapshot.to_dict()
        if not payload.get("available"):
            session = live_browser_registry.get(browser_profile_path)
            if session is not None and int(getattr(session, "debug_port", 0) or 0) > 0:
                payload["debug_port"] = int(session.debug_port)
        return payload

    @app.get("/manual-actions/linkedin-social/status")
    def linkedin_social_browser_status():
        from app.leads.cdp_session import (
            probe_linkedin_social_browser_status,
            resolve_linkedin_social_browser_profile_path,
        )

        browser_profile_path = resolve_linkedin_social_browser_profile_path()
        status_snapshot = probe_linkedin_social_browser_status(
            registry=live_browser_registry,
            profile_path=browser_profile_path,
            cdp_host="127.0.0.1",
        )
        return status_snapshot.to_dict()

    @app.post("/manual-actions/linkedin-social/close-windows")
    def close_linkedin_social_browser_windows(
        request: LinkedInSocialBrowserActionRequest | None = OPTIONAL_LINKEDIN_SOCIAL_BODY,
    ):
        from app.leads.cdp_session import find_linkedin_social_live_session

        browser_profile_path, browser_channel = _resolve_social_request_profile_and_channel(
            request
        )
        existing = find_linkedin_social_live_session(
            live_browser_registry,
            browser_profile_path,
        )
        if existing is not None:
            browser_profile_path = existing.browser_profile_path
        return close_profile_windows(
            browser_channel=browser_channel,
            browser_profile_path=browser_profile_path,
            live_browser_registry=live_browser_registry,
            process_lister=process_lister,
            process_killer=process_killer,
        )

    return app


class HostManualActionHelperServer:
    def __init__(
        self,
        *,
        host: str | None = None,
        port: int | None = None,
        live_browser_registry: LiveBrowserRegistry | None = None,
        session_reachability_probe: Callable[[Any], bool] = probe_live_browser_session,
    ) -> None:
        import uvicorn

        self.host = host or settings.manual_action_helper_host
        self.port = int(port or settings.jobsdb_headed_manual_action_helper_port)
        self.live_browser_registry = live_browser_registry or get_live_browser_registry()
        self.session_reachability_probe = session_reachability_probe
        self.app = build_host_manual_action_helper_app(
            live_browser_registry=self.live_browser_registry,
            session_reachability_probe=self.session_reachability_probe,
        )
        self.server = uvicorn.Server(
            uvicorn.Config(
                self.app,
                host=self.host,
                port=self.port,
                log_level="warning",
                access_log=False,
            )
        )
        cast(Any, self.server).install_signal_handlers = lambda: None
        self.thread = threading.Thread(target=self.server.run, daemon=True)

    def start(self) -> None:
        self.live_browser_registry.revalidate(self.session_reachability_probe)
        self.thread.start()
        deadline = time.time() + 5
        while time.time() < deadline:
            if self.server.started:
                return
            if not self.thread.is_alive():
                break
            time.sleep(0.05)
        self.server.should_exit = True
        raise RuntimeError(
            f"Manual action helper failed to start on http://{self.host}:{self.port}"
        )

    def stop(self) -> None:
        self.server.should_exit = True
        if self.thread.is_alive():
            self.thread.join(timeout=5)
