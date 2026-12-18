"""Playwright-free CDP session resolution & login-state probing for isolated LinkedIn Social capture.

STRICT ISOLATION:
- Always resolves a dedicated ``linkedin-social-browser-profile`` directory that is
  strictly separate from the LinkedIn Jobs guest fallback profile (``linkedin-browser-profile``).
- Probes live browser status over plain CDP HTTP (``/json/version`` and ``/json/list``)
  so lean containers without Playwright (such as ``backend-api``) can inspect session
  readiness without disrupting open tabs or reading default-browser cookies.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
import json
from pathlib import Path, PureWindowsPath
from typing import Any, Callable, Literal
from urllib.error import URLError
from urllib.parse import urlsplit
from urllib.request import ProxyHandler, build_opener

from app.config import DEFAULT_RUNTIME_DIR, settings
from app.manual_actions.live_browser_registry import (
    LiveBrowserRegistry,
    get_live_browser_registry,
    is_live_browser_session,
    normalize_browser_profile_path,
)
from app.scraper.manual_action import resolve_manual_action_cdp_connect_host
from app.sources.linkedin.request import resolve_linkedin_browser_profile_path

LINKEDIN_SOCIAL_PROFILE_DIR_NAME = "linkedin-social-browser-profile"
LINKEDIN_SOCIAL_ENTRY_URL = "https://www.linkedin.com/feed/"

type LinkedInSocialSessionState = Literal[
    "browser_closed",
    "logged_out",
    "checkpoint_required",
    "logged_in_ready",
    "open_unverified",
]

_LOGGED_OUT_URL_MARKERS: tuple[str, ...] = (
    "/login",
    "/uas/login",
    "/authwall",
    "/signup",
    "/reg/",
    "session_redirect=",
)
_CHECKPOINT_URL_MARKERS: tuple[str, ...] = (
    "/checkpoint/",
    "/challenge",
    "/security/challenge",
)
_LOGGED_IN_PATH_MARKERS: tuple[str, ...] = (
    "/feed",
    "/search/results/",
    "/mynetwork",
    "/messaging",
    "/notifications",
    "/in/",
    "/company/",
    "/jobs",
    "/posts/",
)


@dataclass(frozen=True, slots=True)
class LinkedInSocialSessionStatus:
    """Real-time readiness snapshot for the isolated LinkedIn Social browser."""

    status: LinkedInSocialSessionState
    available: bool
    ready_for_capture: bool
    browser_profile_path: str | None
    browser_channel: str
    debug_port: int | None
    active_url: str | None
    active_title: str | None
    message: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def resolve_linkedin_social_browser_channel() -> str:
    """Return the browser channel used for the isolated LinkedIn Social browser."""
    configured = str(settings.linkedin_social_browser_channel or "").strip()
    if configured:
        return configured
    return str(settings.jobsdb_headed_browser_channel or "chromium").strip() or "chromium"


def resolve_linkedin_social_browser_profile_path() -> str | None:
    """Resolve the dedicated ``linkedin-social-browser-profile`` path.

    Strictly refuses to collide with the LinkedIn Jobs verification profile
    (``linkedin-browser-profile``).
    """
    configured = str(settings.linkedin_social_browser_user_data_dir or "").strip()
    if configured:
        candidate = Path(configured)
    else:
        base = str(settings.jobsdb_headed_browser_user_data_dir or "").strip()
        if base:
            base_path = Path(base)
            if base_path.name == LINKEDIN_SOCIAL_PROFILE_DIR_NAME:
                candidate = base_path
            else:
                candidate = base_path.parent / LINKEDIN_SOCIAL_PROFILE_DIR_NAME
        else:
            candidate = (
                DEFAULT_RUNTIME_DIR
                / "manual_actions"
                / LINKEDIN_SOCIAL_PROFILE_DIR_NAME
            )

    if candidate.name != LINKEDIN_SOCIAL_PROFILE_DIR_NAME:
        if not candidate.name:
            return None
        candidate = candidate.with_name(LINKEDIN_SOCIAL_PROFILE_DIR_NAME)
    if ".." in candidate.parts:
        return None
    # A symlink or a custom Jobs profile must not alias the authenticated one.
    for other in (
        resolve_linkedin_browser_profile_path(),
        settings.jobsdb_headed_browser_user_data_dir,
        settings.offertoday_headed_browser_user_data_dir,
    ):
        if other and candidate.expanduser().resolve() == Path(other).expanduser().resolve():
            return None
    return str(candidate)


def _fetch_cdp_json(url: str, *, timeout_s: float = 1.5) -> Any | None:
    try:
        opener = build_opener(ProxyHandler({}))
        with opener.open(url, timeout=timeout_s) as response:
            raw = response.read().decode("utf-8")
            return json.loads(raw)
    except (OSError, URLError, ValueError, TimeoutError):
        return None


def _is_linkedin_tab_url(raw_url: str | None) -> bool:
    raw = str(raw_url or "").strip()
    if not raw:
        return False
    try:
        parsed = urlsplit(raw)
    except ValueError:
        return False
    host = (parsed.hostname or "").rstrip(".").lower()
    return parsed.scheme.lower() in {"http", "https"} and (
        host == "linkedin.com" or host.endswith(".linkedin.com")
    )


def classify_linkedin_social_tabs(
    targets: list[dict[str, Any]],
) -> tuple[LinkedInSocialSessionState, str | None, str | None, str]:
    """Classify CDP ``/json/list`` targets into an operator-facing session state."""
    page_targets = [
        target
        for target in targets
        if isinstance(target, dict)
        and str(target.get("type") or "").lower() == "page"
    ]
    linkedin_pages = [
        target
        for target in page_targets
        if _is_linkedin_tab_url(target.get("url"))
    ]

    if not linkedin_pages:
        first_page = page_targets[0] if page_targets else None
        return (
            "open_unverified",
            str(first_page.get("url") or "").strip() or None if first_page else None,
            str(first_page.get("title") or "").strip() or None if first_page else None,
            "Isolated browser is open, but no LinkedIn tab was detected. Open linkedin.com/feed/ and sign in.",
        )

    # Fail-closed priority: checkpoint > logged_out > logged_in_ready > open_unverified
    for target in linkedin_pages:
        url = str(target.get("url") or "").strip()
        title = str(target.get("title") or "").strip() or None
        lowered_url = url.lower()
        lowered_title = (title or "").lower()
        if any(marker in lowered_url for marker in _CHECKPOINT_URL_MARKERS) or (
            "security verification" in lowered_title
            or "checkpoint" in lowered_title
        ):
            return (
                "checkpoint_required",
                url,
                title,
                "LinkedIn requires manual security verification in the isolated browser before capture can run.",
            )

    for target in linkedin_pages:
        url = str(target.get("url") or "").strip()
        title = str(target.get("title") or "").strip() or None
        lowered_url = url.lower()
        lowered_title = (title or "").lower()
        if any(marker in lowered_url for marker in _LOGGED_OUT_URL_MARKERS) or (
            "linkedin login" in lowered_title
            or "sign in" in lowered_title
            or "log in" in lowered_title
        ):
            return (
                "logged_out",
                url,
                title,
                "Isolated LinkedIn browser is open, but you are not signed in yet. Sign in manually to continue.",
            )

    for target in linkedin_pages:
        url = str(target.get("url") or "").strip()
        title = str(target.get("title") or "").strip() or None
        lowered_url = url.lower()
        lowered_title = (title or "").lower()
        if any(marker in lowered_url for marker in _LOGGED_IN_PATH_MARKERS):
            # Ignore transitional loading tabs (e.g. /feed/ before LinkedIn redirects to /login)
            # where Chromium still shows an empty title or the raw URL as the tab title.
            is_raw_url_title = (
                not lowered_title
                or lowered_title.startswith(("http://", "https://", "www.linkedin.com", "linkedin.com"))
                or lowered_title == "untitled"
            )
            if is_raw_url_title:
                continue
            return (
                "logged_in_ready",
                url,
                title,
                "Isolated LinkedIn Social browser is connected and signed in.",
            )

    primary = linkedin_pages[0]
    return (
        "open_unverified",
        str(primary.get("url") or "").strip() or None,
        str(primary.get("title") or "").strip() or None,
        "LinkedIn tab is open on an unclassified page. Navigate to linkedin.com/feed/ to confirm sign-in.",
    )


def _profile_basename(profile_path: str | None) -> str:
    normalized = normalize_browser_profile_path(str(profile_path or ""))
    if not normalized:
        return ""
    return PureWindowsPath(normalized).name.lower()


def find_linkedin_social_live_session(
    registry: LiveBrowserRegistry,
    profile_path: str | None = None,
):
    """Locate the isolated LinkedIn Social browser session across container/host path aliases."""
    resolved = profile_path or resolve_linkedin_social_browser_profile_path()
    if not resolved or _profile_basename(resolved) != LINKEDIN_SOCIAL_PROFILE_DIR_NAME:
        return None
    exact = registry.get(resolved)
    if exact is not None:
        return exact

    def mounted_suffix(path: str) -> tuple[str, ...] | None:
        parts = PureWindowsPath(normalize_browser_profile_path(path)).parts
        if ".." in parts:
            return None
        for marker in (".host_browser_profiles", "runtime"):
            if marker in parts:
                return parts[parts.index(marker):]
        return None

    suffix = mounted_suffix(resolved)
    if not suffix:
        return None
    candidates = [
        session for session in registry.list_sessions()
        if mounted_suffix(session.browser_profile_path) == suffix
    ]
    if not candidates:
        return None
    candidates.sort(
        key=lambda s: (
            1 if str(getattr(s, "status", "")).lower() == "live" else 0,
            getattr(s, "last_seen_at", None) or getattr(s, "launched_at", None),
        ),
        reverse=True,
    )
    return candidates[0]


def probe_linkedin_social_browser_status(
    *,
    registry: LiveBrowserRegistry | None = None,
    profile_path: str | None = None,
    cdp_host: str | None = None,
    timeout_s: float = 1.5,
    cdp_json_fetcher: Callable[[str], Any | None] | None = None,
) -> LinkedInSocialSessionStatus:
    """Inspect ``LiveBrowserRegistry`` + CDP HTTP endpoints for LinkedIn Social readiness."""
    resolved_profile = profile_path or resolve_linkedin_social_browser_profile_path()
    channel = resolve_linkedin_social_browser_channel()
    if not resolved_profile:
        return LinkedInSocialSessionStatus(
            status="browser_closed",
            available=False,
            ready_for_capture=False,
            browser_profile_path=None,
            browser_channel=channel,
            debug_port=None,
            active_url=None,
            active_title=None,
            message="LinkedIn Social browser profile path is not configured.",
        )

    active_registry = registry or get_live_browser_registry()
    session = find_linkedin_social_live_session(active_registry, resolved_profile)
    if not is_live_browser_session(session):
        return LinkedInSocialSessionStatus(
            status="browser_closed",
            available=False,
            ready_for_capture=False,
            browser_profile_path=resolved_profile,
            browser_channel=channel,
            debug_port=None,
            active_url=None,
            active_title=None,
            message="Isolated LinkedIn Social browser is not open. Launch it to sign in before capturing.",
        )

    debug_port = session.debug_port
    raw_host = cdp_host or settings.manual_action_cdp_host or settings.manual_action_helper_host
    connect_host = resolve_manual_action_cdp_connect_host(raw_host)
    fetcher = cdp_json_fetcher or (lambda url: _fetch_cdp_json(url, timeout_s=timeout_s))

    version_payload = fetcher(f"http://{connect_host}:{debug_port}/json/version")
    if not isinstance(version_payload, dict) or not (
        version_payload.get("webSocketDebuggerUrl") or version_payload.get("Browser")
    ):
        return LinkedInSocialSessionStatus(
            status="browser_closed",
            available=False,
            ready_for_capture=False,
            browser_profile_path=resolved_profile,
            browser_channel=session.browser_channel or channel,
            debug_port=debug_port,
            active_url=None,
            active_title=None,
            message="Registered LinkedIn Social browser session is no longer reachable. Re-open the browser.",
        )

    targets_payload = fetcher(f"http://{connect_host}:{debug_port}/json/list")
    targets = targets_payload if isinstance(targets_payload, list) else []
    state, active_url, active_title, message = classify_linkedin_social_tabs(targets)
    return LinkedInSocialSessionStatus(
        status=state,
        available=True,
        ready_for_capture=(state == "logged_in_ready"),
        browser_profile_path=resolved_profile,
        browser_channel=session.browser_channel or channel,
        debug_port=debug_port,
        active_url=active_url,
        active_title=active_title,
        message=message,
    )


__all__ = [
    "LINKEDIN_SOCIAL_ENTRY_URL",
    "LINKEDIN_SOCIAL_PROFILE_DIR_NAME",
    "LinkedInSocialSessionState",
    "LinkedInSocialSessionStatus",
    "classify_linkedin_social_tabs",
    "find_linkedin_social_live_session",
    "probe_linkedin_social_browser_status",
    "resolve_linkedin_social_browser_channel",
    "resolve_linkedin_social_browser_profile_path",
]
