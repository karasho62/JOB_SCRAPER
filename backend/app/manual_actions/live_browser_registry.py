from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
import json
import logging
from pathlib import Path, PureWindowsPath
from tempfile import NamedTemporaryFile
import threading
from typing import Any, Callable, TypeGuard

from filelock import FileLock


logger = logging.getLogger(__name__)


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def normalize_browser_profile_path(browser_profile_path: str) -> str:
    raw_value = str(browser_profile_path or "").strip()
    if not raw_value:
        return ""
    normalized = raw_value.replace("/", "\\").rstrip("\\")
    if not normalized:
        return ""
    return str(PureWindowsPath(normalized)).lower()


@dataclass(slots=True)
class LiveBrowserSession:
    browser_channel: str
    browser_profile_path: str
    blocked_url: str
    debug_port: int
    launched_at: datetime
    last_seen_at: datetime
    status: str

    def to_dict(self) -> dict[str, object]:
        payload = asdict(self)
        payload["launched_at"] = self.launched_at.isoformat()
        payload["last_seen_at"] = self.last_seen_at.isoformat()
        return payload


def _debug_port(value: Any) -> int:
    try:
        port = int(value or 0)
    except (TypeError, ValueError, OverflowError):
        return 0
    return port if 1 <= port <= 65535 else 0


def is_live_browser_session(session: LiveBrowserSession | None) -> TypeGuard[LiveBrowserSession]:
    """Never connect to a stale registration, even if its old port still responds."""
    return (
        session is not None
        and str(getattr(session, "status", "")).strip().lower() == "live"
        and _debug_port(getattr(session, "debug_port", None)) != 0
    )


class LiveBrowserRegistry:
    def __init__(self, *, storage_path: str | Path | None = None) -> None:
        self._storage_path = Path(storage_path) if storage_path else None
        self._sessions: dict[str, LiveBrowserSession] = {}
        self._lock = threading.Lock()
        with self._lock:
            self._load_unlocked()

    @contextmanager
    def _edit(self):
        """Serialize a complete read/modify/replace across helper and worker processes."""
        with self._lock:
            if self._storage_path is None:
                yield
                return
            self._storage_path.parent.mkdir(parents=True, exist_ok=True)
            with FileLock(str(self._storage_path) + ".lock", timeout=10):
                self._load_unlocked(strict=True)
                yield
                self._save_unlocked()

    def _load_unlocked(self, *, strict: bool = False) -> None:
        if self._storage_path is None:
            return

        loaded_sessions: dict[str, LiveBrowserSession] = {}
        if not self._storage_path.exists():
            self._sessions = {}
            return

        try:
            raw_payload = json.loads(self._storage_path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            logger.exception("Failed to load live browser registry state from %s", self._storage_path)
            if strict:
                raise
            self._sessions = {}
            return

        session_rows: list[dict[str, Any]]
        if isinstance(raw_payload, dict):
            raw_sessions = raw_payload.get("sessions")
            session_rows = (
                [row for row in raw_sessions if isinstance(row, dict)]
                if isinstance(raw_sessions, list)
                else []
            )
        elif isinstance(raw_payload, list):
            session_rows = [row for row in raw_payload if isinstance(row, dict)]
        else:
            session_rows = []

        for row in session_rows:
            browser_profile_path = str(row.get("browser_profile_path") or "").strip()
            normalized_profile_path = normalize_browser_profile_path(browser_profile_path)
            if not normalized_profile_path:
                continue

            launched_at = _parse_datetime(row.get("launched_at"))
            last_seen_at = _parse_datetime(row.get("last_seen_at"))
            loaded_sessions[normalized_profile_path] = LiveBrowserSession(
                browser_channel=str(row.get("browser_channel") or ""),
                browser_profile_path=browser_profile_path,
                blocked_url=str(row.get("blocked_url") or ""),
                debug_port=_debug_port(row.get("debug_port")),
                launched_at=launched_at,
                last_seen_at=last_seen_at,
                status=str(row.get("status") or "stale"),
            )
        self._sessions = loaded_sessions

    def _save_unlocked(self) -> None:
        if self._storage_path is None:
            return

        self._storage_path.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "sessions": [session.to_dict() for session in self._sessions.values()],
        }
        # Readers always see a complete snapshot, including on a failed write.
        with NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=self._storage_path.parent,
            prefix=self._storage_path.name + ".", suffix=".tmp", delete_on_close=False,
        ) as tmp:
            tmp_path = Path(tmp.name)
            try:
                json.dump(payload, tmp, ensure_ascii=True, indent=2)
                tmp.close()
                tmp_path.replace(self._storage_path)
            except Exception:
                tmp_path.unlink(missing_ok=True)
                raise

    def register(
        self,
        *,
        browser_channel: str,
        browser_profile_path: str,
        blocked_url: str,
        debug_port: int,
        status: str = "live",
    ) -> LiveBrowserSession:
        normalized_profile_path = normalize_browser_profile_path(browser_profile_path)
        if not normalized_profile_path:
            raise ValueError("browser_profile_path must not be empty")
        validated_port = _debug_port(debug_port)
        if validated_port == 0:
            raise ValueError(f"debug_port must be between 1 and 65535 (got {debug_port!r})")
        with self._edit():
            for other_key, other_session in list(self._sessions.items()):
                if other_key == normalized_profile_path:
                    continue
                if other_session.debug_port != validated_port:
                    continue
                if other_session.status in {"live", "starting"}:
                    raise ValueError(
                        f"debug_port {validated_port} is already owned by {other_session.status} profile "
                        f"{other_session.browser_profile_path}"
                    )
                self._sessions.pop(other_key, None)

            existing = self._sessions.get(normalized_profile_path)
            launched_at = existing.launched_at if existing is not None else _utcnow()
            session = LiveBrowserSession(
                browser_channel=browser_channel,
                browser_profile_path=browser_profile_path,
                blocked_url=blocked_url,
                debug_port=validated_port,
                launched_at=launched_at,
                last_seen_at=_utcnow(),
                status=status,
            )
            self._sessions[normalized_profile_path] = session
            return session

    def get(self, browser_profile_path: str) -> LiveBrowserSession | None:
        with self._lock:
            self._load_unlocked()
            return self._sessions.get(normalize_browser_profile_path(browser_profile_path))

    def remove(self, browser_profile_path: str) -> LiveBrowserSession | None:
        with self._edit():
            removed = self._sessions.pop(normalize_browser_profile_path(browser_profile_path), None)
            return removed

    def touch(self, browser_profile_path: str, *, status: str = "live") -> LiveBrowserSession | None:
        with self._edit():
            session = self._sessions.get(normalize_browser_profile_path(browser_profile_path))
            if session is None:
                return None
            session.last_seen_at = _utcnow()
            session.status = status
            return session

    def mark_stale(self, browser_profile_path: str) -> LiveBrowserSession | None:
        return self.touch(browser_profile_path, status="stale")

    def list_sessions(self) -> list[LiveBrowserSession]:
        with self._lock:
            self._load_unlocked()
            return list(self._sessions.values())

    def revalidate(
        self,
        reachability_probe: Callable[[LiveBrowserSession], bool],
        *,
        max_workers: int = 1,
    ) -> dict[str, int]:
        # A slow CDP probe must not block registrations. Discard stale probe
        # results when another process has replaced or touched the session.
        # Only probe currently live sessions so stale rows are never resurrected.
        candidates = [
            session for session in self.list_sessions() if is_live_browser_session(session)
        ]

        def _probe_one(
            session: LiveBrowserSession,
        ) -> tuple[str, tuple[int, datetime, datetime, str], bool]:
            key = normalize_browser_profile_path(session.browser_profile_path)
            state = (session.debug_port, session.launched_at, session.last_seen_at, session.status)
            try:
                reachable = bool(reachability_probe(session))
            except Exception as exc:  # noqa: BLE001
                logger.warning(
                    "Live browser reachability probe failed for profile=%s port=%s: %s",
                    session.browser_profile_path,
                    session.debug_port,
                    exc,
                )
                reachable = False
            return key, state, reachable

        workers = max(1, min(int(max_workers), len(candidates) or 1))
        if workers == 1 or len(candidates) <= 1:
            observations = [_probe_one(session) for session in candidates]
        else:
            with ThreadPoolExecutor(max_workers=workers) as pool:
                observations = list(pool.map(_probe_one, candidates))

        with self._edit():
            for key, state, reachable in observations:
                current = self._sessions.get(key)
                if current is None or state != (
                    current.debug_port, current.launched_at, current.last_seen_at, current.status
                ):
                    continue
                if not is_live_browser_session(current):
                    continue
                previous_status = current.status
                current.status = "live" if reachable else "stale"
                if reachable:
                    current.last_seen_at = _utcnow()
                elif previous_status == "live":
                    logger.info(
                        "Marked unreachable live browser session stale: profile=%s port=%s",
                        current.browser_profile_path,
                        current.debug_port,
                    )
            total = len(self._sessions)
            live = sum(session.status == "live" for session in self._sessions.values())
            return {"total_sessions": total, "live_sessions": live, "stale_sessions": total - live}


def _parse_datetime(value: Any) -> datetime:
    if isinstance(value, datetime):
        return value if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)
    if isinstance(value, str) and value.strip():
        try:
            parsed = datetime.fromisoformat(value)
        except ValueError:
            return _utcnow()
        return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=timezone.utc)
    return _utcnow()


_DEFAULT_REGISTRY: LiveBrowserRegistry | None = None
_DEFAULT_REGISTRY_LOCK = threading.Lock()


def get_live_browser_registry() -> LiveBrowserRegistry:
    global _DEFAULT_REGISTRY
    if _DEFAULT_REGISTRY is None:
        with _DEFAULT_REGISTRY_LOCK:
            if _DEFAULT_REGISTRY is None:
                from app.config import settings

                _DEFAULT_REGISTRY = LiveBrowserRegistry(
                    storage_path=settings.manual_action_registry_state_path,
                )
    return _DEFAULT_REGISTRY
