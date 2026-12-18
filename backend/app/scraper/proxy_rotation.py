from __future__ import annotations

import json
import logging
import uuid
from collections import OrderedDict, deque
from collections.abc import Callable, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any, Literal, Protocol
from urllib.parse import parse_qsl, unquote, urlencode, urljoin, urlsplit, urlunsplit

import httpx

from app.config import settings
from app.sources.registry import ALL_SOURCE_SPECS

logger = logging.getLogger(__name__)

SourceProxyMode = Literal[
    "direct",
    "sticky_session",
    "rotating_request",
    "direct_or_static_only",
]
SUPPORTED_PROXY_MODES: tuple[SourceProxyMode, ...] = (
    "direct",
    "sticky_session",
    "rotating_request",
    "direct_or_static_only",
)
ALLOWED_PROXY_MODES_BY_SOURCE: dict[str, frozenset[SourceProxyMode]] = {
    spec.key: frozenset(spec.resolved_allowed_proxy_modes)
    for spec in ALL_SOURCE_SPECS
}
DEFAULT_PROXY_MODE_BY_SOURCE: dict[str, SourceProxyMode] = {
    spec.key: spec.default_proxy_mode for spec in ALL_SOURCE_SPECS
}
DEFAULT_STICKY_TTL_MINUTES = 20

PROXY_STAGES = ("registry", "category_page", "detail_page", "listing_page")
PROXY_METRIC_KEYS = (
    "proxy_requests_total",
    "proxy_requests_success",
    "proxy_requests_challenge",
    "proxy_requests_network_fail",
    "proxy_requests_http_fail",
)

_ACTIVE_SOURCE_PROXY_RUNTIMES: dict[str, ContextVar[SourceProxyRuntime | None]] = {}


class ProxyLeaseUnavailableError(RuntimeError):
    """Raised when a proxy runtime cannot acquire any healthy lease."""


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _new_lease_id() -> str:
    return uuid.uuid4().hex


def _empty_stage_metrics() -> dict[str, int]:
    return {key: 0 for key in PROXY_METRIC_KEYS}


def _normalize_source_site(source_site: str | None) -> str:
    normalized = str(source_site or "").strip().lower()
    if not normalized:
        raise ValueError("source_site cannot be empty")
    return normalized


def _normalize_proxy_url(value: str | None) -> str:
    normalized = str(value or "").strip()
    if not normalized:
        raise ValueError("Proxy URL cannot be empty")
    if "://" not in normalized:
        normalized = f"http://{normalized}"
    return normalized


def _looks_like_host_port_head(head: str) -> bool:
    if not head or " " in head:
        return False
    if head.startswith("["):
        return "]" in head
    if ":" not in head:
        return "." in head or head.lower() == "localhost"
    host_part, port_part = head.split(":", 1)
    if not (port_part.isdigit() and 1 <= int(port_part) <= 65535):
        return False
    return "." in host_part or host_part.lower() == "localhost"


def _find_userinfo_separator(remainder: str) -> int:
    if "@" not in remainder:
        return -1

    slash_idx = remainder.find("/")
    question_idx = remainder.find("?")
    hash_idx = remainder.find("#")
    delimiters = [idx for idx in (slash_idx, question_idx, hash_idx) if idx != -1]
    first_delim = min(delimiters) if delimiters else len(remainder)

    at_before_delim = remainder.rfind("@", 0, first_delim)
    if at_before_delim != -1:
        return at_before_delim

    # When an unescaped `/`, `?`, or `#` appears inside a password (before `@`),
    # distinguish that from `@` in query/fragment (`host:8080?email=a@b.com`).
    head = remainder[:first_delim]
    if _looks_like_host_port_head(head):
        return -1

    search_limit = len(remainder)
    idx = remainder.find("@")
    while idx != -1 and idx < search_limit:
        after = remainder[idx + 1 :]
        next_delims = [
            pos
            for pos in (after.find("/"), after.find("?"), after.find("#"))
            if pos != -1
        ]
        host_slice = after[: min(next_delims)] if next_delims else after
        if host_slice and "@" not in host_slice:
            return idx
        idx = remainder.find("@", idx + 1)
    return remainder.rfind("@")


def redact_proxy_url(proxy_url: str | None) -> str:
    """Redact any embedded userinfo credentials, query, and fragment before logging or serializing."""

    raw = str(proxy_url or "").strip()
    if not raw:
        return ""
    has_scheme = "://" in raw
    candidate = raw if has_scheme else f"http://{raw}"
    scheme, remainder = candidate.split("://", 1)
    userinfo_at = _find_userinfo_separator(remainder)
    had_userinfo = userinfo_at != -1
    if had_userinfo:
        redacted_remainder = f"***@{remainder[userinfo_at + 1 :]}"
    else:
        redacted_remainder = remainder
    sanitized = f"{scheme}://{redacted_remainder}"
    try:
        parsed = urlsplit(sanitized)
    except ValueError:
        if had_userinfo:
            safe_authority = redacted_remainder.split("/", 1)[0].split("?", 1)[0].split("#", 1)[0]
            return f"{scheme}://{safe_authority}"
        return "***"

    netloc = parsed.netloc
    if "@" in netloc:
        host_part = netloc.rsplit("@", 1)[-1]
        redacted_netloc = f"***@{host_part}"
    else:
        redacted_netloc = netloc
    return urlunsplit((parsed.scheme, redacted_netloc, parsed.path, "", ""))


def _parse_provider_auth_header(value: str | None) -> dict[str, str]:
    header = str(value or "").strip()
    if not header or ":" not in header:
        return {}
    name, raw_value = header.split(":", 1)
    if not name.strip() or not raw_value.strip():
        return {}
    return {name.strip(): raw_value.strip()}


def _proxy_url_supports_https_tunneling(proxy_url: str) -> bool:
    scheme = urlsplit(_normalize_proxy_url(proxy_url)).scheme.lower()
    return scheme in {"http", "https", "socks5", "socks5h"}


def _build_playwright_proxy_config_from_url(proxy_url: str) -> dict[str, str]:
    parsed = urlsplit(_normalize_proxy_url(proxy_url))
    netloc_without_auth = parsed.netloc.rsplit("@", 1)[-1]
    config = {
        "server": urlunsplit(
            (parsed.scheme, netloc_without_auth, parsed.path, parsed.query, parsed.fragment)
        ),
    }

    if parsed.username is not None:
        config["username"] = unquote(parsed.username)
    if parsed.password is not None:
        config["password"] = unquote(parsed.password)

    return config


def build_httpx_client_kwargs(lease: ProxyLease | None) -> dict[str, Any]:
    if lease is None:
        return {}
    return {"proxy": lease.proxy_url}


def build_requests_proxy_kwargs(lease: ProxyLease | None) -> dict[str, Any]:
    if lease is None:
        return {}
    return {
        "proxies": {
            "http": lease.proxy_url,
            "https": lease.proxy_url,
        }
    }


def build_playwright_proxy_config(lease: ProxyLease | None) -> dict[str, str] | None:
    if lease is None:
        return None
    return _build_playwright_proxy_config_from_url(lease.proxy_url)


@dataclass(frozen=True)
class ProxyLease:
    proxy_url: str
    provider_name: str
    identity: str | None = None
    metadata: dict[str, Any] = field(default_factory=dict)
    lease_id: str = field(default_factory=_new_lease_id)

    @property
    def redacted_proxy_url(self) -> str:
        return redact_proxy_url(self.proxy_url)

    def __repr__(self) -> str:
        return (
            f"{type(self).__name__}("
            f"proxy_url={self.redacted_proxy_url!r}, "
            f"provider_name={self.provider_name!r}, "
            f"identity={self.identity!r}, "
            f"lease_id={self.lease_id!r})"
        )


@dataclass(frozen=True)
class StickySessionLease(ProxyLease):
    session_id: str = ""
    expires_at: datetime | None = None
    source_site: str = ""

    def is_expired(self, *, now: datetime | None = None) -> bool:
        if self.expires_at is None:
            return False
        current_time = now or _utc_now()
        return current_time >= self.expires_at

    def __repr__(self) -> str:
        return (
            f"{type(self).__name__}("
            f"proxy_url={self.redacted_proxy_url!r}, "
            f"provider_name={self.provider_name!r}, "
            f"identity={self.identity!r}, "
            f"lease_id={self.lease_id!r}, "
            f"session_id={self.session_id!r}, "
            f"source_site={self.source_site!r}, "
            f"expires_at={self.expires_at!r})"
        )


class ProxyProvider(Protocol):
    async def acquire_lease(self) -> ProxyLease:
        ...

    async def quarantine(self, lease: ProxyLease) -> None:
        ...


class StaticProxyProvider:
    def __init__(
        self,
        *,
        proxy_url: str,
        provider_name: str = "static",
        identity: str | None = None,
    ) -> None:
        self.proxy_url = _normalize_proxy_url(proxy_url)
        self.provider_name = provider_name
        self.identity = identity

    async def acquire_lease(self) -> ProxyLease:
        return ProxyLease(
            proxy_url=self.proxy_url,
            provider_name=self.provider_name,
            identity=self.identity,
            metadata={
                "https_capable": _proxy_url_supports_https_tunneling(self.proxy_url),
                "proxy": redact_proxy_url(self.proxy_url),
            },
        )

    async def quarantine(self, lease: ProxyLease) -> None:
        logger.warning(
            "Static proxy lease marked unhealthy but cannot be quarantined individually: proxy=%s",
            redact_proxy_url(lease.proxy_url),
        )


class RotatingGatewayProxyProvider:
    """Residential gateway provider that rotates `{session_id}` per request lease."""

    def __init__(
        self,
        *,
        gateway_url_template: str,
        source_site: str,
        provider_name: str = "rotating_gateway",
    ) -> None:
        self.gateway_url_template = _normalize_proxy_url(gateway_url_template)
        self.source_site = _normalize_source_site(source_site)
        self.provider_name = provider_name

    async def acquire_lease(self) -> ProxyLease:
        session_id = f"{self.source_site}-{uuid.uuid4().hex[:12]}"
        proxy_url = (
            self.gateway_url_template.replace("{session_id}", session_id)
            if "{session_id}" in self.gateway_url_template
            else self.gateway_url_template
        )
        identity = f"{self.source_site}:rotating:{session_id}"
        return ProxyLease(
            proxy_url=proxy_url,
            provider_name=self.provider_name,
            identity=identity,
            metadata={
                "https_capable": _proxy_url_supports_https_tunneling(proxy_url),
                "proxy": redact_proxy_url(proxy_url),
                "session_id": session_id,
                "source_site": self.source_site,
            },
        )

    async def quarantine(self, lease: ProxyLease) -> None:
        logger.warning(
            "Rotating residential proxy session quarantined: source=%s identity=%s proxy=%s",
            self.source_site,
            lease.identity,
            redact_proxy_url(lease.proxy_url),
        )


class StickySessionProxyProvider:
    """Residential gateway provider minting TTL-bound sticky session leases."""

    def __init__(
        self,
        *,
        gateway_url_template: str,
        source_site: str,
        ttl_minutes: int = DEFAULT_STICKY_TTL_MINUTES,
        provider_name: str = "sticky_residential",
        clock: Callable[[], datetime] = _utc_now,
    ) -> None:
        normalized_ttl = int(ttl_minutes)
        if normalized_ttl < 1:
            raise ValueError("sticky_ttl_minutes must be at least 1")
        self.gateway_url_template = _normalize_proxy_url(gateway_url_template)
        self.source_site = _normalize_source_site(source_site)
        self.ttl_minutes = normalized_ttl
        self.provider_name = provider_name
        self._clock = clock

    async def acquire_lease(self) -> StickySessionLease:
        now = self._clock()
        session_id = f"{self.source_site}-{uuid.uuid4().hex[:12]}"
        lease_id = _new_lease_id()
        proxy_url = (
            self.gateway_url_template.replace("{session_id}", session_id)
            if "{session_id}" in self.gateway_url_template
            else self.gateway_url_template
        )
        identity = f"{self.source_site}:sticky:{session_id}"
        expires_at = now + timedelta(minutes=self.ttl_minutes)
        return StickySessionLease(
            proxy_url=proxy_url,
            provider_name=self.provider_name,
            identity=identity,
            lease_id=lease_id,
            session_id=session_id,
            expires_at=expires_at,
            source_site=self.source_site,
            metadata={
                "https_capable": _proxy_url_supports_https_tunneling(proxy_url),
                "proxy": redact_proxy_url(proxy_url),
                "proxy_mode": "sticky_session",
                "session_id": session_id,
                "source_site": self.source_site,
            },
        )

    async def quarantine(self, lease: ProxyLease) -> None:
        logger.warning(
            "Sticky residential proxy lease quarantined: source=%s lease_id=%s proxy=%s",
            self.source_site,
            lease.lease_id,
            redact_proxy_url(lease.proxy_url),
        )


def _redact_pool_request_url(raw_url: str) -> str:
    parsed = urlsplit(str(raw_url))
    redacted_netloc = (
        f"***@{parsed.netloc.rsplit('@', 1)[-1]}"
        if "@" in parsed.netloc
        else parsed.netloc
    )
    query_items = [
        (key, redact_proxy_url(val) if key == "proxy" else val)
        for key, val in parse_qsl(parsed.query, keep_blank_values=True)
    ]
    return urlunsplit((
        parsed.scheme,
        redacted_netloc,
        parsed.path,
        urlencode(query_items),
        "",
    ))


def _sanitize_httpx_error(exc: httpx.HTTPError) -> httpx.HTTPError:
    req = getattr(exc, "_request", None)
    if req is None:
        return exc
    raw_url = str(req.url)
    safe_url = _redact_pool_request_url(raw_url)
    if safe_url == raw_url:
        return exc
    safe_req = httpx.Request(req.method, safe_url)
    if isinstance(exc, httpx.HTTPStatusError) and exc.response is not None:
        safe_resp = httpx.Response(
            status_code=exc.response.status_code,
            headers=exc.response.headers,
            content=exc.response.content,
            request=safe_req,
        )
        try:
            safe_resp.raise_for_status()
        except httpx.HTTPStatusError as redacted_exc:
            return redacted_exc
    exc.request = safe_req
    exc.args = tuple(
        arg.replace(raw_url, safe_url) if isinstance(arg, str) else arg
        for arg in exc.args
    )
    return exc


class ProxyPoolApiProvider:
    MAX_CACHED_RAW_PROXIES = 1024

    def __init__(
        self,
        *,
        api_base_url: str,
        get_path: str = "/get",
        delete_path: str | None = None,
        client: httpx.AsyncClient | None = None,
        request_headers: dict[str, str] | None = None,
        provider_name: str = "pool_api",
        timeout_s: float = 30.0,
    ) -> None:
        self.api_base_url = str(api_base_url or "").rstrip("/")
        self.get_path = get_path or "/get"
        self.delete_path = delete_path or None
        self.client = client
        self.request_headers = dict(request_headers or {})
        self.provider_name = provider_name
        self.timeout_s = max(float(timeout_s), 1.0)
        self._raw_proxies_by_lease_id: OrderedDict[str, str] = OrderedDict()

    async def acquire_lease(self) -> ProxyLease:
        response = await self._request("GET", self.get_path)
        self._raise_for_status_redacted(response)
        payload = self._parse_response_payload(response)
        proxy_url = _normalize_proxy_url(payload["proxy_url"])
        raw_proxy = str(payload.get("raw_proxy") or payload["proxy_url"])
        identity = payload.get("identity")
        redacted_identity = (
            redact_proxy_url(identity)
            if isinstance(identity, str) and ("@" in identity or "://" in identity)
            else identity
        )
        lease = ProxyLease(
            proxy_url=proxy_url,
            provider_name=self.provider_name,
            identity=redacted_identity,
            metadata={
                "https_capable": bool(
                    payload.get("https_capable", _proxy_url_supports_https_tunneling(proxy_url))
                ),
                "proxy": redact_proxy_url(proxy_url),
            },
        )
        self._raw_proxies_by_lease_id[lease.lease_id] = raw_proxy
        self._raw_proxies_by_lease_id.move_to_end(lease.lease_id)
        while len(self._raw_proxies_by_lease_id) > self.MAX_CACHED_RAW_PROXIES:
            self._raw_proxies_by_lease_id.popitem(last=False)
        return lease

    async def quarantine(self, lease: ProxyLease) -> None:
        if not self.delete_path:
            return
        proxy_value = self._raw_proxies_by_lease_id.pop(lease.lease_id, None) or lease.proxy_url
        response = await self._request("GET", self.delete_path, params={"proxy": proxy_value})
        self._raise_for_status_redacted(response)

    @staticmethod
    def _raise_for_status_redacted(response: httpx.Response) -> None:
        try:
            response.raise_for_status()
        except httpx.HTTPError as exc:
            raise _sanitize_httpx_error(exc) from exc.__cause__

    async def _request(self, method: str, path: str, **kwargs) -> httpx.Response:
        target_url = urljoin(f"{self.api_base_url}/", path.lstrip("/"))
        kwargs.setdefault("timeout", self.timeout_s)
        try:
            if self.client is not None:
                return await self.client.request(
                    method,
                    target_url,
                    headers=self.request_headers,
                    **kwargs,
                )

            async with httpx.AsyncClient(trust_env=False) as client:
                return await client.request(
                    method,
                    target_url,
                    headers=self.request_headers,
                    **kwargs,
                )
        except httpx.HTTPError as exc:
            raise _sanitize_httpx_error(exc) from exc.__cause__

    def _parse_response_payload(self, response: httpx.Response) -> dict[str, Any]:
        content_type = str(response.headers.get("content-type") or "").lower()
        if "application/json" in content_type:
            return self._normalize_payload(response.json())

        text = response.text.strip()
        if not text:
            raise ValueError("Proxy pool provider returned an empty lease response")

        try:
            return self._normalize_payload(json.loads(text))
        except json.JSONDecodeError:
            return self._normalize_payload(text)

    def _normalize_payload(self, payload: Any) -> dict[str, Any]:
        if isinstance(payload, str):
            return {
                "proxy_url": payload,
                "raw_proxy": payload,
                "identity": redact_proxy_url(payload),
                "https_capable": _proxy_url_supports_https_tunneling(payload),
            }

        if not isinstance(payload, dict):
            raise ValueError(  # noqa: TRY004
                f"Unsupported proxy pool response payload type: {type(payload).__name__}"
            )

        raw_proxy = payload.get("proxy")
        if not raw_proxy and isinstance(payload.get("https"), str):
            raw_proxy = payload.get("https")
        if not raw_proxy and payload.get("host") and payload.get("port"):
            raw_proxy = f"{payload['host']}:{payload['port']}"
        if not raw_proxy:
            raise ValueError("Proxy pool response did not include a proxy address")

        https_value = payload.get("https_capable", payload.get("https"))
        https_capable = (
            bool(https_value)
            if not isinstance(https_value, str)
            else https_value.lower() == "true"
        )
        identity = str(payload.get("id") or payload.get("identity") or redact_proxy_url(str(raw_proxy)))
        return {
            "proxy_url": raw_proxy,
            "raw_proxy": raw_proxy,
            "identity": identity,
            "https_capable": https_capable,
        }


_ROTATING_OR_DYNAMIC_PROVIDER_TYPES = (
    ProxyPoolApiProvider,
    RotatingGatewayProxyProvider,
    StickySessionProxyProvider,
)


@dataclass
class ProxyHealthRecord:
    success_count: int = 0
    challenge_count: int = 0
    network_fail_count: int = 0
    http_403_429_count: int = 0
    http_5xx_count: int = 0
    last_used_at: datetime | None = None
    quarantine_until: datetime | None = None
    consecutive_challenges: int = 0
    consecutive_network_failures: int = 0
    consecutive_http_403_429_failures: int = 0
    consecutive_block_outcomes: int = 0
    score: int = 0
    recent_outcomes: deque[str] = field(default_factory=lambda: deque(maxlen=10))


class InMemoryProxyHealthService:
    MAX_TRACKED_RECORDS = 4096

    def __init__(
        self,
        *,
        quarantine_minutes_challenge: int = 15,
        quarantine_minutes_network: int = 10,
        max_records: int = MAX_TRACKED_RECORDS,
    ) -> None:
        self.quarantine_minutes_challenge = int(quarantine_minutes_challenge)
        self.quarantine_minutes_network = int(quarantine_minutes_network)
        self.max_records = max(1, int(max_records))
        self._records: OrderedDict[str, ProxyHealthRecord] = OrderedDict()

    def get_state(self, identity: str | None) -> ProxyHealthRecord | None:
        if not identity:
            return None
        return self._records.get(identity)

    def is_quarantined(self, identity: str | None, *, now: datetime | None = None) -> bool:
        state = self.get_state(identity)
        if state is None or state.quarantine_until is None:
            return False
        current_time = now or _utc_now()
        if current_time < state.quarantine_until:
            return True
        state.quarantine_until = None
        state.consecutive_challenges = 0
        state.consecutive_network_failures = 0
        state.consecutive_http_403_429_failures = 0
        state.consecutive_block_outcomes = 0
        state.recent_outcomes.clear()
        return False

    def seconds_since_last_use(self, identity: str | None, *, now: datetime | None = None) -> float | None:
        state = self.get_state(identity)
        if state is None or state.last_used_at is None:
            return None
        current_time = now or _utc_now()
        return max((current_time - state.last_used_at).total_seconds(), 0.0)

    def should_deprioritize(self, identity: str | None) -> bool:
        state = self.get_state(identity)
        if state is None:
            return False
        recent_total = len(state.recent_outcomes)
        if recent_total < 4:
            return False
        recent_successes = sum(1 for outcome in state.recent_outcomes if outcome == "success")
        return (recent_successes / recent_total) < 0.25

    def mark_lease_used(self, lease: ProxyLease, *, now: datetime | None = None) -> None:
        current_time = now or _utc_now()
        state = self._ensure_state(lease, now=current_time)
        if state is None:
            return
        state.last_used_at = current_time

    def record_success(self, lease: ProxyLease, *, now: datetime | None = None) -> bool:
        state = self._ensure_state(lease)
        if state is None:
            return False
        state.success_count += 1
        state.consecutive_challenges = 0
        state.consecutive_network_failures = 0
        state.consecutive_http_403_429_failures = 0
        state.consecutive_block_outcomes = 0
        state.score += 1
        state.recent_outcomes.append("success")
        state.last_used_at = now or _utc_now()
        return False

    def count_quarantined(self, *, now: datetime | None = None) -> int:
        current_time = now or _utc_now()
        return sum(
            1
            for state in self._records.values()
            if state.quarantine_until is not None and current_time < state.quarantine_until
        )

    def count_active(self, *, now: datetime | None = None) -> int:
        current_time = now or _utc_now()
        return sum(
            1
            for state in self._records.values()
            if state.quarantine_until is None or current_time >= state.quarantine_until
        )

    def record_challenge(
        self,
        lease: ProxyLease,
        *,
        now: datetime | None = None,
        immediate: bool = False,
    ) -> bool:
        state = self._ensure_state(lease)
        if state is None:
            return False
        current_time = now or _utc_now()
        state.challenge_count += 1
        state.consecutive_challenges += 1
        state.consecutive_block_outcomes += 1
        state.consecutive_network_failures = 0
        state.consecutive_http_403_429_failures = 0
        state.score -= 3
        state.recent_outcomes.append("challenge")
        state.last_used_at = current_time
        if (
            immediate
            or state.consecutive_challenges >= 2
            or state.consecutive_block_outcomes >= 2
        ):
            state.quarantine_until = current_time + timedelta(
                minutes=self.quarantine_minutes_challenge
            )
            return True
        return False

    def record_network_failure(self, lease: ProxyLease, *, now: datetime | None = None) -> bool:
        state = self._ensure_state(lease)
        if state is None:
            return False
        current_time = now or _utc_now()
        state.network_fail_count += 1
        state.consecutive_network_failures += 1
        state.consecutive_challenges = 0
        state.consecutive_http_403_429_failures = 0
        state.consecutive_block_outcomes = 0
        state.score -= 2
        state.recent_outcomes.append("network_fail")
        state.last_used_at = current_time
        if state.consecutive_network_failures >= 2:
            state.quarantine_until = current_time + timedelta(
                minutes=self.quarantine_minutes_network
            )
            return True
        return False

    def record_http_failure(
        self,
        lease: ProxyLease,
        *,
        status_code: int | None,
        now: datetime | None = None,
        immediate: bool = False,
    ) -> bool:
        state = self._ensure_state(lease)
        if state is None:
            return False
        current_time = now or _utc_now()
        state.consecutive_challenges = 0
        state.consecutive_network_failures = 0
        state.last_used_at = current_time
        if status_code in {403, 429, 999}:
            state.http_403_429_count += 1
            state.consecutive_http_403_429_failures += 1
            state.consecutive_block_outcomes += 1
            state.score -= 3
            state.recent_outcomes.append("http_403_429")
            if (
                immediate
                or state.consecutive_http_403_429_failures >= 2
                or state.consecutive_block_outcomes >= 2
            ):
                state.quarantine_until = current_time + timedelta(
                    minutes=self.quarantine_minutes_challenge
                )
                return True
            return False
        state.consecutive_http_403_429_failures = 0
        state.consecutive_block_outcomes = 0
        if status_code is not None and status_code >= 500:
            state.http_5xx_count += 1
            state.score -= 1
            state.recent_outcomes.append("http_5xx")
        else:
            state.recent_outcomes.append("http_fail")
        return False

    def _ensure_state(
        self,
        lease: ProxyLease,
        *,
        now: datetime | None = None,
    ) -> ProxyHealthRecord | None:
        if not lease.identity:
            return None
        if lease.identity in self._records:
            self._records.move_to_end(lease.identity)
            return self._records[lease.identity]
        state = ProxyHealthRecord()
        self._records[lease.identity] = state
        self._evict_if_needed(now=now)
        return state

    def _evict_if_needed(self, *, now: datetime | None = None) -> None:
        if len(self._records) <= self.max_records:
            return
        current_time = now or _utc_now()
        # Preserve active quarantines before evicting expired or healthy identities.
        for candidate_id in list(self._records.keys()):
            if len(self._records) <= self.max_records:
                return
            state = self._records[candidate_id]
            if state.quarantine_until is not None and current_time < state.quarantine_until:
                continue
            self._records.pop(candidate_id, None)
        while len(self._records) > self.max_records:
            self._records.popitem(last=False)


class ProxySelectionPolicy:
    def __init__(
        self,
        *,
        min_seconds_between_reuse: float = 0.0,
        require_https_capable: bool = False,
        max_provider_attempts: int = 5,
        source_site: str = "ctgoodjobs",
    ) -> None:
        self.min_seconds_between_reuse = max(float(min_seconds_between_reuse), 0.0)
        self.require_https_capable = bool(require_https_capable)
        self.max_provider_attempts = max(1, int(max_provider_attempts))
        self.source_site = _normalize_source_site(source_site)

    async def acquire_lease(
        self,
        provider: ProxyProvider,
        health_service: InMemoryProxyHealthService,
        *,
        now: datetime | None = None,
    ) -> ProxyLease:
        deprioritized_fallback: ProxyLease | None = None
        for _ in range(self.max_provider_attempts):
            lease = await provider.acquire_lease()
            if self.require_https_capable and not bool(lease.metadata.get("https_capable", False)):
                continue
            if lease.identity and health_service.is_quarantined(lease.identity, now=now):
                continue
            if lease.identity and self.min_seconds_between_reuse > 0:
                seconds_since_last_use = health_service.seconds_since_last_use(
                    lease.identity,
                    now=now,
                )
                if (
                    seconds_since_last_use is not None
                    and seconds_since_last_use < self.min_seconds_between_reuse
                ):
                    continue
            if lease.identity and health_service.should_deprioritize(lease.identity):
                if deprioritized_fallback is None:
                    deprioritized_fallback = lease
                continue
            health_service.mark_lease_used(lease, now=now)
            return lease

        if deprioritized_fallback is not None:
            health_service.mark_lease_used(deprioritized_fallback, now=now)
            return deprioritized_fallback

        source_label = "CTGoodJobs" if self.source_site == "ctgoodjobs" else self.source_site
        raise ProxyLeaseUnavailableError(
            f"Unable to acquire a usable {source_label} proxy lease"
        )


@dataclass(frozen=True)
class SourceProxyPolicy:
    source_site: str
    mode: SourceProxyMode
    sticky_ttl_minutes: int = DEFAULT_STICKY_TTL_MINUTES
    allow_rotating_pool: bool = False

    def __post_init__(self) -> None:
        normalized_source = _normalize_source_site(self.source_site)
        normalized_mode = str(self.mode or "").strip().lower()
        if normalized_mode not in SUPPORTED_PROXY_MODES:
            raise ValueError(
                f"Unsupported proxy mode {self.mode!r} for source {normalized_source!r}; "
                f"expected one of {SUPPORTED_PROXY_MODES}"
            )

        allowed_modes = ALLOWED_PROXY_MODES_BY_SOURCE.get(normalized_source)
        if allowed_modes is not None and normalized_mode not in allowed_modes:
            raise ValueError(
                f"Source {normalized_source!r} does not allow proxy mode {normalized_mode!r}; "
                f"allowed modes: {sorted(allowed_modes)}"
            )

        if normalized_source == "offertoday" and (
            normalized_mode in {"rotating_request", "sticky_session"}
            or self.allow_rotating_pool
        ):
            raise ValueError(
                "OfferToday forbids rotating proxy pools and sticky/rotating proxy modes; "
                "use direct or direct_or_static_only with a single static HK ISP proxy"
            )

        if int(self.sticky_ttl_minutes) < 1:
            raise ValueError("sticky_ttl_minutes must be at least 1")

        object.__setattr__(self, "source_site", normalized_source)
        object.__setattr__(self, "mode", normalized_mode)
        object.__setattr__(self, "sticky_ttl_minutes", int(self.sticky_ttl_minutes))
        object.__setattr__(
            self,
            "allow_rotating_pool",
            normalized_mode == "rotating_request",
        )

    def validate_provider(self, provider: ProxyProvider | None) -> None:
        if provider is None:
            return
        if self.mode == "direct":
            raise ValueError(
                f"Proxy provider cannot be attached when {self.source_site!r} uses direct mode"
            )
        if self.source_site == "offertoday" or self.mode == "direct_or_static_only":
            if isinstance(provider, _ROTATING_OR_DYNAMIC_PROVIDER_TYPES) or not isinstance(
                provider, StaticProxyProvider
            ):
                raise ValueError(
                    f"Source {self.source_site!r} in {self.mode!r} mode strictly rejects "
                    f"rotating or dynamic proxy provider {type(provider).__name__}; "
                    "only direct connections or a single StaticProxyProvider are permitted"
                )
            if "{session_id}" in provider.proxy_url:
                raise ValueError(
                    f"Source {self.source_site!r} cannot use dynamic {{session_id}} templates "
                    "in a static proxy URL"
                )


class SourceProxyRuntime:
    def __init__(
        self,
        *,
        source_site: str = "ctgoodjobs",
        mode: SourceProxyMode | None = None,
        policy: SourceProxyPolicy | None = None,
        provider: ProxyProvider | None = None,
        health_service: InMemoryProxyHealthService | None = None,
        selection_policy: ProxySelectionPolicy | None = None,
        request_headers: dict[str, str] | None = None,
        enabled: bool | None = None,
        provider_name: str | None = None,
        request_timeout_s: float = 30.0,
        sticky_ttl_minutes: int = DEFAULT_STICKY_TTL_MINUTES,
        clock: Callable[[], datetime] = _utc_now,
    ) -> None:
        normalized_source = _normalize_source_site(
            policy.source_site if policy is not None else source_site
        )
        resolved_mode = (
            policy.mode
            if policy is not None
            else mode
            or DEFAULT_PROXY_MODE_BY_SOURCE.get(normalized_source, "direct")
        )
        self.policy = policy or SourceProxyPolicy(
            source_site=normalized_source,
            mode=resolved_mode,
            sticky_ttl_minutes=sticky_ttl_minutes,
        )
        self.source_site = self.policy.source_site
        self.mode: SourceProxyMode = self.policy.mode
        self.policy.validate_provider(provider)

        self.provider = provider
        self.health_service = health_service or InMemoryProxyHealthService()
        self.selection_policy = selection_policy or ProxySelectionPolicy(
            source_site=self.source_site
        )
        self.request_headers = dict(request_headers or {})
        self.enabled = bool(enabled if enabled is not None else provider is not None)
        self.provider_name = provider_name or (
            getattr(provider, "provider_name", None) if provider is not None else "disabled"
        )
        self.request_timeout_s = max(float(request_timeout_s), 1.0)
        self._clock = clock
        self._active_sticky_lease: StickySessionLease | None = None
        self._totals = _empty_stage_metrics()
        self._stage_metrics = {stage: _empty_stage_metrics() for stage in PROXY_STAGES}
        self._quarantined_total = 0

    @property
    def active_sticky_lease(self) -> StickySessionLease | None:
        return self._active_sticky_lease

    @property
    def current_lease_id(self) -> str | None:
        if self._active_sticky_lease is None:
            return None
        return self._active_sticky_lease.lease_id

    def is_lease_usable(self, lease: ProxyLease | None) -> bool:
        if not self.enabled or lease is None:
            return False
        now = self._clock()
        if self.health_service.is_quarantined(lease.identity, now=now):
            return False
        return not isinstance(lease, StickySessionLease) or not lease.is_expired(now=now)

    async def acquire_lease(self) -> ProxyLease | None:
        if not self.enabled or self.provider is None:
            return None
        now = self._clock()
        if self.mode == "sticky_session":
            active = self._active_sticky_lease
            if (
                active is not None
                and not active.is_expired(now=now)
                and not self.health_service.is_quarantined(active.identity, now=now)
            ):
                self.health_service.mark_lease_used(active, now=now)
                return active
            return await self._acquire_fresh_sticky_lease(now=now)

        return await self.selection_policy.acquire_lease(
            self.provider,
            self.health_service,
            now=now,
        )

    async def rotate_sticky_lease(
        self,
        *,
        reason: str = "manual_rotation",
    ) -> StickySessionLease | None:
        if not self.enabled or self.provider is None or self.mode != "sticky_session":
            return None
        previous = self._active_sticky_lease
        self._active_sticky_lease = None
        new_lease = await self._acquire_fresh_sticky_lease(now=self._clock())
        logger.info(
            "Rotated sticky proxy lease: source=%s reason=%s previous_lease_id=%s new_lease_id=%s proxy=%s",
            self.source_site,
            reason,
            previous.lease_id if previous is not None else None,
            new_lease.lease_id,
            new_lease.redacted_proxy_url,
        )
        return new_lease

    async def _acquire_fresh_sticky_lease(self, *, now: datetime) -> StickySessionLease:
        assert self.provider is not None
        lease = await self.selection_policy.acquire_lease(
            self.provider,
            self.health_service,
            now=now,
        )
        if not isinstance(lease, StickySessionLease):
            lease = StickySessionLease(
                proxy_url=lease.proxy_url,
                provider_name=lease.provider_name,
                identity=lease.identity,
                metadata=dict(lease.metadata),
                lease_id=lease.lease_id,
                session_id=str(lease.metadata.get("session_id") or lease.lease_id),
                expires_at=now + timedelta(minutes=self.policy.sticky_ttl_minutes),
                source_site=self.source_site,
            )
        self._active_sticky_lease = lease
        return lease

    def build_httpx_client_kwargs(self, lease: ProxyLease | None) -> dict[str, Any]:
        return build_httpx_client_kwargs(lease)

    def build_requests_proxy_kwargs(self, lease: ProxyLease | None) -> dict[str, Any]:
        return build_requests_proxy_kwargs(lease)

    def build_playwright_proxy_config(self, lease: ProxyLease | None) -> dict[str, str] | None:
        return build_playwright_proxy_config(lease)

    def merge_request_headers(self, headers: dict[str, str]) -> dict[str, str]:
        return {
            **headers,
            **self.request_headers,
        }

    def metadata(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "source_site": self.source_site,
            "proxy_mode": self.mode,
            "proxy_enabled": bool(self.enabled),
            "proxy_provider": self.provider_name if self.enabled else "disabled",
        }
        if self._active_sticky_lease is not None:
            payload["sticky_lease_id"] = self._active_sticky_lease.lease_id
            payload["sticky_session_id"] = self._active_sticky_lease.session_id
            payload["sticky_proxy"] = self._active_sticky_lease.redacted_proxy_url
            if self._active_sticky_lease.expires_at is not None:
                payload["sticky_expires_at"] = self._active_sticky_lease.expires_at.isoformat()
        return payload

    def metrics_snapshot(self) -> dict[str, Any]:
        return {
            **self._totals,
            "proxy_quarantined_total": int(self._quarantined_total),
            "proxy_metrics_by_stage": {
                stage: dict(metrics)
                for stage, metrics in self._stage_metrics.items()
            },
        }

    async def report_success(self, *, stage: str, lease: ProxyLease | None) -> None:
        self._record_metric("proxy_requests_total", stage)
        self._record_metric("proxy_requests_success", stage)
        if lease is not None:
            self.health_service.record_success(lease, now=self._clock())

    async def report_challenge(
        self,
        *,
        stage: str,
        lease: ProxyLease | None,
        immediate: bool = False,
    ) -> None:
        self._record_metric("proxy_requests_total", stage)
        self._record_metric("proxy_requests_challenge", stage)
        should_quarantine = (
            self.health_service.record_challenge(
                lease,
                now=self._clock(),
                immediate=immediate,
            )
            if lease is not None
            else False
        )
        await self._handle_quarantine(
            lease=lease,
            should_quarantine=should_quarantine,
        )

    async def report_network_failure(self, *, stage: str, lease: ProxyLease | None) -> None:
        self._record_metric("proxy_requests_total", stage)
        self._record_metric("proxy_requests_network_fail", stage)
        should_quarantine = (
            self.health_service.record_network_failure(lease, now=self._clock())
            if lease is not None
            else False
        )
        await self._handle_quarantine(
            lease=lease,
            should_quarantine=should_quarantine,
        )

    async def report_http_failure(
        self,
        *,
        stage: str,
        lease: ProxyLease | None,
        status_code: int | None,
        immediate: bool = False,
    ) -> None:
        self._record_metric("proxy_requests_total", stage)
        self._record_metric("proxy_requests_http_fail", stage)
        should_quarantine = (
            self.health_service.record_http_failure(
                lease,
                status_code=status_code,
                now=self._clock(),
                immediate=immediate,
            )
            if lease is not None
            else False
        )
        await self._handle_quarantine(
            lease=lease,
            should_quarantine=should_quarantine,
        )

    def _record_metric(self, key: str, stage: str) -> None:
        if key in self._totals:
            self._totals[key] += 1
        if stage in self._stage_metrics and key in self._stage_metrics[stage]:
            self._stage_metrics[stage][key] += 1

    async def _handle_quarantine(self, *, lease: ProxyLease | None, should_quarantine: bool) -> None:
        if not should_quarantine or lease is None:
            return
        self._quarantined_total += 1
        if (
            self._active_sticky_lease is not None
            and (
                self._active_sticky_lease.lease_id == lease.lease_id
                or (
                    lease.identity is not None
                    and self._active_sticky_lease.identity == lease.identity
                )
            )
        ):
            self._active_sticky_lease = None
        if self.provider is None:
            return
        try:
            await self.provider.quarantine(lease)
        except Exception as exc:
            logger.warning(
                "Proxy quarantine API failed (%s)",
                type(exc).__name__,
            )


class CTGoodJobsProxyRuntime(SourceProxyRuntime):
    """Backward-compatible CTGoodJobs alias backed by SourceProxyRuntime."""

    def __init__(
        self,
        *,
        source_site: str = "ctgoodjobs",
        provider: ProxyProvider | None = None,
        health_service: InMemoryProxyHealthService | None = None,
        selection_policy: ProxySelectionPolicy | None = None,
        request_headers: dict[str, str] | None = None,
        enabled: bool | None = None,
        provider_name: str | None = None,
        request_timeout_s: float = 30.0,
        mode: SourceProxyMode | None = None,
        policy: SourceProxyPolicy | None = None,
        clock: Callable[[], datetime] = _utc_now,
    ) -> None:
        super().__init__(
            source_site=source_site,
            mode=mode or "rotating_request",
            policy=policy,
            provider=provider,
            health_service=health_service,
            selection_policy=selection_policy,
            request_headers=request_headers,
            enabled=enabled,
            provider_name=provider_name,
            request_timeout_s=request_timeout_s,
            clock=clock,
        )


def _runtime_context_var(source_site: str) -> ContextVar[SourceProxyRuntime | None]:
    normalized = _normalize_source_site(source_site)
    var = _ACTIVE_SOURCE_PROXY_RUNTIMES.get(normalized)
    if var is None:
        var = ContextVar(f"{normalized}_proxy_runtime", default=None)
        _ACTIVE_SOURCE_PROXY_RUNTIMES[normalized] = var
    return var


def get_active_source_proxy_runtime(source_site: str) -> SourceProxyRuntime | None:
    return _runtime_context_var(source_site).get()


@contextmanager
def activate_source_proxy_runtime(
    source_site: str,
    runtime: SourceProxyRuntime | None,
):
    var = _runtime_context_var(source_site)
    token = var.set(runtime)
    try:
        yield runtime
    finally:
        var.reset(token)


def get_active_ctgoodjobs_proxy_runtime() -> SourceProxyRuntime | None:
    return get_active_source_proxy_runtime("ctgoodjobs")


@contextmanager
def activate_ctgoodjobs_proxy_runtime(runtime: SourceProxyRuntime | None):
    with activate_source_proxy_runtime("ctgoodjobs", runtime) as active:
        yield active


def _build_rotating_url_provider(
    *,
    proxy_url: str,
    source_site: str,
    provider_name: str,
) -> ProxyProvider:
    if "{session_id}" in proxy_url:
        return RotatingGatewayProxyProvider(
            gateway_url_template=proxy_url,
            source_site=source_site,
            provider_name=provider_name,
        )
    return StaticProxyProvider(
        proxy_url=proxy_url,
        provider_name=provider_name,
    )


def _resolve_quarantine_windows(
    settings_obj: Any,
    *,
    source_site: str,
) -> tuple[int, int]:
    if source_site == "ctgoodjobs":
        challenge_minutes = getattr(
            settings_obj,
            "ctgoodjobs_proxy_quarantine_minutes_challenge",
            getattr(settings_obj, "proxy_quarantine_minutes_challenge", 15),
        )
        network_minutes = getattr(
            settings_obj,
            "ctgoodjobs_proxy_quarantine_minutes_network",
            getattr(settings_obj, "proxy_quarantine_minutes_network", 10),
        )
        return int(challenge_minutes), int(network_minutes)

    return (
        int(getattr(settings_obj, "proxy_quarantine_minutes_challenge", 15)),
        int(getattr(settings_obj, "proxy_quarantine_minutes_network", 10)),
    )


def build_source_proxy_runtime(
    source_site: str,
    settings_obj: Any = None,
    *,
    client: httpx.AsyncClient | None = None,
    provider: ProxyProvider | None = None,
    clock: Callable[[], datetime] = _utc_now,
) -> SourceProxyRuntime:
    """Build a source-aware proxy runtime enforcing each platform's routing policy."""

    cfg = settings if settings_obj is None else settings_obj
    normalized_source = _normalize_source_site(source_site)
    default_mode = DEFAULT_PROXY_MODE_BY_SOURCE.get(normalized_source, "direct")
    raw_mode = getattr(cfg, f"{normalized_source}_proxy_mode", default_mode) or default_mode
    sticky_ttl_minutes = int(
        getattr(cfg, "proxy_sticky_ttl_minutes", DEFAULT_STICKY_TTL_MINUTES)
        or DEFAULT_STICKY_TTL_MINUTES
    )
    policy = SourceProxyPolicy(
        source_site=normalized_source,
        mode=str(raw_mode).strip().lower(),  # type: ignore[arg-type]
        sticky_ttl_minutes=sticky_ttl_minutes,
    )

    quarantine_challenge_minutes, quarantine_network_minutes = _resolve_quarantine_windows(
        cfg,
        source_site=normalized_source,
    )
    health_service = InMemoryProxyHealthService(
        quarantine_minutes_challenge=quarantine_challenge_minutes,
        quarantine_minutes_network=quarantine_network_minutes,
    )
    request_timeout_s = float(getattr(cfg, "ctgoodjobs_proxy_request_timeout_s", 30.0) or 30.0)
    runtime_cls: type[SourceProxyRuntime] = (
        CTGoodJobsProxyRuntime if normalized_source == "ctgoodjobs" else SourceProxyRuntime
    )

    if provider is not None:
        policy.validate_provider(provider)
        return runtime_cls(
            source_site=normalized_source,
            policy=policy,
            provider=provider,
            health_service=health_service,
            selection_policy=ProxySelectionPolicy(source_site=normalized_source),
            enabled=True,
            provider_name=getattr(provider, "provider_name", "custom"),
            request_timeout_s=request_timeout_s,
            clock=clock,
        )

    if policy.mode == "direct":
        return runtime_cls(
            source_site=normalized_source,
            policy=policy,
            enabled=False,
            provider_name="disabled",
            health_service=health_service,
            request_timeout_s=request_timeout_s,
            clock=clock,
        )

    if normalized_source == "offertoday":
        forbidden_pool_url = getattr(cfg, "offertoday_proxy_pool_api_base_url", None)
        forbidden_provider = str(
            getattr(cfg, "offertoday_proxy_provider", "") or ""
        ).strip().lower()
        if forbidden_pool_url or forbidden_provider in {"pool_api", "proxy_pool", "rotating"}:
            raise ValueError(
                "OfferToday strictly rejects rotating proxy pools; "
                "configure direct or a single static HK ISP proxy via offertoday_static_proxy_url"
            )
        static_url = getattr(cfg, "offertoday_static_proxy_url", None)
        if not static_url:
            return SourceProxyRuntime(
                source_site="offertoday",
                policy=policy,
                enabled=False,
                provider=None,
                provider_name="direct",
                health_service=health_service,
                request_timeout_s=request_timeout_s,
                clock=clock,
            )
        if "{session_id}" in str(static_url):
            raise ValueError(
                "OfferToday static proxy URL cannot contain dynamic {session_id} templates"
            )
        static_provider = StaticProxyProvider(
            proxy_url=str(static_url),
            provider_name="static_hk",
        )
        return SourceProxyRuntime(
            source_site="offertoday",
            policy=policy,
            provider=static_provider,
            enabled=True,
            provider_name="static_hk",
            health_service=health_service,
            request_timeout_s=request_timeout_s,
            clock=clock,
        )

    if policy.mode == "sticky_session":
        gateway_url = getattr(cfg, f"{normalized_source}_proxy_url", None) or getattr(
            cfg, "proxy_residential_gateway_url", None
        )
        if not gateway_url:
            raise ValueError(
                f"{normalized_source} sticky_session mode requires "
                f"{normalized_source}_proxy_url or proxy_residential_gateway_url"
            )
        sticky_provider = StickySessionProxyProvider(
            gateway_url_template=str(gateway_url),
            source_site=normalized_source,
            ttl_minutes=policy.sticky_ttl_minutes,
            clock=clock,
        )
        return SourceProxyRuntime(
            source_site=normalized_source,
            policy=policy,
            provider=sticky_provider,
            health_service=health_service,
            selection_policy=ProxySelectionPolicy(source_site=normalized_source),
            enabled=True,
            provider_name=sticky_provider.provider_name,
            request_timeout_s=request_timeout_s,
            clock=clock,
        )

    if normalized_source == "ctgoodjobs":
        ctgoodjobs_enabled = bool(getattr(cfg, "ctgoodjobs_proxy_enabled", False))
        residential_gateway = getattr(cfg, "proxy_residential_gateway_url", None)
        request_headers = _parse_provider_auth_header(
            getattr(cfg, "ctgoodjobs_proxy_provider_auth_header", None)
        )
        selection_policy = ProxySelectionPolicy(
            min_seconds_between_reuse=getattr(
                cfg,
                "ctgoodjobs_proxy_min_seconds_between_reuse",
                0.0,
            ),
            require_https_capable=bool(
                getattr(cfg, "ctgoodjobs_proxy_require_https_capable", False)
            ),
            source_site="ctgoodjobs",
        )

        if ctgoodjobs_enabled:
            provider_name = str(
                getattr(cfg, "ctgoodjobs_proxy_provider", "static") or "static"
            ).strip().lower()
            if provider_name == "static":
                static_url = getattr(cfg, "ctgoodjobs_proxy_static_url", None) or residential_gateway
                resolved_provider = _build_rotating_url_provider(
                    proxy_url=str(static_url or ""),
                    source_site="ctgoodjobs",
                    provider_name=provider_name,
                )
            elif provider_name in {"pool_api", "proxy_pool"}:
                api_base_url = str(
                    getattr(cfg, "ctgoodjobs_proxy_pool_api_base_url", "") or ""
                ).strip()
                if not api_base_url:
                    raise ValueError(
                        "ctgoodjobs_proxy_pool_api_base_url must be configured for pool_api proxy mode"
                    )
                resolved_provider = ProxyPoolApiProvider(
                    api_base_url=api_base_url,
                    get_path=getattr(cfg, "ctgoodjobs_proxy_pool_get_path", "/get"),
                    delete_path=getattr(cfg, "ctgoodjobs_proxy_pool_delete_path", None),
                    client=client,
                    request_headers=request_headers,
                    provider_name=provider_name,
                    timeout_s=request_timeout_s,
                )
            else:
                raise ValueError(f"Unsupported CTGoodJobs proxy provider: {provider_name}")

            return CTGoodJobsProxyRuntime(
                policy=policy,
                provider=resolved_provider,
                provider_name=provider_name,
                health_service=health_service,
                selection_policy=selection_policy,
                request_headers=request_headers,
                enabled=True,
                request_timeout_s=request_timeout_s,
                clock=clock,
            )

        if residential_gateway:
            resolved_provider = _build_rotating_url_provider(
                proxy_url=str(residential_gateway),
                source_site="ctgoodjobs",
                provider_name="residential_gateway",
            )
            return CTGoodJobsProxyRuntime(
                policy=policy,
                provider=resolved_provider,
                provider_name="residential_gateway",
                health_service=health_service,
                selection_policy=selection_policy,
                request_headers=request_headers,
                enabled=True,
                request_timeout_s=request_timeout_s,
                clock=clock,
            )

        return CTGoodJobsProxyRuntime(
            policy=policy,
            enabled=False,
            provider_name="disabled",
            health_service=health_service,
            selection_policy=selection_policy,
            request_timeout_s=request_timeout_s,
            clock=clock,
        )

    # Other rotating_request sources (e.g. linkedin)
    rotating_url = getattr(cfg, f"{normalized_source}_proxy_url", None) or getattr(
        cfg, "proxy_residential_gateway_url", None
    )
    if not rotating_url:
        return SourceProxyRuntime(
            source_site=normalized_source,
            policy=policy,
            enabled=False,
            provider_name="disabled",
            health_service=health_service,
            request_timeout_s=request_timeout_s,
            clock=clock,
        )
    resolved_provider = _build_rotating_url_provider(
        proxy_url=str(rotating_url),
        source_site=normalized_source,
        provider_name="rotating_gateway",
    )
    return SourceProxyRuntime(
        source_site=normalized_source,
        policy=policy,
        provider=resolved_provider,
        health_service=health_service,
        selection_policy=ProxySelectionPolicy(source_site=normalized_source),
        enabled=True,
        provider_name=getattr(resolved_provider, "provider_name", "rotating_gateway"),
        request_timeout_s=request_timeout_s,
        clock=clock,
    )


def build_ctgoodjobs_proxy_runtime(
    *,
    settings_source: Any = settings,
    client: httpx.AsyncClient | None = None,
    clock: Callable[[], datetime] = _utc_now,
) -> CTGoodJobsProxyRuntime:
    if not bool(getattr(settings_source, "ctgoodjobs_proxy_enabled", False)):
        return CTGoodJobsProxyRuntime(
            enabled=False,
            provider_name="disabled",
            clock=clock,
        )
    runtime = build_source_proxy_runtime(
        "ctgoodjobs",
        settings_obj=settings_source,
        client=client,
        clock=clock,
    )
    assert isinstance(runtime, CTGoodJobsProxyRuntime)
    return runtime


def _redact_proxy_endpoint_for_summary(proxy_url: str | None) -> str | None:
    raw = str(proxy_url or "").strip()
    if not raw:
        return None
    redacted = redact_proxy_url(raw)
    if not redacted:
        return None
    try:
        parsed = urlsplit(redacted)
    except ValueError:
        return "***"
    return urlunsplit((parsed.scheme, parsed.netloc, parsed.path, "", ""))


def get_proxy_policy_summary(
    settings_obj: Any = None,
    *,
    runtimes: Mapping[str, SourceProxyRuntime] | None = None,
    now: datetime | None = None,
) -> dict[str, dict[str, Any]]:
    """Return a redacted per-source proxy policy and lease health summary for Stage 6 UI."""

    from app.services.source_sites import ACTIVE_CRAWL_SOURCE_SITES

    cfg = settings if settings_obj is None else settings_obj
    current_time = now or _utc_now()
    summary: dict[str, dict[str, Any]] = {}

    for source_site in ACTIVE_CRAWL_SOURCE_SITES:
        default_mode = DEFAULT_PROXY_MODE_BY_SOURCE.get(source_site, "direct")
        mode = (
            str(
                getattr(cfg, f"{source_site}_proxy_mode", default_mode)
                or default_mode
            )
            .strip()
            .lower()
        )
        allowed_modes = sorted(
            ALLOWED_PROXY_MODES_BY_SOURCE.get(source_site, frozenset({"direct"}))
        )

        raw_endpoint: str | None = None
        if mode == "direct":
            configured = False
        elif source_site == "offertoday":
            raw_endpoint = getattr(cfg, "offertoday_static_proxy_url", None)
            configured = bool(str(raw_endpoint or "").strip())
        elif source_site == "ctgoodjobs":
            ct_enabled = bool(getattr(cfg, "ctgoodjobs_proxy_enabled", False))
            provider_name = (
                str(getattr(cfg, "ctgoodjobs_proxy_provider", "static") or "static")
                .strip()
                .lower()
            )
            if ct_enabled and provider_name in {"pool_api", "proxy_pool"}:
                raw_endpoint = getattr(cfg, "ctgoodjobs_proxy_pool_api_base_url", None)
            elif ct_enabled:
                raw_endpoint = getattr(
                    cfg, "ctgoodjobs_proxy_static_url", None
                ) or getattr(cfg, "proxy_residential_gateway_url", None)
            else:
                raw_endpoint = getattr(cfg, "proxy_residential_gateway_url", None)
            configured = bool(str(raw_endpoint or "").strip())
        else:
            raw_endpoint = getattr(cfg, f"{source_site}_proxy_url", None) or getattr(
                cfg, "proxy_residential_gateway_url", None
            )
            configured = bool(str(raw_endpoint or "").strip())

        runtime = (
            runtimes.get(source_site)
            if runtimes is not None and source_site in runtimes
            else get_active_source_proxy_runtime(source_site)
        )
        active_leases = 0
        quarantined_leases = 0
        quarantined_total = 0
        if runtime is not None:
            quarantined_leases = runtime.health_service.count_quarantined(
                now=current_time
            )
            quarantined_total = int(
                runtime.metrics_snapshot().get("proxy_quarantined_total", 0)
            )
            if runtime.mode == "sticky_session":
                sticky = runtime.active_sticky_lease
                if (
                    sticky is not None
                    and not sticky.is_expired(now=current_time)
                    and not runtime.health_service.is_quarantined(
                        sticky.identity, now=current_time
                    )
                ):
                    active_leases = 1
                else:
                    active_leases = 0
            else:
                active_leases = runtime.health_service.count_active(now=current_time)

        summary[source_site] = {
            "source_site": source_site,
            "mode": mode,
            "allowed_modes": allowed_modes,
            "configured": configured,
            "rotating_pool_forbidden": source_site == "offertoday",
            "endpoint": (
                _redact_proxy_endpoint_for_summary(raw_endpoint)
                if configured
                else None
            ),
            "active_lease_count": active_leases,
            "quarantined_lease_count": quarantined_leases,
            "quarantined_total": quarantined_total,
        }

    return summary
