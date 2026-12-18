"""Cookieless LinkedIn Hiring Posts discovery providers (Stage 5 Surface B).

STRICT COMPLIANCE:
- Uses ONLY pluggable cookieless discovery APIs (Serper.dev, Brave Search API, Apify
  cookieless Actors) and standard ``httpx.AsyncClient`` for public ``/posts/`` JSON-LD
  hydration over ``SourceProxyRuntime("linkedin", mode="rotating_request")``.
- NEVER uses authenticated cookies, Voyager GraphQL, or authwall/anti-bot bypasses.
- Cleanly detects HTTP 429, HTTP 999, and ``/authwall`` redirects/markers and
  quarantines the proxy lease without attempting bypass.
"""

from __future__ import annotations

from contextlib import suppress
import html as html_lib
import ipaddress
import json
import logging
import re
from abc import ABC, abstractmethod
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
import inspect
from typing import Any
from urllib.parse import unquote, urljoin, urlsplit

import httpx

from app.config import settings
from app.leads.cdp_session import (
    find_linkedin_social_live_session,
    resolve_linkedin_social_browser_profile_path,
)
from app.utils.async_work import run_sync_step
from app.manual_actions.live_browser_registry import normalize_browser_profile_path
from app.scraper.manual_action import resolve_manual_action_cdp_connect_host
from app.scraper.proxy_rotation import SourceProxyRuntime, build_source_proxy_runtime

logger = logging.getLogger(__name__)

SERPER_SEARCH_ENDPOINT = "https://google.serper.dev/search"
BRAVE_SEARCH_ENDPOINT = "https://api.search.brave.com/res/v1/web/search"
APIFY_DEFAULT_ACTOR_ID = "apimaestro/linkedin-posts-search-scraper-no-cookies"

_SERPER_TBS_BY_DATE_POSTED: dict[str, str] = {
    "past-24h": "qdr:d",
    "past-week": "qdr:w",
    "past-month": "qdr:m",
}
_BRAVE_FRESHNESS_BY_DATE_POSTED: dict[str, str] = {
    "past-24h": "pd",
    "past-week": "pw",
    "past-month": "pm",
}

_STANDARD_PUBLIC_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/128.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
}

_URN_RE = re.compile(r"urn:li:(activity|ugcPost|share):(\d+)", re.IGNORECASE)
_SLUG_ACTIVITY_RE = re.compile(
    r"(?:^|[-_/])(activity|ugcPost|share)-(\d+)(?:[-_/?#]|$)",
    re.IGNORECASE,
)
_CANONICAL_URN_KIND = {
    "activity": "activity",
    "ugcpost": "ugcPost",
    "share": "share",
}
_JSON_LD_SCRIPT_RE = re.compile(
    r'<script[^>]+type=["\']application/ld\+json["\'][^>]*>(.*?)</script>',
    re.IGNORECASE | re.DOTALL,
)
_META_TAG_RE = re.compile(
    r'<meta[^>]+(?:property|name)=["\']([^"\']+)["\'][^>]+content=["\']([^"\']*)["\']'
    r'|<meta[^>]+content=["\']([^"\']*)["\'][^>]+(?:property|name)=["\']([^"\']+)["\']',
    re.IGNORECASE,
)

_AUTHWALL_URL_MARKERS = (
    "/authwall",
    "/login",
    "/uas/login",
    "/checkpoint/challenge",
)
_AUTHWALL_BODY_MARKERS = (
    "authwall",
    "session_redirect",
    "join linkedin to view",
    "sign in to view",
    "checkpoint/challenge",
)
_DNS_LABEL_RE = re.compile(r"^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$")
_URL_DISALLOWED_CHARS_RE = re.compile(r"[\x00-\x1f\x7f\s\\]")
_MAX_PUBLIC_POST_REDIRECTS = 5
_REDIRECT_STATUS_CODES = frozenset({301, 302, 303, 307, 308})


_RESERVED_INTERNAL_TLDS = frozenset({"localhost", "local", "internal", "arpa"})


def _normalized_hostname(url: str) -> str:
    raw_host = (urlsplit(url).hostname or "").lower()
    return raw_host[:-1] if raw_host.endswith(".") else raw_host


def _extract_location_header(headers: Mapping[str, str] | None) -> str | None:
    if not headers:
        return None
    for key, value in headers.items():
        if str(key).lower() == "location":
            return value
    return None


def validate_public_https_url(url: str | None, *, label: str = "URL") -> str:
    """Validate that ``url`` is an ``https://`` URL targeting a public multi-label hostname."""
    if not isinstance(url, str):
        raise ValueError(f"{label} must be a string")
    cleaned = url.strip()
    if not cleaned:
        raise ValueError(f"{label} must not be empty")
    if _URL_DISALLOWED_CHARS_RE.search(cleaned):
        raise ValueError(
            f"{label} contains disallowed whitespace, control characters, or backslashes"
        )

    parsed = urlsplit(cleaned)
    if parsed.scheme.lower() != "https":
        raise ValueError(f"{label} must use the https scheme")
    if not parsed.netloc:
        raise ValueError(f"{label} must include a host")
    if (
        parsed.username is not None
        or parsed.password is not None
        or "@" in parsed.netloc
    ):
        raise ValueError(f"{label} must not include userinfo credentials")

    try:
        port = parsed.port
    except ValueError as exc:
        raise ValueError(f"{label} specifies an invalid port") from exc
    if port is not None and port != 443:
        raise ValueError(f"{label} must not specify a non-443 port")

    if "[" in parsed.netloc or "]" in parsed.netloc:
        raise ValueError(f"{label} must not use an IP literal host")
    if ":" in parsed.netloc:
        _, raw_port = parsed.netloc.rsplit(":", 1)
        if raw_port != "443":
            raise ValueError(f"{label} must not specify a non-443 port")

    raw_host = (parsed.hostname or "").lower()
    if not raw_host:
        raise ValueError(f"{label} must include a hostname")

    normalized_host = raw_host[:-1] if raw_host.endswith(".") else raw_host
    if (
        not normalized_host
        or normalized_host.startswith(".")
        or normalized_host.endswith(".")
        or ".." in normalized_host
    ):
        raise ValueError(f"{label} has an invalid hostname")

    try:
        ipaddress.ip_address(normalized_host)
    except ValueError:
        pass
    else:
        raise ValueError(f"{label} must not use an IP literal host")

    labels = normalized_host.split(".")
    if len(labels) < 2 or not all(_DNS_LABEL_RE.fullmatch(label) for label in labels):
        raise ValueError(f"{label} contains invalid or non-public hostname characters")
    if labels[-1] in _RESERVED_INTERNAL_TLDS:
        raise ValueError(f"{label} must not target an internal hostname")

    return cleaned


def validate_linkedin_post_url(url: str | None) -> str:
    """Validate that a public LinkedIn post URL strictly targets ``https://[*.]linkedin.com[:443]``.

    Used by both API input validation and discovery/CDP hydration as SSRF defense-in-depth.
    """
    cleaned = validate_public_https_url(url, label="LinkedIn post URL")
    normalized_host = _normalized_hostname(cleaned)
    if normalized_host != "linkedin.com" and not normalized_host.endswith(
        ".linkedin.com"
    ):
        raise ValueError(
            "LinkedIn post URL host must be linkedin.com or a *.linkedin.com subdomain"
        )

    return cleaned


def is_allowed_linkedin_post_url(url: str | None) -> bool:
    """Return True when ``url`` satisfies the strict LinkedIn HTTPS allowlist."""
    try:
        validate_linkedin_post_url(url)
    except ValueError:
        return False
    return True


class PublicPostFetchBlockedError(RuntimeError):
    """Raised when a public LinkedIn post request returns 429, 999, or /authwall."""

    def __init__(self, reason: str, *, status_code: int | None = None, url: str = ""):
        super().__init__(f"LinkedIn public post fetch blocked ({reason}): {url}")
        self.reason = reason
        self.status_code = status_code
        self.url = url


@dataclass(frozen=True)
class DiscoveredSocialPost:
    """Normalized cookieless social hiring post ready for deduplicated persistence."""

    activity_urn: str
    provider: str
    post_url: str
    author_name: str | None = None
    author_headline: str | None = None
    author_profile_url: str | None = None
    raw_text: str = ""
    image_urls: list[str] = field(default_factory=list)
    published_at: datetime | None = None
    raw_payload: dict[str, Any] = field(default_factory=dict)


def extract_activity_urn(value: str | None) -> str | None:
    """Extract canonical ``urn:li:<activity|ugcPost|share>:<id>`` from a URN or URL."""
    if not value or not isinstance(value, str):
        return None
    decoded = unquote(value.strip())
    urn_match = _URN_RE.search(decoded)
    if urn_match:
        kind = _CANONICAL_URN_KIND[urn_match.group(1).lower()]
        return f"urn:li:{kind}:{urn_match.group(2)}"
    slug_match = _SLUG_ACTIVITY_RE.search(decoded)
    if slug_match:
        kind = _CANONICAL_URN_KIND[slug_match.group(1).lower()]
        return f"urn:li:{kind}:{slug_match.group(2)}"
    return None


def _has_valid_social_media_posting_json_ld(html: str) -> bool:
    if not html:
        return False
    for match in _JSON_LD_SCRIPT_RE.finditer(html):
        raw_block = match.group(1).strip()
        if not raw_block:
            continue
        try:
            parsed = json.loads(raw_block)
        except json.JSONDecodeError:
            continue
        for node in _iter_json_ld_nodes(parsed):
            node_type = node.get("@type")
            types = (
                {str(t).lower() for t in node_type}
                if isinstance(node_type, list)
                else {str(node_type or "").lower()}
            )
            if "socialmediaposting" not in types:
                continue
            body_text = (
                node.get("articleBody")
                or node.get("text")
                or node.get("description")
            )
            if (isinstance(body_text, str) and body_text.strip()) or node.get("author"):
                return True
    return False


def is_linkedin_post_blocked(
    status_code: int,
    url: str,
    body: str,
) -> tuple[bool, str | None]:
    """Detect LinkedIn rate-limiting (429), anti-bot block (999), 403, or /authwall cleanly."""
    if status_code == 429:
        return True, "http_429"
    if status_code == 999:
        return True, "http_999"
    if status_code == 403:
        return True, "http_403"
    lowered_url = str(url or "").lower()
    if any(marker in lowered_url for marker in _AUTHWALL_URL_MARKERS):
        return True, "authwall"
    body_text = str(body or "")
    if _has_valid_social_media_posting_json_ld(body_text):
        return False, None
    lowered_body = body_text.lower()
    if any(marker in lowered_body for marker in _AUTHWALL_BODY_MARKERS):
        return True, "authwall"
    return False, None


async def _navigate_public_post(
    page: Any, url: str, timeout_ms: int
) -> tuple[int, str, str] | str:
    """Return status, URL and HTML, or a terminal navigation error."""
    redirect_error: str | None = None
    next_url: str | None = None
    redirects = 0

    async def guard_navigation(route: Any) -> None:
        nonlocal redirect_error, next_url, redirects
        request = route.request
        if not request.is_navigation_request():
            await route.continue_()
            return

        is_main_frame = getattr(request, "frame", None) == getattr(page, "main_frame", None)
        if not is_allowed_linkedin_post_url(request.url):
            if is_main_frame:
                redirect_error = "disallowed_redirect_url"
            await route.abort("blockedbyclient")
            return
        if not is_main_frame:
            # Block subframe navigations (e.g. embedded iframes) so they cannot trigger
            # unvalidated redirects or outbound requests while hydrating a public post.
            await route.abort("blockedbyclient")
            return
        if not hasattr(route, "fetch"):
            redirect_error = "live_browser_route_fetch_unavailable"
            await route.abort("blockedbyclient")
            return

        try:
            upstream = await route.fetch(max_redirects=0)
        except Exception:
            await route.abort("failed")
            return

        try:
            location = None
            if 300 <= upstream.status < 400:
                location = _extract_location_header(getattr(upstream, "headers", None))
            if location and location.strip():
                candidate_url: str | None = None
                try:
                    candidate_url = validate_linkedin_post_url(
                        urljoin(request.url, location.strip())
                    )
                except ValueError:
                    redirect_error = "disallowed_redirect_url"
                redirects += 1
                if redirects > _MAX_PUBLIC_POST_REDIRECTS and not redirect_error:
                    redirect_error = "too_many_redirects"
                if redirect_error:
                    await route.abort("blockedbyclient")
                    return

                blocked_redirect, block_reason = is_linkedin_post_blocked(
                    upstream.status, candidate_url or "", ""
                )
                if blocked_redirect:
                    redirect_error = block_reason or "authwall"
                    await route.abort("blockedbyclient")
                    return

                next_url = candidate_url
                # Chromium auto-continues subsequent hops without a new route callback.
                # Finish this navigation inertly and start a routed GET for the target.
                await route.fulfill(
                    response=upstream, status=200, headers={"content-type": "text/html"}, body=""
                )
                return
            await route.fulfill(response=upstream)
        finally:
            if hasattr(upstream, "dispose"):
                await upstream.dispose()

    if hasattr(page, "route"):
        await page.route("**/*", guard_navigation)
    try:
        while True:
            next_url = None
            try:
                response = await page.goto(url, wait_until="domcontentloaded", timeout=timeout_ms)
            except Exception:
                if redirect_error:
                    return redirect_error
                raise
            if redirect_error:
                return redirect_error
            final_url = page.url or url
            if not is_allowed_linkedin_post_url(final_url):
                return "disallowed_redirect_url"
            if next_url is None:
                status = response.status if response is not None else 200
                return status, final_url, await page.content()
            url = next_url
    finally:
        if hasattr(page, "unroute"):
            with suppress(Exception):
                await page.unroute("**/*", guard_navigation)


async def fetch_public_post_via_live_browser(
    post_url: str,
    *,
    profile_path: str | None = None,
    timeout_ms: int = 30_000,
) -> tuple[dict[str, Any] | None, str | None]:
    """Hydrate a public LinkedIn post via an already-open verified operator browser (CDP)."""
    try:
        validated_url = validate_linkedin_post_url(post_url)
    except ValueError:
        logger.warning(
            "Rejected disallowed URL for live-browser LinkedIn post hydration: %s",
            post_url,
        )
        return None, "disallowed_url"

    from app.manual_actions.live_browser_registry import get_live_browser_registry, is_live_browser_session

    resolved_profile = resolve_linkedin_social_browser_profile_path()
    if not resolved_profile or (
        profile_path and normalize_browser_profile_path(profile_path)
        != normalize_browser_profile_path(resolved_profile)
    ):
        return None, "no_live_browser"
    session = await run_sync_step(
        lambda: find_linkedin_social_live_session(get_live_browser_registry(), resolved_profile)
    )
    if not is_live_browser_session(session):
        return None, "no_live_browser"

    cdp_host = settings.manual_action_cdp_host or settings.manual_action_helper_host
    cdp_connect_host = resolve_manual_action_cdp_connect_host(cdp_host)

    try:
        from playwright.async_api import async_playwright

        from app.leads.cdp_provider import _exclusive_social_tab
        from app.manual_actions.browser_tabs import linkedin_tab

        async with _exclusive_social_tab(resolved_profile), async_playwright() as pw:
            browser = await pw.chromium.connect_over_cdp(
                f"http://{cdp_connect_host}:{session.debug_port}"
            )
            try:
                context = browser.contexts[0] if browser.contexts else None
                if context is None:
                    return None, "live_browser_no_context"
                reused = linkedin_tab(context, "social")
                page = reused if reused is not None else await context.new_page()
                try:
                    result = await _navigate_public_post(page, validated_url, timeout_ms)
                    if isinstance(result, str):
                        return None, result
                    status_code, final_url, html = result
                finally:
                    if reused is None:
                        with suppress(Exception):
                            await page.close()
            finally:
                if hasattr(browser, "close"):
                    with suppress(Exception):
                        await browser.close()
    except Exception as exc:  # noqa: BLE001
        logger.debug(
            "Live browser CDP post hydration unavailable for %s: %s",
            validated_url,
            type(exc).__name__,
        )
        return None, f"live_browser_error:{type(exc).__name__}"

    blocked, reason = is_linkedin_post_blocked(status_code, final_url, html)
    if blocked:
        return None, reason
    if status_code >= 400:
        return None, f"http_{status_code}"
    return parse_linkedin_post_json_ld(html, fallback_url=validated_url), None


def _parse_iso_datetime(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return value if value.tzinfo is not None else value.replace(tzinfo=UTC)
    if not isinstance(value, str):
        return None
    raw = value.strip()
    if not raw:
        return None
    normalized = raw[:-1] + "+00:00" if raw.endswith("Z") else raw
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError:
        return None
    return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=UTC)


def _optional_public_https_url(raw_url: Any, *, label: str) -> str | None:
    if not isinstance(raw_url, str):
        return None
    cleaned = raw_url.strip()
    if not cleaned:
        return None
    try:
        return validate_public_https_url(cleaned, label=label)
    except ValueError:
        return None


def _extract_image_urls(raw_images: Any) -> list[str]:
    urls: list[str] = []
    if isinstance(raw_images, str):
        candidates: list[Any] = [raw_images]
    elif isinstance(raw_images, dict):
        candidates = [raw_images]
    elif isinstance(raw_images, list):
        candidates = raw_images
    else:
        candidates = []

    for item in candidates:
        raw_candidate: Any = None
        if isinstance(item, str):
            raw_candidate = item
        elif isinstance(item, dict):
            raw_candidate = item.get("url") or item.get("contentUrl") or item.get("src")
        validated = _optional_public_https_url(raw_candidate, label="image_urls item")
        if validated and validated not in urls:
            urls.append(validated)
    return urls


def _iter_json_ld_nodes(payload: Any):
    if isinstance(payload, list):
        for item in payload:
            yield from _iter_json_ld_nodes(item)
    elif isinstance(payload, dict):
        yield payload
        graph = payload.get("@graph")
        if isinstance(graph, list):
            for node in graph:
                yield from _iter_json_ld_nodes(node)


def parse_linkedin_post_json_ld(
    html: str,
    *,
    fallback_url: str = "",
) -> dict[str, Any]:
    """Extract structured post text, author metadata, and images from public JSON-LD."""
    result: dict[str, Any] = {
        "post_url": fallback_url,
        "author_name": None,
        "author_headline": None,
        "author_profile_url": None,
        "raw_text": "",
        "image_urls": [],
        "published_at": None,
    }
    if not html:
        return result

    for match in _JSON_LD_SCRIPT_RE.finditer(html):
        raw_block = match.group(1).strip()
        if not raw_block:
            continue
        try:
            parsed = json.loads(raw_block)
        except json.JSONDecodeError:
            continue

        for node in _iter_json_ld_nodes(parsed):
            node_type = node.get("@type")
            types = (
                {str(t).lower() for t in node_type}
                if isinstance(node_type, list)
                else {str(node_type or "").lower()}
            )
            if not types.intersection(
                {"socialmediaposting", "discussionforumposting", "article", "newsarticle"}
            ) and not any(key in node for key in ("articleBody", "headline", "author")):
                continue

            body_text = (
                node.get("articleBody")
                or node.get("text")
                or node.get("description")
                or ""
            )
            if isinstance(body_text, str) and body_text.strip() and not result["raw_text"]:
                result["raw_text"] = html_lib.unescape(body_text).strip()

            author = node.get("author")
            if isinstance(author, list) and author:
                author = author[0]
            if isinstance(author, dict):
                name = author.get("name")
                if isinstance(name, str) and name.strip() and not result["author_name"]:
                    result["author_name"] = html_lib.unescape(name).strip()
                headline = (
                    author.get("jobTitle")
                    or author.get("description")
                    or author.get("headline")
                )
                if (
                    isinstance(headline, str)
                    and headline.strip()
                    and not result["author_headline"]
                ):
                    result["author_headline"] = html_lib.unescape(headline).strip()
                profile_url = _optional_public_https_url(
                    author.get("url") or author.get("@id"),
                    label="author_profile_url",
                )
                if profile_url and not result["author_profile_url"]:
                    result["author_profile_url"] = profile_url
            elif isinstance(author, str) and author.strip() and not result["author_name"]:
                result["author_name"] = html_lib.unescape(author).strip()

            node_url = node.get("url") or (
                node.get("mainEntityOfPage", {}).get("@id")
                if isinstance(node.get("mainEntityOfPage"), dict)
                else node.get("mainEntityOfPage")
            )
            if isinstance(node_url, str):
                cleaned_node_url = node_url.strip()
                if is_allowed_linkedin_post_url(cleaned_node_url):
                    result["post_url"] = cleaned_node_url

            for img_url in _extract_image_urls(node.get("image")):
                if img_url not in result["image_urls"]:
                    result["image_urls"].append(img_url)

            if result["published_at"] is None:
                result["published_at"] = _parse_iso_datetime(
                    node.get("datePublished") or node.get("dateCreated")
                )

    # Lightweight OpenGraph metadata fallback for public non-authwall pages
    meta_values: dict[str, str] = {}
    for m in _META_TAG_RE.finditer(html):
        key = (m.group(1) or m.group(4) or "").strip().lower()
        val = html_lib.unescape(m.group(2) or m.group(3) or "").strip()
        if key and val and key not in meta_values:
            meta_values[key] = val

    if not result["raw_text"] and meta_values.get("og:description"):
        result["raw_text"] = meta_values["og:description"]
    if not result["image_urls"] and meta_values.get("og:image"):
        og_image = _optional_public_https_url(
            meta_values["og:image"],
            label="image_urls item",
        )
        if og_image:
            result["image_urls"].append(og_image)

    return result


class PostDiscoveryProvider(ABC):
    """Abstract cookieless LinkedIn Hiring Posts discovery provider."""

    provider_name: str = "unknown"

    @abstractmethod
    async def discover(
        self,
        queries: Sequence[str],
        *,
        limit_per_query: int = 20,
        date_posted: str | None = None,
    ) -> list[DiscoveredSocialPost]:
        """Execute search watchlists and return activity-URN-deduplicated posts."""


class SerperBraveSerpProvider(PostDiscoveryProvider):
    """Cookieless SERP discovery via Serper.dev or Brave Search API + public JSON-LD fetch."""

    def __init__(
        self,
        *,
        provider: str | None = None,
        serper_api_key: str | None = None,
        brave_search_api_key: str | None = None,
        proxy_runtime: SourceProxyRuntime | None = None,
        serp_client: httpx.AsyncClient | None = None,
        post_http_client: httpx.AsyncClient | None = None,
        hydrate_public_posts: bool = True,
        timeout_s: float = 20.0,
        max_attempts: int = 3,
        cdp_post_fetcher: Callable[[str], Any] | None = None,
        date_posted: str | None = None,
    ) -> None:
        resolved = (
            provider or settings.linkedin_posts_discovery_provider or "serper"
        ).strip().lower()
        if resolved not in {"serper", "brave"}:
            raise ValueError(
                f"SerperBraveSerpProvider requires provider 'serper' or 'brave', got {resolved!r}"
            )
        self.provider_name = resolved
        self.serper_api_key = (
            serper_api_key if serper_api_key is not None else settings.serper_api_key
        )
        self.brave_search_api_key = (
            brave_search_api_key
            if brave_search_api_key is not None
            else settings.brave_search_api_key
        )
        self.proxy_runtime = proxy_runtime or build_source_proxy_runtime("linkedin")
        self._serp_client = serp_client
        self._post_http_client = post_http_client
        self.hydrate_public_posts = hydrate_public_posts
        self.timeout_s = max(float(timeout_s), 1.0)
        self.max_attempts = max(1, int(max_attempts))
        self._cdp_post_fetcher = cdp_post_fetcher
        self.date_posted = (
            str(date_posted).strip().lower() if date_posted else None
        )

    @staticmethod
    def _scope_query(query: str) -> str:
        cleaned = " ".join(str(query or "").split())
        if "site:linkedin.com" in cleaned.lower():
            return cleaned
        return f"site:linkedin.com/posts {cleaned}".strip()

    async def _search_serper(
        self,
        client: httpx.AsyncClient,
        query: str,
        *,
        limit: int,
        date_posted: str | None = None,
    ) -> list[dict[str, Any]]:
        if not self.serper_api_key:
            raise ValueError("SERPER_API_KEY is required when using serper discovery")
        body: dict[str, Any] = {
            "q": self._scope_query(query),
            "num": max(1, min(limit, 50)),
        }
        effective_date = (date_posted or self.date_posted or "").strip().lower()
        tbs = _SERPER_TBS_BY_DATE_POSTED.get(effective_date)
        if tbs:
            body["tbs"] = tbs
        response = await client.post(
            SERPER_SEARCH_ENDPOINT,
            headers={
                "X-API-KEY": self.serper_api_key,
                "Content-Type": "application/json",
            },
            json=body,
            timeout=self.timeout_s,
        )
        response.raise_for_status()
        payload = response.json()
        if not isinstance(payload, dict):
            return []
        organic = payload.get("organic")
        if not isinstance(organic, list):
            return []
        return [item for item in organic if isinstance(item, dict)]

    async def _search_brave(
        self,
        client: httpx.AsyncClient,
        query: str,
        *,
        limit: int,
        date_posted: str | None = None,
    ) -> list[dict[str, Any]]:
        if not self.brave_search_api_key:
            raise ValueError(
                "BRAVE_SEARCH_API_KEY is required when using brave discovery"
            )
        params: dict[str, Any] = {
            "q": self._scope_query(query),
            "count": max(1, min(limit, 20)),
        }
        effective_date = (date_posted or self.date_posted or "").strip().lower()
        freshness = _BRAVE_FRESHNESS_BY_DATE_POSTED.get(effective_date)
        if freshness:
            params["freshness"] = freshness
        response = await client.get(
            BRAVE_SEARCH_ENDPOINT,
            headers={
                "X-Subscription-Token": self.brave_search_api_key,
                "Accept": "application/json",
            },
            params=params,
            timeout=self.timeout_s,
        )
        response.raise_for_status()
        payload = response.json()
        if not isinstance(payload, dict):
            return []
        web = payload.get("web")
        if not isinstance(web, dict):
            return []
        results = web.get("results")
        if not isinstance(results, list):
            return []
        return [item for item in results if isinstance(item, dict)]

    async def _get_public_post_following_linkedin_redirects(
        self,
        http_client: httpx.AsyncClient,
        start_url: str,
        *,
        headers: dict[str, str],
    ) -> tuple[httpx.Response | None, str | None, bool]:
        """GET a LinkedIn post URL while manually validating every redirect hop."""
        current_url = start_url
        for hop in range(_MAX_PUBLIC_POST_REDIRECTS + 1):
            try:
                response = await http_client.get(
                    current_url,
                    headers=headers,
                    follow_redirects=False,
                    timeout=self.timeout_s,
                )
            except httpx.RemoteProtocolError as exc:
                # HTTPX builds next_request even with follow_redirects=False.
                if str(exc).startswith("Invalid URL in location header:"):
                    return None, "disallowed_redirect_url", True
                raise
            if response.status_code not in _REDIRECT_STATUS_CODES:
                return response, None, False

            location = _extract_location_header(response.headers)
            if not location or not location.strip():
                return response, None, False

            try:
                next_url = validate_linkedin_post_url(urljoin(current_url, location.strip()))
            except ValueError:
                logger.warning(
                    "Blocked disallowed redirect during LinkedIn post hydration: from=%s to=%s",
                    current_url,
                    location,
                )
                return None, "disallowed_redirect_url", True

            blocked_redirect, redirect_reason = is_linkedin_post_blocked(
                response.status_code,
                next_url,
                "",
            )
            if blocked_redirect:
                return None, redirect_reason, False

            if hop >= _MAX_PUBLIC_POST_REDIRECTS:
                return None, "too_many_redirects", False

            current_url = next_url

        return None, "too_many_redirects", False

    async def fetch_public_post_json_ld(
        self,
        post_url: str,
    ) -> tuple[dict[str, Any] | None, str | None]:
        """Fetch a public LinkedIn ``/posts/`` page via standard ``httpx`` + proxy runtime.

        Validates that the initial URL and every redirect target remain strictly on
        ``https://[*.]linkedin.com[:443]`` before issuing HTTP requests or falling back
        to a live browser over CDP. Quarantines burned leases immediately on strike 1
        (403/429/999 or authwall), retries bounded attempts on fresh leases, and if
        still blocked falls back to an already-open verified operator browser in
        ``LiveBrowserRegistry`` when present. Returns ``(parsed_json_ld_dict, blocked_reason)``.
        """
        try:
            validated_url = validate_linkedin_post_url(post_url)
        except ValueError:
            logger.warning(
                "Rejected disallowed URL for LinkedIn public post hydration: %s",
                post_url,
            )
            return None, "disallowed_url"

        headers = self.proxy_runtime.merge_request_headers(
            dict(_STANDARD_PUBLIC_HEADERS)
        )
        last_reason: str | None = None

        for attempt in range(1, self.max_attempts + 1):
            try:
                lease = await self.proxy_runtime.acquire_lease()
            except Exception as exc:  # noqa: BLE001
                logger.info(
                    "Public LinkedIn post proxy pool exhausted (attempt=%s/%s url=%s error=%s)",
                    attempt,
                    self.max_attempts,
                    validated_url,
                    type(exc).__name__,
                )
                last_reason = last_reason or f"proxy_pool_exhausted:{type(exc).__name__}"
                break

            try:
                if self._post_http_client is not None:
                    (
                        response,
                        redirect_error,
                        terminal_disallowed,
                    ) = await self._get_public_post_following_linkedin_redirects(
                        self._post_http_client,
                        validated_url,
                        headers=headers,
                    )
                else:
                    client_kwargs = self.proxy_runtime.build_httpx_client_kwargs(lease)
                    async with httpx.AsyncClient(
                        follow_redirects=False,
                        timeout=self.timeout_s,
                        trust_env=False,
                        **client_kwargs,
                    ) as http_client:
                        (
                            response,
                            redirect_error,
                            terminal_disallowed,
                        ) = await self._get_public_post_following_linkedin_redirects(
                            http_client,
                            validated_url,
                            headers=headers,
                        )
            except httpx.HTTPError as exc:
                await self.proxy_runtime.report_network_failure(
                    stage="detail_page", lease=lease
                )
                last_reason = f"network_error:{type(exc).__name__}"
                logger.warning(
                    "Public LinkedIn post network error attempt=%s/%s url=%s error=%s",
                    attempt,
                    self.max_attempts,
                    validated_url,
                    type(exc).__name__,
                )
                if attempt < self.max_attempts:
                    continue
                break

            if terminal_disallowed or redirect_error == "too_many_redirects":
                return None, redirect_error or "disallowed_redirect_url"

            if response is None:
                last_reason = redirect_error or "redirect_error"
                if redirect_error == "authwall":
                    await self.proxy_runtime.report_challenge(
                        stage="detail_page",
                        lease=lease,
                        immediate=True,
                    )
                    if (
                        attempt < self.max_attempts
                        and lease is not None
                        and bool(lease.identity)
                    ):
                        continue
                break

            blocked, reason = is_linkedin_post_blocked(
                response.status_code,
                str(response.url),
                response.text,
            )
            if blocked:
                last_reason = reason
                if response.status_code in {403, 429, 999}:
                    await self.proxy_runtime.report_http_failure(
                        stage="detail_page",
                        lease=lease,
                        status_code=response.status_code,
                        immediate=True,
                    )
                else:
                    await self.proxy_runtime.report_challenge(
                        stage="detail_page",
                        lease=lease,
                        immediate=True,
                    )
                logger.info(
                    "Public LinkedIn post blocked cleanly (no bypass): attempt=%s/%s url=%s status=%s reason=%s",
                    attempt,
                    self.max_attempts,
                    validated_url,
                    response.status_code,
                    reason,
                )
                # Only retry on another attempt if we had a rotatable proxy lease
                # with a distinct identity that can be quarantined/rotated away from.
                if (
                    attempt < self.max_attempts
                    and lease is not None
                    and bool(lease.identity)
                ):
                    continue
                break

            if response.status_code >= 400:
                await self.proxy_runtime.report_http_failure(
                    stage="detail_page",
                    lease=lease,
                    status_code=response.status_code,
                )
                last_reason = f"http_{response.status_code}"
                if response.status_code >= 500 and attempt < self.max_attempts:
                    continue
                break

            await self.proxy_runtime.report_success(stage="detail_page", lease=lease)
            parsed = parse_linkedin_post_json_ld(
                response.text, fallback_url=validated_url
            )
            parsed["_hydration_mode"] = "public_json_ld"
            return parsed, None

        # Compliant fallback: if operator already has a live verified LinkedIn browser open, hydrate via CDP.
        if self._cdp_post_fetcher is not None:
            cdp_result = self._cdp_post_fetcher(validated_url)
            if inspect.isawaitable(cdp_result):
                cdp_result = await cdp_result
            cdp_parsed, cdp_err = cdp_result
        else:
            cdp_parsed, cdp_err = await fetch_public_post_via_live_browser(
                validated_url
            )
        if cdp_parsed is not None:
            cdp_parsed["_hydration_mode"] = "live_browser_cdp"
            return cdp_parsed, None

        if cdp_err in {"disallowed_url", "disallowed_redirect_url", "too_many_redirects"}:
            return None, cdp_err
        return None, last_reason or cdp_err

    async def discover(
        self,
        queries: Sequence[str],
        *,
        limit_per_query: int = 20,
        date_posted: str | None = None,
    ) -> list[DiscoveredSocialPost]:
        seen_urns: set[str] = set()
        discovered: list[DiscoveredSocialPost] = []
        owns_client = self._serp_client is None
        client = self._serp_client or httpx.AsyncClient(
            timeout=self.timeout_s,
            trust_env=False,
        )

        try:
            for query in queries:
                cleaned_query = str(query or "").strip()
                if not cleaned_query:
                    continue
                hits = (
                    await self._search_serper(
                        client,
                        cleaned_query,
                        limit=limit_per_query,
                        date_posted=date_posted,
                    )
                    if self.provider_name == "serper"
                    else await self._search_brave(
                        client,
                        cleaned_query,
                        limit=limit_per_query,
                        date_posted=date_posted,
                    )
                )
                for hit in hits:
                    raw_url = str(hit.get("link") or hit.get("url") or "").strip()
                    snippet = str(
                        hit.get("snippet") or hit.get("description") or ""
                    ).strip()
                    title = str(hit.get("title") or "").strip()
                    activity_urn = extract_activity_urn(raw_url) or extract_activity_urn(
                        snippet
                    )
                    if not activity_urn or activity_urn in seen_urns:
                        continue
                    seen_urns.add(activity_urn)

                    hydrated: dict[str, Any] | None = None
                    blocked_reason: str | None = None
                    hydration_mode: str | None = None
                    if self.hydrate_public_posts and raw_url:
                        hydrated, blocked_reason = await self.fetch_public_post_json_ld(
                            raw_url
                        )
                        if isinstance(hydrated, dict):
                            hydration_mode = hydrated.pop(
                                "_hydration_mode", "public_json_ld"
                            )

                    raw_text = (
                        (hydrated.get("raw_text") if hydrated else "")
                        or snippet
                        or title
                    ).strip()
                    raw_payload: dict[str, Any] = {
                        "query": cleaned_query,
                        "serp_hit": hit,
                    }
                    if blocked_reason:
                        raw_payload["hydration_blocked_reason"] = blocked_reason
                    if hydration_mode:
                        raw_payload["hydration_mode"] = hydration_mode
                    elif raw_text:
                        raw_payload["hydration_mode"] = "serp_snippet_fallback"

                    hydrated_post_url = (
                        str(hydrated.get("post_url") or "").strip() if hydrated else ""
                    )
                    canonical_post_url = (
                        hydrated_post_url
                        if hydrated_post_url and is_allowed_linkedin_post_url(hydrated_post_url)
                        else (
                            raw_url
                            if raw_url and is_allowed_linkedin_post_url(raw_url)
                            else f"https://www.linkedin.com/feed/update/{activity_urn}/"
                        )
                    )
                    discovered.append(
                        DiscoveredSocialPost(
                            activity_urn=activity_urn,
                            provider=self.provider_name,
                            post_url=canonical_post_url,
                            author_name=hydrated.get("author_name") if hydrated else None,
                            author_headline=(
                                hydrated.get("author_headline") if hydrated else None
                            ),
                            author_profile_url=(
                                hydrated.get("author_profile_url") if hydrated else None
                            ),
                            raw_text=raw_text,
                            image_urls=list(
                                hydrated.get("image_urls") or []
                                if hydrated
                                else []
                            ),
                            published_at=(
                                hydrated.get("published_at")
                                if hydrated
                                else _parse_iso_datetime(
                                    hit.get("date") or hit.get("page_age")
                                )
                            ),
                            raw_payload=raw_payload,
                        )
                    )
        finally:
            if owns_client:
                await client.aclose()

        return discovered


class ApifyCookielessPostsProvider(PostDiscoveryProvider):
    """Cookieless LinkedIn Hiring Posts discovery via an Apify Actor dataset run."""

    provider_name = "apify"

    def __init__(
        self,
        *,
        api_token: str | None = None,
        actor_id: str | None = None,
        http_client: httpx.AsyncClient | None = None,
        timeout_s: float = 60.0,
    ) -> None:
        self.api_token = api_token if api_token is not None else settings.apify_api_token
        self.actor_id = (
            actor_id
            or settings.apify_linkedin_posts_actor_id
            or APIFY_DEFAULT_ACTOR_ID
        )
        self._http_client = http_client
        self.timeout_s = max(float(timeout_s), 1.0)

    def _endpoint(self) -> str:
        actor_slug = self.actor_id.replace("/", "~")
        return f"https://api.apify.com/v2/acts/{actor_slug}/run-sync-get-dataset-items"

    async def discover(
        self,
        queries: Sequence[str],
        *,
        limit_per_query: int = 20,
        date_posted: str | None = None,
    ) -> list[DiscoveredSocialPost]:
        if not self.api_token:
            raise ValueError("APIFY_API_TOKEN is required when using apify discovery")

        seen_urns: set[str] = set()
        discovered: list[DiscoveredSocialPost] = []
        owns_client = self._http_client is None
        client = self._http_client or httpx.AsyncClient(
            timeout=self.timeout_s,
            trust_env=False,
        )

        try:
            for query in queries:
                cleaned_query = str(query or "").strip()
                if not cleaned_query:
                    continue
                response = await client.post(
                    self._endpoint(),
                    headers={
                        "Authorization": f"Bearer {self.api_token}",
                        "Content-Type": "application/json",
                    },
                    json={
                        "keyword": cleaned_query,
                        "limit": max(1, min(limit_per_query, 100)),
                    },
                    timeout=self.timeout_s,
                )
                response.raise_for_status()
                items = response.json()
                if not isinstance(items, list):
                    continue
                for item in items:
                    if not isinstance(item, dict):
                        continue
                    post_url = str(
                        item.get("url")
                        or item.get("postUrl")
                        or item.get("post_url")
                        or ""
                    ).strip()
                    activity_urn = None
                    for candidate in (
                        item.get("activity_urn"),
                        item.get("activityUrn"),
                        item.get("urn"),
                        post_url,
                    ):
                        if candidate is None:
                            continue
                        extracted = extract_activity_urn(str(candidate))
                        if extracted:
                            activity_urn = extracted
                            break
                    if not activity_urn or activity_urn in seen_urns:
                        continue
                    seen_urns.add(activity_urn)

                    raw_author = item.get("author")
                    author: dict[str, Any] = (
                        raw_author if isinstance(raw_author, dict) else {}
                    )
                    author_name = (
                        author.get("name")
                        or item.get("authorName")
                        or item.get("author_name")
                    )
                    author_headline = (
                        author.get("headline")
                        or item.get("authorHeadline")
                        or item.get("author_headline")
                    )
                    author_profile_url = (
                        author.get("profileUrl")
                        or author.get("url")
                        or item.get("authorProfileUrl")
                        or item.get("author_profile_url")
                    )
                    raw_text = str(
                        item.get("text")
                        or item.get("commentary")
                        or item.get("raw_text")
                        or ""
                    ).strip()
                    images = _extract_image_urls(
                        item.get("imageUrls")
                        or item.get("image_urls")
                        or item.get("images")
                    )
                    published_at = _parse_iso_datetime(
                        item.get("publishedAt")
                        or item.get("postedAt")
                        or item.get("published_at")
                    )
                    canonical_post_url = (
                        post_url
                        if post_url and is_allowed_linkedin_post_url(post_url)
                        else f"https://www.linkedin.com/feed/update/{activity_urn}/"
                    )
                    discovered.append(
                        DiscoveredSocialPost(
                            activity_urn=activity_urn,
                            provider=self.provider_name,
                            post_url=canonical_post_url,
                            author_name=str(author_name).strip() if author_name else None,
                            author_headline=(
                                str(author_headline).strip()
                                if author_headline
                                else None
                            ),
                            author_profile_url=_optional_public_https_url(
                                author_profile_url,
                                label="author_profile_url",
                            ),
                            raw_text=raw_text,
                            image_urls=images,
                            published_at=published_at,
                            raw_payload={"query": cleaned_query, "item": item},
                        )
                    )
        finally:
            if owns_client:
                await client.aclose()

        return discovered


def build_post_discovery_provider(
    provider: str | None = None,
    **kwargs: Any,
) -> PostDiscoveryProvider:
    """Instantiate the configured LinkedIn post discovery provider."""
    selected = (
        provider or settings.linkedin_posts_discovery_provider or "serper"
    ).strip().lower()
    if selected == "linkedin_cdp":
        from app.leads.cdp_provider import LinkedInCdpBrowserPostsProvider

        return LinkedInCdpBrowserPostsProvider(**kwargs)
    if selected in {"serper", "brave"}:
        return SerperBraveSerpProvider(provider=selected, **kwargs)
    if selected == "apify":
        return ApifyCookielessPostsProvider(**kwargs)
    raise ValueError(
        f"Unsupported LinkedIn post discovery provider {selected!r}; "
        "expected 'linkedin_cdp', 'serper', 'brave', or 'apify'"
    )


__all__ = [
    "APIFY_DEFAULT_ACTOR_ID",
    "BRAVE_SEARCH_ENDPOINT",
    "SERPER_SEARCH_ENDPOINT",
    "ApifyCookielessPostsProvider",
    "DiscoveredSocialPost",
    "PostDiscoveryProvider",
    "PublicPostFetchBlockedError",
    "SerperBraveSerpProvider",
    "build_post_discovery_provider",
    "extract_activity_urn",
    "is_allowed_linkedin_post_url",
    "is_linkedin_post_blocked",
    "parse_linkedin_post_json_ld",
    "validate_linkedin_post_url",
    "validate_public_https_url",
]
