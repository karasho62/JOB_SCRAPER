"""
Standard HTTP header profiles and request pacing utilities.

Provides RFC-consistent browser User-Agent / Client-Hint header helpers
alongside jittered pacing and exponential backoff for polite HTTP clients.
"""

from __future__ import annotations

import asyncio
import logging
import random
import re
from dataclasses import dataclass

logger = logging.getLogger(__name__)

_CHROME_VERSION_RE = re.compile(r"Chrome/(\d+)")
_EDGE_VERSION_RE = re.compile(r"Edg/(\d+)")


@dataclass(frozen=True, slots=True)
class BrowserHeaderProfile:
    """Standard browser User-Agent paired with its matching Client Hints."""

    user_agent: str
    sec_ch_ua: str | None
    sec_ch_ua_mobile: str | None
    sec_ch_ua_platform: str | None
    is_chromium: bool


BROWSER_PROFILES: tuple[BrowserHeaderProfile, ...] = (
    # Chrome on macOS
    BrowserHeaderProfile(
        user_agent=(
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
            "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/135.0.0.0 Safari/537.36"
        ),
        sec_ch_ua='"Google Chrome";v="135", "Not-A.Brand";v="8", "Chromium";v="135"',
        sec_ch_ua_mobile="?0",
        sec_ch_ua_platform='"macOS"',
        is_chromium=True,
    ),
    BrowserHeaderProfile(
        user_agent=(
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
            "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/134.0.0.0 Safari/537.36"
        ),
        sec_ch_ua='"Chromium";v="134", "Not:A-Brand";v="24", "Google Chrome";v="134"',
        sec_ch_ua_mobile="?0",
        sec_ch_ua_platform='"macOS"',
        is_chromium=True,
    ),
    # Chrome on Windows
    BrowserHeaderProfile(
        user_agent=(
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/135.0.0.0 Safari/537.36"
        ),
        sec_ch_ua='"Google Chrome";v="135", "Not-A.Brand";v="8", "Chromium";v="135"',
        sec_ch_ua_mobile="?0",
        sec_ch_ua_platform='"Windows"',
        is_chromium=True,
    ),
    BrowserHeaderProfile(
        user_agent=(
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/134.0.0.0 Safari/537.36"
        ),
        sec_ch_ua='"Chromium";v="134", "Not:A-Brand";v="24", "Google Chrome";v="134"',
        sec_ch_ua_mobile="?0",
        sec_ch_ua_platform='"Windows"',
        is_chromium=True,
    ),
    # Edge on Windows
    BrowserHeaderProfile(
        user_agent=(
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/134.0.0.0 Safari/537.36 Edg/134.0.0.0"
        ),
        sec_ch_ua='"Chromium";v="134", "Not:A-Brand";v="24", "Microsoft Edge";v="134"',
        sec_ch_ua_mobile="?0",
        sec_ch_ua_platform='"Windows"',
        is_chromium=True,
    ),
    # Firefox on macOS (Firefox does not send Sec-CH-UA Client Hints)
    BrowserHeaderProfile(
        user_agent=(
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 10.15; rv:136.0) "
            "Gecko/20100101 Firefox/136.0"
        ),
        sec_ch_ua=None,
        sec_ch_ua_mobile=None,
        sec_ch_ua_platform=None,
        is_chromium=False,
    ),
    # Firefox on Windows (Firefox does not send Sec-CH-UA Client Hints)
    BrowserHeaderProfile(
        user_agent=(
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:136.0) "
            "Gecko/20100101 Firefox/136.0"
        ),
        sec_ch_ua=None,
        sec_ch_ua_mobile=None,
        sec_ch_ua_platform=None,
        is_chromium=False,
    ),
    # Safari on macOS (Safari does not send Sec-CH-UA Client Hints)
    BrowserHeaderProfile(
        user_agent=(
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
            "AppleWebKit/605.1.15 (KHTML, like Gecko) Version/18.3 Safari/605.1.15"
        ),
        sec_ch_ua=None,
        sec_ch_ua_mobile=None,
        sec_ch_ua_platform=None,
        is_chromium=False,
    ),
)

_PROFILES_BY_UA: dict[str, BrowserHeaderProfile] = {
    profile.user_agent: profile for profile in BROWSER_PROFILES
}

# Standard browser User-Agent pool
USER_AGENTS: list[str] = [profile.user_agent for profile in BROWSER_PROFILES]


def _detect_platform(user_agent: str) -> str:
    if "Android" in user_agent:
        return '"Android"'
    if "Macintosh" in user_agent or "Mac OS X" in user_agent:
        return '"macOS"'
    if "Windows" in user_agent:
        return '"Windows"'
    if "Linux" in user_agent or "X11" in user_agent:
        return '"Linux"'
    return '"Unknown"'


def resolve_browser_profile(user_agent: str) -> BrowserHeaderProfile:
    """Resolve matching Client-Hint metadata for a User-Agent string.

    Only Chromium-family browsers (Chrome/Edge) emit Sec-CH-UA Client Hints.
    Safari, Firefox, and unknown/non-Chromium User-Agents never emit them.
    """
    cached = _PROFILES_BY_UA.get(user_agent)
    if cached is not None:
        return cached

    if "Firefox/" in user_agent:
        return BrowserHeaderProfile(
            user_agent=user_agent,
            sec_ch_ua=None,
            sec_ch_ua_mobile=None,
            sec_ch_ua_platform=None,
            is_chromium=False,
        )

    edge_match = _EDGE_VERSION_RE.search(user_agent)
    if edge_match:
        major = edge_match.group(1)
        return BrowserHeaderProfile(
            user_agent=user_agent,
            sec_ch_ua=(
                f'"Chromium";v="{major}", "Not:A-Brand";v="24", '
                f'"Microsoft Edge";v="{major}"'
            ),
            sec_ch_ua_mobile="?1" if "Mobile" in user_agent else "?0",
            sec_ch_ua_platform=_detect_platform(user_agent),
            is_chromium=True,
        )

    chrome_match = _CHROME_VERSION_RE.search(user_agent)
    if chrome_match:
        major = chrome_match.group(1)
        return BrowserHeaderProfile(
            user_agent=user_agent,
            sec_ch_ua=(
                f'"Chromium";v="{major}", "Not:A-Brand";v="24", '
                f'"Google Chrome";v="{major}"'
            ),
            sec_ch_ua_mobile="?1" if "Mobile" in user_agent else "?0",
            sec_ch_ua_platform=_detect_platform(user_agent),
            is_chromium=True,
        )

    return BrowserHeaderProfile(
        user_agent=user_agent,
        sec_ch_ua=None,
        sec_ch_ua_mobile=None,
        sec_ch_ua_platform=None,
        is_chromium=False,
    )


def get_random_user_agent() -> str:
    """Return a random standard browser User-Agent from the pool."""
    return random.choice(USER_AGENTS)


def _attach_chromium_client_hints(
    headers: dict[str, str],
    profile: BrowserHeaderProfile,
) -> None:
    if profile.is_chromium and profile.sec_ch_ua:
        headers["sec-ch-ua"] = profile.sec_ch_ua
        headers["sec-ch-ua-mobile"] = profile.sec_ch_ua_mobile or "?0"
        headers["sec-ch-ua-platform"] = profile.sec_ch_ua_platform or '"Unknown"'


def get_stealth_headers(
    user_agent: str | None = None,
    *,
    origin: str | None = "https://hk.jobsdb.com",
    referer: str | None = "https://hk.jobsdb.com/",
    accept: str = "application/json, text/plain, */*",
    content_type: str | None = "application/json",
) -> dict[str, str]:
    """Generate RFC-consistent browser XHR/API request headers.

    ``sec-ch-ua*`` Client-Hint headers are attached strictly for Chromium-family
    User-Agents (Chrome/Edge) and omitted for Safari, Firefox, and other agents.
    """
    ua = user_agent or get_random_user_agent()
    profile = resolve_browser_profile(ua)

    headers: dict[str, str] = {
        "User-Agent": ua,
        "Accept": accept,
        "Accept-Language": "en-HK,en;q=0.9,zh-HK;q=0.8,zh;q=0.7",
        "Accept-Encoding": "gzip, deflate, br",
        "Connection": "keep-alive",
        "sec-fetch-dest": "empty",
        "sec-fetch-mode": "cors",
        "sec-fetch-site": "same-origin",
    }
    if content_type:
        headers["Content-Type"] = content_type
    if origin:
        headers["Origin"] = origin
    if referer:
        headers["Referer"] = referer

    _attach_chromium_client_hints(headers, profile)
    return headers


def get_document_headers(
    user_agent: str | None = None,
    *,
    referer: str | None = "https://hk.jobsdb.com/",
) -> dict[str, str]:
    """Generate RFC-consistent HTML document navigation request headers.

    ``sec-ch-ua*`` Client-Hint headers are attached strictly for Chromium-family
    User-Agents (Chrome/Edge) and omitted for Safari, Firefox, and other agents.
    """
    ua = user_agent or get_random_user_agent()
    profile = resolve_browser_profile(ua)

    headers: dict[str, str] = {
        "User-Agent": ua,
        "Accept": (
            "text/html,application/xhtml+xml,application/xml;q=0.9,"
            "image/avif,image/webp,image/apng,*/*;q=0.8"
        ),
        "Accept-Language": "en-HK,en;q=0.9,zh-HK;q=0.8,zh;q=0.7",
        "Accept-Encoding": "gzip, deflate, br",
        "Cache-Control": "max-age=0",
        "Connection": "keep-alive",
        "sec-fetch-dest": "document",
        "sec-fetch-mode": "navigate",
        "sec-fetch-site": "same-origin",
        "sec-fetch-user": "?1",
        "Upgrade-Insecure-Requests": "1",
    }
    if referer:
        headers["Referer"] = referer

    _attach_chromium_client_hints(headers, profile)
    return headers


async def random_delay(min_seconds: float = 2.0, max_seconds: float = 5.0) -> None:
    """Async sleep with random jitter for polite request pacing."""
    delay = random.uniform(min_seconds, max_seconds)
    logger.debug(f"Request pacing delay: {delay:.2f}s")
    await asyncio.sleep(delay)


class ExponentialBackoff:
    """
    Exponential backoff with jitter for retry logic.

    Usage:
        backoff = ExponentialBackoff(max_retries=3)
        for attempt in range(backoff.max_retries):
            try:
                result = await make_request()
                break
            except RateLimitError:
                await backoff.wait(attempt)
    """

    def __init__(
        self,
        base_delay: float = 1.0,
        max_delay: float = 60.0,
        max_retries: int = 3,
        jitter: float = 0.5,
    ):
        self.base_delay = base_delay
        self.max_delay = max_delay
        self.max_retries = max_retries
        self.jitter = jitter

    def get_delay(self, attempt: int) -> float:
        """Calculate delay for given attempt number (0-indexed)."""
        delay = self.base_delay * (2 ** attempt)
        delay = min(delay, self.max_delay)
        # Add jitter to prevent thundering herd
        jitter_range = delay * self.jitter
        delay += random.uniform(-jitter_range, jitter_range)
        return float(max(0.0, delay))

    async def wait(self, attempt: int) -> None:
        """Wait with exponential backoff."""
        delay = self.get_delay(attempt)
        logger.info(f"Backoff: attempt {attempt + 1}, waiting {delay:.2f}s")
        await asyncio.sleep(delay)
