"""Controlled, single-tab Playwright CDP provider for isolated LinkedIn Social capture.

STRICT SAFETY & COMPLIANCE INVARIANTS:
- Connects ONLY to the operator-opened isolated ``linkedin-social-browser-profile`` registered
  in ``LiveBrowserRegistry`` (never reads default browser cookies, never shares the
  ``linkedin-browser-profile`` used by LinkedIn Jobs crawling).
- Single-tab serialized execution via per-profile and cross-process locks (never spawns parallel tabs).
- Fail-closed: immediately aborts on ``/login``, ``/uas/login``, ``/authwall``, ``/checkpoint/``,
  HTTP 429/999, or restriction banners without attempting bypass or retries.
- Reads rendered DOM cards only (never invokes private Voyager GraphQL endpoints directly).
"""

from __future__ import annotations

import asyncio
import base64
from collections.abc import Awaitable, Callable, Sequence
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass, field
import logging
import random
from typing import Any
from weakref import WeakKeyDictionary

from filelock import FileLock, Timeout

from app.config import settings
from app.leads.cdp_session import (
    LINKEDIN_SOCIAL_ENTRY_URL,
    find_linkedin_social_live_session,
    resolve_linkedin_social_browser_profile_path,
)
from app.leads.discovery import (
    DiscoveredSocialPost,
    PostDiscoveryProvider,
)
from app.leads.linkedin_dom_parser import (
    build_linkedin_content_search_url,
    detect_authenticated_block_or_auth_loss,
    extract_card_activity_urn,
    is_candidate_hiring_post,
    is_promoted_feed_card,
    normalize_dom_card_to_discovered_post,
)
from app.manual_actions.browser_tabs import linkedin_tab
from app.manual_actions.live_browser_registry import (
    LiveBrowserRegistry,
    get_live_browser_registry,
    is_live_browser_session,
)
from app.scraper.manual_action import resolve_manual_action_cdp_connect_host
from app.utils.async_work import run_sync_step

logger = logging.getLogger(__name__)

_MAX_TRANSIENT_IMAGES_PER_POST = 2
_MAX_TRANSIENT_IMAGE_BYTES = 2 * 1024 * 1024

_SOCIAL_PROFILE_LOCKS: WeakKeyDictionary[
    asyncio.AbstractEventLoop, dict[str, asyncio.Lock]
] = WeakKeyDictionary()


def _get_social_profile_lock(profile_path: str) -> asyncio.Lock:
    loop = asyncio.get_running_loop()
    per_loop = _SOCIAL_PROFILE_LOCKS.get(loop)
    if per_loop is None:
        per_loop = {}
        _SOCIAL_PROFILE_LOCKS[loop] = per_loop
    lock = per_loop.get(profile_path)
    if lock is None:
        lock = asyncio.Lock()
        per_loop[profile_path] = lock
    return lock


class LinkedInSocialBrowserUnavailableError(RuntimeError):
    """Raised when the isolated LinkedIn Social browser is closed or unreachable over CDP."""

    def __init__(self, reason: str, message: str | None = None) -> None:
        self.reason = reason
        super().__init__(message or f"LinkedIn Social browser unavailable ({reason})")


@asynccontextmanager
async def _exclusive_social_tab(profile_path: str):
    # The browser helper, API and worker processes share the registry volume.
    # Its social browser is a singleton even when mounted at different paths.
    async with _get_social_profile_lock(profile_path):
        lock = FileLock(
            str(settings.manual_action_registry_state_path) + ".social.lock",
            timeout=0, thread_local=False,
        )
        try:
            try:
                await run_sync_step(lock.acquire)
            except Timeout as exc:
                raise LinkedInSocialBrowserUnavailableError("profile_in_use") from exc
            yield
        finally:
            if lock.is_locked:
                await run_sync_step(lock.release)


class LinkedInSocialAuthRequiredError(RuntimeError):
    """Raised immediately (fail-closed) when LinkedIn sign-in or checkpoint verification is required."""

    def __init__(self, reason: str, *, url: str = "", message: str | None = None) -> None:
        self.reason = reason
        self.url = url
        super().__init__(
            message or f"LinkedIn Social browser requires operator login/verification ({reason})"
        )


class LinkedInSocialRateLimitedError(RuntimeError):
    """Raised immediately (fail-closed) on HTTP 429/999 or LinkedIn rate-limit/restriction banners."""

    def __init__(self, reason: str, *, url: str = "", message: str | None = None) -> None:
        self.reason = reason
        self.url = url
        super().__init__(
            message or f"LinkedIn Social capture stopped due to rate limit/restriction ({reason})"
        )


@dataclass
class CaptureExecutionStats:
    """Telemetry returned alongside captured posts for ``SocialCaptureRun``."""

    queries_executed: int = 0
    cards_scanned: int = 0
    skipped_promoted: int = 0
    skipped_duplicate: int = 0
    skipped_prefilter: int = 0
    posts_captured: int = 0
    transient_image_data_uris: dict[str, list[str]] = field(default_factory=dict)


# JavaScript snippet run inside the operator's live LinkedIn tab to snapshot visible post cards.
# Supports BOTH 2026 LinkedIn Flagship SDUI (componentkey^="expanded", expandable-text-box)
# AND legacy LinkedIn feed DOM (data-urn^="urn:li:activity:", .feed-shared-update-v2).
_EXTRACT_VISIBLE_CARDS_JS = """
() => {
  const sduiCards = Array.from(
    document.querySelectorAll('[componentkey^="expanded"][componentkey*="FeedType_"]')
  );
  const legacySelectors = [
    'div[data-urn^="urn:li:activity:"]',
    'div[data-urn^="urn:li:ugcPost:"]',
    'div[data-id^="urn:li:activity:"]',
    'div[data-id^="urn:li:ugcPost:"]',
    'div.feed-shared-update-v2',
    'article[data-urn]'
  ];
  const rawNodes = sduiCards.length > 0
    ? sduiCards
    : Array.from(document.querySelectorAll(legacySelectors.join(',')));

  // Keep top-level feed update cards, avoiding nested repost wrappers.
  const cards = [];
  const seenElements = new Set();
  for (const el of rawNodes) {
    if (seenElements.has(el)) continue;
    let parent = el.parentElement;
    let nested = false;
    while (parent) {
      if (seenElements.has(parent)) {
        nested = true;
        break;
      }
      parent = parent.parentElement;
    }
    if (nested) continue;
    seenElements.add(el);
    cards.push(el);
  }

  const pickText = (root, selectorList) => {
    for (const sel of selectorList) {
      const node = root.querySelector(sel);
      if (node && node.innerText && node.innerText.trim()) {
        return node.innerText.trim();
      }
    }
    return '';
  };

  const ageLineRe = /^(?:(?:剛剛|刚刚|just\\s+now)(?:\\s*[•·].*)?|\\d+\\s*(?:mo|months?|w|wk|wks|weeks?|d|days?|h|hr|hrs|hours?|m|min|mins|minutes?|s|sec|secs|seconds?|個月|个月|週|周|星期|天|日|小時|小时|時|时|分鐘|分钟|分|秒)(?:\\s*[•·].*)?)$/i;
  const promotedLineRe = /^(?:promoted|sponsored|推廣|推广|贊助|赞助)$/i;
  const noiseHeaderRe = /^(?:動態消息|动态消息|feed post|關注|关注|follow|following|前往網站|前往网站|visit my website|connect|建立聯繫|建立联系|[•·]\\s*\\d+(?:st|nd|rd|th|\\s*度)\\s*\\+?)$/i;

  return cards.map((card, domIndex) => {
    const componentKey = card.getAttribute('componentkey') || '';
    const dataUrn = card.getAttribute('data-urn') || card.getAttribute('data-id') || '';
    const transEl = card.querySelector('[componentkey^="translatable-commentary-"]');
    const translationKey = transEl ? (transEl.getAttribute('componentkey') || '') : '';

    const permalinkNode = card.querySelector(
      'a[href*="/posts/"], a[href*="/feed/update/"]'
    );
    const postUrl = permalinkNode ? (permalinkNode.href || permalinkNode.getAttribute('href') || '') : '';

    const sduiTextBox = card.querySelector('[data-testid="expandable-text-box"]');
    const legacyTextBox = card.querySelector(
      '.update-components-text, .feed-shared-update-v2__description, .feed-shared-text'
    );
    const commentaryRoot = sduiTextBox || legacyTextBox;
    const text = commentaryRoot && commentaryRoot.innerText
      ? commentaryRoot.innerText.trim()
      : '';

    const actorRoot =
      card.querySelector('.update-components-actor, .feed-shared-actor') || card;
    const actorAnchors = Array.from(
      actorRoot.querySelectorAll('a[href*="/in/"], a[href*="/company/"], a[href*="/showcase/"]')
    ).filter((a) => !commentaryRoot || !commentaryRoot.contains(a));
    const socialActionRe = /(?:發表了|回應了|說這個讚|讚了|轉發了|reposted|commented on|likes this|liked this|celebrates this|loves this)/i;
    const namedAnchors = actorAnchors.filter((a) => (a.innerText || '').trim().length > 0);
    // Skip connection social-action header links ("X liked/commented on this") when a real author anchor follows.
    const nonActionAnchors = namedAnchors.filter((a) => {
      const parentText = ((a.parentElement && a.parentElement.innerText) || '').trim();
      return !socialActionRe.test(parentText);
    });
    const namedAnchor = nonActionAnchors[0] || namedAnchors[0] || actorAnchors[0] || null;
    const authorProfileUrl = namedAnchor
      ? (namedAnchor.href || namedAnchor.getAttribute('href') || '')
      : '';

    let authorName = pickText(actorRoot, [
      '.update-components-actor__title span[aria-hidden="true"]',
      '.update-components-actor__name span[aria-hidden="true"]',
      '.feed-shared-actor__name span[aria-hidden="true"]'
    ]);
    if (!authorName && namedAnchor) {
      const anchorLines = (namedAnchor.innerText || '')
        .split('\\n')
        .map((s) => s.trim())
        .filter(Boolean);
      authorName = anchorLines[0] || '';
    }

    let authorHeadline = pickText(actorRoot, [
      '.update-components-actor__description span[aria-hidden="true"]',
      '.feed-shared-actor__description span[aria-hidden="true"]',
      '.update-components-actor__description'
    ]);
    let subDescription = pickText(actorRoot, [
      '.update-components-actor__sub-description span[aria-hidden="true"]',
      '.feed-shared-actor__sub-description span[aria-hidden="true"]',
      '.update-components-actor__sub-description'
    ]);

    // 2026 Flagship SDUI header extraction: parse header lines appearing above the commentary text.
    if ((!authorHeadline || !subDescription) && card.innerText) {
      const fullText = card.innerText;
      const bodyPrefix = text ? text.slice(0, 48) : '';
      const cutIdx = bodyPrefix ? fullText.indexOf(bodyPrefix) : -1;
      const headerBlock = cutIdx > 0 ? fullText.slice(0, cutIdx) : fullText.slice(0, 320);
      const headerLines = headerBlock
        .split('\\n')
        .map((s) => s.trim())
        .filter(Boolean);
      const cleanAuthorLower = authorName.toLowerCase();
      for (const line of headerLines) {
        if (!subDescription && (ageLineRe.test(line) || promotedLineRe.test(line))) {
          subDescription = line;
          continue;
        }
        if (
          !authorHeadline &&
          line.toLowerCase() !== cleanAuthorLower &&
          !noiseHeaderRe.test(line) &&
          !ageLineRe.test(line) &&
          !promotedLineRe.test(line) &&
          !/發表了|回應了|說這個讚|讚了|轉發了|reposted|commented on|likes this|liked this/i.test(line)
        ) {
          authorHeadline = line;
        }
      }
    }

    const timeEl = card.querySelector('time[datetime]');
    const timeLabel = timeEl
      ? (timeEl.getAttribute('datetime') || timeEl.innerText || '').trim()
      : subDescription;

    const links = Array.from(card.querySelectorAll('a[href]'))
      .map((a) => a.href || '')
      .filter((href) => href && (href.startsWith('http://') || href.startsWith('https://')));

    const legacyMediaImgs = Array.from(
      card.querySelectorAll(
        '.update-components-image img, .feed-shared-image img, .update-components-document img, .feed-shared-carousel img, .update-components-article img'
      )
    );
    const candidateImgs = legacyMediaImgs.length > 0
      ? legacyMediaImgs
      : Array.from(card.querySelectorAll('img'));
    const mediaImgs = candidateImgs
      .filter((img) => !img.closest('.update-components-actor, .feed-shared-actor'))
      .filter((img) => {
        const w = img.naturalWidth || img.width || 0;
        return w === 0 || w >= 180;
      })
      .map((img) => img.currentSrc || img.src || '')
      .filter((src) => src && (src.startsWith('http://') || src.startsWith('https://')));

    const isPromoted = Boolean(
      card.querySelector('[data-ad-banner], a[href*="/ad/"]') ||
      (subDescription && promotedLineRe.test(subDescription.trim()))
    );

    const hasSeeMore = Boolean(
      card.querySelector(
        'button[data-testid="expandable-text-button"], button.feed-shared-inline-show-more-text__see-more-less-toggle, button.see-more'
      )
    );

    return {
      dom_index: domIndex,
      component_key: componentKey,
      translation_key: translationKey,
      data_urn: dataUrn,
      post_url: postUrl,
      author_name: authorName,
      author_headline: authorHeadline,
      author_profile_url: authorProfileUrl,
      sub_description: subDescription,
      time_label: timeLabel,
      text,
      links: Array.from(new Set(links)),
      image_urls: Array.from(new Set(mediaImgs)),
      is_promoted: isPromoted,
      has_see_more: hasSeeMore,
    };
  });
}
"""

_EXPAND_CARD_BY_URN_JS = """
async (targetKey) => {
  const escaped = CSS.escape(targetKey);
  const card = document.querySelector(
    `[componentkey="${escaped}"], [data-urn="${escaped}"], [data-id="${escaped}"]`
  );
  if (!card) return null;

  const toggle = card.querySelector(
    'button[data-testid="expandable-text-button"], button.feed-shared-inline-show-more-text__see-more-less-toggle, button.see-more'
  );
  if (toggle) {
    try { toggle.click(); } catch (e) {}
  } else {
    const buttons = Array.from(card.querySelectorAll('button'));
    for (const btn of buttons) {
      const label = (btn.innerText || '').trim().toLowerCase();
      if (
        label === 'see more' ||
        label === '...more' ||
        label === '…more' ||
        label === 'more' ||
        label === '… 更多' ||
        label === '更多' ||
        label === '顯示更多' ||
        label === '显示更多' ||
        label === '展开' ||
        label === '展開'
      ) {
        try { btn.click(); } catch (e) {}
        break;
      }
    }
  }
  await new Promise((resolve) => setTimeout(resolve, 180));
  const commentaryRoot = card.querySelector(
    '[data-testid="expandable-text-box"], .update-components-text, .feed-shared-update-v2__description, .feed-shared-text'
  );
  return commentaryRoot && commentaryRoot.innerText
    ? commentaryRoot.innerText.trim()
    : null;
}
"""

_CHECK_LOGIN_FORM_JS = """
() => Boolean(
  document.querySelector('form.login__form, input#username, input[name="session_key"]')
)
"""

_FETCH_IMAGE_DATA_URI_JS = """
async (imgUrl) => {
  try {
    const resp = await fetch(imgUrl, { credentials: 'include' });
    if (!resp.ok) return null;
    const blob = await resp.blob();
    if (!blob || blob.size === 0 || blob.size > 2097152) return null;
    const mime = blob.type || 'image/jpeg';
    if (!mime.startsWith('image/')) return null;
    const buf = await blob.arrayBuffer();
    const bytes = new Uint8Array(buf);
    let binary = '';
    const chunk = 0x8000;
    for (let i = 0; i < bytes.length; i += chunk) {
      binary += String.fromCharCode.apply(null, bytes.subarray(i, i + chunk));
    }
    return `data:${mime};base64,${btoa(binary)}`;
  } catch (e) {
    return null;
  }
}
"""


class LinkedInCdpBrowserPostsProvider(PostDiscoveryProvider):
    """Controlled single-tab CDP provider capturing LinkedIn Home Feed and Content Search."""

    provider_name = "linkedin_cdp"

    def __init__(
        self,
        *,
        profile_path: str | None = None,
        registry: LiveBrowserRegistry | None = None,
        cdp_host: str | None = None,
        date_posted: str = "past-week",
        sort_by: str = "date_posted",
        include_home_feed: bool = True,
        home_feed_prefilter_mode: str = "broad_bilingual",
        max_queries_per_run: int = 5,
        max_posts_per_query: int = 20,
        max_home_feed_posts: int = 30,
        max_new_posts_per_run: int = 60,
        scroll_delay_min_s: float = 2.5,
        scroll_delay_max_s: float = 6.0,
        query_delay_min_s: float = 6.0,
        query_delay_max_s: float = 12.0,
        timeout_ms: int = 35_000,
        existing_urns: set[str] | None = None,
        lookup_existing_urns: Callable[[Sequence[str]], set[str]] | None = None,
        capture_transient_images: bool = True,
        sleep_fn: Callable[[float], Awaitable[None]] | None = None,
        page_factory: Callable[[], Awaitable[Any]] | None = None,
    ) -> None:
        self.profile_path = profile_path or resolve_linkedin_social_browser_profile_path()
        self.registry = registry
        self.cdp_host = cdp_host
        self.date_posted = str(date_posted or "past-week").strip().lower()
        self.sort_by = str(sort_by or "date_posted").strip().lower()
        self.include_home_feed = bool(include_home_feed)
        self.home_feed_prefilter_mode = str(
            home_feed_prefilter_mode or "broad_bilingual"
        ).strip().lower()
        self.max_queries_per_run = max(1, min(int(max_queries_per_run), 10))
        self.max_posts_per_query = max(1, min(int(max_posts_per_query), 50))
        self.max_home_feed_posts = max(0, min(int(max_home_feed_posts), 60))
        self.max_new_posts_per_run = max(1, min(int(max_new_posts_per_run), 80))
        self.scroll_delay_min_s = max(1.5, float(scroll_delay_min_s))
        self.scroll_delay_max_s = max(self.scroll_delay_min_s, float(scroll_delay_max_s))
        self.query_delay_min_s = max(3.0, float(query_delay_min_s))
        self.query_delay_max_s = max(self.query_delay_min_s, float(query_delay_max_s))
        self.timeout_ms = max(5_000, int(timeout_ms))
        self.existing_urns: set[str] = set(existing_urns or ())
        self.lookup_existing_urns = lookup_existing_urns
        self.capture_transient_images = bool(capture_transient_images)
        self._sleep_fn = sleep_fn or asyncio.sleep
        self._page_factory = page_factory
        self.last_stats = CaptureExecutionStats()

    async def _sleep_random(self, low: float, high: float) -> None:
        delay = random.uniform(low, high)
        if delay > 0:
            await self._sleep_fn(delay)

    async def _assert_page_healthy(
        self,
        page: Any,
        *,
        status_code: int = 200,
    ) -> None:
        url = str(getattr(page, "url", "") or "")
        body_text = ""
        has_login_form = False
        try:
            body_text = str(await page.evaluate("() => (document.body && document.body.innerText) ? document.body.innerText.slice(0, 4000) : ''") or "")
        except Exception:  # noqa: BLE001
            body_text = ""
        try:
            has_login_form = bool(await page.evaluate(_CHECK_LOGIN_FORM_JS))
        except Exception:  # noqa: BLE001
            has_login_form = False

        reason = detect_authenticated_block_or_auth_loss(
            url,
            body_text,
            status_code=status_code,
            has_login_form=has_login_form,
        )
        if reason is None:
            return
        if reason in {"logged_out", "checkpoint_required"}:
            raise LinkedInSocialAuthRequiredError(reason, url=url)
        raise LinkedInSocialRateLimitedError(reason, url=url)

    async def _capture_images_in_browser(
        self,
        page: Any,
        image_urls: Sequence[str],
    ) -> list[str]:
        if not self.capture_transient_images or not image_urls:
            return []
        captured: list[str] = []
        for img_url in list(image_urls)[:_MAX_TRANSIENT_IMAGES_PER_POST]:
            try:
                data_uri = await page.evaluate(_FETCH_IMAGE_DATA_URI_JS, img_url)
            except Exception:  # noqa: BLE001
                data_uri = None
            if (
                isinstance(data_uri, str)
                and data_uri.startswith("data:image/")
                and ";base64," in data_uri
            ):
                # Sanity check encoded payload size
                b64_part = data_uri.split(";base64,", 1)[1]
                try:
                    raw_len = len(base64.b64decode(b64_part, validate=False))
                except Exception:  # noqa: BLE001
                    raw_len = _MAX_TRANSIENT_IMAGE_BYTES + 1
                if 0 < raw_len <= _MAX_TRANSIENT_IMAGE_BYTES:
                    captured.append(data_uri)
        return captured

    async def _collect_cards_from_current_page(
        self,
        page: Any,
        *,
        surface: str,
        target_limit: int,
        remaining_global_budget: int,
        seen_urns: set[str],
        stats: CaptureExecutionStats,
        query: str | None = None,
        watchlist_queries: Sequence[str] = (),
        max_scrolls: int = 6,
    ) -> list[DiscoveredSocialPost]:
        collected: list[DiscoveredSocialPost] = []
        effective_limit = min(target_limit, remaining_global_budget)
        if effective_limit <= 0:
            return collected

        seen_scanned_urns: set[str] = set()
        zero_new_scrolls = 0

        for scroll_idx in range(max_scrolls + 1):
            await self._assert_page_healthy(page)
            try:
                raw_cards = await page.evaluate(_EXTRACT_VISIBLE_CARDS_JS)
            except Exception as exc:  # noqa: BLE001
                logger.warning("Failed to extract LinkedIn DOM cards on %s: %s", surface, type(exc).__name__)
                raw_cards = []
            if not isinstance(raw_cards, list):
                raw_cards = []

            candidates = [
                (card, extract_card_activity_urn(card))
                for card in raw_cards if isinstance(card, dict)
            ]
            if self.lookup_existing_urns is not None:
                unseen = {
                    urn for _, urn in candidates if urn
                    and urn not in seen_scanned_urns
                    and urn not in seen_urns
                    and urn not in self.existing_urns
                }
                if unseen:
                    known = await run_sync_step(self.lookup_existing_urns, tuple(unseen))
                    self.existing_urns.update(known)
            new_urns_this_scroll = 0
            for raw_card, urn in candidates:
                if len(collected) >= effective_limit:
                    break

                # Quick URN extraction (legacy data-urn or 2026 Flagship SDUI keys) to avoid recounting across scrolls.
                if not urn:
                    continue
                if urn in seen_scanned_urns:
                    continue
                seen_scanned_urns.add(urn)
                new_urns_this_scroll += 1
                stats.cards_scanned += 1

                if is_promoted_feed_card(raw_card):
                    stats.skipped_promoted += 1
                    continue

                if urn in self.existing_urns or urn in seen_urns:
                    stats.skipped_duplicate += 1
                    continue

                preview_text = str(raw_card.get("text") or "").strip()
                preview_images = raw_card.get("image_urls") or []
                if surface == "home_feed":
                    keep, _drop_reason = is_candidate_hiring_post(
                        preview_text,
                        image_urls=preview_images,
                        mode=self.home_feed_prefilter_mode,
                        watchlist_queries=watchlist_queries,
                    )
                    if not keep:
                        stats.skipped_prefilter += 1
                        continue
                else:
                    # On Content Search, still drop obvious #OpenToWork before expanding.
                    keep_search, _drop_reason = is_candidate_hiring_post(
                        preview_text,
                        image_urls=preview_images,
                        mode="none",
                    )
                    if not keep_search:
                        stats.skipped_prefilter += 1
                        continue

                # Expand collapsed "...see more" / "… 更多" text on candidate cards only.
                card_payload = dict(raw_card)
                expand_target_key = card_payload.get("component_key") or card_payload.get("data_urn")
                if card_payload.get("has_see_more") and expand_target_key:
                    try:
                        expanded_text = await page.evaluate(
                            _EXPAND_CARD_BY_URN_JS,
                            expand_target_key,
                        )
                        if isinstance(expanded_text, str) and len(expanded_text.strip()) > len(
                            preview_text
                        ):
                            card_payload["text"] = expanded_text.strip()
                    except Exception:  # noqa: BLE001
                        pass

                post = normalize_dom_card_to_discovered_post(
                    card_payload,
                    surface=surface,
                    query=query,
                )
                if post is None:
                    continue

                seen_urns.add(post.activity_urn)
                collected.append(post)
                stats.posts_captured += 1

                if post.image_urls:
                    data_uris = await self._capture_images_in_browser(page, post.image_urls)
                    if data_uris:
                        stats.transient_image_data_uris[post.activity_urn] = data_uris

            if len(collected) >= effective_limit:
                break

            if new_urns_this_scroll == 0:
                zero_new_scrolls += 1
                if zero_new_scrolls >= 2:
                    break
            else:
                zero_new_scrolls = 0

            if scroll_idx < max_scrolls:
                try:
                    await page.evaluate(
                        "() => window.scrollBy(0, Math.round(window.innerHeight * 0.85))"
                    )
                except Exception:  # noqa: BLE001
                    break
                await self._sleep_random(self.scroll_delay_min_s, self.scroll_delay_max_s)

        return collected

    async def discover_with_stats(
        self,
        queries: Sequence[str],
        *,
        limit_per_query: int | None = None,
    ) -> tuple[list[DiscoveredSocialPost], CaptureExecutionStats]:
        """Run bounded Home Feed + Content Search capture and return ``(posts, stats)``."""
        stats = CaptureExecutionStats()
        self.last_stats = stats
        cleaned_queries = [
            " ".join(str(q).split())
            for q in (queries or ())
            if str(q or "").strip()
        ][: self.max_queries_per_run]
        effective_per_query = (
            max(1, min(int(limit_per_query), 50))
            if limit_per_query is not None
            else self.max_posts_per_query
        )

        if not cleaned_queries and not (self.include_home_feed and self.max_home_feed_posts > 0):
            return [], stats

        discovered: list[DiscoveredSocialPost] = []
        seen_urns: set[str] = set()

        async def _execute_on_page(page: Any) -> None:
            # Step 0: Auth preflight on Home Feed (or current LinkedIn page).
            if self.include_home_feed and self.max_home_feed_posts > 0:
                response = await page.goto(
                    LINKEDIN_SOCIAL_ENTRY_URL,
                    wait_until="domcontentloaded",
                    timeout=self.timeout_ms,
                )
                status_code = response.status if response is not None else 200
                await self._sleep_random(1.5, 2.5)
                await self._assert_page_healthy(page, status_code=status_code)

                home_scrolls = max(2, min(8, (self.max_home_feed_posts // 4) + 1))
                home_posts = await self._collect_cards_from_current_page(
                    page,
                    surface="home_feed",
                    target_limit=self.max_home_feed_posts,
                    remaining_global_budget=self.max_new_posts_per_run - len(discovered),
                    seen_urns=seen_urns,
                    stats=stats,
                    watchlist_queries=cleaned_queries,
                    max_scrolls=home_scrolls,
                )
                discovered.extend(home_posts)
            else:
                # Even without Home Feed capture, verify current session is authenticated before searching.
                current_url = str(getattr(page, "url", "") or "").lower()
                if "linkedin.com" not in current_url:
                    response = await page.goto(
                        LINKEDIN_SOCIAL_ENTRY_URL,
                        wait_until="domcontentloaded",
                        timeout=self.timeout_ms,
                    )
                    status_code = response.status if response is not None else 200
                    await self._sleep_random(1.2, 2.0)
                    await self._assert_page_healthy(page, status_code=status_code)
                else:
                    await self._assert_page_healthy(page)

            # Step 2: Content Search queries (human-paced single-tab sequence).
            for idx, query in enumerate(cleaned_queries):
                remaining = self.max_new_posts_per_run - len(discovered)
                if remaining <= 0:
                    break
                if idx > 0 or (self.include_home_feed and self.max_home_feed_posts > 0):
                    await self._sleep_random(self.query_delay_min_s, self.query_delay_max_s)

                search_url = build_linkedin_content_search_url(
                    query,
                    date_posted=self.date_posted,
                    sort_by=self.sort_by,
                )
                response = await page.goto(
                    search_url,
                    wait_until="domcontentloaded",
                    timeout=self.timeout_ms,
                )
                status_code = response.status if response is not None else 200
                await self._sleep_random(1.5, 3.0)
                await self._assert_page_healthy(page, status_code=status_code)
                stats.queries_executed += 1

                search_scrolls = max(2, min(6, (effective_per_query // 4) + 1))
                query_posts = await self._collect_cards_from_current_page(
                    page,
                    surface="content_search",
                    target_limit=effective_per_query,
                    remaining_global_budget=remaining,
                    seen_urns=seen_urns,
                    stats=stats,
                    query=query,
                    watchlist_queries=cleaned_queries,
                    max_scrolls=search_scrolls,
                )
                discovered.extend(query_posts)

        if self._page_factory is not None:
            page = await self._page_factory()
            await _execute_on_page(page)
            return discovered, stats

        if not self.profile_path:
            raise LinkedInSocialBrowserUnavailableError(
                "missing_profile_path",
                "LinkedIn Social browser profile path is not configured.",
            )

        session = await run_sync_step(
            lambda: find_linkedin_social_live_session(
                self.registry or get_live_browser_registry(), self.profile_path
            )
        )
        if not is_live_browser_session(session):
            raise LinkedInSocialBrowserUnavailableError(
                "browser_closed",
                "Isolated LinkedIn Social browser is not open. Open it from AI & Leads and sign in first.",
            )

        debug_port = session.debug_port
        raw_host = self.cdp_host or settings.manual_action_cdp_host or settings.manual_action_helper_host
        connect_host = resolve_manual_action_cdp_connect_host(raw_host)

        try:
            from playwright.async_api import async_playwright
        except ImportError as exc:
            raise LinkedInSocialBrowserUnavailableError(
                "playwright_not_installed",
                "Playwright is not installed in this runtime. Run capture on the crawler worker pool.",
            ) from exc

        async with _exclusive_social_tab(self.profile_path):
            async with async_playwright() as pw:
                try:
                    browser = await pw.chromium.connect_over_cdp(
                        f"http://{connect_host}:{debug_port}"
                    )
                except Exception as exc:  # noqa: BLE001
                    raise LinkedInSocialBrowserUnavailableError(
                        "cdp_unreachable",
                        f"Could not connect to isolated LinkedIn Social browser over CDP ({type(exc).__name__})",
                    ) from exc

                try:
                    context = browser.contexts[0] if browser.contexts else None
                    if context is None:
                        raise LinkedInSocialBrowserUnavailableError(
                            "no_browser_context",
                            "Attached LinkedIn Social browser has no open context.",
                        )

                    reused_page = linkedin_tab(context, "social")
                    created_new_page = reused_page is None
                    page = reused_page if reused_page is not None else await context.new_page()
                    try:
                        await _execute_on_page(page)
                    finally:
                        if created_new_page:
                            with suppress(Exception):
                                await page.close()
                finally:
                    if hasattr(browser, "close"):
                        with suppress(Exception):
                            await browser.close()

        return discovered, stats

    async def discover(
        self,
        queries: Sequence[str],
        *,
        limit_per_query: int = 20,
        date_posted: str | None = None,
    ) -> list[DiscoveredSocialPost]:
        previous_date = self.date_posted
        if date_posted is not None:
            self.date_posted = str(date_posted).strip().lower()
        try:
            posts, _stats = await self.discover_with_stats(
                queries,
                limit_per_query=limit_per_query,
            )
            return posts
        finally:
            self.date_posted = previous_date


__all__ = [
    "CaptureExecutionStats",
    "LinkedInCdpBrowserPostsProvider",
    "LinkedInSocialAuthRequiredError",
    "LinkedInSocialBrowserUnavailableError",
    "LinkedInSocialRateLimitedError",
]
