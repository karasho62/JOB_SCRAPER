"""Pure, Playwright-free DOM card parser, bilingual hiring pre-filter, and fail-closed guards
for controlled LinkedIn Social Hiring Posts capture.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
import hashlib
import re
from typing import Any
from urllib.parse import SplitResult, parse_qs, unquote, urlencode, urlsplit, urlunsplit

from app.leads.discovery import (
    DiscoveredSocialPost,
    extract_activity_urn,
    is_allowed_linkedin_post_url,
)
from app.leads.triage_service import is_deterministic_job_seeker_post

LINKEDIN_CONTENT_SEARCH_BASE_URL = "https://www.linkedin.com/search/results/content/"

_DATE_POSTED_QUERY_PARAM: dict[str, str] = {
    "past-24h": '"past-24h"',
    "past-week": '"past-week"',
    "past-month": '"past-month"',
}
_SORT_BY_QUERY_PARAM: dict[str, str] = {
    "date_posted": '"date_posted"',
    "relevance": '"relevance"',
}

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
_ACCOUNT_RESTRICTED_TEXT_MARKERS: tuple[str, ...] = (
    "your account is restricted",
    "temporarily restricted",
    "account has been restricted",
    "unusual activity on your account",
    "verify your identity to continue",
)
_RATE_LIMITED_TEXT_MARKERS: tuple[str, ...] = (
    "you've reached the commercial use limit",
    "too many requests",
    "slow down",
    "rate limit exceeded",
)
_LOGGED_OUT_TEXT_MARKERS: tuple[str, ...] = (
    "sign in to view",
    "join linkedin to view",
    "sign in to linkedin",
    "forgot password?",
)

_PROMOTED_LABEL_RE = re.compile(
    r"(?:^|[\s•·|])(?:promoted|sponsored|推廣|推广|贊助|赞助)(?:$|[\s•·|])",
    re.IGNORECASE,
)

# Broad English + Traditional/Simplified Chinese hiring signals for Home Feed pre-filtering.
_BROAD_HIRING_SIGNAL_RE = re.compile(
    r"(?:"
    r"\b(?:we(?:'re|\s+are)?\s+hiring|hiring\s+(?:now|for|a|an|multiple|urgently|immediately))\b"
    r"|\b(?:is\s+hiring|are\s+hiring|actively\s+hiring|urgently\s+hiring|now\s+hiring)\b"
    r"|\b(?:open\s+(?:role|roles|position|positions)|job\s+opening|job\s+openings)\b"
    r"|\b(?:vacanc(?:y|ies)|headcount|new\s+role|hot\s+role|urgent\s+role)\b"
    r"|\b(?:join\s+(?:our|my|the)\s+team|looking\s+for\s+(?:a|an|experienced|talented|strong|senior|junior))\b"
    r"|\b(?:recruiting\s+for|hiring\s+manager|talent\s+acquisition|recruitment\s+consultant)\b"
    r"|\b(?:dm\s+me|pm\s+me|send\s+(?:me\s+)?your\s+(?:cv|resume)|share\s+your\s+(?:cv|resume)|drop\s+your\s+(?:cv|resume))\b"
    r"|\b(?:apply\s+(?:now|here|via|today)|referral|whatsapp\s*(?:me|us|:|\+?\d))\b"
    r"|#\s*(?:hiring|wearehiring|nowhiring|hkjobs|sgjobs|jobopening|recruitment|jobsearch|techjobs|itjobs)\b"
    r"|(?:招聘|誠聘|诚聘|急聘|熱招|热招|招人|內推|内推|職位空缺|职位空缺|崗位|岗位|空缺|私信投遞|私信投递|發送簡歷|发送简历|投遞簡歷|投递简历|歡迎推薦|欢迎推荐)"
    r")",
    re.IGNORECASE,
)

# Lighter cue allowed ONLY when the post carries a JD poster image and short caption text.
_IMAGE_POSTER_LIGHT_CUE_RE = re.compile(
    r"(?:"
    r"\b(?:hiring|hire|role|roles|job|jobs|position|positions|opening|career|careers|team|cv|resume|dm|pm|apply|whatsapp|email|salary|hkd|sgd|hong\s*kong|singapore)\b"
    r"|(?:招|聘|職位|职位|崗位|岗位|簡歷|简历|內推|内推|團隊|团队|私信)"
    r")",
    re.IGNORECASE,
)

_JUST_NOW_RE = re.compile(
    r"(?:^|[\s•·|])(?:剛剛|刚刚|just\s+now)(?:$|[\s•·|])",
    re.IGNORECASE,
)

_RELATIVE_TIME_RE = re.compile(
    r"(?:^|[\s•·|])(\d+)\s*"
    r"(mo|months?|w|wk|wks|weeks?|d|days?|h|hr|hrs|hours?|m|min|mins|minutes?|s|sec|secs|seconds?"
    r"|個月|个月|週|周|星期|天|日|小時|小时|時|时|分鐘|分钟|分|秒)"
    r"(?:$|[\s•·|•])",
    re.IGNORECASE,
)

_SDUI_TYPED_ID_RE = re.compile(
    r"(?:\b(activity|ugcPost|share)Id\s*=\s*(\d{8,24})\b"
    r"|\b(activity|ugcPost|share)Urn\([^)]*?(\d{10,24})\))",
    re.IGNORECASE,
)
_SDUI_URN_KIND_MAP = {
    "activity": "activity",
    "ugcpost": "ugcPost",
    "share": "share",
}
_DEGREE_SUFFIX_RE = re.compile(
    r"(?:\s*[•·]\s*(?:\d+(?:st|nd|rd|th)\s*\+?|\d+\s*度\s*\+?|following|關注|关注)\s*)+$",
    re.IGNORECASE,
)

_AVATAR_OR_ICON_URL_MARKERS: tuple[str, ...] = (
    "profile-displayphoto",
    "profile-framedphoto",
    "company-logo",
    "ghost-person",
    "ghost-company",
    "shrink_100",
    "shrink_200",
    "emoji",
    "reaction",
    "/aero-v1/",
    "static.licdn.com/sc/h/",
)


def build_linkedin_content_search_url(
    query: str,
    *,
    date_posted: str = "past-week",
    sort_by: str = "date_posted",
) -> str:
    """Build a canonical LinkedIn Content Search URL for authenticated browsing."""
    cleaned_query = " ".join(str(query or "").split())
    if not cleaned_query:
        raise ValueError("Search query must not be empty")

    params: dict[str, str] = {
        "keywords": cleaned_query,
        "origin": "FACETED_SEARCH",
    }
    sort_token = _SORT_BY_QUERY_PARAM.get(str(sort_by or "date_posted").strip().lower())
    if sort_token:
        params["sortBy"] = sort_token

    normalized_date = str(date_posted or "any").strip().lower()
    date_token = _DATE_POSTED_QUERY_PARAM.get(normalized_date)
    if date_token:
        params["datePosted"] = date_token

    return f"{LINKEDIN_CONTENT_SEARCH_BASE_URL}?{urlencode(params)}"


def detect_authenticated_block_or_auth_loss(
    url: str,
    page_text: str = "",
    *,
    status_code: int = 200,
    has_login_form: bool = False,
) -> str | None:
    """Fail-closed detection for auth loss, checkpoint challenges, rate limits, or restrictions."""
    if status_code == 429:
        return "rate_limited"
    if status_code == 999:
        return "rate_limited"
    if status_code == 403:
        return "rate_limited"

    lowered_url = str(url or "").lower()
    if any(marker in lowered_url for marker in _CHECKPOINT_URL_MARKERS):
        return "checkpoint_required"
    if any(marker in lowered_url for marker in _LOGGED_OUT_URL_MARKERS):
        return "logged_out"

    lowered_text = str(page_text or "").lower()
    if any(marker in lowered_text for marker in _ACCOUNT_RESTRICTED_TEXT_MARKERS):
        return "account_restricted"
    if any(marker in lowered_text for marker in _RATE_LIMITED_TEXT_MARKERS):
        return "rate_limited"
    if has_login_form:
        return "logged_out"
    if (
        "linkedin.com" in lowered_url
        and not any(
            ok in lowered_url
            for ok in ("/feed", "/search/results/", "/posts/", "/company/", "/in/")
        )
        and any(marker in lowered_text for marker in _LOGGED_OUT_TEXT_MARKERS)
    ):
        return "logged_out"
    return None


def is_promoted_feed_card(card: Mapping[str, Any]) -> bool:
    """Return True when a LinkedIn feed/search card is an advertisement / Promoted post."""
    if bool(card.get("is_promoted")):
        return True
    for field_name in ("sub_description", "badge_text", "actor_meta", "time_label"):
        raw = str(card.get(field_name) or "").strip()
        if raw and _PROMOTED_LABEL_RE.search(raw):
            return True
    post_url = str(card.get("post_url") or "").lower()
    if "/ad/" in post_url or "sponsored" in post_url:
        return True
    return False


def is_candidate_hiring_post(
    text: str | None,
    *,
    image_urls: Sequence[str] = (),
    mode: str = "broad_bilingual",
    watchlist_queries: Sequence[str] = (),
) -> tuple[bool, str | None]:
    """Local Home Feed pre-filter run BEFORE invoking LLM Stage (a).

    Returns ``(keep, drop_reason)``.
    """
    cleaned = str(text or "").strip()
    has_images = any(
        isinstance(u, str) and u.strip().startswith(("http://", "https://"))
        for u in (image_urls or ())
    )

    if not cleaned and not has_images:
        return False, "empty_post"

    is_seeker, seeker_reason = is_deterministic_job_seeker_post(cleaned)
    if is_seeker:
        return False, seeker_reason or "deterministic_open_to_work"

    normalized_mode = str(mode or "broad_bilingual").strip().lower()
    if normalized_mode == "none":
        return True, None

    if normalized_mode == "watchlist_only":
        lowered = cleaned.lower()
        for query in watchlist_queries:
            tokens = [
                tok.strip('"\'()').lower()
                for tok in re.split(r"\s+", str(query or "").strip())
                if tok.strip('"\'()')
                and tok.strip('"\'()').upper() not in {"AND", "OR", "NOT"}
            ]
            if tokens and all(token in lowered for token in tokens):
                return True, None
        return False, "watchlist_mismatch"

    # Default: broad_bilingual
    if _BROAD_HIRING_SIGNAL_RE.search(cleaned):
        return True, None
    if has_images and len(cleaned) <= 240 and _IMAGE_POSTER_LIGHT_CUE_RE.search(cleaned):
        return True, None
    return False, "no_hiring_signal"


def parse_relative_linkedin_timestamp(
    label: str | None,
    *,
    now: datetime | None = None,
) -> datetime | None:
    """Parse LinkedIn relative post age labels (e.g., ``2h``, ``3d``, ``1w``, ``2 小時``) or ISO timestamps."""
    raw = str(label or "").strip()
    if not raw:
        return None

    iso_candidate = raw[:-1] + "+00:00" if raw.endswith("Z") else raw
    try:
        parsed_iso = datetime.fromisoformat(iso_candidate)
        return parsed_iso if parsed_iso.tzinfo is not None else parsed_iso.replace(tzinfo=UTC)
    except ValueError:
        pass

    reference = now if now is not None else datetime.now(UTC)
    if reference.tzinfo is None:
        reference = reference.replace(tzinfo=UTC)

    if _JUST_NOW_RE.search(raw):
        return reference

    match = _RELATIVE_TIME_RE.search(raw)
    if not match:
        return None

    amount = int(match.group(1))
    unit = match.group(2).lower()
    try:
        if unit in {"s", "sec", "secs", "second", "seconds", "秒"}:
            delta = timedelta(seconds=amount)
        elif unit in {"m", "min", "mins", "minute", "minutes", "分鐘", "分钟", "分"}:
            delta = timedelta(minutes=amount)
        elif unit in {"h", "hr", "hrs", "hour", "hours", "小時", "小时", "時", "时"}:
            delta = timedelta(hours=amount)
        elif unit in {"d", "day", "days", "天", "日"}:
            delta = timedelta(days=amount)
        elif unit in {"w", "wk", "wks", "week", "weeks", "週", "周", "星期"}:
            delta = timedelta(weeks=amount)
        elif unit in {"mo", "month", "months", "個月", "个月"}:
            delta = timedelta(days=amount * 30)
        else:
            return None
        return reference - delta
    except OverflowError:
        return None


def extract_card_activity_urn(card: Mapping[str, Any]) -> str | None:
    """Extract a canonical LinkedIn URN from legacy ``data-urn`` or 2026 Flagship SDUI keys."""
    for candidate in (
        card.get("activity_urn"),
        card.get("data_urn"),
        card.get("data_id"),
        card.get("post_url"),
        card.get("translation_key"),
    ):
        raw = str(candidate or "").strip()
        if not raw:
            continue
        extracted = extract_activity_urn(raw)
        if extracted:
            return extracted
        sdui_match = _SDUI_TYPED_ID_RE.search(raw)
        if sdui_match:
            raw_kind = (sdui_match.group(1) or sdui_match.group(3) or "").lower()
            raw_id = sdui_match.group(2) or sdui_match.group(4)
            kind = _SDUI_URN_KIND_MAP[raw_kind]
            return f"urn:li:{kind}:{raw_id}"

    comp_key = str(card.get("component_key") or "").strip()
    if comp_key:
        token = re.sub(r"^expanded", "", comp_key)
        token = re.sub(r"FeedType_[A-Z0-9_]+$", "", token).strip()
        if token:
            digest = hashlib.sha256(token.encode("utf-8")).hexdigest()[:16]
            return f"urn:li:sdui:{digest}"
    return None


def _has_disallowed_url_chars(value: str) -> bool:
    return any(ord(ch) < 32 or ord(ch) == 127 or ch.isspace() for ch in value)


def _parse_valid_http_url(candidate: str) -> SplitResult | None:
    if _has_disallowed_url_chars(candidate):
        return None
    try:
        parsed = urlsplit(candidate)
        port = parsed.port
    except ValueError:
        return None
    if (
        parsed.scheme.lower() not in {"http", "https"}
        or not parsed.netloc
        or not parsed.hostname
    ):
        return None
    if port is not None and port <= 0:
        return None
    return parsed


def _is_linkedin_hostname(hostname: str | None) -> bool:
    host = str(hostname or "").rstrip(".").lower()
    return host == "linkedin.com" or host.endswith(".linkedin.com")


def _unwrap_linkedin_safety_url(raw_url: str) -> str:
    if not isinstance(raw_url, str):
        return ""
    candidate = raw_url.strip()
    if not candidate or _has_disallowed_url_chars(candidate):
        return ""
    try:
        parsed = urlsplit(candidate)
    except ValueError:
        return ""
    if (
        parsed.scheme.lower() in {"http", "https"}
        and _is_linkedin_hostname(parsed.hostname)
        and parsed.path.rstrip("/").endswith("/safety/go")
    ):
        target = parse_qs(parsed.query).get("url", [None])[0]
        if isinstance(target, str) and target.strip():
            decoded = unquote(target.strip())
            if _parse_valid_http_url(decoded) is not None:
                return decoded
    return candidate


def _clean_linkedin_url(raw_url: str | None) -> str | None:
    if not isinstance(raw_url, str):
        return None
    candidate = _unwrap_linkedin_safety_url(raw_url.strip())
    if not candidate:
        return None
    if candidate.startswith("//"):
        candidate = f"https:{candidate}"
    elif candidate.startswith("/"):
        candidate = f"https://www.linkedin.com{candidate}"
    parsed = _parse_valid_http_url(candidate)
    if parsed is None:
        return None
    if _is_linkedin_hostname(parsed.hostname):
        return urlunsplit((parsed.scheme.lower(), parsed.netloc.lower(), parsed.path, "", ""))
    return candidate


def filter_post_content_image_urls(raw_urls: Sequence[str] | None) -> list[str]:
    """Retain only real post media/poster URLs, filtering avatars and UI icons."""
    cleaned: list[str] = []
    for item in raw_urls or ():
        if not isinstance(item, str):
            continue
        url = item.strip()
        if _parse_valid_http_url(url) is None:
            continue
        lowered = url.lower()
        if any(marker in lowered for marker in _AVATAR_OR_ICON_URL_MARKERS):
            continue
        if url not in cleaned:
            cleaned.append(url)
    return cleaned


def _deduplicate_accessible_name(value: str | None) -> str | None:
    """Clean LinkedIn duplicated visually-hidden/aria-hidden name strings & degree badges."""
    parts = [
        _DEGREE_SUFFIX_RE.sub("", " ".join(part.split())).strip()
        for part in re.split(r"\s{2,}|\n", str(value or ""))
    ]
    parts = [part for part in parts if part]
    if len(parts) >= 2 and parts[0] == parts[1]:
        return parts[0]
    raw = " ".join(str(value or "").split()).strip()
    if not raw:
        return None
    raw = _DEGREE_SUFFIX_RE.sub("", raw).strip()
    if not raw:
        return None
    if len(raw) >= 4 and len(raw) % 2 == 0:
        half = len(raw) // 2
        if raw[:half].strip() == raw[half:].strip():
            return raw[:half].strip()
    if len(raw) >= 9 and len(raw) % 2 == 1:
        mid = len(raw) // 2
        candidate = raw[:mid]
        if raw[mid] == " " and candidate == raw[mid + 1 :] and (
            " " in candidate or len(candidate) >= 6
        ):
            return candidate
    return raw


def normalize_dom_card_to_discovered_post(
    card: Mapping[str, Any],
    *,
    surface: str,
    query: str | None = None,
    now: datetime | None = None,
) -> DiscoveredSocialPost | None:
    """Convert a raw Playwright DOM card dict into a canonical ``DiscoveredSocialPost``."""
    activity_urn = extract_card_activity_urn(card)
    if not activity_urn:
        return None

    raw_post_url = _clean_linkedin_url(card.get("post_url"))
    canonical_post_url = (
        raw_post_url
        if raw_post_url
        and is_allowed_linkedin_post_url(raw_post_url)
        and ("/posts/" in raw_post_url or "/feed/update/" in raw_post_url)
        else (
            f"https://www.linkedin.com/feed/update/{activity_urn}/"
            if not activity_urn.startswith("urn:li:sdui:")
            else "https://www.linkedin.com/feed/"
        )
    )

    raw_text = str(card.get("text") or card.get("raw_text") or "").strip()
    outbound_links: list[str] = []
    for link in card.get("links") or ():
        if not isinstance(link, str):
            continue
        unwrapped = _unwrap_linkedin_safety_url(link)
        if unwrapped.startswith(("http://", "https://")) and unwrapped not in outbound_links:
            outbound_links.append(unwrapped)
    # Append any outbound job board links hidden behind shortened anchor text so Stage (b) sees them.
    missing_job_links: list[str] = []
    for link in outbound_links:
        lowered = link.lower()
        if any(
            domain in lowered
            for domain in ("jobsdb.com", "jobstreet.com", "linkedin.com/jobs/view/")
        ) and link not in raw_text:
            missing_job_links.append(link)
    if missing_job_links:
        raw_text = (raw_text + "\n\n" + "\n".join(missing_job_links)).strip()

    image_urls = filter_post_content_image_urls(card.get("image_urls"))
    if not raw_text and not image_urls:
        return None

    author_name = _deduplicate_accessible_name(card.get("author_name"))
    author_headline = _deduplicate_accessible_name(card.get("author_headline"))
    author_profile_url = _clean_linkedin_url(card.get("author_profile_url"))
    published_at = parse_relative_linkedin_timestamp(
        card.get("published_at") or card.get("time_label") or card.get("sub_description"),
        now=now,
    )

    raw_payload: dict[str, Any] = {
        "capture_surface": surface,
        "hydration_mode": "linkedin_cdp_dom",
    }
    if query:
        raw_payload["query"] = query
    if card.get("time_label"):
        raw_payload["time_label"] = str(card.get("time_label")).strip()
    if outbound_links:
        raw_payload["extracted_links"] = outbound_links[:20]

    return DiscoveredSocialPost(
        activity_urn=activity_urn,
        provider="linkedin_cdp",
        post_url=canonical_post_url,
        author_name=author_name,
        author_headline=author_headline,
        author_profile_url=author_profile_url,
        raw_text=raw_text,
        image_urls=image_urls,
        published_at=published_at,
        raw_payload=raw_payload,
    )


__all__ = [
    "LINKEDIN_CONTENT_SEARCH_BASE_URL",
    "build_linkedin_content_search_url",
    "detect_authenticated_block_or_auth_loss",
    "extract_card_activity_urn",
    "filter_post_content_image_urls",
    "is_candidate_hiring_post",
    "is_promoted_feed_card",
    "normalize_dom_card_to_discovered_post",
    "parse_relative_linkedin_timestamp",
]
