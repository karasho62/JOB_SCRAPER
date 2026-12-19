"""Unit tests for isolated local CDP LinkedIn Social Hiring Posts capture (Issue #353)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
import importlib.util
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from urllib.parse import parse_qs, urlsplit
from uuid import uuid4

from fastapi import FastAPI
from fastapi.testclient import TestClient
import httpx
import pytest
from sqlalchemy import create_engine, inspect
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.api import leads as leads_api
from app.config import settings
from app.database import Base, get_db
from app.host_manual_action_helper import build_host_manual_action_helper_app
from app.leads.capture_service import SocialCaptureError, SocialCaptureService
from app.leads.cdp_provider import (
    LinkedInCdpBrowserPostsProvider,
    LinkedInSocialAuthRequiredError,
    LinkedInSocialBrowserUnavailableError,
    LinkedInSocialRateLimitedError,
)
from app.leads.cdp_session import (
    LINKEDIN_SOCIAL_PROFILE_DIR_NAME,
    classify_linkedin_social_tabs,
    probe_linkedin_social_browser_status,
    resolve_linkedin_social_browser_profile_path,
)
from app.leads.discovery import SerperBraveSerpProvider
from app.leads.linkedin_dom_parser import (
    build_linkedin_content_search_url,
    detect_authenticated_block_or_auth_loss,
    filter_post_content_image_urls,
    is_candidate_hiring_post,
    is_promoted_feed_card,
    normalize_dom_card_to_discovered_post,
    parse_relative_linkedin_timestamp,
)
from app.leads.triage_service import (
    ExtractedVacancyOutput,
    HiringPostIntentOutput,
    HiringPostVacanciesOutput,
    linkedin_social_capture_flow,
)
from app.manual_actions.live_browser_registry import LiveBrowserRegistry
from app.models.app_runtime_settings import AppRuntimeSettings
from app.models.canonical_employer import CanonicalEmployer
from app.models.company import Company
from app.models.job import Job
from app.models.social_hiring import SOCIAL_HIRING_TABLES
from app.sources.linkedin.request import resolve_linkedin_browser_profile_path
from app.workflows.prefect_runtime import (
    CRAWLER_WORK_POOL,
    LINKEDIN_SOCIAL_CAPTURE_DEPLOYMENT_NAME,
    PrefectOrchestrator,
)
from app.workflows.schedule_sync import sync_social_capture_schedule


def _make_sqlite_session_factory():
    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(
        bind=engine,
        tables=[
            AppRuntimeSettings.__table__,
            CanonicalEmployer.__table__,
            Company.__table__,
            Job.__table__,
            *SOCIAL_HIRING_TABLES,
        ],
    )
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    return engine, factory


# ---------------------------------------------------------------------------
# 1. Profile Isolation & Playwright-Free CDP Status Probing
# ---------------------------------------------------------------------------


def test_social_browser_profile_is_strictly_isolated_from_jobs_profile(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    jobs_base = tmp_path / "jobsdb-browser-profile"
    monkeypatch.setattr(settings, "jobsdb_headed_browser_user_data_dir", str(jobs_base))
    monkeypatch.setattr(settings, "linkedin_social_browser_user_data_dir", None)

    jobs_profile = resolve_linkedin_browser_profile_path()
    social_profile = resolve_linkedin_social_browser_profile_path()

    assert jobs_profile is not None
    assert social_profile is not None
    assert Path(jobs_profile).name == "linkedin-browser-profile"
    assert Path(social_profile).name == LINKEDIN_SOCIAL_PROFILE_DIR_NAME
    assert jobs_profile != social_profile

    # Even if explicitly misconfigured to match linkedin-browser-profile, force isolation.
    monkeypatch.setattr(settings, "linkedin_social_browser_user_data_dir", jobs_profile)
    forced_social = resolve_linkedin_social_browser_profile_path()
    assert forced_social != jobs_profile
    assert Path(forced_social or "").name == LINKEDIN_SOCIAL_PROFILE_DIR_NAME


@pytest.mark.parametrize(
    ("targets", "expected_state"),
    [
        (
            [{"type": "page", "url": "https://www.linkedin.com/feed/", "title": "Feed | LinkedIn"}],
            "logged_in_ready",
        ),
        (
            [{"type": "page", "url": "https://www.linkedin.com/login", "title": "LinkedIn Login"}],
            "logged_out",
        ),
        (
            [
                {"type": "page", "url": "https://www.linkedin.com/feed/", "title": "Feed | LinkedIn"},
                {
                    "type": "page",
                    "url": "https://www.linkedin.com/checkpoint/challenge/123",
                    "title": "Security Verification | LinkedIn",
                },
            ],
            "checkpoint_required",
        ),
        (
            [{"type": "page", "url": "https://www.linkedin.com/feed/", "title": "https://www.linkedin.com/feed/"}],
            "open_unverified",
        ),
        (
            [{"type": "page", "url": "https://example.com/", "title": "Example"}],
            "open_unverified",
        ),
        (
            [{"type": "page", "url": "https://evil-linkedin.com/feed/", "title": "Feed | LinkedIn"}],
            "open_unverified",
        ),
        (
            [{"type": "page", "url": "https://evil.com/?next=linkedin.com/feed", "title": "Feed | LinkedIn"}],
            "open_unverified",
        ),
        (
            [{"type": "page", "url": "https://[bad/feed/", "title": "Feed | LinkedIn"}],
            "open_unverified",
        ),
    ],
)
def test_classify_linkedin_social_tabs(
    targets: list[dict[str, Any]],
    expected_state: str,
) -> None:
    state, _url, _title, _msg = classify_linkedin_social_tabs(targets)
    assert state == expected_state


def test_probe_linkedin_social_browser_status_all_lifecycle_states(tmp_path: Path) -> None:
    registry = LiveBrowserRegistry(storage_path=tmp_path / "registry.json")
    profile = str(tmp_path / LINKEDIN_SOCIAL_PROFILE_DIR_NAME)

    closed = probe_linkedin_social_browser_status(registry=registry, profile_path=profile)
    assert closed.status == "browser_closed"
    assert closed.available is False
    assert closed.ready_for_capture is False

    registry.register(
        browser_channel="chromium",
        browser_profile_path=profile,
        blocked_url="https://www.linkedin.com/feed/",
        debug_port=49152,
        status="live",
    )

    unreachable = probe_linkedin_social_browser_status(
        registry=registry,
        profile_path=profile,
        cdp_host="127.0.0.1",
        cdp_json_fetcher=lambda _url: None,
    )
    assert unreachable.status == "browser_closed"
    assert unreachable.ready_for_capture is False

    def _ready_fetcher(url: str) -> Any:
        if url.endswith("/json/version"):
            return {"Browser": "Chrome/130.0", "webSocketDebuggerUrl": "ws://127.0.0.1:49152/devtools/browser/1"}
        if url.endswith("/json/list"):
            return [{"type": "page", "url": "https://www.linkedin.com/feed/", "title": "(1) Feed | LinkedIn"}]
        return None

    ready = probe_linkedin_social_browser_status(
        registry=registry,
        profile_path=profile,
        cdp_host="127.0.0.1",
        cdp_json_fetcher=_ready_fetcher,
    )
    assert ready.status == "logged_in_ready"
    assert ready.available is True
    assert ready.ready_for_capture is True
    assert ready.debug_port == 49152


def test_host_manual_action_helper_linkedin_social_endpoints(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    runtime_dir = tmp_path / "runtime"
    runtime_dir.mkdir(parents=True, exist_ok=True)
    profile = str(runtime_dir / LINKEDIN_SOCIAL_PROFILE_DIR_NAME)
    monkeypatch.setattr(settings, "linkedin_social_browser_user_data_dir", profile)
    monkeypatch.setattr(settings, "linkedin_social_browser_channel", "chromium")

    registry = LiveBrowserRegistry(storage_path=tmp_path / "live_sessions.json")
    launched_calls: list[dict[str, Any]] = []
    killed_pids: list[int] = []

    def _fake_launcher(**kwargs: Any) -> dict[str, Any]:
        launched_calls.append(kwargs)
        return {
            "pid": 4242,
            "debug_port": 49222,
            "browser_channel": kwargs["browser_channel"],
            "browser_profile_path": kwargs["browser_profile_path"],
            "blocked_url": kwargs["blocked_url"],
        }

    # Stub probe to report logged_in_ready once registered.
    from app.leads import cdp_session

    monkeypatch.setattr(
        cdp_session,
        "_fetch_cdp_json",
        lambda url, timeout_s=1.5: (
            {"Browser": "Chromium/130"}
            if url.endswith("/json/version")
            else [{"type": "page", "url": "https://www.linkedin.com/feed/", "title": "Feed | LinkedIn"}]
        ),
    )

    def _kill_pid(pid: int) -> bool:
        killed_pids.append(pid)
        return True

    app = build_host_manual_action_helper_app(
        browser_launcher=_fake_launcher,
        live_browser_registry=registry,
        session_reachability_probe=lambda _session: True,
        process_lister=lambda: (
            [
                {
                    "pid": 4242,
                    "name": "chromium",
                    "command_line": (
                        f"chromium --user-data-dir={profile} --remote-debugging-port=49222"
                    ),
                }
            ]
            if launched_calls and 4242 not in killed_pids
            else []
        ),
        process_killer=_kill_pid,
    )
    client = TestClient(app)

    status_before = client.get("/manual-actions/linkedin-social/status")
    assert status_before.status_code == 200
    assert status_before.json()["status"] == "browser_closed"

    opened = client.post("/manual-actions/linkedin-social/open-browser")
    assert opened.status_code == 200
    assert opened.json()["status"] == "logged_in_ready"
    assert opened.json()["ready_for_capture"] is True
    assert len(launched_calls) == 1
    assert launched_calls[0]["browser_profile_path"] == profile

    # Calling open-browser again reuses the open session without launching a second process.
    reopened = client.post("/manual-actions/linkedin-social/open-browser")
    assert reopened.status_code == 200
    assert len(launched_calls) == 1

    closed = client.post("/manual-actions/linkedin-social/close-windows")
    assert closed.status_code == 200
    assert closed.json()["closed_processes"] == 1
    assert killed_pids == [4242]
    assert registry.get(profile) is None


# ---------------------------------------------------------------------------
# 2. Pure DOM Parser, Bilingual Pre-Filter & Fail-Closed Guard Tests
# ---------------------------------------------------------------------------


def test_content_search_url_builder_and_timestamp_parsing() -> None:
    url = build_linkedin_content_search_url(
        '"We are hiring" "Hong Kong" Python',
        date_posted="past-24h",
        sort_by="date_posted",
    )
    parsed = urlsplit(url)
    params = parse_qs(parsed.query)
    assert parsed.path == "/search/results/content/"
    assert params["keywords"] == ['"We are hiring" "Hong Kong" Python']
    assert params["datePosted"] == ['"past-24h"']
    assert params["sortBy"] == ['"date_posted"']

    url_any = build_linkedin_content_search_url("hiring HK", date_posted="any", sort_by="relevance")
    params_any = parse_qs(urlsplit(url_any).query)
    assert "datePosted" not in params_any
    assert params_any["sortBy"] == ['"relevance"']

    now = datetime(2026, 12, 6, 12, 0, 0, tzinfo=UTC)
    assert parse_relative_linkedin_timestamp("2h •", now=now) == now - timedelta(hours=2)
    assert parse_relative_linkedin_timestamp("3d", now=now) == now - timedelta(days=3)
    assert parse_relative_linkedin_timestamp("2 小時", now=now) == now - timedelta(hours=2)
    assert parse_relative_linkedin_timestamp("2026-12-05T08:00:00Z", now=now) == datetime(
        2026, 12, 5, 8, 0, 0, tzinfo=UTC
    )


def test_promoted_detection_prefilter_and_dom_normalization() -> None:
    assert is_promoted_feed_card({"sub_description": "Promoted"}) is True
    assert is_promoted_feed_card({"sub_description": "推廣"}) is True
    assert is_promoted_feed_card({"sub_description": "2h • Edited"}) is False

    # Broad bilingual pre-filter
    assert is_candidate_hiring_post("We are hiring a Senior Python Engineer in HK! WhatsApp +852 91234567")[0] is True
    assert is_candidate_hiring_post("香港急聘資深後端工程師，歡迎私信投遞簡歷")[0] is True
    assert is_candidate_hiring_post("Great coffee chat at Central today, love Hong Kong weather!") == (
        False,
        "no_hiring_signal",
    )
    assert is_candidate_hiring_post("#OpenToWork looking for my next backend engineer role")[0] is False
    # Short image-bearing hiring poster passes through
    assert is_candidate_hiring_post(
        "New HK tech roles this week 👇 DM me!",
        image_urls=["https://media.licdn.com/dms/image/v2/poster-full.jpg"],
    )[0] is True
    # Watchlist-only mode
    assert is_candidate_hiring_post(
        "Hiring Senior Rust Engineer in Hong Kong",
        mode="watchlist_only",
        watchlist_queries=['"Hong Kong" Rust'],
    )[0] is True
    assert is_candidate_hiring_post(
        "Hiring Sales Director in London",
        mode="watchlist_only",
        watchlist_queries=['"Hong Kong" Rust'],
    ) == (False, "watchlist_mismatch")

    # Image filtering drops avatars/icons
    filtered_imgs = filter_post_content_image_urls(
        [
            "https://media.licdn.com/dms/image/profile-displayphoto-shrink_100_100/avatar.jpg",
            "https://media.licdn.com/dms/image/v2/D5622AQF-hiring-poster/feedshare-shrink_800/0/123.jpg",
        ]
    )
    assert filtered_imgs == [
        "https://media.licdn.com/dms/image/v2/D5622AQF-hiring-poster/feedshare-shrink_800/0/123.jpg"
    ]

    # Normalization preserves hidden outbound job URLs and strips profile tracking params
    post = normalize_dom_card_to_discovered_post(
        {
            "data_urn": "urn:li:activity:728910000111222333",
            "post_url": "https://www.linkedin.com/posts/hays-consultant-activity-728910000111222333-abcd?utm_source=share",
            "author_name": "Ken ChanKen Chan",
            "author_headline": "Senior Recruitment Consultant at Hays",
            "author_profile_url": "https://www.linkedin.com/in/ken-chan-hays/?miniProfileUrn=urn%3Ali%3Afs_miniProfile",
            "time_label": "4h •",
            "text": "Urgent HK role: Lead Data Engineer (HKD 70-90k). WhatsApp me or apply via link!",
            "links": [
                "https://www.linkedin.com/jobs/view/4123456789/?trk=feed",
            ],
            "image_urls": filtered_imgs,
        },
        surface="home_feed",
    )
    assert post is not None
    assert post.activity_urn == "urn:li:activity:728910000111222333"
    assert post.author_name == "Ken Chan"
    assert post.author_profile_url == "https://www.linkedin.com/in/ken-chan-hays/"
    assert "https://www.linkedin.com/jobs/view/4123456789/" in post.raw_text
    assert post.raw_payload["capture_surface"] == "home_feed"
    assert post.raw_payload["hydration_mode"] == "linkedin_cdp_dom"

    # 2026 LinkedIn Flagship SDUI card normalization (shareId in translation_key, safety/go URL, TC time)
    now_ref = datetime(2026, 12, 6, 12, 0, 0, tzinfo=UTC)
    sdui_post = normalize_dom_card_to_discovered_post(
        {
            "component_key": "expandedp6-iNZLOt4g48kRoh7y56J5k3-Px20mpSHc9eaQN_LEFeedType_FLAGSHIP_SEARCH",
            "translation_key": (
                "translatable-commentary-FeTranslationUrn(contentUrnCommentUrn=null, "
                "contentUrnShareUrn=ContentUrnShareUrn(shareUrn=ShareUrn(shareId=7534930324301062145)))"
            ),
            "author_name": "One Ter Lim • 3 度+",
            "author_headline": "Software Engineer",
            "author_profile_url": "https://www.linkedin.com/in/one-ter-lim/",
            "time_label": "33 分 • ",
            "text": "🚀 We're Hiring! Software Engineer 2 | Lam Research | Singapore",
            "links": [
                "https://www.linkedin.com/safety/go/?url=https%3A%2F%2Fhk.jobsdb.com%2Fjob%2F99112233&isSdui=true",
            ],
            "image_urls": [],
        },
        surface="content_search",
        query='"We are hiring" "Singapore" software engineer',
        now=now_ref,
    )
    assert sdui_post is not None
    assert sdui_post.activity_urn == "urn:li:share:7534930324301062145"
    assert sdui_post.post_url == "https://www.linkedin.com/feed/update/urn:li:share:7534930324301062145/"
    assert sdui_post.author_name == "One Ter Lim"
    assert sdui_post.published_at == now_ref - timedelta(minutes=33)
    assert "https://hk.jobsdb.com/job/99112233" in sdui_post.raw_text


def test_fail_closed_auth_and_block_detection() -> None:
    assert detect_authenticated_block_or_auth_loss("https://www.linkedin.com/login") == "logged_out"
    assert (
        detect_authenticated_block_or_auth_loss("https://www.linkedin.com/checkpoint/challenge/xyz")
        == "checkpoint_required"
    )
    assert (
        detect_authenticated_block_or_auth_loss("https://www.linkedin.com/feed/", status_code=429)
        == "rate_limited"
    )
    assert (
        detect_authenticated_block_or_auth_loss(
            "https://www.linkedin.com/feed/",
            "Your account is restricted due to unusual activity",
        )
        == "account_restricted"
    )
    assert (
        detect_authenticated_block_or_auth_loss(
            "https://www.linkedin.com/feed/",
            "We are hiring in Hong Kong",
            status_code=200,
        )
        is None
    )


# ---------------------------------------------------------------------------
# 3. Mocked Playwright CDP Provider Tests (Single-Tab, Dedup, Expand, Abort)
# ---------------------------------------------------------------------------


class _FakeCdpPage:
    def __init__(self, routes: dict[str, dict[str, Any]]) -> None:
        self.routes = routes
        self.url = "https://www.linkedin.com/feed/"
        self.navigations: list[str] = []
        self.expanded_urns: list[str] = []
        self.scroll_count = 0

    async def goto(self, url: str, **_kwargs: Any) -> Any:
        self.navigations.append(url)
        route = self._match_route(url)
        self.url = route.get("final_url", url)
        return SimpleNamespace(status=route.get("status", 200))

    def _match_route(self, url: str) -> dict[str, Any]:
        for prefix, payload in self.routes.items():
            if url.startswith(prefix):
                return payload
        return {}

    async def evaluate(self, script: str, arg: Any = None) -> Any:
        route = self._match_route(self.url)
        if "window.scrollBy" in script:
            self.scroll_count += 1
            return None
        if "login__form" in script:
            return bool(route.get("has_login_form", False))
        if "document.body.innerText" in script:
            return route.get("body_text", "LinkedIn Feed")
        if "targetKey" in script or "targetUrn" in script:
            self.expanded_urns.append(str(arg))
            return route.get("expanded_texts", {}).get(str(arg))
        if "imgUrl" in script:
            return "data:image/jpeg;base64,/9j/4AAQSkZJRg=="
        if "sduiCards" in script or "selectors" in script:
            return route.get("cards", [])
        return None


@pytest.mark.asyncio
async def test_cdp_provider_captures_home_feed_and_search_with_dedup_and_expansion() -> None:
    fake_page = _FakeCdpPage(
        routes={
            "https://www.linkedin.com/feed/": {
                "cards": [
                    {
                        "data_urn": "urn:li:activity:1001",
                        "sub_description": "Promoted",
                        "text": "Buy our SaaS tool now!",
                        "links": [],
                        "image_urls": [],
                        "is_promoted": True,
                        "has_see_more": False,
                    },
                    {
                        "data_urn": "urn:li:activity:1002",
                        "sub_description": "1h",
                        "text": "We are hiring a Staff Engineer in HK (already stored).",
                        "links": [],
                        "image_urls": [],
                        "is_promoted": False,
                        "has_see_more": True,
                    },
                    {
                        "data_urn": "urn:li:activity:1003",
                        "sub_description": "2h",
                        "text": "Just finished a marathon in Victoria Park!",
                        "links": [],
                        "image_urls": [],
                        "is_promoted": False,
                        "has_see_more": False,
                    },
                    {
                        "data_urn": "urn:li:activity:1004",
                        "sub_description": "3h",
                        "author_name": "May Lam",
                        "author_headline": "Tech Recruiter at Hays",
                        "author_profile_url": "https://www.linkedin.com/in/may-lam-hays/",
                        "text": "We are hiring a Senior Backend Engineer in Central HK...",
                        "links": ["https://www.linkedin.com/jobs/view/99887766/"],
                        "image_urls": [
                            "https://media.licdn.com/dms/image/v2/hays-flyer-800.jpg"
                        ],
                        "is_promoted": False,
                        "has_see_more": True,
                    },
                ],
                "expanded_texts": {
                    "urn:li:activity:1004": (
                        "We are hiring a Senior Backend Engineer in Central HK. "
                        "Salary HKD 65k-80k. WhatsApp +852 98765432."
                    )
                },
            },
            "https://www.linkedin.com/search/results/content/": {
                "cards": [
                    {
                        "data_urn": "urn:li:activity:2001",
                        "sub_description": "5h",
                        "author_name": "Alex Ho",
                        "author_headline": "Engineering Manager at FinTech HK",
                        "text": "My team is hiring a Staff Python Developer in Hong Kong, DM me!",
                        "links": [],
                        "image_urls": [],
                        "is_promoted": False,
                        "has_see_more": False,
                    }
                ]
            },
        }
    )

    async def _no_sleep(_seconds: float) -> None:
        return None

    batches = []

    def lookup(urns):
        batches.append(set(urns))
        return {"urn:li:activity:1002"}.intersection(urns)

    provider = LinkedInCdpBrowserPostsProvider(
        include_home_feed=True,
        home_feed_prefilter_mode="broad_bilingual",
        max_home_feed_posts=10,
        max_posts_per_query=10,
        lookup_existing_urns=lookup,
        sleep_fn=_no_sleep,
        page_factory=lambda: _async_return(fake_page),
    )
    posts, stats = await provider.discover_with_stats(['"Hong Kong" Python'])

    assert [p.activity_urn for p in posts] == [
        "urn:li:activity:1004",
        "urn:li:activity:2001",
    ]
    # Existing URN 1002 was skipped BEFORE clicking "see more"; only 1004 was expanded!
    assert fake_page.expanded_urns == ["urn:li:activity:1004"]
    assert len(batches) == 2 and "urn:li:activity:1002" in batches[0]
    assert "WhatsApp +852 98765432" in posts[0].raw_text
    assert stats.queries_executed == 1
    assert stats.cards_scanned == 5
    assert stats.skipped_promoted == 1
    assert stats.skipped_duplicate == 1
    assert stats.skipped_prefilter == 1
    assert stats.posts_captured == 2
    assert "urn:li:activity:1004" in stats.transient_image_data_uris


async def _async_return(value: Any) -> Any:
    return value


@pytest.mark.asyncio
async def test_cdp_provider_aborts_fail_closed_on_login_and_checkpoint() -> None:
    async def _no_sleep(_seconds: float) -> None:
        return None

    login_page = _FakeCdpPage(
        routes={
            "https://www.linkedin.com/feed/": {
                "final_url": "https://www.linkedin.com/login?fromSignIn=true",
                "has_login_form": True,
            }
        }
    )
    provider = LinkedInCdpBrowserPostsProvider(
        include_home_feed=True,
        sleep_fn=_no_sleep,
        page_factory=lambda: _async_return(login_page),
    )
    with pytest.raises(LinkedInSocialAuthRequiredError) as exc_info:
        await provider.discover_with_stats(['"Hong Kong" hiring'])
    assert exc_info.value.reason == "logged_out"

    checkpoint_page = _FakeCdpPage(
        routes={
            "https://www.linkedin.com/feed/": {
                "final_url": "https://www.linkedin.com/checkpoint/challenge/999",
            }
        }
    )
    provider_cp = LinkedInCdpBrowserPostsProvider(
        include_home_feed=True,
        sleep_fn=_no_sleep,
        page_factory=lambda: _async_return(checkpoint_page),
    )
    with pytest.raises(LinkedInSocialAuthRequiredError) as cp_exc:
        await provider_cp.discover_with_stats([])
    assert cp_exc.value.reason == "checkpoint_required"

    rate_limited_page = _FakeCdpPage(
        routes={
            "https://www.linkedin.com/feed/": {
                "status": 429,
                "body_text": "Too many requests",
            }
        }
    )
    provider_rl = LinkedInCdpBrowserPostsProvider(
        include_home_feed=True,
        sleep_fn=_no_sleep,
        page_factory=lambda: _async_return(rate_limited_page),
    )
    with pytest.raises(LinkedInSocialRateLimitedError) as rl_exc:
        await provider_rl.discover_with_stats([])
    assert rl_exc.value.reason == "rate_limited"


# ---------------------------------------------------------------------------
# 4. Serper & Brave Freshness Parameter Forwarding
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_serper_and_brave_forward_date_posted_freshness() -> None:
    captured_serper_body: dict[str, Any] = {}
    captured_brave_params: dict[str, Any] = {}

    def _serper_handler(request: httpx.Request) -> httpx.Response:
        import json

        captured_serper_body.update(json.loads(request.content.decode("utf-8")))
        return httpx.Response(200, json={"organic": []})

    serper_client = httpx.AsyncClient(transport=httpx.MockTransport(_serper_handler))
    serper = SerperBraveSerpProvider(
        provider="serper",
        serper_api_key="test-key",
        serp_client=serper_client,
        hydrate_public_posts=False,
        date_posted="past-week",
    )
    await serper.discover(["Hong Kong Python hiring"])
    await serper_client.aclose()
    assert captured_serper_body.get("tbs") == "qdr:w"

    def _brave_handler(request: httpx.Request) -> httpx.Response:
        captured_brave_params.update(dict(request.url.params))
        return httpx.Response(200, json={"web": {"results": []}})

    brave_client = httpx.AsyncClient(transport=httpx.MockTransport(_brave_handler))
    brave = SerperBraveSerpProvider(
        provider="brave",
        brave_search_api_key="test-brave-key",
        serp_client=brave_client,
        hydrate_public_posts=False,
        date_posted="past-24h",
    )
    await brave.discover(["Hong Kong Python hiring"])
    await brave_client.aclose()
    assert captured_brave_params.get("freshness") == "pd"


# ---------------------------------------------------------------------------
# 5. Capture Service, Prefect One-Way Sync, API Routes & Outbound Cross-Reference
# ---------------------------------------------------------------------------


class _FakeIntentClient:
    async def generate_json(self, _prompt: str) -> dict[str, Any]:
        return HiringPostIntentOutput(
            is_hiring_post=True,
            is_job_seeker=False,
            confidence=0.95,
            reason="Explicit hiring post",
        ).model_dump()


class _FakeExtractionClient:
    def __init__(self) -> None:
        self.received_image_urls: list[list[str] | None] = []

    async def generate_json(self, _prompt: str, **kwargs: Any) -> dict[str, Any]:
        self.received_image_urls.append(kwargs.get("image_urls"))
        return HiringPostVacanciesOutput(
            vacancies=[
                ExtractedVacancyOutput(
                    title="Lead Data Engineer",
                    company_name="Hays",
                    location="Central, Hong Kong",
                    country_code="HK",
                    salary_range="HKD 70,000 - 90,000",
                    application_cta="WhatsApp +852 98765432",
                    confidence=0.91,
                )
            ],
            application_cta="WhatsApp +852 98765432",
        ).model_dump()


@pytest.mark.asyncio
async def test_capture_service_budget_guard_fail_closed_and_outbound_cross_ref(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    engine, factory = _make_sqlite_session_factory()
    try:
        monkeypatch.setattr(settings, "prefect_enabled", False)

        # 1. Config update & validation
        with factory() as db:
            service = SocialCaptureService(db)
            cfg = service.get_or_create_config()
            assert cfg.provider == "linkedin_cdp"
            assert cfg.schedule_enabled is False
            assert cfg.max_runs_per_day == 4

            with pytest.raises(SocialCaptureError) as cron_err:
                service.update_config({"schedule_enabled": True, "cron_expression": None}, sync_prefect=False)
            assert cron_err.value.code == "CRON_REQUIRED_FOR_SCHEDULE"

            updated, _sync = service.update_config(
                {
                    "queries": ['"We are hiring" "Hong Kong" engineer'],
                    "max_runs_per_day": 1,
                    "schedule_enabled": True,
                    "cron_expression": "0 10 * * 1-5",
                    "timezone": "Asia/Hong_Kong",
                },
                sync_prefect=False,
            )
            assert updated.max_runs_per_day == 1
            assert updated.schedule_enabled is True

            # 2. Browser unavailable fail-closed recording does NOT burn daily budget.
            class _UnavailableProvider:
                async def discover_with_stats(self, _queries: Any, **_kwargs: Any):
                    raise LinkedInSocialBrowserUnavailableError("browser_closed", "Browser is closed")

            run_skip = service.create_capture_run(trigger_source="scheduled")
            res_skip = await service.execute_capture_run(
                cast(Any, run_skip.id),
                provider_instance=_UnavailableProvider(),
            )
            assert res_skip["status"] == "skipped_browser_unavailable"
            assert service.count_runs_today(timezone_name="Asia/Hong_Kong") == 0

            # 3. Successful run consumes the 1/day budget & hands transient base64 image to Vision extraction.
            from app.leads.cdp_provider import CaptureExecutionStats
            from app.leads.discovery import DiscoveredSocialPost

            class _SuccessProvider:
                async def discover_with_stats(self, _queries: Any, **_kwargs: Any):
                    post = DiscoveredSocialPost(
                        activity_urn="urn:li:activity:777888999",
                        provider="linkedin_cdp",
                        post_url="https://www.linkedin.com/feed/update/urn:li:activity:777888999/",
                        author_name="May Lam",
                        author_headline="Senior Consultant at Hays",
                        raw_text=(
                            "We are hiring Lead Data Engineer in HK. "
                            "Apply here https://www.linkedin.com/jobs/view/4123456789/ "
                            "or https://hk.jobsdb.com/job/88899900"
                        ),
                        image_urls=["https://media.licdn.com/dms/image/poster.jpg"],
                    )
                    stats = CaptureExecutionStats(
                        queries_executed=1,
                        cards_scanned=10,
                        skipped_promoted=2,
                        skipped_duplicate=1,
                        skipped_prefilter=6,
                        posts_captured=1,
                        transient_image_data_uris={
                            "urn:li:activity:777888999": ["data:image/jpeg;base64,/9j/4AAQ=="]
                        },
                    )
                    return [post], stats

            ext_client = _FakeExtractionClient()
            run_ok = service.create_capture_run(trigger_source="manual")
            res_ok = await service.execute_capture_run(
                cast(Any, run_ok.id),
                provider_instance=_SuccessProvider(),
                intent_client=_FakeIntentClient(),
                extraction_client=ext_client,
            )
            assert res_ok["status"] == "completed"
            assert res_ok["posts_ingested"] == 1
            assert res_ok["leads_created"] == 1
            assert res_ok["skipped_promoted"] == 2
            assert res_ok["skipped_prefilter"] == 6
            assert service.count_runs_today(timezone_name="Asia/Hong_Kong") == 1

            # Manual second run hits daily budget -> 409
            with pytest.raises(SocialCaptureError) as budget_err:
                service.create_capture_run(trigger_source="manual")
            assert budget_err.value.code == "DAILY_CAPTURE_BUDGET_EXHAUSTED"

            # Scheduled second run skips safely without crashing
            sched_skip = service.create_capture_run(trigger_source="scheduled")
            assert sched_skip.stop_reason == "daily_budget_exhausted"

            # Seed one matching official LinkedIn job in Published Job Corpus for cross-reference test.
            company = Company(
                id=cast(Any, uuid4()),
                company_id="linkedin:hays-hk",
                source_site="linkedin",
                source_company_id="hays-hk",
                name="Hays Hong Kong",
            )
            db.add(company)
            db.flush()
            existing_job = Job(
                id=cast(Any, uuid4()),
                job_id="linkedin:4123456789",
                source_site="linkedin",
                source_job_id="4123456789",
                company_id=company.id,
                title="Lead Data Engineer (Official LinkedIn Job)",
                description="Official LinkedIn Jobs posting",
                country_code="HK",
            )
            db.add(existing_job)
            db.commit()

        # 4. FastAPI Leads API endpoints + Outbound Job Cross-Reference
        app = FastAPI()
        app.include_router(leads_api.router, prefix="/api")

        def _override_db():
            with factory() as session:
                yield session

        app.dependency_overrides[get_db] = _override_db
        client = TestClient(app)

        list_resp = client.get("/api/leads?status=pending_review")
        assert list_resp.status_code == 200
        items = list_resp.json()["items"]
        assert len(items) == 1
        matches = items[0]["outbound_job_matches"]
        assert len(matches) == 2
        by_source = {m["source_site"]: m for m in matches}
        assert by_source["linkedin"]["existing_job_id"] == str(existing_job.id)
        assert by_source["linkedin"]["existing_company_name"] == "Hays Hong Kong"
        assert by_source["jobsdb"]["existing_job_id"] is None
        assert by_source["jobsdb"]["source_job_id"] == "88899900"

        # GET /api/leads/capture-config & /capture-runs
        cfg_resp = client.get("/api/leads/capture-config")
        assert cfg_resp.status_code == 200
        assert cfg_resp.json()["runs_today"] == 1
        assert cfg_resp.json()["remaining_runs_today"] == 0

        runs_resp = client.get("/api/leads/capture-runs")
        assert runs_resp.status_code == 200
        assert len(runs_resp.json()["items"]) == 3

        # POST /api/leads/capture-runs when isolated browser is closed -> 409 LINKEDIN_SOCIAL_BROWSER_NOT_READY
        monkeypatch.setattr(
            leads_api,
            "probe_linkedin_social_browser_status",
            lambda: SimpleNamespace(
                status="browser_closed",
                available=False,
                ready_for_capture=False,
                browser_profile_path="/tmp/linkedin-social-browser-profile",
                browser_channel="chromium",
                debug_port=None,
                active_url=None,
                active_title=None,
                message="Browser is closed.",
                to_dict=lambda: {
                    "status": "browser_closed",
                    "available": False,
                    "ready_for_capture": False,
                    "browser_profile_path": "/tmp/linkedin-social-browser-profile",
                    "browser_channel": "chromium",
                    "debug_port": None,
                    "active_url": None,
                    "active_title": None,
                    "message": "Browser is closed.",
                },
            ),
        )
        not_ready_resp = client.post("/api/leads/capture-runs", json={})
        assert not_ready_resp.status_code == 409
        assert not_ready_resp.json()["detail"]["code"] == "LINKEDIN_SOCIAL_BROWSER_NOT_READY"
    finally:
        engine.dispose()


def test_prefect_orchestrator_trigger_and_schedule_sync_for_social_capture() -> None:
    calls: list[tuple[str, str, Any]] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        import json

        body = json.loads(request.content.decode("utf-8")) if request.content else None
        calls.append((request.method, request.url.path, body))
        if request.method == "GET" and request.url.path.endswith(
            f"/deployments/name/{LINKEDIN_SOCIAL_CAPTURE_DEPLOYMENT_NAME}"
        ):
            return httpx.Response(200, json={"id": "dep-social-1"})
        if request.method == "POST" and request.url.path.endswith(
            "/deployments/dep-social-1/create_flow_run"
        ):
            return httpx.Response(201, json={"id": "flow-run-social-1"})
        if request.method == "PATCH" and request.url.path.endswith("/deployments/dep-social-1"):
            return httpx.Response(204)
        return httpx.Response(404)

    http_client = httpx.Client(transport=httpx.MockTransport(_handler))
    orch = PrefectOrchestrator(
        api_url="http://prefect-test:4200/api",
        ui_base_url="http://127.0.0.1:4200",
        enabled=True,
        http_client=http_client,
    )

    run_id = uuid4()
    trigger_res = orch.trigger_linkedin_social_capture_flow(run_id, provider="linkedin_cdp")
    assert trigger_res.triggered is True
    assert trigger_res.work_pool == CRAWLER_WORK_POOL
    assert trigger_res.deployment_name == LINKEDIN_SOCIAL_CAPTURE_DEPLOYMENT_NAME
    assert trigger_res.flow_run_id == "flow-run-social-1"

    fake_config = SimpleNamespace(
        schedule_enabled=True,
        cron_expression="0 10,18 * * 1-5",
        timezone="Asia/Hong_Kong",
    )
    sync_res = sync_social_capture_schedule(fake_config, orchestrator=orch)
    assert sync_res["synced"] is True
    assert sync_res["active"] is True
    patch_calls = [body for method, _path, body in calls if method == "PATCH"]
    assert len(patch_calls) == 1
    assert patch_calls[0]["paused"] is False
    assert patch_calls[0]["schedules"][0]["schedule"]["cron"] == "0 10,18 * * 1-5"
    http_client.close()


@pytest.mark.asyncio
async def test_linkedin_social_capture_flow_skips_when_schedule_disabled() -> None:
    engine, factory = _make_sqlite_session_factory()
    try:
        res = await linkedin_social_capture_flow.fn(
            run_id=None,
            trigger_source="scheduled",
            session_factory=factory,
        )
        assert res["status"] == "skipped_schedule_disabled"
    finally:
        engine.dispose()


def test_alembic_migration_0011_upgrade_and_downgrade() -> None:
    migration_path = (
        Path(__file__).resolve().parents[1]
        / "alembic"
        / "versions"
        / "0011_linkedin_social_capture.py"
    )
    spec = importlib.util.spec_from_file_location("mig_0011", migration_path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    try:
        from alembic.runtime.migration import MigrationContext
        from alembic.operations import Operations

        with engine.begin() as conn:
            ctx = MigrationContext.configure(conn)
            with Operations.context(ctx):
                module.upgrade()
            insp = inspect(conn)
            assert insp.has_table("social_capture_configs")
            assert insp.has_table("social_capture_runs")

            with Operations.context(ctx):
                module.downgrade()
            insp_after = inspect(conn)
            assert not insp_after.has_table("social_capture_runs")
            assert not insp_after.has_table("social_capture_configs")
    finally:
        engine.dispose()


def test_just_now_timestamp_and_spaced_degree_headline_cleanup() -> None:
    anchor = datetime(2026, 4, 20, 12, 0, tzinfo=UTC)
    assert parse_relative_linkedin_timestamp("剛剛 •", now=anchor) == anchor
    assert parse_relative_linkedin_timestamp("刚刚 • 公开", now=anchor) == anchor
    assert parse_relative_linkedin_timestamp("just now •", now=anchor) == anchor

    post = normalize_dom_card_to_discovered_post(
        {
            "component_key": "expanded123FeedType_CONTENT_SEARCH",
            "translation_key": "translatable-commentary-FeTranslationUrn(shareId=7451000000000000001)",
            "author_name": "Katy Ng • 3 度 +",
            "author_headline": "Principal Tech Recruiter • 3 度 +",
            "sub_description": "剛剛 •",
            "text": "We are hiring a Senior Backend Engineer in Hong Kong.",
            "links": [],
            "image_urls": [],
        },
        surface="content_search",
        now=anchor,
    )
    assert post is not None
    assert post.author_name == "Katy Ng"
    assert post.author_headline == "Principal Tech Recruiter"
    assert post.published_at == anchor


@pytest.mark.asyncio
async def test_capture_runs_counts_failed_posts_and_triage_retry_failed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from app.leads.triage_service import (
        ExtractedVacancyOutput,
        HiringPostIntentOutput,
        HiringPostVacanciesOutput,
        linkedin_hiring_posts_triage_flow,
    )
    from app.models.social_hiring import SocialHiringPost

    engine, factory = _make_sqlite_session_factory()
    try:
        with factory() as db:
            db.add(
                SocialHiringPost(
                    activity_urn="urn:li:activity:990001",
                    provider="linkedin_cdp",
                    post_url="https://www.linkedin.com/feed/update/urn:li:activity:990001/",
                    author_name="Hays Consultant",
                    raw_text="We are hiring a Python Engineer in Hong Kong. WhatsApp me.",
                    image_urls=[],
                    outbound_job_urls=[],
                    raw_payload={},
                    triage_status="failed",
                    intent_reason="intent_gate_error:ProfileRuntimeNotReadyError",
                )
            )
            db.add(
                SocialHiringPost(
                    activity_urn="urn:li:activity:990002",
                    provider="linkedin_cdp",
                    post_url="https://www.linkedin.com/feed/update/urn:li:activity:990002/",
                    author_name="OKX HRBP",
                    raw_text="Hiring Senior SRE in Singapore.",
                    image_urls=[],
                    outbound_job_urls=[],
                    raw_payload={},
                    triage_status="pending",
                )
            )
            db.commit()

        # Verify GET /api/leads/capture-runs exposes pending & failed post counts.
        app = FastAPI()
        app.include_router(leads_api.router, prefix="/api")

        def _override_db():
            with factory() as session:
                yield session

        app.dependency_overrides[get_db] = _override_db
        client = TestClient(app)
        runs_resp = client.get("/api/leads/capture-runs")
        assert runs_resp.status_code == 200
        body = runs_resp.json()
        assert body["pending_posts_count"] == 1
        assert body["failed_posts_count"] == 1

        # Verify linkedin_hiring_posts_triage_flow(retry_failed=True) picks up failed posts.
        async def _fake_structured_output(schema_cls, prompt, **_kwargs):
            if schema_cls is HiringPostIntentOutput:
                return HiringPostIntentOutput(
                    is_hiring_post=True,
                    is_job_seeker=False,
                    confidence=0.95,
                    reason="Hiring post",
                )
            if schema_cls is HiringPostVacanciesOutput:
                return HiringPostVacanciesOutput(
                    vacancies=[
                        ExtractedVacancyOutput(
                            title="Python Engineer",
                            company_name="Hays Client",
                            location="Hong Kong",
                            country_code="HK",
                            confidence=0.88,
                        )
                    ]
                )
            raise AssertionError(f"Unexpected schema {schema_cls}")

        monkeypatch.setattr(
            "app.leads.triage_service.run_structured_output",
            _fake_structured_output,
        )
        summary = await linkedin_hiring_posts_triage_flow.fn(
            queries=[],
            include_pending=False,
            retry_failed=True,
            session_factory=factory,
        )
        assert summary["posts_processed"] == 1
        assert summary["leads_created"] == 1

        # Verify failed_posts_count drops to 0 while untouched pending stays 1.
        runs_after = client.get("/api/leads/capture-runs").json()
        assert runs_after["failed_posts_count"] == 0
        assert runs_after["pending_posts_count"] == 1
    finally:
        engine.dispose()


def test_fetch_cdp_json_bypasses_proxy_env(monkeypatch: pytest.MonkeyPatch) -> None:
    import io
    from app.leads import cdp_session

    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:9")
    monkeypatch.setenv("ALL_PROXY", "socks5h://127.0.0.1:9")

    captured_handlers: list[Any] = []

    class _FakeOpener:
        def open(self, _url: str, timeout: float = 1.5):
            assert timeout == 1.5
            return io.BytesIO(b'{"Browser": "Chromium"}')

    def _fake_build_opener(*handlers: Any):
        captured_handlers.extend(handlers)
        return _FakeOpener()

    monkeypatch.setattr(cdp_session, "build_opener", _fake_build_opener)
    payload = cdp_session._fetch_cdp_json("http://127.0.0.1:49222/json/version")
    assert payload == {"Browser": "Chromium"}
    assert len(captured_handlers) == 1
    assert captured_handlers[0].proxies == {}


@pytest.mark.asyncio
async def test_cdp_provider_disconnects_browser_handle_on_exit(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    from unittest.mock import AsyncMock, MagicMock

    profile = str(tmp_path / LINKEDIN_SOCIAL_PROFILE_DIR_NAME)
    registry = LiveBrowserRegistry(storage_path=tmp_path / "registry.json")
    registry.register(
        browser_channel="chromium",
        browser_profile_path=profile,
        blocked_url="https://www.linkedin.com/feed/",
        debug_port=49333,
        status="live",
    )

    browser = SimpleNamespace(contexts=[], close=AsyncMock())
    playwright = MagicMock()
    playwright.__aenter__ = AsyncMock(return_value=playwright)
    playwright.__aexit__ = AsyncMock(return_value=False)
    playwright.chromium.connect_over_cdp = AsyncMock(return_value=browser)
    monkeypatch.setattr("playwright.async_api.async_playwright", lambda: playwright)
    monkeypatch.setattr(
        settings,
        "manual_action_registry_state_path",
        str(tmp_path / "registry.json"),
    )

    provider = LinkedInCdpBrowserPostsProvider(
        profile_path=profile,
        registry=registry,
        cdp_host="127.0.0.1",
    )
    with pytest.raises(LinkedInSocialBrowserUnavailableError) as exc_info:
        await provider.discover_with_stats(["Python HK"])
    assert exc_info.value.reason == "no_browser_context"

    browser.close.assert_awaited_once()


def test_dom_parser_rejects_spoofed_linkedin_hosts_malformed_urls_and_overflow_ages() -> None:
    from app.leads.linkedin_dom_parser import _clean_linkedin_url, _unwrap_linkedin_safety_url

    assert (
        _unwrap_linkedin_safety_url(
            "https://evil-linkedin.com/safety/go?url=https%3A%2F%2Fexample.com"
        )
        == "https://evil-linkedin.com/safety/go?url=https%3A%2F%2Fexample.com"
    )
    assert _unwrap_linkedin_safety_url("https://[bad/safety/go?url=https%3A%2F%2Fx.com") == ""
    assert _clean_linkedin_url("https://[bad/in/alice") is None
    assert (
        _clean_linkedin_url("https://evil-linkedin.com/in/alice?token=1")
        == "https://evil-linkedin.com/in/alice?token=1"
    )
    assert parse_relative_linkedin_timestamp("99999999999d") is None

    post = normalize_dom_card_to_discovered_post(
        {
            "data_urn": "urn:li:activity:728910000111222999",
            "post_url": "https://evil-linkedin.com/posts/spoofed-activity-728910000111222999",
            "text": "We are hiring a Python engineer in Hong Kong!",
            "time_label": "99999999999d",
        },
        surface="home_feed",
    )
    assert post is not None
    assert post.post_url == "https://www.linkedin.com/feed/update/urn:li:activity:728910000111222999/"
    assert post.published_at is None


def test_leads_triage_prefect_dispatch_failure_records_error_message(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from app.workflows.prefect_runtime import PrefectTriggerResult

    engine, factory = _make_sqlite_session_factory()
    try:
        monkeypatch.setattr(settings, "prefect_enabled", True)
        monkeypatch.setattr(
            leads_api,
            "_discovery_provider_status",
            lambda: {
                "configured_providers": ["linkedin_cdp"],
                "default_provider": "linkedin_cdp",
                "providers": {"linkedin_cdp": {"configured": True, "status": "logged_in_ready"}},
                "linkedin_social_browser": {"status": "logged_in_ready"},
            },
        )
        monkeypatch.setattr(
            PrefectOrchestrator,
            "trigger_linkedin_social_capture_flow",
            lambda *_args, **_kwargs: PrefectTriggerResult(
                triggered=False, reason="prefect_api_down"
            ),
        )

        app = FastAPI()
        app.include_router(leads_api.router, prefix="/api")

        def _override_db():
            with factory() as session:
                yield session

        app.dependency_overrides[get_db] = _override_db
        client = TestClient(app)

        resp = client.post(
            "/api/leads/triage",
            json={"provider": "linkedin_cdp", "queries": ["Python HK"]},
        )
        assert resp.status_code == 200
        assert resp.json()["status"] == "not_dispatched"
        with factory() as db:
            from app.models.social_hiring import SocialCaptureRun

            run = db.query(SocialCaptureRun).one()
            assert run.status == "failed"
            assert run.stop_reason == "prefect_api_down"
            assert run.error_message is not None and "prefect_api_down" in run.error_message
    finally:
        engine.dispose()
