"""Wave 16C regression & boundary coverage for lead capture, social DOM/JSON-LD parsing, and dedup."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
import math
from typing import Any, cast
from uuid import UUID

import httpx
import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from app.leads.capture_service import SocialCaptureError, SocialCaptureService, _local_day_start_utc
from app.leads.discovery import (
    ApifyCookielessPostsProvider,
    DiscoveredSocialPost,
    SerperBraveSerpProvider,
    extract_activity_urn,
    is_linkedin_post_blocked,
    parse_linkedin_post_json_ld,
)
from app.leads.linkedin_dom_parser import (
    extract_card_activity_urn,
    is_candidate_hiring_post,
    is_promoted_feed_card,
    normalize_dom_card_to_discovered_post,
    parse_relative_linkedin_timestamp,
)
from app.leads.promotion_service import (
    LeadPromotionError,
    LeadPromotionService,
    _infer_country_code,
    _normalize_override_value,
)
from app.leads.triage_service import (
    ExtractedVacancyOutput,
    HiringPostIntentOutput,
    HiringPostVacanciesOutput,
    SocialHiringTriageService,
    extract_outbound_job_urls,
    is_deterministic_job_seeker_post,
)
from app.database import Base
from app.models.app_runtime_settings import AppRuntimeSettings
from app.models.canonical_employer import CanonicalEmployer, CompanyIndustry
from app.models.company import Company
from app.models.job import Job
from app.models.social_hiring import SOCIAL_HIRING_TABLES, SocialHiringLead, SocialHiringPost
from app.models.source_job_attributes import EmploymentType, JobEmploymentType
from app.sources.linkedin.parsers import (
    LinkedInDetailIdentityError,
    parse_linkedin_detail_html,
    parse_linkedin_search_cards,
)


def _sqlite_session_factory() -> sessionmaker[Session]:
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
        future=True,
    )
    tables = (
        AppRuntimeSettings.__table__,
        CompanyIndustry.__table__,
        CanonicalEmployer.__table__,
        Company.__table__,
        Job.__table__,
        EmploymentType.__table__,
        JobEmploymentType.__table__,
        *SOCIAL_HIRING_TABLES,
    )
    Base.metadata.create_all(engine, tables=tables)
    return sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)


# ---------------------------------------------------------------------------
# 1. DOM Card Parser, Name Dedup & Bilingual Prefilter Edges
# ---------------------------------------------------------------------------


def test_dom_card_accessible_name_dedup_and_url_normalization() -> None:
    # Single-space duplicated accessible names (odd string length) must collapse cleanly.
    post = normalize_dom_card_to_discovered_post(
        {
            "data_urn": "urn:li:activity:729900000000000001",
            "post_url": "https://evil-linkedin.com/posts/fake-activity-729900000000000001",
            "author_name": "Alice Chan Alice Chan",
            "author_headline": "Senior Talent Partner Senior Talent Partner",
            "author_profile_url": "https://www.linkedin.com/safety/go/?url=https%3A%2F%2Fwww.linkedin.com%2Fin%2Falice-chan%2F%3Ftrk%3Dfoo",
            "text": "Hiring Staff Backend Engineer in HK!",
            "links": [
                "https://www.linkedin.com/safety/go/?url=https%3A%2F%2Fhk.jobsdb.com%2Fjob%2F55112233",
                "https://hk.jobsdb.com/job/55112233",
                "https://example.com/company-about",
            ],
            "image_urls": [
                "https://media.licdn.com/dms/image/profile-displayphoto/avatar.jpg",
                "https://media.licdn.com/dms/image/v2/poster-jd.png",
            ],
        },
        surface="home_feed",
    )
    assert post is not None
    assert post.author_name == "Alice Chan"
    assert post.author_headline == "Senior Talent Partner"
    assert post.author_profile_url == "https://www.linkedin.com/in/alice-chan/"
    # Spoofed non-linkedin host falls back to canonical feed update URN permalink.
    assert post.post_url == "https://www.linkedin.com/feed/update/urn:li:activity:729900000000000001/"
    # Duplicate unwrapped outbound job URL appears once, non-job link is not appended to raw_text.
    assert post.raw_text.count("https://hk.jobsdb.com/job/55112233") == 1
    assert "https://example.com/company-about" not in post.raw_text
    assert post.raw_payload["extracted_links"] == [
        "https://hk.jobsdb.com/job/55112233",
        "https://example.com/company-about",
    ]
    assert post.image_urls == ["https://media.licdn.com/dms/image/v2/poster-jd.png"]

    # Mixed degree badge across newline must deduplicate cleanly; short real names stay intact.
    mixed = normalize_dom_card_to_discovered_post(
        {
            "component_key": "expandedTokenXYZFeedType_FLAGSHIP_HOME",
            "author_name": "Ken Chan • 2nd\nKen Chan",
            "author_headline": "Bora Bora",
            "text": "Hiring now",
        },
        surface="home_feed",
    )
    assert mixed is not None
    assert mixed.activity_urn.startswith("urn:li:sdui:")
    assert len(mixed.activity_urn) == len("urn:li:sdui:") + 16
    assert mixed.post_url == "https://www.linkedin.com/feed/"
    assert mixed.author_name == "Ken Chan"
    assert mixed.author_headline == "Bora Bora"

    # Identical component_key with different FeedType suffix yields identical deterministic URN.
    urn_a = extract_card_activity_urn({"component_key": "expandedAbc123FeedType_HOME"})
    urn_b = extract_card_activity_urn({"component_key": "expandedAbc123FeedType_SEARCH"})
    assert urn_a is not None and urn_a == urn_b

    # Card with only avatar images and empty text must drop cleanly.
    dropped = normalize_dom_card_to_discovered_post(
        {
            "data_urn": "urn:li:activity:729900000000000002",
            "text": "   ",
            "image_urls": [
                "https://media.licdn.com/dms/image/company-logo/logo.png",
                "ftp://bad-scheme.example/img.png",
            ],
        },
        surface="home_feed",
    )
    assert dropped is None


def test_dom_timestamps_promoted_and_prefilter_boundaries() -> None:
    naive_ref = datetime(2026, 12, 10, 12, 0, 0)
    assert parse_relative_linkedin_timestamp("剛剛", now=naive_ref) == datetime(
        2026, 12, 10, 12, 0, 0, tzinfo=UTC
    )
    assert parse_relative_linkedin_timestamp("2 個月", now=naive_ref) == datetime(
        2026, 12, 10, 12, 0, 0, tzinfo=UTC
    ) - timedelta(days=60)
    assert parse_relative_linkedin_timestamp("4 週", now=naive_ref) == datetime(
        2026, 12, 10, 12, 0, 0, tzinfo=UTC
    ) - timedelta(weeks=4)
    assert parse_relative_linkedin_timestamp("2026-12-10T09:30:00", now=naive_ref) == datetime(
        2026, 12, 10, 9, 30, 0, tzinfo=UTC
    )
    assert parse_relative_linkedin_timestamp("9999999999 d", now=naive_ref) is None

    assert is_promoted_feed_card({"badge_text": "贊助"}) is True
    assert is_promoted_feed_card({"post_url": "https://www.linkedin.com/ad/12345"}) is True
    assert is_promoted_feed_card({"actor_meta": "Engineering Manager"}) is False

    # Job seeker phrasing overrides hiring cues unless explicit employer hiring phrase appears.
    assert is_deterministic_job_seeker_post("Looking for my next backend role #OpenToWork") == (
        True,
        "deterministic_open_to_work",
    )
    assert is_deterministic_job_seeker_post(
        "I used to be looking for a new role, now we are hiring for our team!"
    ) == (False, None)

    # Watchlist prefilter ignores boolean keywords AND/OR/NOT and quotation marks.
    assert is_candidate_hiring_post(
        "Senior Rust Engineer opening in Hong Kong",
        mode="watchlist_only",
        watchlist_queries=['"Hong Kong" AND Rust'],
    ) == (True, None)
    # Image poster light cue requires text <= 240 chars.
    long_caption = "Check out our latest conference team photos! " + ("x" * 220)
    assert is_candidate_hiring_post(
        long_caption,
        image_urls=["https://media.licdn.com/dms/image/v2/poster.jpg"],
    ) == (False, "no_hiring_signal")


# ---------------------------------------------------------------------------
# 2. Public Discovery URN Dedup, JSON-LD, Block Detection & Provider Edges
# ---------------------------------------------------------------------------


def test_discovery_urn_json_ld_ssrf_and_block_detection() -> None:
    assert (
        extract_activity_urn("https://www.linkedin.com/feed/update/urn%3Ali%3Augcpost%3A700112233/")
        == "urn:li:ugcPost:700112233"
    )
    assert (
        extract_activity_urn("https://www.linkedin.com/posts/acme-SHARE-700998877-xyz")
        == "urn:li:share:700998877"
    )
    assert extract_activity_urn("") is None

    html = """
    <html>
      <head>
        <meta property="og:description" content="Fallback OG desc" />
        <meta property="og:image" content="https://media.licdn.com/dms/image/og-poster.jpg" />
        <script type="application/ld+json">{bad json</script>
        <script type="application/ld+json">
          {
            "@context": "https://schema.org",
            "@graph": [
              {
                "@type": ["CreativeWork", "SocialMediaPosting"],
                "articleBody": "We &amp; team are hiring Backend Dev!",
                "datePublished": "2026-12-18T08:00:00Z",
                "author": [
                  {
                    "name": "Jane &amp; Co",
                    "jobTitle": "Head of Talent",
                    "url": "http://insecure.linkedin.com/in/jane"
                  }
                ],
                "image": [
                  {"contentUrl": "https://localhost/secret.png"},
                  {"src": "https://media.licdn.com/dms/image/valid-1.jpg"},
                  {"url": "https://media.licdn.com/dms/image/valid-1.jpg"}
                ]
              }
            ]
          }
        </script>
      </head>
    </html>
    """
    parsed = parse_linkedin_post_json_ld(html, fallback_url="https://www.linkedin.com/posts/1")
    assert parsed["raw_text"] == "We & team are hiring Backend Dev!"
    assert parsed["author_name"] == "Jane & Co"
    assert parsed["author_headline"] == "Head of Talent"
    assert parsed["author_profile_url"] is None
    assert parsed["image_urls"] == ["https://media.licdn.com/dms/image/valid-1.jpg"]
    assert parsed["published_at"] == datetime(2026, 12, 18, 8, 0, 0, tzinfo=UTC)

    # Valid SocialMediaPosting JSON-LD suppresses false-positive authwall text marker inside body.
    assert is_linkedin_post_blocked(200, "https://www.linkedin.com/posts/1", html + "authwall") == (
        False,
        None,
    )
    assert is_linkedin_post_blocked(999, "https://www.linkedin.com/posts/1", html) == (
        True,
        "http_999",
    )


@pytest.mark.asyncio
async def test_serper_and_apify_providers_dedup_cross_query_and_respect_client_ownership() -> None:
    serp_requests: list[dict[str, Any]] = []

    def _serp_handler(request: httpx.Request) -> httpx.Response:
        body = request.read().decode("utf-8")
        serp_requests.append({"url": str(request.url), "body": body})
        if '"Python"' in body:
            return httpx.Response(
                200,
                json={
                    "organic": [
                        {
                            "link": "https://www.linkedin.com/posts/acme-activity-7111111111-abcd",
                            "snippet": "Hiring Python Engineer",
                            "date": "2026-12-18T10:00:00Z",
                        }
                    ]
                },
            )
        return httpx.Response(
            200,
            json={
                "organic": [
                    {
                        # Same activity URN percent-encoded in second query: must deduplicate!
                        "link": "https://www.linkedin.com/feed/update/urn%3Ali%3Aactivity%3A7111111111/",
                        "snippet": "Duplicate hit",
                    },
                    {
                        "link": "https://www.linkedin.com/in/no-urn-profile",
                        "snippet": "Profile without post URN",
                    },
                ]
            },
        )

    serp_client = httpx.AsyncClient(transport=httpx.MockTransport(_serp_handler))
    provider = SerperBraveSerpProvider(
        provider="serper",
        serper_api_key="test-key",
        serp_client=serp_client,
        hydrate_public_posts=False,
    )
    try:
        posts = await provider.discover(["site:linkedin.com/posts Python", "FastAPI", "   "])
        assert len(posts) == 1
        assert posts[0].activity_urn == "urn:li:activity:7111111111"
        assert posts[0].raw_payload["hydration_mode"] == "serp_snippet_fallback"
        # Injected client must stay open.
        assert serp_client.is_closed is False
        assert len(serp_requests) == 2
    finally:
        await serp_client.aclose()

    def _apify_handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json=[
                "ignored-non-dict",
                {
                    "activityUrn": "urn:li:ugcPost:8222222222",
                    "url": "https://www.linkedin.com/feed/update/urn:li:ugcPost:8222222222/",
                    "authorName": "Recruiter One",
                    "authorProfileUrl": "http://127.0.0.1/ssrf",
                    "commentary": "Hiring Go Engineer",
                },
                {
                    # Duplicate via postUrl slug in same batch
                    "postUrl": "https://www.linkedin.com/posts/x-ugcPost-8222222222-aa",
                    "text": "Duplicate post",
                },
            ],
        )

    apify_client = httpx.AsyncClient(transport=httpx.MockTransport(_apify_handler))
    apify = ApifyCookielessPostsProvider(api_token="apify-tok", http_client=apify_client)
    try:
        apify_posts = await apify.discover(["Go"])
        assert len(apify_posts) == 1
        assert apify_posts[0].activity_urn == "urn:li:ugcPost:8222222222"
        assert apify_posts[0].author_name == "Recruiter One"
        assert apify_posts[0].author_profile_url is None
    finally:
        await apify_client.aclose()


# ---------------------------------------------------------------------------
# 3. Triage Outbound Dedup, Batch Post Ingest & Role-Index Idempotency
# ---------------------------------------------------------------------------


def test_triage_ingest_dedup_outbound_urls_and_role_index_idempotency() -> None:
    urls = extract_outbound_job_urls(
        "Apply at https://hk.jobsdb.com/hk/en/job/123456?utm=1, "
        "https://hk.jobsdb.com/job/123456). "
        "Or https://www.jobstreet.com.sg/en/job/778899! "
        "Or https://www.linkedin.com/jobs/view/staff-eng-99001122/."
    )
    assert urls == [
        {
            "source_site": "jobsdb",
            "source_job_id": "123456",
            "url": "https://hk.jobsdb.com/hk/en/job/123456?utm=1",
        },
        {
            "source_site": "jobstreet_sg",
            "source_job_id": "778899",
            "url": "https://www.jobstreet.com.sg/en/job/778899",
        },
        {
            "source_site": "linkedin",
            "source_job_id": "99001122",
            "url": "https://www.linkedin.com/jobs/view/staff-eng-99001122/",
        },
    ]

    SessionLocal = _sqlite_session_factory()
    with SessionLocal() as db:
        triage = SocialHiringTriageService(db)
        batch1 = triage.ingest_discovered_posts(
            [
                DiscoveredSocialPost(
                    activity_urn="",
                    provider="serper",
                    post_url="https://www.linkedin.com/feed/",
                    raw_text="Missing URN ignored",
                ),
                DiscoveredSocialPost(
                    activity_urn="urn:li:activity:9001",
                    provider="serper",
                    post_url="https://www.linkedin.com/feed/update/urn:li:activity:9001/",
                    raw_text="First text https://hk.jobsdb.com/job/445566.",
                ),
                DiscoveredSocialPost(
                    activity_urn="urn:li:activity:9001",
                    provider="serper",
                    post_url="https://www.linkedin.com/feed/update/urn:li:activity:9001/",
                    raw_text="Duplicate text within batch",
                ),
            ]
        )
        assert len(batch1) == 1
        assert batch1[0].raw_text is not None
        assert batch1[0].raw_text.startswith("First text")
        assert batch1[0].outbound_job_urls == [
            {
                "source_site": "jobsdb",
                "source_job_id": "445566",
                "url": "https://hk.jobsdb.com/job/445566",
            }
        ]

        # Second ingest of same URN returns empty (ON CONFLICT DO NOTHING deduplication).
        batch2 = triage.ingest_discovered_posts(
            [
                DiscoveredSocialPost(
                    activity_urn="urn:li:activity:9001",
                    provider="serper",
                    post_url="https://www.linkedin.com/feed/update/urn:li:activity:9001/",
                    raw_text="Already in DB",
                ),
                DiscoveredSocialPost(
                    activity_urn="urn:li:activity:9002",
                    provider="serper",
                    post_url="https://www.linkedin.com/feed/update/urn:li:activity:9002/",
                    raw_text="Second post hiring Python engineer",
                ),
            ]
        )
        assert [p.activity_urn for p in batch2] == ["urn:li:activity:9002"]

        # _persist_vacancies skips already-present role_index & normalizes country_code length != 2.
        raw_post_id = batch2[0].id
        post_id = cast(UUID, raw_post_id)
        assert post_id is not None
        existing_lead = SocialHiringLead(
            post_id=raw_post_id,
            role_index=0,
            title="Existing Lead",
            confidence=cast(Any, 0.6),
            status="pending_review",
        )
        db.add(existing_lead)
        db.commit()

        result = triage._persist_vacancies(
            post_id,
            HiringPostVacanciesOutput(
                vacancies=[
                    ExtractedVacancyOutput(title="Role 0 Duplicate", confidence=0.5),
                    ExtractedVacancyOutput(
                        title="Senior ML Engineer",
                        company_name="Acme HK",
                        country_code="HKG",
                        confidence=0.7,
                    ),
                ],
                application_cta="DM me on LinkedIn",
            ),
            HiringPostIntentOutput(is_hiring_post=True, confidence=0.9, reason="hiring"),
            [],
        )
        assert result["leads_created"] == 1
        persisted_post = db.get(SocialHiringPost, post_id)
        assert persisted_post is not None and persisted_post.triage_status == "extracted"
        created_lead = db.get(SocialHiringLead, UUID(str(result["lead_ids"][0])))
        assert created_lead is not None
        leads = db.query(SocialHiringLead).filter(SocialHiringLead.post_id == post_id).all()
        assert len(leads) == 2
        new_lead = next(item for item in leads if item.role_index == 1)
        assert new_lead.country_code is None
        assert new_lead.application_cta == "DM me on LinkedIn"


# ---------------------------------------------------------------------------
# 4. SocialCaptureService Bool/Finite Guards & Zero Home Feed Budget Edge
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_capture_service_validation_guards_and_zero_home_feed_preservation() -> None:
    assert _local_day_start_utc("Invalid/Timezone", datetime(2026, 12, 18, 20, 0, 0, tzinfo=UTC)) == datetime(
        2026, 12, 18, 16, 0, 0, tzinfo=UTC
    )

    SessionLocal = _sqlite_session_factory()
    with SessionLocal() as db:
        svc = SocialCaptureService(db)

        for bad_patch in (
            {"max_queries_per_run": True},
            {"max_home_feed_posts": False},
            {"max_posts_per_query": 5.5},
            {"max_new_posts_per_run": "not-an-int"},
            {"scroll_delay_min_s": True},
            {"scroll_delay_min_s": math.nan},
            {"query_delay_min_s": math.inf},
            {"query_delay_max_s": "bad-float"},
        ):
            with pytest.raises(SocialCaptureError) as exc_info:
                svc.update_config(bad_patch, sync_prefect=False)
            assert exc_info.value.status_code == 422

        # Allow max_home_feed_posts=0 with include_home_feed=True when queries are present.
        cfg, _ = svc.update_config(
            {
                "queries": ["  Python   HK ", "python hk", "Go   SG"],
                "include_home_feed": True,
                "max_home_feed_posts": 0,
            },
            sync_prefect=False,
        )
        assert cfg.queries == ["Python HK", "Go SG"]
        assert cfg.max_home_feed_posts == 0

        run = svc._reserve_capture(cfg, "manual", {})
        run_id = cast(UUID, run.id)
        assert run_id is not None
        assert run.config_snapshot is not None
        assert run.config_snapshot["max_home_feed_posts"] == 0

        # _execute_claimed_capture must NOT coerce max_home_feed_posts=0 into 30!
        captured_limits: list[int] = []

        class _CaptureLimitProvider:
            def __init__(self, **kwargs: Any) -> None:
                captured_limits.append(int(kwargs["max_home_feed_posts"]))

            async def discover_with_stats(self, _queries: Any, **_kw: Any) -> tuple[list[Any], Any]:
                from app.leads.cdp_provider import CaptureExecutionStats

                return [], CaptureExecutionStats(queries_executed=2)

        monkeypatch_provider = _CaptureLimitProvider
        import app.leads.capture_service as capture_mod

        original_cls = capture_mod.LinkedInCdpBrowserPostsProvider
        cast(Any, capture_mod).LinkedInCdpBrowserPostsProvider = monkeypatch_provider
        try:
            outcome = await svc.execute_capture_run(run_id)
        finally:
            cast(Any, capture_mod).LinkedInCdpBrowserPostsProvider = original_cls

        assert outcome["status"] == "completed"
        assert captured_limits == [0]


# ---------------------------------------------------------------------------
# 5. LeadPromotionService Override Guards & LinkedIn Guest Parser Boundaries
# ---------------------------------------------------------------------------


def test_promotion_override_bool_float_guards_and_country_inference(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        "app.leads.promotion_service.sync_job_id_best_effort",
        lambda _db, _job_id: True,
    )
    for field_name in (
        "salary_min",
        "salary_max",
        "experience_min_years",
        "experience_max_years",
    ):
        for bad_val in (True, False, 5.5, math.nan, math.inf, "abc"):
            with pytest.raises(LeadPromotionError) as exc_info:
                _normalize_override_value(field_name, bad_val)
            assert exc_info.value.code == "INVALID_INTEGER"
            assert exc_info.value.status_code == 422

    assert _normalize_override_value("salary_min", 60000) == 60000
    assert _normalize_override_value("salary_min", 60000.0) == 60000
    assert _infer_country_code(None, "Marina Bay, Singapore") == "SG"
    assert _infer_country_code(None, "Quarry Bay, Kowloon") == "HK"
    assert _infer_country_code("gb", "Hong Kong") == "GB"

    SessionLocal = _sqlite_session_factory()
    with SessionLocal() as db:
        post = SocialHiringPost(
            activity_urn="urn:li:activity:7777777",
            provider="serper",
            post_url="https://www.linkedin.com/feed/update/urn:li:activity:7777777/",
            raw_text="Hiring Lead Engineer",
            triage_status="extracted",
        )
        db.add(post)
        db.flush()
        lead = SocialHiringLead(
            post_id=post.id,
            role_index=0,
            title="Lead Engineer",
            company_name="EdgeTech HK",
            confidence=cast(Any, 0.95),
            status="pending_review",
        )
        db.add(lead)
        db.commit()

        lead_id = cast(UUID, lead.id)
        assert lead_id is not None
        svc = LeadPromotionService(db)
        first = svc.promote(lead_id, overrides={"salary_min": 70000})
        second = svc.promote(lead_id)
        assert first.already_promoted is False
        assert second.already_promoted is True
        assert second.job.id == first.job.id


def test_linkedin_guest_search_dedup_and_detail_identity_guards() -> None:
    search_html = """
    <ul>
      <li>
        <div class="base-card" data-entity-urn="urn:li:jobPosting:41000001">
          <a class="base-card__full-link" href="https://www.linkedin.com/jobs/view/backend-dev-41000001?trk=1">Backend Dev</a>
          <h3 class="base-search-card__title">Senior Backend Engineer</h3>
          <h4 class="base-search-card__subtitle"><a href="/company/acme-%26-co/">Acme &amp; Co</a></h4>
          <span class="job-search-card__location">Singapore</span>
          <span class="job-search-card__workplace-type">On-site</span>
          <time datetime="2026-12-18">2 hours ago</time>
        </div>
      </li>
      <li>
        <div class="base-card">
          <a class="base-card__full-link" href="https://www.linkedin.com/jobs/view/dup-41000001">Duplicate Card</a>
          <h3 class="base-search-card__title">Duplicate Should Drop</h3>
        </div>
      </li>
    </ul>
    """
    cards = parse_linkedin_search_cards(search_html, country_code="HK")
    assert len(cards) == 1
    assert cards[0]["source_job_id"] == "41000001"
    assert cards[0]["company_slug"] == "acme-&-co"
    assert cards[0]["workplace_type"] == "On-site"
    assert cards[0]["country_code"] == "HK"

    # Mismatched canonical link or data-entity-urn must raise LinkedInDetailIdentityError.
    with pytest.raises(LinkedInDetailIdentityError):
        parse_linkedin_detail_html(
            '<div class="top-card-layout" data-entity-urn="urn:li:jobPosting:999999"></div>',
            source_job_id="linkedin:41000001",
        )
    with pytest.raises(LinkedInDetailIdentityError):
        parse_linkedin_detail_html(
            '<head><link rel="canonical" href="https://www.linkedin.com/jobs/view/other-999999" /></head>',
            source_job_id="41000001",
        )

    detail_html = """
    <html>
      <head>
        <link rel="canonical" href="https://www.linkedin.com/jobs/view/staff-ml-41000002" />
        <script type="application/ld+json">{bad json</script>
        <script type="application/ld+json">
          {
            "@graph": [
              {
                "@type": ["Thing", "JobPosting"],
                "title": "Staff ML Engineer",
                "hiringOrganization": {"name": "Beta AI", "sameAs": "https://www.linkedin.com/company/beta-ai/"},
                "datePosted": "2026-12-17",
                "description": "<p>Build <b>ML</b> systems.</p>",
                "employmentType": ["FULL_TIME", "CONTRACT"],
                "jobLocationType": "TELECOMMUTE"
              }
            ]
          }
        </script>
      </head>
      <body>
        <span class="topcard__flavor--bullet">Central, Hong Kong</span>
        <ul>
          <li class="description__job-criteria-item">
            <h3 class="description__job-criteria-subheader">Job Function</h3>
            <span class="description__job-criteria-text">Engineering, Data Science, and Engineering</span>
          </li>
        </ul>
      </body>
    </html>
    """
    detail = parse_linkedin_detail_html(
        detail_html,
        source_job_id="linkedin:41000002",
        country_code="HK",
        response_url="https://www.linkedin.com/jobs-guest/jobs/api/jobPosting/41000002/",
    )
    assert detail["title"] == "Staff ML Engineer"
    assert detail["company_name"] == "Beta AI"
    assert detail["company_slug"] == "beta-ai"
    assert detail["description"] == "Build ML systems."
    assert detail["employment_type"] == "Full-Time, Contract"
    assert detail["workplace_type"] == "Remote"
    assert detail["job_functions"] == ["Engineering", "Data Science"]
