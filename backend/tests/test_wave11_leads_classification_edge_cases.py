"""Wave 11E unit tests for leads SSRF/DOM/promotion and source classification edge cases."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from typing import Any, cast
from urllib.parse import parse_qs, urlsplit
from uuid import UUID, uuid4

import pytest
from sqlalchemy import create_engine, event
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from app.database import Base
from app.leads.discovery import (
    ApifyCookielessPostsProvider,
    SerperBraveSerpProvider,
    build_post_discovery_provider,
    parse_linkedin_post_json_ld,
    validate_linkedin_post_url,
    validate_public_https_url,
)
from app.leads.linkedin_dom_parser import (
    build_linkedin_content_search_url,
    detect_authenticated_block_or_auth_loss,
    extract_card_activity_urn,
    filter_post_content_image_urls,
    is_candidate_hiring_post,
    is_promoted_feed_card,
    normalize_dom_card_to_discovered_post,
    parse_relative_linkedin_timestamp,
)
from app.leads.promotion_service import (
    LeadPromotionError,
    LeadPromotionService,
    _infer_country_code,
)
from app.leads.triage_service import (
    extract_outbound_job_urls,
    is_deterministic_job_seeker_post,
)
from app.models.canonical_employer import CanonicalEmployer, CompanyIndustry
from app.models.company import Company
from app.models.job import Job
from app.models.social_hiring import (
    SOCIAL_HIRING_TABLES,
    SocialHiringLead,
    SocialHiringPost,
)
from app.models.source_job_attributes import (
    EmploymentType,
    JobEmploymentType,
)
from app.source_classifications.domain import (
    CatalogNodeSnapshot,
    CatalogScopeCapabilities,
    CatalogValidationError,
    DiscoveredCatalog,
    SourceQueryTarget,
    expand_catalog_scope,
    payload_fingerprint,
    validate_catalog,
    validate_compiled_catalog,
    validate_executable_catalog,
)


@compiles(PG_UUID, "sqlite")
def _compile_pg_uuid_for_sqlite(_type: Any, _compiler: Any, **_kwargs: Any) -> str:
    return "CHAR(32)"


def _make_node(
    node_key: str,
    *,
    source_site: str = "offertoday",
    classification_id: str | None = "offertoday:100",
    native_id: int | str = 100,
    native_label: str = "Engineering",
    parent_node_key: str | None = None,
    native_path: tuple[str, ...] = ("Engineering",),
    depth: int = 0,
    selectable: bool = True,
    supports_exact: bool = True,
    supports_subtree: bool = True,
    queryable: bool = True,
    alias_of_node_key: str | None = None,
    query_semantics_hash: str | None = None,
) -> CatalogNodeSnapshot:
    effective_hash = query_semantics_hash
    if effective_hash is None and queryable and classification_id is not None:
        effective_hash = SourceQueryTarget(
            adapter=source_site,
            classification_id=classification_id,
            payload={"native_id": native_id},
        ).fingerprint
    return CatalogNodeSnapshot(
        node_key=node_key,
        source_site=source_site,
        classification_id=classification_id,
        native_id=native_id,
        native_label=native_label,
        parent_node_key=parent_node_key,
        native_path=native_path,
        depth=depth,
        selectable=selectable,
        supports_exact=supports_exact,
        supports_subtree=supports_subtree,
        queryable=queryable,
        alias_of_node_key=alias_of_node_key,
        query_semantics_hash=effective_hash,
    )


def _valid_tree_catalog() -> DiscoveredCatalog:
    root = _make_node(
        "root-eng",
        classification_id="offertoday:100",
        native_id=100,
        native_label="Engineering",
        native_path=("Engineering",),
        depth=0,
    )
    child_backend = _make_node(
        "child-be",
        classification_id="offertoday:101",
        native_id=101,
        native_label="Backend",
        parent_node_key="root-eng",
        native_path=("Engineering", "Backend"),
        depth=1,
        supports_subtree=False,
    )
    non_queryable_parent = _make_node(
        "root-other",
        classification_id="offertoday:200",
        native_id=200,
        native_label="Other",
        native_path=("Other",),
        depth=0,
        supports_exact=False,
        supports_subtree=True,
        queryable=False,
        query_semantics_hash=None,
    )
    child_qa = _make_node(
        "child-qa",
        classification_id="offertoday:201",
        native_id=201,
        native_label="QA",
        parent_node_key="root-other",
        native_path=("Other", "QA"),
        depth=1,
    )
    return DiscoveredCatalog(
        source_site="offertoday",
        nodes=(root, child_backend, non_queryable_parent, child_qa),
        capabilities=CatalogScopeCapabilities(
            supports_all_scope=True,
            all_scope_root_node_keys=("root-eng", "root-other"),
        ),
        source_payload={"fixture": True},
        provenance={},
    )


class _StubCompiler:
    def __init__(
        self,
        *,
        source_site: str = "offertoday",
        targets_by_node_key: dict[str, tuple[SourceQueryTarget, ...]] | None = None,
    ) -> None:
        self.source_site = source_site
        self._targets_by_node_key = targets_by_node_key or {}

    def compile(self, node: CatalogNodeSnapshot) -> tuple[SourceQueryTarget, ...]:
        if node.node_key in self._targets_by_node_key:
            return self._targets_by_node_key[node.node_key]
        assert node.classification_id is not None
        return (
            SourceQueryTarget(
                adapter=self.source_site,
                classification_id=node.classification_id,
                payload={"native_id": node.native_id},
            ),
        )


def test_validate_catalog_rejects_structural_and_capability_invariants() -> None:
    valid_root = _make_node("root-eng")
    caps = CatalogScopeCapabilities(supports_all_scope=True, all_scope_root_node_keys=("root-eng",))

    def _expect_error(
        catalog: DiscoveredCatalog,
        expected_code: str,
    ) -> None:
        with pytest.raises(CatalogValidationError) as exc_info:
            validate_catalog(catalog)
        assert exc_info.value.code == expected_code

    _expect_error(
        DiscoveredCatalog("unknown-board", (valid_root,), caps, {}, {}),
        "CATALOG_SOURCE_UNSUPPORTED",
    )
    _expect_error(
        DiscoveredCatalog("offertoday", (valid_root, valid_root), caps, {}, {}),
        "CATALOG_NODE_KEY_DUPLICATE",
    )
    _expect_error(
        DiscoveredCatalog(
            "offertoday",
            (_make_node("root-eng", source_site="jobsdb"),),
            caps,
            {},
            {},
        ),
        "CATALOG_NODE_SOURCE_MISMATCH",
    )
    _expect_error(
        DiscoveredCatalog(
            "offertoday",
            (
                valid_root,
                _make_node(
                    "root-dup-cid",
                    native_id=102,
                    native_label="Dup",
                    native_path=("Dup",),
                ),
            ),
            caps,
            {},
            {},
        ),
        "CATALOG_CLASSIFICATION_DUPLICATE",
    )
    _expect_error(
        DiscoveredCatalog(
            "offertoday",
            (_make_node("bad-depth", depth=1, native_path=("Engineering",)),),
            caps,
            {},
            {},
        ),
        "CATALOG_PATH_DEPTH_INVALID",
    )
    _expect_error(
        DiscoveredCatalog(
            "offertoday",
            (_make_node("bad-label", native_label="Mismatch", native_path=("Engineering",)),),
            caps,
            {},
            {},
        ),
        "CATALOG_PATH_LABEL_INVALID",
    )
    _expect_error(
        DiscoveredCatalog(
            "offertoday",
            (
                _make_node(
                    "bad-root-depth",
                    parent_node_key=None,
                    depth=1,
                    native_path=("A", "Engineering"),
                ),
            ),
            caps,
            {},
            {},
        ),
        "CATALOG_ROOT_DEPTH_INVALID",
    )
    _expect_error(
        DiscoveredCatalog(
            "offertoday",
            (
                _make_node(
                    "orphan",
                    parent_node_key="missing-parent",
                    depth=1,
                    native_path=("Missing", "Engineering"),
                ),
            ),
            caps,
            {},
            {},
        ),
        "CATALOG_PARENT_UNKNOWN",
    )
    _expect_error(
        DiscoveredCatalog(
            "offertoday",
            (
                valid_root,
                _make_node(
                    "bad-parent-path",
                    classification_id="offertoday:101",
                    parent_node_key="root-eng",
                    depth=1,
                    native_path=("OtherRoot", "Backend"),
                    native_label="Backend",
                ),
            ),
            caps,
            {},
            {},
        ),
        "CATALOG_PARENT_PATH_INVALID",
    )
    _expect_error(
        DiscoveredCatalog(
            "offertoday",
            (
                valid_root,
                _make_node(
                    "self-alias",
                    classification_id=None,
                    selectable=False,
                    supports_exact=False,
                    supports_subtree=False,
                    queryable=False,
                    query_semantics_hash=None,
                    alias_of_node_key="self-alias",
                    native_label="Alias",
                    native_path=("Alias",),
                ),
            ),
            caps,
            {},
            {},
        ),
        "CATALOG_ALIAS_TARGET_INVALID",
    )
    _expect_error(
        DiscoveredCatalog(
            "offertoday",
            (
                valid_root,
                _make_node(
                    "exec-alias",
                    classification_id=None,
                    selectable=False,
                    supports_exact=True,
                    supports_subtree=False,
                    queryable=False,
                    query_semantics_hash=None,
                    alias_of_node_key="root-eng",
                    native_label="ExecAlias",
                    native_path=("ExecAlias",),
                ),
            ),
            caps,
            {},
            {},
        ),
        "CATALOG_ALIAS_EXECUTABLE",
    )
    _expect_error(
        DiscoveredCatalog(
            "offertoday",
            (
                _make_node(
                    "bad-sel",
                    classification_id=None,
                    selectable=True,
                    queryable=False,
                    supports_exact=False,
                    supports_subtree=False,
                    query_semantics_hash=None,
                ),
            ),
            caps,
            {},
            {},
        ),
        "CATALOG_SELECTABILITY_INVALID",
    )
    _expect_error(
        DiscoveredCatalog(
            "offertoday",
            (_make_node("missing-hash", queryable=True, query_semantics_hash=""),),
            caps,
            {},
            {},
        ),
        "CATALOG_QUERY_SEMANTICS_MISSING",
    )
    _expect_error(
        DiscoveredCatalog(
            "offertoday",
            (_make_node("query-no-exact", queryable=True, supports_exact=False),),
            caps,
            {},
            {},
        ),
        "CATALOG_CAPABILITY_INVALID",
    )
    _expect_error(
        DiscoveredCatalog(
            "offertoday",
            (valid_root,),
            CatalogScopeCapabilities(supports_all_scope=True, all_scope_root_node_keys=()),
            {},
            {},
        ),
        "CATALOG_ALL_ROOTS_MISSING",
    )
    child_only = _make_node(
        "child-root",
        classification_id="offertoday:101",
        parent_node_key="root-eng",
        depth=1,
        native_label="Child",
        native_path=("Engineering", "Child"),
    )
    _expect_error(
        DiscoveredCatalog(
            "offertoday",
            (valid_root, child_only),
            CatalogScopeCapabilities(
                supports_all_scope=True, all_scope_root_node_keys=("child-root",)
            ),
            {},
            {},
        ),
        "CATALOG_ALL_ROOT_INVALID",
    )


def test_validate_compiled_and_executable_catalog_aggregate_all_node_failures() -> None:
    n1 = _make_node(
        "n-missing",
        classification_id="offertoday:300",
        native_id=300,
        native_label="Missing",
        native_path=("Missing",),
    )
    n2 = _make_node(
        "n-mismatch-cid",
        classification_id="offertoday:100",
        native_id=100,
        native_label="MismatchCID",
        native_path=("MismatchCID",),
    )
    shared_payload_target = SourceQueryTarget(
        adapter="offertoday",
        classification_id="offertoday:200",
        payload={"same": True},
    )
    n3 = _make_node(
        "n-dup-targets",
        classification_id="offertoday:200",
        native_id=200,
        native_label="DupTargets",
        native_path=("DupTargets",),
        query_semantics_hash=shared_payload_target.fingerprint,
    )
    n5 = _make_node(
        "n-bad-sem",
        classification_id="offertoday:400",
        native_id=400,
        native_label="BadSem",
        native_path=("BadSem",),
        query_semantics_hash="stale-hash",
    )
    catalog = DiscoveredCatalog(
        source_site="offertoday",
        nodes=(n1, n2, n3, n5),
        capabilities=CatalogScopeCapabilities(
            supports_all_scope=True,
            all_scope_root_node_keys=("n-missing",),
        ),
        source_payload={},
        provenance={},
    )

    with pytest.raises(CatalogValidationError) as mismatch_exc:
        validate_compiled_catalog(catalog, _StubCompiler(source_site="jobsdb"))
    assert mismatch_exc.value.code == "CATALOG_ADAPTER_SOURCE_MISMATCH"

    compiler = _StubCompiler(
        targets_by_node_key={
            "n-missing": (),
            "n-mismatch-cid": (
                SourceQueryTarget("offertoday", "offertoday:999", {"native_id": 100}),
            ),
            "n-dup-targets": (shared_payload_target, shared_payload_target),
        }
    )
    # Multi-target node whose semantics hash must hash payload_fingerprint([...])
    multi_a = SourceQueryTarget("offertoday", "offertoday:500", {"part": 1})
    multi_b = SourceQueryTarget("offertoday", "offertoday:500", {"part": 2})
    multi_node = _make_node(
        "n-multi",
        classification_id="offertoday:500",
        native_id=500,
        native_label="Multi",
        native_path=("Multi",),
        query_semantics_hash=payload_fingerprint([multi_a.to_payload(), multi_b.to_payload()]),
    )
    valid_multi_catalog = DiscoveredCatalog(
        source_site="offertoday",
        nodes=(multi_node,),
        capabilities=CatalogScopeCapabilities(False, ()),
        source_payload={},
        provenance={},
    )
    compiled_report = validate_compiled_catalog(
        valid_multi_catalog,
        _StubCompiler(targets_by_node_key={"n-multi": (multi_a, multi_b)}),
    )
    assert compiled_report.target_count == 2

    with pytest.raises(CatalogValidationError) as exec_exc:
        validate_executable_catalog(catalog, compiler)
    assert exec_exc.value.code == "CATALOG_NOT_EXECUTABLE"
    issue_codes = {issue.classification_id: issue.code for issue in exec_exc.value.issues}
    assert issue_codes["offertoday:100"] == "CATALOG_QUERY_TARGET_CLASSIFICATION_MISMATCH"
    assert issue_codes["offertoday:200"] == "CATALOG_QUERY_TARGET_DUPLICATE"
    assert issue_codes["offertoday:300"] == "CATALOG_QUERY_TARGET_MISSING"
    assert issue_codes["offertoday:400"] == "CATALOG_QUERY_SEMANTICS_MISMATCH"


def test_expand_catalog_scope_guards_capabilities_unknown_ids_and_overlap_dedup() -> None:
    catalog = _valid_tree_catalog()

    # Exact mode deduplicates repeated IDs while rejecting non-queryable node
    exact = expand_catalog_scope(
        catalog,
        mode="exact",
        classification_ids=("offertoday:101", "offertoday:101"),
    )
    assert [n.classification_id for n in exact] == ["offertoday:101"]

    with pytest.raises(CatalogValidationError) as not_exact:
        expand_catalog_scope(catalog, mode="exact", classification_ids=("offertoday:200",))
    assert not_exact.value.code == "SOURCE_CLASSIFICATION_NOT_EXECUTABLE"

    with pytest.raises(CatalogValidationError) as not_subtree:
        expand_catalog_scope(catalog, mode="subtree", classification_ids=("offertoday:101",))
    assert not_subtree.value.code == "SOURCE_CLASSIFICATION_NOT_EXECUTABLE"

    # Overlapping subtree + descendant parent (root-other subtree + child-qa ancestor already covered)
    subtree_dedup = expand_catalog_scope(
        catalog,
        mode="subtree",
        classification_ids=("offertoday:100", "offertoday:200", "offertoday:201"),
    )
    assert [n.classification_id for n in subtree_dedup] == [
        "offertoday:100",
        "offertoday:101",
        "offertoday:201",
    ]

    with pytest.raises(CatalogValidationError) as empty_ids:
        expand_catalog_scope(catalog, mode="exact", classification_ids=())
    assert empty_ids.value.code == "SOURCE_CLASSIFICATION_UNKNOWN"

    with pytest.raises(CatalogValidationError) as unknown_id:
        expand_catalog_scope(catalog, mode="subtree", classification_ids=("offertoday:999",))
    assert unknown_id.value.code == "SOURCE_CLASSIFICATION_UNKNOWN"

    no_all_catalog = DiscoveredCatalog(
        source_site=catalog.source_site,
        nodes=catalog.nodes,
        capabilities=CatalogScopeCapabilities(supports_all_scope=False, all_scope_root_node_keys=()),
        source_payload={},
        provenance={},
    )
    with pytest.raises(CatalogValidationError) as no_all_exc:
        expand_catalog_scope(no_all_catalog, mode="all")
    assert no_all_exc.value.code == "SOURCE_CLASSIFICATION_NOT_EXECUTABLE"


@pytest.mark.parametrize(
    ("bad_url", "reason_substring"),
    [
        (None, "must be a string"),
        ("   ", "must not be empty"),
        ("https://www.linkedin.com/posts/abc\\def", "backslashes"),
        ("http://www.linkedin.com/posts/abc", "https scheme"),
        ("https:///posts/abc", "include a host"),
        ("https://user:pass@www.linkedin.com/posts/abc", "userinfo"),
        ("https://www.linkedin.com:8443/posts/abc", "non-443 port"),
        ("https://[::1]/posts/abc", "IP literal"),
        ("https://127.0.0.1/posts/abc", "IP literal"),
        ("https://localhost/posts/abc", "hostname characters"),
        ("https://metadata.internal/posts/abc", "internal hostname"),
        ("https://bad..example.com/posts/abc", "invalid hostname"),
    ],
)
def test_validate_public_https_url_rejects_ssrf_and_malformed_edge_cases(
    bad_url: str | None,
    reason_substring: str,
) -> None:
    with pytest.raises(ValueError, match=reason_substring):
        validate_public_https_url(bad_url, label="URL")


def test_validate_linkedin_post_url_handles_port_443_trailing_dot_and_foreign_host() -> None:
    valid = validate_linkedin_post_url("  https://www.linkedin.com.:443/feed/update/urn:li:activity:1/  ")
    assert valid == "https://www.linkedin.com.:443/feed/update/urn:li:activity:1/"

    with pytest.raises(ValueError, match="linkedin.com"):
        validate_linkedin_post_url("https://evil-linkedin.com/feed/update/urn:li:activity:1/")


def test_parse_linkedin_post_json_ld_handles_malformed_blocks_ssrf_and_og_fallback() -> None:
    html = """
    <html>
      <head>
        <meta property="og:description" content="Fallback OG description &amp; text" />
        <meta property="og:image" content="http://127.0.0.1/private.png" />
      </head>
      <body>
        <script type="application/ld+json">{bad json</script>
        <script type="application/ld+json">
          {
            "@graph": [
              {"@type": "BreadcrumbList", "itemListElement": []},
              {
                "@type": ["SocialMediaPosting", "Article"],
                "articleBody": "Hiring Senior Backend Engineer &amp; Architect",
                "mainEntityOfPage": {"@id": "https://attacker.example/phish"},
                "author": [
                  {
                    "name": "Alice &amp; Bob",
                    "jobTitle": "Talent Lead",
                    "url": "http://169.254.169.254/latest/meta-data"
                  }
                ],
                "image": [
                  "http://localhost/secret.png",
                  {"url": "https://media.licdn.com/dms/image/poster.jpg"}
                ],
                "datePublished": "2026-12-10T09:00:00Z"
              }
            ]
          }
        </script>
      </body>
    </html>
    """
    parsed = parse_linkedin_post_json_ld(
        html, fallback_url="https://www.linkedin.com/feed/update/urn:li:activity:777/"
    )
    assert parsed["post_url"] == "https://www.linkedin.com/feed/update/urn:li:activity:777/"
    assert parsed["author_name"] == "Alice & Bob"
    assert parsed["author_headline"] == "Talent Lead"
    assert parsed["author_profile_url"] is None
    assert parsed["raw_text"] == "Hiring Senior Backend Engineer & Architect"
    assert parsed["image_urls"] == ["https://media.licdn.com/dms/image/poster.jpg"]
    assert parsed["published_at"] == datetime(2026, 12, 10, 9, 0, tzinfo=UTC)

    # Empty JSON-LD activates OG fallback text while still dropping private OG image URLs
    og_only = parse_linkedin_post_json_ld(
        '<meta property="og:description" content="OG Role &amp; JD" />'
        '<meta property="og:image" content="http://127.0.0.1/internal.png" />',
        fallback_url="https://www.linkedin.com/posts/ok",
    )
    assert og_only["raw_text"] == "OG Role & JD"
    assert og_only["image_urls"] == []


def test_build_post_discovery_provider_selects_and_rejects_providers() -> None:
    serp = build_post_discovery_provider("  SERPER ", serper_api_key="k")
    assert isinstance(serp, SerperBraveSerpProvider)
    assert serp.provider_name == "serper"
    apify = build_post_discovery_provider("apify", api_token="tok")
    assert isinstance(apify, ApifyCookielessPostsProvider)
    assert apify.api_token == "tok"

    with pytest.raises(ValueError, match="Unsupported LinkedIn post discovery provider"):
        build_post_discovery_provider("unknown_provider")


def test_dom_parser_search_url_auth_loss_ads_timestamps_and_card_normalization() -> None:
    search_url = build_linkedin_content_search_url(
        "  Python   Engineer  HK ",
        date_posted="past-24h",
        sort_by="relevance",
    )
    query = parse_qs(urlsplit(search_url).query)
    assert query["keywords"] == ["Python Engineer HK"]
    assert query["origin"] == ["FACETED_SEARCH"]
    assert "datePosted" in query and "sortBy" in query

    with pytest.raises(ValueError, match="empty"):
        build_linkedin_content_search_url("   ")

    assert detect_authenticated_block_or_auth_loss("https://www.linkedin.com/feed/", status_code=999) == "rate_limited"
    assert (
        detect_authenticated_block_or_auth_loss("https://www.linkedin.com/checkpoint/challenge")
        == "checkpoint_required"
    )
    assert (
        detect_authenticated_block_or_auth_loss("https://www.linkedin.com/feed/", "Your account has been restricted")
        == "account_restricted"
    )
    # Normal authenticated /feed post containing "sign in" without login form does not false-trigger
    assert (
        detect_authenticated_block_or_auth_loss(
            "https://www.linkedin.com/feed/",
            "Join now to sign in with our engineering team",
            has_login_form=False,
        )
        is None
    )
    assert (
        detect_authenticated_block_or_auth_loss(
            "https://www.linkedin.com/",
            "Sign in to LinkedIn",
            has_login_form=False,
        )
        == "logged_out"
    )

    assert is_promoted_feed_card({"sub_description": "Sponsored / Promoted"}) is True
    assert is_promoted_feed_card({"post_url": "https://www.linkedin.com/ad/click/123"}) is True
    assert is_promoted_feed_card({"sub_description": "2h •"}) is False

    # Pre-filter modes
    assert is_candidate_hiring_post("", image_urls=()) == (False, "empty_post")
    assert is_candidate_hiring_post("#OpenToWork seeking Python backend roles") == (
        False,
        "deterministic_open_to_work",
    )
    assert is_candidate_hiring_post("Team offsite photos", mode="none") == (True, None)
    assert is_candidate_hiring_post(
        "Looking for Senior Go Engineer in Hong Kong",
        mode="watchlist_only",
        watchlist_queries=('"Go" AND "Hong Kong"',),
    ) == (True, None)
    assert is_candidate_hiring_post(
        "Weekend coffee chat",
        mode="watchlist_only",
        watchlist_queries=("Python HK",),
    ) == (False, "watchlist_mismatch")
    assert is_candidate_hiring_post(
        "See poster for roles",
        image_urls=(),
        mode="broad_bilingual",
    ) == (False, "no_hiring_signal")
    assert is_candidate_hiring_post(
        "See poster for roles",
        image_urls=("https://media.licdn.com/dms/image/jd.jpg",),
        mode="broad_bilingual",
    ) == (True, None)

    now = datetime(2026, 12, 18, 12, 0, tzinfo=UTC)
    assert parse_relative_linkedin_timestamp("2 小時", now=now) == now - timedelta(hours=2)
    assert parse_relative_linkedin_timestamp("2 個月", now=now) == now - timedelta(days=60)
    assert parse_relative_linkedin_timestamp("999999999999d", now=now) is None
    assert parse_relative_linkedin_timestamp("2026-12-18T10:00:00Z") == datetime(
        2026, 12, 18, 10, 0, tzinfo=UTC
    )

    sdui_urn = extract_card_activity_urn({"component_key": "expanded12345FeedType_MAIN_FEED"})
    assert sdui_urn is not None and sdui_urn.startswith("urn:li:sdui:")

    imgs = filter_post_content_image_urls(
        [
            "ftp://bad.example/a.png",
            "https://media.licdn.com/dms/image/profile-displayphoto-shrink_100/a.jpg",
            "https://media.licdn.com/dms/image/feedshare-poster.jpg",
            "https://media.licdn.com/dms/image/feedshare-poster.jpg",
        ]
    )
    assert imgs == ["https://media.licdn.com/dms/image/feedshare-poster.jpg"]

    normalized = normalize_dom_card_to_discovered_post(
        {
            "data_urn": "urn:li:activity:987654321",
            "post_url": "/feed/update/urn:li:activity:987654321/?trk=public_post",
            "author_name": "Jane DoeJane Doe • 1st",
            "author_profile_url": "https://www.linkedin.com/in/jane-doe/?trk=feed",
            "text": "Hiring platform engineers in HK!",
            "links": [
                "https://www.linkedin.com/safety/go?url=https%3A%2F%2Fhk.jobsdb.com%2Fjob%2F88881111"
            ],
            "image_urls": ["https://media.licdn.com/dms/image/jd-card.jpg"],
            "time_label": "3h",
        },
        surface="home_feed",
        now=now,
    )
    assert normalized is not None
    assert normalized.post_url == "https://www.linkedin.com/feed/update/urn:li:activity:987654321/"
    assert normalized.author_profile_url == "https://www.linkedin.com/in/jane-doe/"
    assert normalized.author_name == "Jane Doe"
    assert "https://hk.jobsdb.com/job/88881111" in normalized.raw_text
    assert normalized.published_at == now - timedelta(hours=3)


def test_triage_helpers_job_seeker_guard_and_outbound_url_dedup() -> None:
    assert is_deterministic_job_seeker_post("#OpenToWork seeking Staff Python Engineer") == (
        True,
        "deterministic_open_to_work",
    )
    # Explicit employer hiring phrase protects posts mentioning #OpenToWork candidates
    assert is_deterministic_job_seeker_post(
        "Are you #OpenToWork? We are hiring 3 backend engineers on our team!"
    ) == (False, None)

    extracted = extract_outbound_job_urls(
        "Apply at https://hk.jobsdb.com/hk/en/job/12345678?ref=x, "
        "or mirror https://hk.jobsdb.com/job/12345678! "
        "Also https://sg.jobstreet.com/job/99887766) and "
        "https://www.linkedin.com/jobs/view/staff-dev-55443322/?trackingId=abc."
    )
    assert [(item["source_site"], item["source_job_id"]) for item in extracted] == [
        ("jobsdb", "12345678"),
        ("jobstreet_sg", "99887766"),
        ("linkedin", "55443322"),
    ]
    assert extracted[1]["url"] == "https://sg.jobstreet.com/job/99887766"
    assert extracted[2]["url"] == "https://www.linkedin.com/jobs/view/staff-dev-55443322/?trackingId=abc"


@contextmanager
def _leads_sqlite_session() -> Iterator[Session]:
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )

    @event.listens_for(engine, "connect")
    def _enable_fk(dbapi_connection: Any, _connection_record: Any) -> None:
        cursor = dbapi_connection.cursor()
        cursor.execute("PRAGMA foreign_keys=ON")
        cursor.close()

    tables = (
        CompanyIndustry.__table__,
        CanonicalEmployer.__table__,
        Company.__table__,
        Job.__table__,
        EmploymentType.__table__,
        JobEmploymentType.__table__,
        *SOCIAL_HIRING_TABLES,
    )
    Base.metadata.create_all(engine, tables=tables)
    local_session = sessionmaker(bind=engine, autocommit=False, autoflush=False)
    db = local_session()
    try:
        db.add(EmploymentType(code="full_time", label="Full Time", sort_order=1))
        db.commit()
        yield db
    finally:
        db.close()
        engine.dispose()


def _seed_post_and_lead(
    db: Session,
    *,
    status: str = "pending_review",
    title: str = "Staff Python Engineer",
    location: str | None = "Raffles Place, Singapore",
    country_code: str | None = None,
) -> tuple[SocialHiringPost, SocialHiringLead]:
    post = SocialHiringPost(
        id=cast(Any, uuid4()),
        activity_urn=f"urn:li:activity:{uuid4().int % 10**9}",
        provider="serper",
        post_url="https://www.linkedin.com/feed/update/urn:li:activity:112233/",
        author_name="Hiring Lead",
        raw_text="We are hiring a Staff Python Engineer in Singapore.",
        triage_status="extracted",
    )
    db.add(post)
    db.flush()
    lead = SocialHiringLead(
        id=cast(Any, uuid4()),
        post_id=post.id,
        title=title,
        company_name="Acme SG Pte Ltd",
        location=location,
        country_code=country_code,
        employment_type_codes=["full_time"],
        confidence=cast(Any, 0.95),
        status=status,
    )
    db.add(lead)
    db.commit()
    db.refresh(lead)
    return post, lead


def test_promotion_service_validation_state_conflicts_and_auto_promote_guards(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        "app.leads.promotion_service.sync_job_id_best_effort",
        lambda _db, _job_id: True,
    )
    assert _infer_country_code("  ", "Marina Bay, Singapore") == "SG"
    assert _infer_country_code(None, "Quarry Bay, Hong Kong") == "HK"
    assert _infer_country_code(None, "Remote") == "HK"

    with _leads_sqlite_session() as db:
        service = LeadPromotionService(db)
        missing_id = UUID("00000000-0000-0000-0000-000000000099")
        with pytest.raises(LeadPromotionError) as not_found:
            service.promote(missing_id)
        assert not_found.value.status_code == 404
        assert not_found.value.code == "LEAD_NOT_FOUND"

        _, dismissible = _seed_post_and_lead(db)
        dismissed = service.dismiss(cast(UUID, dismissible.id), reason="  duplicate role  ")
        assert dismissed.status == "dismissed"
        assert dismissed.extracted_payload == {"dismiss_reason": "duplicate role"}

        with pytest.raises(LeadPromotionError) as promote_dismissed:
            service.promote(cast(UUID, dismissed.id))
        assert promote_dismissed.value.status_code == 409
        assert promote_dismissed.value.code == "LEAD_ALREADY_DISMISSED"

        _, lead = _seed_post_and_lead(db)
        bad_override_cases: list[tuple[dict[str, Any], str]] = [
            ({"title": "   "}, "TITLE_REQUIRED"),
            ({"country_code": "HKG"}, "INVALID_COUNTRY_CODE"),
            ({"salary_currency": "ZZZ"}, "INVALID_SALARY_CURRENCY"),
            ({"salary_min": -100}, "INVALID_NEGATIVE_VALUE"),
            ({"salary_min": 90000, "salary_max": 50000}, "INVALID_SALARY_RANGE"),
            ({"experience_min_years": 8, "experience_max_years": 3}, "INVALID_EXPERIENCE_RANGE"),
            ({"employment_type_codes": "full_time"}, "INVALID_EMPLOYMENT_TYPES"),
            ({"employment_type_codes": ["nonexistent_type"]}, "INVALID_EMPLOYMENT_TYPES"),
            ({"matched_company_id": uuid4()}, "MATCHED_COMPANY_NOT_FOUND"),
            ({"matched_canonical_employer_id": uuid4()}, "MATCHED_CANONICAL_EMPLOYER_NOT_FOUND"),
        ]
        for overrides, expected_code in bad_override_cases:
            with pytest.raises(LeadPromotionError) as err_info:
                service.promote(cast(UUID, lead.id), overrides=overrides)
            assert err_info.value.code == expected_code

        # Auto-promotion ignores caller overrides, infers SG from Singapore location, and blocks dismiss
        result = service.promote(
            cast(UUID, lead.id),
            overrides={"title": "Should Be Ignored"},
            auto_promoted=True,
        )
        assert result.already_promoted is False
        assert result.job.title == "Staff Python Engineer"
        assert result.job.country_code == "SG"
        assert result.lead.auto_promoted is True
        assert result.evidence.operator_authored_fields == []

        idempotent = service.promote(cast(UUID, lead.id))
        assert idempotent.already_promoted is True
        assert idempotent.job.id == result.job.id

        with pytest.raises(LeadPromotionError) as dismiss_promoted:
            service.dismiss(cast(UUID, lead.id))
        assert dismiss_promoted.value.status_code == 409
        assert dismiss_promoted.value.code == "LEAD_ALREADY_PROMOTED"
