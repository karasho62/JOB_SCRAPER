from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any, cast

import httpx
import pytest

from app.scraper import proxy_rotation as proxy_mod
from app.scraper.access_block import PublicAccessEvidence, classify_public_access_evidence
from app.scraper.http_clients import CrawlHttpClients, crawl_http_clients, request_clients
from app.scraper.proxy_rotation import (
    InMemoryProxyHealthService,
    ProxyLease,
    ProxyLeaseUnavailableError,
    ProxyPoolApiProvider,
    ProxySelectionPolicy,
    RotatingGatewayProxyProvider,
    SourceProxyPolicy,
    StaticProxyProvider,
    StickySessionLease,
    StickySessionProxyProvider,
    _build_playwright_proxy_config_from_url,
    _parse_provider_auth_header,
    _redact_pool_request_url,
    _sanitize_httpx_error,
    build_source_proxy_runtime,
    get_proxy_policy_summary,
    redact_proxy_url,
)
from app.utils.anti_detection import (
    ExponentialBackoff,
    get_document_headers,
    get_stealth_headers,
    resolve_browser_profile,
)


def test_anti_detection_profile_client_hints_and_header_omission_edges() -> None:
    android_chrome = (
        "Mozilla/5.0 (Linux; Android 14; Pixel 8) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/134.0.0.0 Mobile Safari/537.36"
    )
    android_profile = resolve_browser_profile(android_chrome)
    assert android_profile.is_chromium is True
    assert android_profile.sec_ch_ua_mobile == "?1"
    assert android_profile.sec_ch_ua_platform == '"Android"'
    assert android_profile.sec_ch_ua is not None and '"Google Chrome";v="134"' in android_profile.sec_ch_ua

    linux_edge = (
        "Mozilla/5.0 (X11; Linux x86_64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/135.0.0.0 Safari/537.36 Edg/135.0.0.0"
    )
    edge_profile = resolve_browser_profile(linux_edge)
    assert edge_profile.is_chromium is True
    assert edge_profile.sec_ch_ua_mobile == "?0"
    assert edge_profile.sec_ch_ua_platform == '"Linux"'
    assert edge_profile.sec_ch_ua is not None and '"Microsoft Edge";v="135"' in edge_profile.sec_ch_ua

    custom_bot = "CustomClient/2.1"
    bot_profile = resolve_browser_profile(custom_bot)
    assert bot_profile.is_chromium is False
    assert bot_profile.sec_ch_ua is None

    stealth = get_stealth_headers(
        custom_bot,
        origin=None,
        referer=None,
        content_type=None,
    )
    assert stealth["User-Agent"] == custom_bot
    assert "Origin" not in stealth
    assert "Referer" not in stealth
    assert "Content-Type" not in stealth
    assert not any(k.lower().startswith("sec-ch-ua") for k in stealth)

    doc_headers = get_document_headers(android_chrome, referer=None)
    assert "Referer" not in doc_headers
    assert doc_headers["sec-ch-ua-mobile"] == "?1"
    assert doc_headers["sec-ch-ua-platform"] == '"Android"'

    backoff = ExponentialBackoff(base_delay=2.0, max_delay=10.0, jitter=0.0)
    assert backoff.get_delay(0) == 2.0
    assert backoff.get_delay(1) == 4.0
    assert backoff.get_delay(4) == 10.0


def test_access_block_classification_precedence_and_payload_edges() -> None:
    # cf-mitigated challenge header outranks body text and ignores bool status_code.
    mitigated = classify_public_access_evidence(
        status_code=cast(Any, True),
        final_url="  https://hk.jobsdb.com/jobs  ",
        text="Sorry, you have been blocked",
        headers={"CF-Mitigated": "Challenge"},
    )
    assert mitigated == PublicAccessEvidence(
        classification="waf_challenge",
        status_code=None,
        final_url="https://hk.jobsdb.com/jobs",
        reason="cloudflare_mitigated_challenge",
    )
    assert mitigated is not None
    assert mitigated.to_payload() == {
        "classification": "waf_challenge",
        "reason": "cloudflare_mitigated_challenge",
        "final_url": "https://hk.jobsdb.com/jobs",
    }

    # WAF markers outrank source_blocked and HTTP 429.
    waf = classify_public_access_evidence(
        status_code=429,
        title="Just a moment...",
        text="Sorry, you have been blocked",
    )
    assert waf is not None and waf.classification == "waf_challenge"

    # source_blocked outranks ip_blocked markers.
    src_block = classify_public_access_evidence(
        status_code=403,
        text="Attention Required! | Cloudflare - too many requests",
    )
    assert src_block is not None and src_block.classification == "source_blocked"

    # Chinese rate-limit marker + HTTP 999 / 403 / access_denied fallbacks.
    zh_ip = classify_public_access_evidence(text="您的访问过于频繁，请稍后再试")
    assert zh_ip is not None and zh_ip.reason == "rate_limit_zh"

    http_999 = classify_public_access_evidence(status_code=999)
    assert http_999 is not None and (http_999.classification, http_999.reason) == ("ip_blocked", "http_status_999")

    http_403 = classify_public_access_evidence(status_code=403)
    assert http_403 is not None and (http_403.classification, http_403.reason) == ("access_denied", "http_status_403")

    denied_text = classify_public_access_evidence(text="Access Denied for region")
    assert denied_text is not None and denied_text.classification == "access_denied"

    assert classify_public_access_evidence(status_code=200, title="Software Engineer", text="Apply now") is None


def test_http_clients_context_isolation_and_trust_env_defaults() -> None:
    async def _run() -> None:
        outside_a = request_clients()
        outside_b = request_clients()
        assert outside_a is not outside_b

        with crawl_http_clients():
            scoped_a = request_clients()
            scoped_b = request_clients()
            assert scoped_a is scoped_b
            client_default = await scoped_a.create()
            client_explicit = await scoped_a.create(verify=False, trust_env=True)
            try:
                assert client_default._trust_env is False
                assert client_explicit._trust_env is True
            finally:
                await client_default.aclose()
                await client_explicit.aclose()

        # Exiting context resets ContextVar even after exception.
        with pytest.raises(RuntimeError, match="boom"):
            with crawl_http_clients():
                inside = request_clients()
                assert inside is not None
                raise RuntimeError("boom")
        assert request_clients() is not inside

        # Standalone CrawlHttpClients reuses cached SSLContext across creations.
        factory = CrawlHttpClients()
        c1 = await factory.create()
        c2 = await factory.create()
        try:
            assert factory._verify is not None
        finally:
            await c1.aclose()
            await c2.aclose()

    asyncio.run(_run())


def test_proxy_url_redaction_auth_header_and_httpx_sanitization_edges() -> None:
    assert redact_proxy_url(None) == ""
    assert redact_proxy_url("   ") == ""
    # Unescaped '/', '?', '#' in passwords, or '@' in password, redact credentials cleanly.
    assert (
        redact_proxy_url("http://user:pa/ss?w#1@proxy.local:8080/path?token=secret#frag")
        == "http://***@proxy.local:8080/path"
    )
    assert (
        redact_proxy_url("http://user:p@ss@proxy.local:8080/path?token=secret")
        == "http://***@proxy.local:8080/path"
    )
    # '@' inside query value with clean host:port head must NOT be misclassified as userinfo.
    assert (
        redact_proxy_url("http://proxy.local:8080/get?email=ops@example.com")
        == "http://proxy.local:8080/get"
    )
    # Schemeless proxy with credentials adds http:// and redacts userinfo.
    assert redact_proxy_url("alice:secret@proxy.internal:3128") == "http://***@proxy.internal:3128"
    # Invalid URL characters with credentials fall back safely without raising ValueError.
    assert (
        redact_proxy_url("http://user:pass@bad host[1]:8080/path?x=1")
        == "http://***@bad host[1]:8080"
    )

    assert _parse_provider_auth_header(None) == {}
    assert _parse_provider_auth_header("missing-colon") == {}
    assert _parse_provider_auth_header(": value") == {}
    assert _parse_provider_auth_header("X-API-Key:   ") == {}
    assert _parse_provider_auth_header("Authorization: Bearer tok:123 ") == {
        "Authorization": "Bearer tok:123"
    }

    pw_cfg = _build_playwright_proxy_config_from_url("http://user%40org:p%40ss@gw.local:9000")
    assert pw_cfg == {
        "server": "http://gw.local:9000",
        "username": "user@org",
        "password": "p@ss",
    }
    pw_no_auth = _build_playwright_proxy_config_from_url("socks5://gw.local:1080")
    assert pw_no_auth == {"server": "socks5://gw.local:1080"}

    # _redact_pool_request_url and _sanitize_httpx_error scrub both netloc credentials and ?proxy=...
    pool_url = "https://api-user:api-pass@pool.local/delete?proxy=http://u:p@1.2.3.4:8080&tag=a"
    redacted_pool = _redact_pool_request_url(pool_url)
    assert "api-pass" not in redacted_pool
    assert "u:p" not in redacted_pool
    assert "https://***@pool.local/delete" in redacted_pool

    req = httpx.Request("GET", pool_url)
    resp = httpx.Response(502, request=req)
    status_err = httpx.HTTPStatusError(f"502 from {pool_url}", request=req, response=resp)
    sanitized_status = _sanitize_httpx_error(status_err)
    assert isinstance(sanitized_status, httpx.HTTPStatusError)
    assert "api-pass" not in str(sanitized_status.request.url)
    assert "u:p" not in str(sanitized_status.request.url)
    assert sanitized_status.response.status_code == 502

    req_err = httpx.ReadTimeout(f"timeout hitting {pool_url}", request=req)
    sanitized_req = _sanitize_httpx_error(req_err)
    assert "api-pass" not in str(sanitized_req)
    assert "u:p" not in str(sanitized_req)


def test_proxy_pool_provider_selection_policy_and_runtime_guards() -> None:
    # ProxyPoolApiProvider payload parsing and error edges.
    provider = ProxyPoolApiProvider(api_base_url="http://pool.local:5010", delete_path="/delete")
    assert provider._normalize_payload("10.0.0.1:8080")["proxy_url"] == "10.0.0.1:8080"
    parsed_host_port = provider._normalize_payload({"host": "10.0.0.2", "port": 3128, "https": True})
    assert parsed_host_port["proxy_url"] == "10.0.0.2:3128"
    assert parsed_host_port["https_capable"] is True
    assert provider._normalize_payload({"https": "http://10.0.0.4:8443"})["proxy_url"] == "http://10.0.0.4:8443"

    with pytest.raises(ValueError, match="Unsupported proxy pool response payload type"):
        provider._normalize_payload(["1.2.3.4:80"])
    with pytest.raises(ValueError, match="did not include a proxy address"):
        provider._normalize_payload({"status": "empty"})

    empty_resp = httpx.Response(200, text="   ", headers={"content-type": "text/plain"})
    with pytest.raises(ValueError, match="empty lease response"):
        provider._parse_response_payload(empty_resp)

    plain_resp = httpx.Response(200, text="10.0.0.3:8080", headers={"content-type": "text/plain"})
    assert provider._parse_response_payload(plain_resp)["proxy_url"] == "10.0.0.3:8080"

    # StickySessionProxyProvider rejects ttl_minutes < 1; StickySessionLease checks expiry.
    with pytest.raises(ValueError, match="sticky_ttl_minutes"):
        StickySessionProxyProvider(
            gateway_url_template="http://gw.local:9000",
            source_site="jobsdb",
            ttl_minutes=0,
        )
    now = datetime(2026, 12, 19, 3, 30, 0, tzinfo=UTC)
    lease = StickySessionLease(
        proxy_url="http://gw.local:9000",
        provider_name="sticky",
        expires_at=now + timedelta(minutes=5),
    )
    assert lease.is_expired(now=now) is False
    assert lease.is_expired(now=now + timedelta(minutes=5)) is True

    # SourceProxyPolicy & build_source_proxy_runtime enforce per-source restrictions.
    with pytest.raises(ValueError, match="Unsupported proxy mode"):
        SourceProxyPolicy(source_site="jobsdb", mode=cast(Any, "unknown_mode"))
    with pytest.raises(ValueError, match="does not allow proxy mode 'rotating_request'"):
        SourceProxyPolicy(source_site="offertoday", mode="rotating_request")
    with pytest.raises(ValueError, match="OfferToday forbids rotating proxy pools"):
        SourceProxyPolicy(
            source_site="offertoday",
            mode="direct_or_static_only",
            allow_rotating_pool=True,
        )

    direct_policy = SourceProxyPolicy(source_site="jobsdb", mode="direct")
    with pytest.raises(ValueError, match="uses direct mode"):
        direct_policy.validate_provider(StaticProxyProvider(proxy_url="http://127.0.0.1:8888"))

    static_policy = SourceProxyPolicy(source_site="offertoday", mode="direct_or_static_only")
    with pytest.raises(ValueError, match="strictly rejects rotating or dynamic proxy provider"):
        static_policy.validate_provider(
            RotatingGatewayProxyProvider(
                gateway_url_template="http://gw.local:9000",
                source_site="jobsdb",
            )
        )
    with pytest.raises(ValueError, match="cannot use dynamic \\{session_id\\} templates"):
        static_policy.validate_provider(
            StaticProxyProvider(proxy_url="http://user-{session_id}:pw@gw.local:9000")
        )

    with pytest.raises(ValueError, match="OfferToday strictly rejects rotating proxy pools"):
        build_source_proxy_runtime(
            "offertoday",
            settings_obj=SimpleNamespace(
                offertoday_proxy_mode="direct_or_static_only",
                offertoday_proxy_pool_api_base_url="http://pool.local",
            ),
        )
    with pytest.raises(ValueError, match="dynamic \\{session_id\\} templates"):
        build_source_proxy_runtime(
            "offertoday",
            settings_obj=SimpleNamespace(
                offertoday_proxy_mode="direct_or_static_only",
                offertoday_static_proxy_url="http://user-{session_id}:pw@hk-proxy:8080",
            ),
        )

    # ProxySelectionPolicy filters non-HTTPS, quarantined, cooldown, and falls back to deprioritized.
    async def _run_selection() -> None:
        health = InMemoryProxyHealthService()
        non_https = ProxyLease(
            proxy_url="http://plain.local:80",
            provider_name="stub",
            identity="id-non-https",
            metadata={"https_capable": False},
        )
        deprioritized = ProxyLease(
            proxy_url="http://slow.local:8080",
            provider_name="stub",
            identity="id-slow",
            metadata={"https_capable": True},
        )
        for _ in range(4):
            health.record_http_failure(
                deprioritized,
                status_code=503,
                now=now - timedelta(minutes=5),
            )
        assert health.should_deprioritize(deprioritized.identity) is True

        leases = iter([non_https, deprioritized, deprioritized])

        class _SeqProvider:
            async def acquire_lease(self) -> ProxyLease:
                return next(leases)

            async def quarantine(self, _lease: ProxyLease) -> None:
                return None

        policy = ProxySelectionPolicy(
            require_https_capable=True,
            min_seconds_between_reuse=60.0,
            max_provider_attempts=2,
            source_site="ctgoodjobs",
        )
        selected = await policy.acquire_lease(_SeqProvider(), health, now=now)
        assert selected.identity == "id-slow"

        # When all attempts fail cooldown/quarantine and no fallback exists, raise ProxyLeaseUnavailableError.
        health.mark_lease_used(deprioritized, now=now)
        quarantined = ProxyLease(
            proxy_url="http://bad.local:8080",
            provider_name="stub",
            identity="id-bad",
            metadata={"https_capable": True},
        )
        assert health.record_challenge(quarantined, now=now, immediate=True) is True

        class _ExhaustedProvider:
            async def acquire_lease(self) -> ProxyLease:
                return quarantined

            async def quarantine(self, _lease: ProxyLease) -> None:
                return None

        with pytest.raises(ProxyLeaseUnavailableError, match="CTGoodJobs"):
            await policy.acquire_lease(_ExhaustedProvider(), health, now=now)

    asyncio.run(_run_selection())

    # get_proxy_policy_summary redacts userinfo and query strings from configured endpoints.
    cfg = SimpleNamespace(
        jobsdb_proxy_mode="direct",
        ctgoodjobs_proxy_mode="rotating_request",
        ctgoodjobs_proxy_enabled=True,
        ctgoodjobs_proxy_provider="pool_api",
        ctgoodjobs_proxy_pool_api_base_url="https://user:secret@pool.internal:5010/pool?token=abc",
        offertoday_proxy_mode="direct_or_static_only",
        offertoday_static_proxy_url="http://hkuser:hkpass@hk-isp.local:8080?key=xyz",
        linkedin_proxy_mode="direct",
    )
    summary = get_proxy_policy_summary(settings_obj=cfg, runtimes={}, now=now)
    assert summary["ctgoodjobs"]["endpoint"] == "https://***@pool.internal:5010/pool"
    assert summary["offertoday"]["endpoint"] == "http://***@hk-isp.local:8080"
    assert summary["offertoday"]["rotating_pool_forbidden"] is True
    assert proxy_mod.build_requests_proxy_kwargs(None) == {}
