"""Wave 20A regression tests for company website/domain and social URL normalizers (Refs #657)."""

from __future__ import annotations

from typing import Any, cast

import pytest

from app.company_website import normalize_company_website
from app.leads.linkedin_dom_parser import (
    _clean_linkedin_url,
    _unwrap_linkedin_safety_url,
    filter_post_content_image_urls,
)
from app.utils.job_urls import _clean_http_url


@pytest.mark.parametrize(
    "bad_website",
    [
        True,
        False,
        123,
        "javascript:123",
        "mailto:hr@example.com",
        "tel:+85212345678",
        "data:text/plain,hello",
        "https://example.com\r\n/evil",
        "https://ex ample.com/jobs",
        "https://example.com:99999/jobs",
        "https://example.com:0/jobs",
        "https://[bad-ipv6/jobs",
        "https://..",
    ],
)
def test_normalize_company_website_rejects_bool_unsafe_schemes_control_chars_and_bad_ports(
    bad_website: Any,
) -> None:
    with pytest.raises(ValueError, match="website"):
        normalize_company_website(bad_website)


def test_normalize_company_website_preserves_ipv6_brackets_punycode_and_trailing_dot() -> None:
    assert normalize_company_website("https://[::1]:8443/careers/") == "https://[::1]:8443/careers"
    assert normalize_company_website("https://[::1]/") == "https://[::1]"
    assert normalize_company_website("https://münchen.de./jobs/") == "https://xn--mnchen-3ya.de/jobs"
    assert normalize_company_website("https://Example.COM:443/team/") == "https://example.com:443/team"


@pytest.mark.parametrize(
    ("raw_url", "expected"),
    [
        ("https://example.com:99999/jobs/1", None),
        ("https://example.com:bad/jobs/1", None),
        ("https://example.com:0/jobs/1", None),
        ("https://[::1]:8443/jobs/1", "https://[::1]:8443/jobs/1"),
        ("https://example.com/jobs/1", "https://example.com/jobs/1"),
    ],
)
def test_clean_http_url_validates_ports(
    raw_url: str,
    expected: str | None,
) -> None:
    assert _clean_http_url(raw_url) == expected


def test_linkedin_url_helpers_guard_control_chars_protocol_relative_and_casing() -> None:
    assert _unwrap_linkedin_safety_url(cast(Any, True)) == ""
    assert (
        _unwrap_linkedin_safety_url(
            "https://www.linkedin.com/safety/go?url=HTTPS%3A%2F%2FExample.COM%2Fjobs"
        )
        == "HTTPS://Example.COM/jobs"
    )
    assert (
        _unwrap_linkedin_safety_url(
            "https://www.linkedin.com/safety/go?url=https%3A%2F%2Fexample.com%2Fbad%0Aurl"
        )
        == "https://www.linkedin.com/safety/go?url=https%3A%2F%2Fexample.com%2Fbad%0Aurl"
    )

    assert _clean_linkedin_url(cast(Any, True)) is None
    assert _clean_linkedin_url("//evil.example/posts/1") == "https://evil.example/posts/1"
    assert (
        _clean_linkedin_url("HTTPS://WWW.LINKEDIN.COM/feed/update/urn:li:activity:1/?trk=foo")
        == "https://www.linkedin.com/feed/update/urn:li:activity:1/"
    )
    assert _clean_linkedin_url("https://www.linkedin.com/in/\r\nalice") is None
    assert _clean_linkedin_url("https://www.linkedin.com:99999/in/alice") is None

    filtered = filter_post_content_image_urls(
        cast(
            Any,
            [
                True,
                "HTTPS://media.licdn.com/dms/image/C4D.jpg",
                "https://media.licdn.com/dms/image/bad\n.jpg",
                "https://media.licdn.com:99999/bad.jpg",
                "https:///missing-host.jpg",
                "https://static.licdn.com/profile-displayphoto-shrink_100.jpg",
            ],
        )
    )
    assert filtered == ["HTTPS://media.licdn.com/dms/image/C4D.jpg"]
