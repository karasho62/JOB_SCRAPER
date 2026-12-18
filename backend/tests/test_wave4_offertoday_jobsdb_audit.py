"""Wave 4 regression tests for OfferToday response/completeness and SEEK/JobsDB access checks."""

from __future__ import annotations

import json

import httpx
import pytest

from app.sources.offertoday.completeness import (
    has_required_detail_fields,
    is_complete_offertoday_job,
)
from app.sources.offertoday.response_policy import (
    OfferTodayResponseKind,
    classify_offertoday_response,
)
from app.sources.seek.config import JOBSDB_HK_CONFIG
from app.sources.seek.request import fetch_seek_detail_html, fetch_seek_listing_page


def test_offertoday_response_policy_http_408_and_401_403_json_codes() -> None:
    timeout_res = classify_offertoday_response(
        None,
        operation="listing",
        http_status=408,
    )
    assert timeout_res.kind is OfferTodayResponseKind.TRANSIENT_TRANSPORT
    assert timeout_res.retryable is True

    auth_401 = classify_offertoday_response(
        {"code": 1002, "msg": "Token expired"},
        operation="listing",
        http_status=401,
    )
    assert auth_401.kind is OfferTodayResponseKind.AUTH_EXPIRED
    assert auth_401.retryable is False
    assert auth_401.stop_batch is True

    ip_403 = classify_offertoday_response(
        {"code": -1000035, "msg": "IP blocked"},
        operation="detail",
        http_status=403,
    )
    assert ip_403.kind is OfferTodayResponseKind.IP_BLOCKED
    assert ip_403.retryable is False
    assert ip_403.stop_batch is True


def test_offertoday_completeness_rejects_blank_company_id() -> None:
    assert has_required_detail_fields("ot-1", "Engineer", "", description_present=True) is False
    assert has_required_detail_fields("ot-1", "Engineer", "   ", description_present=True) is False

    class _Job:
        source_site = "offertoday"
        source_job_id = "ot-1"
        title = "Engineer"
        company_id = "   "
        description = "Build services"

    assert is_complete_offertoday_job(_Job()) is False


@pytest.mark.asyncio
async def test_seek_detail_and_listing_allow_valid_200_pages_mentioning_access_denied() -> None:
    redux_payload = {
        "jobdetails": {
            "result": {
                "job": {
                    "id": "889900",
                    "title": "Security Operations Engineer",
                    "abstract": "Investigate access denied and rate limit exceeded events.",
                    "content": "<p>Debug access denied and rate limit exceeded API alerts.</p>",
                    "advertiser": {"id": "adv-1", "description": "Cloud Defense Ltd"},
                    "location": {"label": "Central, Hong Kong", "countryCode": "HK"},
                }
            }
        }
    }
    html = (
        "<html><head><title>Security Operations Engineer | JobsDB</title></head>"
        f"<body><script>window.SEEK_REDUX_DATA = {json.dumps(redux_payload)};</script>"
        "</body></html>"
    )

    async def detail_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            text=html,
            headers={"content-type": "text/html; charset=utf-8"},
            request=request,
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(detail_handler)) as client:
        fetched = await fetch_seek_detail_html(
            "889900",
            site_config=JOBSDB_HK_CONFIG,
            client=client,
        )
    assert "Security Operations Engineer" in fetched

    listing_body = json.dumps(
        {
            "totalCount": 1,
            "data": [
                {
                    "id": "889900",
                    "title": "Access Denied Troubleshooting Lead",
                    "teaser": "Handle rate limit exceeded alerts.",
                }
            ],
        }
    )

    async def listing_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            text=listing_body,
            headers={"content-type": "text/plain; charset=utf-8"},
            request=request,
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(listing_handler)) as client:
        listing = await fetch_seek_listing_page(
            6281,
            site_config=JOBSDB_HK_CONFIG,
            client=client,
        )
    assert listing["totalCount"] == 1
