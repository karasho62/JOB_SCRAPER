"""Regression tests for Issue #442: NAS production crawl & AI JSON shape resilience."""

from __future__ import annotations

from contextlib import contextmanager
from typing import Any

import httpx
import pytest

from app.ai.gateway import _extract_completion_content, run_structured_output
from app.ai.schemas import JobInsightOutput
from app.crawl_control.errors import DetailPersistenceError
from app.sources.connectors.agencies.morgan_philips import MorganPhilipsHKConnector
from app.workflows.ingest_service import InvalidIngestPayloadError, JobIngestService
from scripts import jobsdb_standalone_crawl as jobsdb_crawl


@pytest.mark.asyncio
async def test_morgan_philips_retired_jf_410_and_smoke_target_handle_gone_gracefully() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.params.get("jf") == "telecommunications-8802":
            return httpx.Response(410, text="Gone", request=request)
        return httpx.Response(500, text="Server Error", request=request)

    connector = MorganPhilipsHKConnector()
    transport = httpx.MockTransport(handler)
    async with httpx.AsyncClient(transport=transport) as client:
        page_result = await connector.fetch_listing_page(
            client,
            {"native_id": "telecommunications-8802"},
            page=1,
        )
        assert page_result.cards == []
        assert page_result.has_more is False
        assert page_result.next_page is None
        assert page_result.total_count is None
        assert page_result.unavailable_status == 410

        smoke = await connector.smoke_target(client, {"native_id": "telecommunications-8802"})
        assert smoke["status"] == "unavailable"
        assert smoke["http_status"] == 410
        assert smoke["cards_count"] == 0

        with pytest.raises(httpx.HTTPStatusError):
            await connector.fetch_listing_page(client, {"native_id": "all"}, page=1)


@pytest.mark.asyncio
async def test_base_smoke_target_reports_unavailable_on_410() -> None:
    class _GoneConnector(MorganPhilipsHKConnector):
        async def fetch_listing_page(
            self,
            client: httpx.AsyncClient,
            target: Any,
            page: int,
            *,
            browser_runner: Any = None,
        ):
            req = httpx.Request("GET", "https://jobs2.morganphilips.com/en-hk/?jf=old")
            resp = httpx.Response(410, request=req)
            raise httpx.HTTPStatusError("410 Gone", request=req, response=resp)

    async with httpx.AsyncClient() as client:
        smoke = await _GoneConnector().smoke_target(client, {"native_id": "old"})
    assert smoke["status"] == "unavailable"
    assert smoke["http_status"] == 410


def test_detail_persistence_error_preserves_cause_and_ingest_sanitizes_postgres_bounds() -> None:
    plain = DetailPersistenceError(source_site="jobstreet_sg", source_job_id="96309808")
    assert str(plain) == "jobstreet_sg detail persistence failed for source_job_id=96309808"

    with_cause = DetailPersistenceError(
        source_site="jobstreet_sg",
        source_job_id="96309808",
        cause=ValueError("value too long\nfor column title"),
    )
    assert "jobstreet_sg detail persistence failed for source_job_id=96309808" in str(with_cause)
    assert "(ValueError: value too long for column title)" in str(with_cause)

    svc = JobIngestService()
    canonical = {
        "source_site": "jobstreet_sg",
        "source_job_id": "96309808",
        "title": "Senior Engineer\x00 " + ("X" * 300),
        "description": "Valid\x00 description",
        "company_name": "   ",
        "location": "Singapore " + ("Y" * 300),
        "salary_range": "SGD 8,000 " + ("Z" * 300),
        "raw_data": {
            "advertiser_id": "adv-123",
            "nested": ["bad\x00text"],
        },
        "source_attribute_evidence": {"classifications": [], "workTypes": ["Full\x00Time"]},
    }
    company_data = svc._build_company_data(canonical)
    assert company_data["name"] == "Confidential Employer"
    assert len(company_data["location"]) <= 255
    assert "\x00" not in company_data["location"]

    job_data = svc._build_job_data(canonical, company_id="company-1")
    assert len(job_data["title"]) <= 255
    assert len(job_data["salary_range"]) <= 255
    assert "\x00" not in job_data["title"]
    assert "\x00" not in job_data["description"]
    assert job_data["raw_data"]["nested"] == ["badtext"]


def test_persist_seek_detail_job_validates_content_and_includes_cause(monkeypatch) -> None:
    class _FakeDb:
        def commit(self) -> None:
            return None

        def rollback(self) -> None:
            return None

        def close(self) -> None:
            return None

    @contextmanager
    def _noop_suppress(_db):
        yield

    monkeypatch.setattr(jobsdb_crawl, "SessionLocal", lambda: _FakeDb())
    monkeypatch.setattr(jobsdb_crawl, "suppress_post_commit_meilisearch_sync", _noop_suppress)

    with pytest.raises(InvalidIngestPayloadError, match="Missing job content"):
        jobsdb_crawl._persist_seek_detail_job(
            source_site="jobstreet_sg",
            source_job_id="96309808",
            canonical={
                "source_site": "jobstreet_sg",
                "source_job_id": "96309808",
                "title": "",
                "description": "",
                "raw_data": {},
            },
            sync_meilisearch=False,
        )

    class _ExplodingCompanyRepo:
        def upsert_company(self, *_args, **_kwargs):
            raise RuntimeError("StringDataRightTruncation: value too long")

    monkeypatch.setattr(jobsdb_crawl, "CompanyRepository", _ExplodingCompanyRepo)
    with pytest.raises(DetailPersistenceError) as raised:
        jobsdb_crawl._persist_seek_detail_job(
            source_site="jobstreet_sg",
            source_job_id="96309808",
            canonical={
                "source_site": "jobstreet_sg",
                "source_job_id": "96309808",
                "title": "Engineer",
                "description": "Build systems",
                "company_name": "Acme SG",
                "raw_data": {},
            },
            sync_meilisearch=False,
        )
    assert "RuntimeError: StringDataRightTruncation: value too long" in str(raised.value)


def test_extract_completion_content_accepts_anthropic_native_blocks() -> None:
    content = _extract_completion_content(
        {"content": [{"type": "text", "text": '{"summary": "ok"}'}]},
        provider_name="anthropic",
    )
    assert content == '{"summary": "ok"}'


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("raw_payload", "expected_summary"),
    [
        (
            "{'summary': 'Python dict single quotes', 'skills': [], 'experience': None, 'confidence': 0.8}",
            "Python dict single quotes",
        ),
        (
            '{\n  // comment\n  "summary": "Truncated object",\n  "skills": [],\n  "experience": 3,\n  "confidence": 0.7',
            "Truncated object",
        ),
        (
            '{"summary": "Experience list of dicts", "skills": [], "experience": [{"experience_level": "mid_level", "experience_min_years": 3, "experience_max_years": 5, "summary": "3-5 years"}]}',
            "Experience list of dicts",
        ),
        (
            '{"summary": "Experience boolean scalar", "skills": [], "experience": false}',
            "Experience boolean scalar",
        ),
    ],
)
async def test_run_structured_output_repairs_malformed_json_and_non_object_experience(
    raw_payload: str,
    expected_summary: str,
) -> None:
    class _FakeCompleteClient:
        provider = "anthropic"
        api_base = None
        api_format = None
        _error_provider_name = "anthropic"

        def __init__(self, response_text: str) -> None:
            self.response_text = response_text
            self.calls = 0

        async def complete_messages(self, _messages, **_kwargs) -> str:
            self.calls += 1
            return self.response_text

    client = _FakeCompleteClient(raw_payload)
    parsed = await run_structured_output(
        JobInsightOutput,
        "Analyze job",
        client=client,
        max_retries=0,
    )
    assert client.calls == 1
    assert parsed.summary == expected_summary
    assert parsed.experience is not None
