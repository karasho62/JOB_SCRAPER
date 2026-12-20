from __future__ import annotations

from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any, cast
from uuid import uuid4

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.ai import gateway
from app.ai.searxng_client import SearXNGSearchError, SearXNGSearchResult, SearXNGSnippet
from app.config import settings
from app.models import Company, CompanyEnrichmentRun, CompanyEnrichmentRunItem
from app.models.app_runtime_settings import AppRuntimeSettings
from app.services import company_enrichment_service as ces_mod
from app.services.company_enrichment_run_service import CompanyEnrichmentRunService
from app.services.company_enrichment_service import CompanyEnrichmentService


class _FakeQuery:
    def filter(self, *_args, **_kwargs):
        return self

    def order_by(self, *_args, **_kwargs):
        return self

    def limit(self, *_args, **_kwargs):
        return self

    def all(self):
        return []


class _FakeJobsDB:
    def __init__(self, jobs: list[Any] | None = None):
        self._jobs = jobs or []

    def query(self, *_args, **_kwargs):
        jobs = self._jobs

        class _Q(_FakeQuery):
            def all(self_inner):
                return jobs

        return _Q()


def _company(
    name: str = "Acme Holdings Co., Ltd.",
    *,
    website: str | None = "https://www.acme.hk",
    location: str | None = "Hong Kong",
    industry: str | None = None,
):
    return SimpleNamespace(
        id=uuid4(),
        canonical_employer_id=None,
        name=name,
        website=website,
        location=location,
        industry=industry,
        ai_description=None,
        ai_description_updated_at=None,
        is_deleted=False,
    )


class _FakeSearXNG:
    def __init__(self, responses: dict[str, SearXNGSearchResult | Exception] | list[Any]):
        self._responses = responses
        self.queries: list[str] = []

    async def search(self, query: str, *, use_cache: bool = True) -> SearXNGSearchResult:
        self.queries.append(query)
        if isinstance(self._responses, list):
            item = self._responses.pop(0)
        else:
            item = self._responses[query]
        if isinstance(item, Exception):
            raise item
        return item


class _RecordingJSONLLM:
    def __init__(self, outputs: list[dict[str, Any]]):
        self._outputs = list(outputs)
        self.calls: list[dict[str, Any]] = []

    async def generate_json(self, prompt: str, **kwargs: Any) -> dict[str, Any]:
        self.calls.append({"prompt": prompt, "kwargs": dict(kwargs)})
        return self._outputs.pop(0)


@pytest.mark.asyncio
async def test_searxng_pass1_hit_injects_evidence_and_disables_native_web_search(monkeypatch):
    monkeypatch.setattr(settings, "searxng_base_url", "http://searxng:8080")
    sx = _FakeSearXNG(
        [
            SearXNGSearchResult(
                query='"Acme Holdings Co., Ltd." Hong Kong company site:acme.hk',
                snippets=(
                    SearXNGSnippet(
                        title="Acme Official",
                        url="https://acme.hk/about",
                        snippet="Acme builds enterprise fintech platforms in Hong Kong.",
                        engine="duckduckgo",
                    ),
                ),
                cached=False,
                status="ok",
            )
        ]
    )
    llm = _RecordingJSONLLM(
        [
            {
                "ai_description": "Acme is a Hong Kong enterprise fintech company.",
                "employer_kind": "direct",
                "primary_industry_code": "fintech_payments",
                "confidence": 0.9,
            }
        ]
    )
    service = CompanyEnrichmentService(llm=llm, searxng_client=sx)
    job = SimpleNamespace(
        title="Backend Engineer",
        description="Build payments APIs.",
        source_classification_name="Information Technology",
    )
    prepared = service._prepare_company_profile_input(
        _company(),
        cast(Any, _FakeJobsDB([job])),
        web_search_enabled=True,
    )
    generated = await service._generate_with_optional_searxng(
        prepared,
        web_search_enabled=True,
    )

    assert len(sx.queries) == 1
    assert "Acme Holdings Co., Ltd." in sx.queries[0]
    assert "Hong Kong" in sx.queries[0]
    assert "site:" not in sx.queries[0]

    assert len(llm.calls) == 1
    assert not llm.calls[0]["kwargs"].get("web_search")
    prompt = llm.calls[0]["prompt"]
    assert "BEGIN WEB SEARCH EVIDENCE" in prompt
    assert "Acme builds enterprise fintech platforms in Hong Kong." in prompt
    assert "Search the web first" not in prompt
    assert generated.profile.primary_industry_code == "fintech_payments"
    assert generated.profile.confidence == pytest.approx(0.9)


@pytest.mark.asyncio
async def test_searxng_zero_hits_soft_falls_back_to_metadata_only(monkeypatch):
    monkeypatch.setattr(settings, "searxng_base_url", "http://searxng:8080")
    sx = _FakeSearXNG(
        [SearXNGSearchResult(query="q1", snippets=(), cached=False, status="empty")]
    )
    llm = _RecordingJSONLLM(
        [
            {
                "ai_description": "Acme is a Hong Kong company hiring backend engineers.",
                "employer_kind": "direct",
                "primary_industry_code": "tech_enterprise_saas",
                "confidence": 0.8,
            }
        ]
    )
    service = CompanyEnrichmentService(llm=llm, searxng_client=sx)
    prepared = service._prepare_company_profile_input(
        _company(website=None),
        cast(Any, _FakeJobsDB()),
        web_search_enabled=True,
    )
    generated = await service._generate_with_optional_searxng(prepared, web_search_enabled=True)

    assert len(sx.queries) == 1
    assert len(llm.calls) == 1
    assert not llm.calls[0]["kwargs"].get("web_search")
    assert "BEGIN WEB SEARCH EVIDENCE" not in llm.calls[0]["prompt"]
    assert "Use only the provided company metadata" in llm.calls[0]["prompt"]
    assert generated.profile.primary_industry_code == "tech_enterprise_saas"


@pytest.mark.asyncio
async def test_searxng_error_raises_non_aborting_exception(monkeypatch):
    monkeypatch.setattr(settings, "searxng_base_url", "http://searxng:8080")
    sx = _FakeSearXNG([SearXNGSearchError("SearXNG search failed: HTTP 503", status_code=503)])
    llm = _RecordingJSONLLM([])
    service = CompanyEnrichmentService(llm=llm, searxng_client=sx)
    prepared = service._prepare_company_profile_input(
        _company(),
        cast(Any, _FakeJobsDB()),
        web_search_enabled=True,
    )

    with pytest.raises(SearXNGSearchError) as exc_info:
        await service._generate_with_optional_searxng(prepared, web_search_enabled=True)

    assert exc_info.value.abort_run is False
    assert llm.calls == []


@pytest.mark.asyncio
async def test_searxng_conditional_second_pass_on_null_industry_selects_better(monkeypatch):
    monkeypatch.setattr(settings, "searxng_base_url", "http://searxng:8080")
    sx = _FakeSearXNG(
        [
            SearXNGSearchResult(
                query="p1",
                snippets=(
                    SearXNGSnippet(title="Sparse", url="https://a.test/1", snippet="Generic page."),
                ),
            ),
            SearXNGSearchResult(
                query="p2",
                snippets=(
                    SearXNGSnippet(title="Duplicate", url="https://a.test/1/", snippet="Same URL."),
                    SearXNGSnippet(
                        title="Logistics",
                        url="https://b.test/profile",
                        snippet="Acme operates cold-chain freight logistics across APAC.",
                    ),
                ),
            ),
        ]
    )
    llm = _RecordingJSONLLM(
        [
            {
                "ai_description": "Acme is a Hong Kong company.",
                "employer_kind": "direct",
                "primary_industry_code": None,
                "confidence": 0.4,
            },
            {
                "ai_description": "Acme operates cold-chain freight logistics across APAC.",
                "employer_kind": "direct",
                "primary_industry_code": "logistics_supply_chain",
                "confidence": 0.85,
            },
        ]
    )
    service = CompanyEnrichmentService(llm=llm, searxng_client=sx)
    job = SimpleNamespace(
        title="Supply Chain Manager",
        description="Manage cold-chain freight.",
        source_classification_name="Logistics",
    )
    prepared = service._prepare_company_profile_input(
        _company(name="Acme Holdings (HK) Co., Ltd.", website="https://www.linkedin.com/company/acme"),
        cast(Any, _FakeJobsDB([job])),
        web_search_enabled=True,
    )
    generated = await service._generate_with_optional_searxng(prepared, web_search_enabled=True)

    assert len(sx.queries) == 2
    assert "site:linkedin.com" not in sx.queries[0]
    assert "Co., Ltd." not in sx.queries[1]
    assert "Supply Chain Manager" in sx.queries[1]
    assert len(llm.calls) == 2
    assert all(not call["kwargs"].get("web_search") for call in llm.calls)
    assert "cold-chain freight logistics" in llm.calls[1]["prompt"]
    assert generated.profile.primary_industry_code == "logistics_supply_chain"
    assert generated.profile.confidence == pytest.approx(0.85)


@pytest.mark.asyncio
async def test_searxng_second_pass_skipped_when_no_new_unique_snippets(monkeypatch):
    monkeypatch.setattr(settings, "searxng_base_url", "http://searxng:8080")
    sx = _FakeSearXNG(
        [
            SearXNGSearchResult(
                query="p1",
                snippets=(
                    SearXNGSnippet(title="Only Hit", url="https://only.test/about", snippet="Info."),
                ),
            ),
            SearXNGSearchResult(
                query="p2",
                snippets=(
                    SearXNGSnippet(title="Dup", url="https://ONLY.TEST/about/#top", snippet="Same."),
                ),
            ),
        ]
    )
    llm = _RecordingJSONLLM(
        [
            {
                "ai_description": "Low confidence first pass.",
                "employer_kind": "direct",
                "primary_industry_code": "tech_enterprise_saas",
                "confidence": 0.45,
            }
        ]
    )
    service = CompanyEnrichmentService(llm=llm, searxng_client=sx)
    prepared = service._prepare_company_profile_input(
        _company(name="Beta Ltd.", website=None),
        cast(Any, _FakeJobsDB()),
        web_search_enabled=True,
    )
    generated = await service._generate_with_optional_searxng(prepared, web_search_enabled=True)

    assert len(sx.queries) == 2
    assert len(llm.calls) == 1
    assert generated.profile.ai_description == "Low confidence first pass."


@pytest.mark.asyncio
async def test_searxng_second_pass_on_low_confidence_keeps_higher_score(monkeypatch):
    monkeypatch.setattr(settings, "searxng_base_url", "http://searxng:8080")
    monkeypatch.setattr(settings, "company_web_search_second_pass_confidence_threshold", 0.6)
    sx = _FakeSearXNG(
        [
            SearXNGSearchResult(
                query="p1",
                snippets=(SearXNGSnippet(title="Hit1", url="https://a.test/1", snippet="First."),),
            ),
            SearXNGSearchResult(
                query="p2",
                snippets=(SearXNGSnippet(title="Hit2", url="https://b.test/2", snippet="Second."),),
            ),
        ]
    )
    llm = _RecordingJSONLLM(
        [
            {
                "ai_description": "Pass 1 profile.",
                "employer_kind": "direct",
                "primary_industry_code": "fintech_payments",
                "confidence": 0.55,
            },
            {
                "ai_description": "Pass 2 weaker profile.",
                "employer_kind": "direct",
                "primary_industry_code": "fintech_payments",
                "confidence": 0.35,
            },
        ]
    )
    service = CompanyEnrichmentService(llm=llm, searxng_client=sx)
    prepared = service._prepare_company_profile_input(
        _company(name="Gamma Limited", website=None),
        cast(Any, _FakeJobsDB()),
        web_search_enabled=True,
    )
    generated = await service._generate_with_optional_searxng(prepared, web_search_enabled=True)

    assert len(llm.calls) == 2
    assert generated.profile.ai_description == "Pass 1 profile."
    assert generated.profile.confidence == pytest.approx(0.55)


@pytest.mark.asyncio
async def test_searxng_pass2_uses_site_drilldown_and_prioritizes_new_evidence(monkeypatch):
    monkeypatch.setattr(settings, "searxng_base_url", "http://searxng:8080")
    sx = _FakeSearXNG(
        [
            SearXNGSearchResult(
                query="p1",
                snippets=(
                    SearXNGSnippet(
                        title="Old Result",
                        url="https://old.test/1",
                        snippet="Old snippet " + ("a" * 400),
                    ),
                ),
            ),
            SearXNGSearchResult(
                query="p2",
                snippets=(
                    SearXNGSnippet(
                        title="Fresh Official Page",
                        url="https://acme.hk/about",
                        snippet="Fresh Pass-2 evidence for Acme.",
                    ),
                ),
            ),
        ]
    )
    llm = _RecordingJSONLLM(
        [
            {
                "ai_description": "Pass 1 unclear.",
                "employer_kind": "direct",
                "primary_industry_code": None,
                "confidence": 0.3,
            },
            {
                "ai_description": "Acme is a fintech company.",
                "employer_kind": "direct",
                "primary_industry_code": "fintech_payments",
                "confidence": 0.9,
            },
        ]
    )
    service = CompanyEnrichmentService(llm=llm, searxng_client=sx)
    prepared = service._prepare_company_profile_input(
        _company(name="Acme Holdings Ltd.", website="https://www.acme.hk"),
        cast(Any, _FakeJobsDB()),
        web_search_enabled=True,
    )
    await service._generate_with_optional_searxng(prepared, web_search_enabled=True)

    assert len(sx.queries) == 2
    assert "site:" not in sx.queries[0]
    assert sx.queries[1] == "site:acme.hk Acme"
    pass2_prompt = llm.calls[1]["prompt"]
    assert pass2_prompt.index("Fresh Official Page") < pass2_prompt.index("Old Result")


@pytest.mark.asyncio
async def test_searxng_pass2_dedups_urlless_snippets(monkeypatch):
    monkeypatch.setattr(settings, "searxng_base_url", "http://searxng:8080")
    sx = _FakeSearXNG(
        [
            SearXNGSearchResult(
                query="p1",
                snippets=(
                    SearXNGSnippet(title="Card", url="", snippet="Same body text."),
                ),
            ),
            SearXNGSearchResult(
                query="p2",
                snippets=(
                    SearXNGSnippet(title="card", url="", snippet="same body text."),
                ),
            ),
        ]
    )
    llm = _RecordingJSONLLM(
        [
            {
                "ai_description": "Pass 1 only.",
                "employer_kind": "direct",
                "primary_industry_code": None,
                "confidence": 0.3,
            }
        ]
    )
    service = CompanyEnrichmentService(llm=llm, searxng_client=sx)
    prepared = service._prepare_company_profile_input(
        _company(name="Delta Ltd.", website=None),
        cast(Any, _FakeJobsDB()),
        web_search_enabled=True,
    )
    generated = await service._generate_with_optional_searxng(prepared, web_search_enabled=True)

    assert len(sx.queries) == 2
    assert len(llm.calls) == 1
    assert generated.profile.ai_description == "Pass 1 only."


@pytest.mark.asyncio
async def test_searxng_gateway_llm_client_receives_web_search_false(monkeypatch):
    monkeypatch.setattr(settings, "searxng_base_url", "http://searxng:8080")
    captured_kwargs: list[dict[str, Any]] = []

    async def fake_run_structured_output(output_model, prompt, *, client, **kwargs):
        captured_kwargs.append({"prompt": prompt, "kwargs": dict(kwargs)})
        return output_model.model_validate(
            {
                "ai_description": "Gateway test company.",
                "employer_kind": "direct",
                "primary_industry_code": "tech_enterprise_saas",
                "confidence": 0.92,
            }
        )

    monkeypatch.setattr(ces_mod, "run_structured_output", fake_run_structured_output)
    gw_client = gateway.GatewayLLMClient.from_config(
        gateway.GatewayModelConfig(
            provider="custom",
            model="qwen4-low",
            litellm_model="openai/qwen4-low",
            api_key="k",
            api_base="http://litellm:4000/v1",
            api_format="openai_chat_completions",
        )
    )
    sx = _FakeSearXNG(
        [
            SearXNGSearchResult(
                query="q",
                snippets=(
                    SearXNGSnippet(title="Site", url="https://gw.test", snippet="SaaS platform."),
                ),
            )
        ]
    )
    service = CompanyEnrichmentService(llm=gw_client, searxng_client=sx)
    prepared = service._prepare_company_profile_input(
        _company(name="GW SaaS Ltd.", website="https://gw.test"),
        cast(Any, _FakeJobsDB()),
        web_search_enabled=True,
    )
    await service._generate_with_optional_searxng(prepared, web_search_enabled=True)

    assert len(captured_kwargs) == 1
    assert captured_kwargs[0]["kwargs"]["web_search"] is False


@pytest.mark.asyncio
async def test_run_service_shares_searxng_client_and_fails_single_item_without_aborting(monkeypatch):
    monkeypatch.setattr(settings, "searxng_base_url", "http://searxng:8080")
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Company.__table__.create(engine)
    CompanyEnrichmentRun.__table__.create(engine)
    CompanyEnrichmentRunItem.__table__.create(engine)
    AppRuntimeSettings.__table__.create(engine)
    factory = sessionmaker(bind=engine)
    try:
        with factory() as db:
            c1 = Company(
                company_id="c1",
                source_site="manual",
                source_company_id="c1",
                name="Good Co",
                created_at=datetime.now(timezone.utc),
            )
            c2 = Company(
                company_id="c2",
                source_site="manual",
                source_company_id="c2",
                name="Fail Co",
                created_at=datetime.now(timezone.utc),
            )
            db.add_all([c1, c2])
            db.flush()
            run = CompanyEnrichmentRun(
                id="run-sx-1",
                status="pending",
                mode="generate_missing",
                requested_limit=2,
                web_search_enabled=True,
                total_items=2,
                pending_items=2,
                completed_items=0,
                failed_items=0,
            )
            db.add(run)
            db.add_all(
                [
                    CompanyEnrichmentRunItem(
                        id="item-1", run_id=run.id, company_id=c1.id, status="pending", position=1
                    ),
                    CompanyEnrichmentRunItem(
                        id="item-2", run_id=run.id, company_id=c2.id, status="pending", position=2
                    ),
                ]
            )
            db.commit()
            good_id = c1.id

        clients_seen: list[Any] = []

        class _StubService:
            llm = object()

            async def enrich_company_id(
                self,
                company_id,
                force=False,
                web_search_enabled=False,
                *,
                meilisearch_sync_buffer=None,
                canonical_employer_id=None,
                db_semaphore=None,
                llm_client=None,
                searxng_client=None,
            ):
                clients_seen.append(searxng_client)
                if company_id == good_id:
                    return {"company_id": str(company_id), "ai_description": "OK"}
                raise SearXNGSearchError("SearXNG search failed: HTTP 503", status_code=503)

        created_clients: list[Any] = []

        class _SharedSearXNG:
            def __init__(self):
                created_clients.append(self)

        from app.ai import searxng_client as sx_mod

        monkeypatch.setattr(sx_mod, "SearXNGClient", _SharedSearXNG)
        monkeypatch.setattr(ces_mod, "SessionLocal", factory)
        monkeypatch.setattr(
            "app.services.company_enrichment_run_service.safe_llm_error_message",
            gateway.safe_llm_error_message,
        )

        with factory() as db:
            final_run = await CompanyEnrichmentRunService(db).execute_run(
                "run-sx-1", enrichment_service=_StubService()
            )
            assert final_run.completed_items == 1
            assert final_run.failed_items == 1
            assert final_run.status == "completed_with_failures"
            failed_item = (
                db.query(CompanyEnrichmentRunItem)
                .filter(CompanyEnrichmentRunItem.id == "item-2")
                .one()
            )
            assert failed_item.error_message == "SearXNG search failed: HTTP 503"
        assert len(created_clients) == 1
        assert len(clients_seen) == 2
        assert clients_seen[0] is created_clients[0]
        assert clients_seen[1] is created_clients[0]
    finally:
        engine.dispose()


@pytest.mark.asyncio
async def test_tracking_only_followup_skips_duplicate_generation_and_counts_cached_evidence(monkeypatch):
    from app.utils.run_metrics import capture_totals

    monkeypatch.setattr(settings, "searxng_base_url", "http://search.test")
    snippets = [
        SearXNGSnippet(title="Products", url="https://company.test/a", snippet="Provides payment services."),
        SearXNGSnippet(title="PRODUCTS", url="https://company.test/a?utm_content=featured", snippet="Provides  payment services."),
    ]
    search = _FakeSearXNG([
        SearXNGSearchResult(query="first", snippets=(snippets[0],), cached=True),
        SearXNGSearchResult(query="second", snippets=(snippets[1],)),
    ])
    llm = _RecordingJSONLLM([{
        "ai_description": "The company develops payment applications.",
        "employer_kind": "direct", "primary_industry_code": "fintech_payments", "confidence": 0.2,
    }])
    service = CompanyEnrichmentService(llm=llm, searxng_client=search)
    prepared = service._prepare_company_profile_input(
        _company(name="Example Ltd.", website="https://company.test"), cast(Any, _FakeJobsDB()),
        web_search_enabled=True,
    )
    with capture_totals() as totals:
        result = await service._generate_with_optional_searxng(prepared, web_search_enabled=True)
    assert result.profile.primary_industry_code == "fintech_payments"
    assert len(llm.calls) == 1
    counts = totals.snapshot()
    assert counts["cache_hits"] == counts["second_search"] == counts["unchanged_evidence"] == 1
    assert counts["search_calls"] == 2 and counts["inference_calls"] == 1
