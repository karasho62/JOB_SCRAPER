"""Regression tests for Issue #375: LLM JSON hardening, empty-response retry, and auth circuit breaker."""

from __future__ import annotations

import json
from types import SimpleNamespace
from typing import Any, cast
from uuid import uuid4

import httpx
import pytest
from pydantic import ValidationError
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.ai import gateway, llm_client
from app.ai.batch_adapter import AnthropicBatchAdapter, GeminiBatchAdapter
from app.ai.gateway import (
    AUTH_CIRCUIT_BREAKER_THRESHOLD,
    RATE_LIMIT_RETRY_DELAYS_SECONDS,
    AnthropicClient,
    GatewayLLMClient,
    GeminiClient,
    LLMUpstreamError,
    OpenAIResponsesClient,
    run_structured_output,
)
from app.ai.job_insight_extractor import JobInsightExtractor
from app.ai.schemas import JobInsightOutput
from app.database import Base
from app.models.company import Company
from app.models.company_enrichment_run import (
    CompanyEnrichmentRun,
    CompanyEnrichmentRunItem,
)
from app.models.enrichment_run import EnrichmentRun, EnrichmentRunItem
from app.models.job import Job
from app.models.manual_job import ManualJobEvidence
from app.models.source_job_attributes import SOURCE_JOB_ATTRIBUTE_TABLES
from app.services import ai_enrichment_service as ai_enrichment_mod
from app.services.ai_enrichment_service import AIEnrichmentService
from app.services.company_enrichment_run_service import CompanyEnrichmentRunService
from app.services.company_enrichment_service import CompanyEnrichmentService
from app.services.enrichment_run_service import EnrichmentRunService
from app.workflows.enrichment_batch_items import publish_job_batch_entry


class _PermissionDeniedError(Exception):
    def __init__(self, message: str = "Forbidden", *, status_code: int = 403):
        super().__init__(message)
        self.status_code = status_code


_PermissionDeniedError.__name__ = "PermissionDeniedError"


class _AuthenticationError(Exception):
    def __init__(self, message: str = "Invalid API key", *, status_code: int = 401):
        super().__init__(message)
        self.status_code = status_code


_AuthenticationError.__name__ = "AuthenticationError"


class _RateLimitError(Exception):
    def __init__(self, message: str = "Rate limit", *, retry_after: str | None = None):
        super().__init__(message)
        self.status_code = 429
        self.response = (
            SimpleNamespace(headers={"Retry-After": retry_after})
            if retry_after is not None
            else None
        )


_RateLimitError.__name__ = "RateLimitError"


async def _noop_sleep(_delay: float) -> None:
    return None


def _litellm_reply(text: str | list | None) -> dict:
    return {
        "id": "resp-375",
        "choices": [{"index": 0, "message": {"role": "assistant", "content": text}}],
    }


def _valid_insight_dict(**overrides) -> dict:
    base = {
        "summary": "Build reliable backend services with Python and PostgreSQL.",
        "skills": [
            {
                "name": "Python",
                "disposition": "match_existing",
                "existing_skill": "backend.python",
                "evidence": "Python required",
            }
        ],
        "experience": {
            "experience_level": "senior_level",
            "experience_min_years": 5,
            "experience_max_years": 8,
            "summary": "5-8 years backend engineering.",
            "evidence": ["5+ years Python"],
        },
        "related_jobs": [],
        "confidence": 0.9,
    }
    base.update(overrides)
    return base


# ---------------------------------------------------------------------------
# 1. experience.evidence clamping & schema shape drift normalization
# ---------------------------------------------------------------------------


def test_job_insight_output_clamps_experience_evidence_to_three_non_empty() -> None:
    payload = _valid_insight_dict(
        experience={
            "experience_level": "mid_level",
            "experience_min_years": 3,
            "experience_max_years": 5,
            "summary": "3-5 years experience.",
            "evidence": ["   ", "3-5 years Python", "", "FastAPI production", "SQL tuning", "Docker"],
        }
    )
    model = JobInsightOutput.model_validate(payload)
    assert model.experience.evidence == [
        "3-5 years Python",
        "FastAPI production",
        "SQL tuning",
    ]
    assert model.to_insight_dict()["experience"]["evidence"] == [
        "3-5 years Python",
        "FastAPI production",
        "SQL tuning",
    ]


@pytest.mark.parametrize(
    ("raw_experience", "expected_level", "expected_min", "expected_summary"),
    [
        (
            json.dumps(
                {
                    "experience_level": "senior_level",
                    "experience_min_years": 5,
                    "experience_max_years": None,
                    "summary": "5+ years required.",
                    "evidence": ["5+ years", "Lead engineer", "Mentoring", "Extra fourth"],
                }
            ),
            "senior_level",
            5,
            "5+ years required.",
        ),
        (
            "3-5 years of backend Python experience",
            "not_specified",
            None,
            "3-5 years of backend Python experience",
        ),
        (
            None,
            "not_specified",
            None,
            None,
        ),
    ],
)
def test_job_insight_output_normalizes_stringified_and_null_experience(
    raw_experience, expected_level, expected_min, expected_summary
) -> None:
    model = JobInsightOutput.model_validate(_valid_insight_dict(experience=raw_experience))
    assert model.experience.experience_level == expected_level
    assert model.experience.experience_min_years == expected_min
    assert model.experience.summary == expected_summary
    assert len(model.experience.evidence) <= 3


def test_job_insight_output_clamps_skills_at_20_but_keeps_related_jobs_strict() -> None:
    many_skills = [
        {"name": f"Skill{i}", "disposition": "unresolved"} for i in range(25)
    ]
    model = JobInsightOutput.model_validate(_valid_insight_dict(skills=many_skills))
    assert len(model.skills) == 20

    too_many_related = [
        {"job_id": str(uuid4()), "reason": "Match"} for _ in range(6)
    ]
    with pytest.raises(ValidationError):
        JobInsightOutput.model_validate(_valid_insight_dict(related_jobs=too_many_related))


@pytest.mark.asyncio
async def test_run_structured_output_normalizes_fenced_prose_array_wrapper_and_trailing_commas(
    monkeypatch,
) -> None:
    payload = _valid_insight_dict()
    payload["experience"]["evidence"] = ["ev1", "ev2", "ev3", "ev4"]
    payload["experience"] = json.dumps(payload["experience"])

    replies = [
        f"Here is the JSON you requested:\n```json\n[{json.dumps(payload)}]\n```\nDone.",
        json.dumps({"result": _valid_insight_dict()}),
        '{"summary": "Handle a, } inside string", "skills": [], '
        '"experience": {"experience_level": "not_specified", "evidence": [],}, '
        '"related_jobs": [], "confidence": 0.8,}',
    ]
    calls = 0

    async def fake_acompletion(**_kwargs):
        nonlocal calls
        reply = replies[calls]
        calls += 1
        return _litellm_reply(reply)

    monkeypatch.setattr(
        gateway, "_import_litellm", lambda: SimpleNamespace(acompletion=fake_acompletion)
    )
    client = AnthropicClient("sk-ant", "claude-3-5-sonnet-20241022")

    for _ in range(3):
        out = await run_structured_output(JobInsightOutput, "Extract", client=client, max_retries=0)
        assert isinstance(out, JobInsightOutput)

    assert calls == 3


@pytest.mark.asyncio
async def test_job_insight_extractor_legacy_generate_json_clamps_evidence_and_normalizes_experience() -> None:
    class _Double:
        async def generate_json(self, _prompt: str):
            return [
                _valid_insight_dict(
                    experience=json.dumps(
                        {
                            "experience_level": "mid_level",
                            "experience_min_years": 2,
                            "experience_max_years": 4,
                            "summary": "2-4 years",
                            "evidence": ["ev1", "ev2", "ev3", "ev4"],
                        }
                    )
                )
            ]

    extractor = JobInsightExtractor()
    extractor.llm = _Double()
    insight = await extractor.extract(
        title="Backend Engineer",
        description="Build Python APIs.",
        skill_taxonomy_candidates={"assignable_skill_codes": ["backend.python"]},
        related_jobs_candidates=[],
    )
    assert insight["experience"]["experience_level"] == "mid_level"
    assert insight["experience"]["evidence"] == ["ev1", "ev2", "ev3"]


def test_batch_adapter_and_publish_entry_handle_shape_drift_and_corrupt_jsonl() -> None:
    adapter = AnthropicBatchAdapter(api_key="sk-ant", model="claude-3-5-sonnet-20241022")
    wrapped_insight = _valid_insight_dict()
    wrapped_insight["experience"]["evidence"] = ["e1", "e2", "e3", "e4"]
    lines = "\n".join(
        [
            "not-json-line",
            json.dumps(
                {
                    "custom_id": "job-1",
                    "result": {
                        "type": "succeeded",
                        "message": {
                            "content": [
                                {
                                    "type": "text",
                                    "text": f"```json\n[{json.dumps(wrapped_insight)}]\n```",
                                }
                            ]
                        },
                    },
                }
            ),
        ]
    )
    results = adapter.parse_jsonl_results(lines, output_type=JobInsightOutput)
    assert len(results) == 2
    assert results[0].ok is False
    assert "not valid JSON" in (results[0].error_message or "")
    assert results[1].ok is True
    assert isinstance(results[1].parsed_output, JobInsightOutput)
    assert results[1].parsed_output.experience.evidence == ["e1", "e2", "e3"]

    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Company.__table__.create(engine, checkfirst=True)
    Job.__table__.create(engine, checkfirst=True)
    factory = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
    try:
        with factory() as db:
            comp = Company(
                company_id="batch-co",
                source_site="jobsdb",
                source_company_id="batch-co",
                name="Batch Co",
            )
            db.add(comp)
            db.flush()
            job = Job(
                id=cast(Any, uuid4()),
                job_id="jobsdb:batch-1",
                source_site="jobsdb",
                source_job_id="batch-1",
                company_id=comp.id,
                title="Engineer",
                description="Python",
            )
            db.add(job)
            db.commit()
            job_id = job.id

        ok, status, err = publish_job_batch_entry(
            resolved_factory=factory,
            ai_service=AIEnrichmentService(),
            job_id=job_id,
            parsed_output=[wrapped_insight],
            llm_status={"active_provider": "anthropic", "active_model": "claude"},
        )
        assert (ok, status, err) == (True, "completed", None)
        with factory() as db:
            saved = db.get(Job, job_id)
            assert saved is not None
            assert saved.experience_evidence == ["e1", "e2", "e3"]
    finally:
        engine.dispose()


# ---------------------------------------------------------------------------
# 2. Empty choices[0].message.content & 429 retries
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "empty_reply",
    [
        {},
        {"choices": []},
        {"choices": [{"message": {"content": ""}}]},
        {"choices": [{"message": {"content": None}}]},
    ],
)
async def test_gateway_retries_transient_empty_completion_and_recovers(
    monkeypatch, empty_reply
) -> None:
    calls = 0

    async def fake_acompletion(**_kwargs):
        nonlocal calls
        calls += 1
        if calls == 1:
            return empty_reply
        return _litellm_reply(json.dumps(_valid_insight_dict()))

    monkeypatch.setattr(
        gateway, "_import_litellm", lambda: SimpleNamespace(acompletion=fake_acompletion)
    )
    monkeypatch.setattr(gateway.asyncio, "sleep", _noop_sleep)

    client = AnthropicClient("sk-ant", "claude-3-5-sonnet-20241022")
    out = await run_structured_output(JobInsightOutput, "Extract", client=client, max_retries=0)
    assert calls == 2
    assert out.summary == "Build reliable backend services with Python and PostgreSQL."


@pytest.mark.asyncio
async def test_responses_client_retries_empty_final_message_and_recovers(monkeypatch) -> None:
    calls = 0

    class _FakeHttpClient:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return None

        async def post(self, url: str, **_kwargs):
            nonlocal calls
            calls += 1
            body = {} if calls == 1 else {
                "output": [{"type": "message", "content": [{"type": "output_text", "text": "OK"}]}]
            }
            return httpx.Response(200, json=body, request=httpx.Request("POST", url))

    monkeypatch.setattr(
        llm_client,
        "_import_httpx",
        lambda: SimpleNamespace(AsyncClient=lambda **_kw: _FakeHttpClient()),
    )
    monkeypatch.setattr(gateway.asyncio, "sleep", _noop_sleep)

    client = OpenAIResponsesClient("sk-custom", "grok-4.5", "https://relay.example/v1")
    assert await client.generate("Ping") == "OK"
    assert calls == 2


@pytest.mark.asyncio
async def test_429_uses_rate_limit_backoff_and_honors_retry_after(monkeypatch) -> None:
    calls = 0
    delays: list[float] = []

    async def fake_acompletion(**_kwargs):
        nonlocal calls
        calls += 1
        if calls <= 2:
            raise _RateLimitError("Too many requests", retry_after="4")
        return _litellm_reply("OK")

    async def record_sleep(delay: float):
        delays.append(delay)

    monkeypatch.setattr(
        gateway, "_import_litellm", lambda: SimpleNamespace(acompletion=fake_acompletion)
    )
    monkeypatch.setattr(gateway.asyncio, "sleep", record_sleep)

    client = GatewayLLMClient(
        provider="custom",
        model="grok-4.5",
        api_key="sk-custom",
        api_base="https://relay.example/v1",
        api_format="openai_chat_completions",
    )
    assert await client.generate("Ping") == "OK"
    assert calls == 3
    assert delays == [4.0, max(4.0, RATE_LIMIT_RETRY_DELAYS_SECONDS[1])]


@pytest.mark.asyncio
async def test_403_with_unavailable_text_never_retries_as_transient(monkeypatch) -> None:
    calls = 0

    async def fake_acompletion(**_kwargs):
        nonlocal calls
        calls += 1
        raise _PermissionDeniedError("service temporarily unavailable for this key", status_code=403)

    monkeypatch.setattr(
        gateway, "_import_litellm", lambda: SimpleNamespace(acompletion=fake_acompletion)
    )
    client = AnthropicClient("sk-secret-key", "claude-3-5-sonnet-20241022")

    with pytest.raises(LLMUpstreamError) as exc_info:
        await client.generate("sensitive prompt")

    assert calls == 1
    assert exc_info.value.status_code == 403
    assert exc_info.value.retryable is False
    assert exc_info.value.abort_run is False
    assert "sk-secret-key" not in str(exc_info.value)


# ---------------------------------------------------------------------------
# 3. Auth / 403 / 401 circuit breaker
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("exc_factory", "expected_status"),
    [
        (lambda: _PermissionDeniedError("forbidden", status_code=403), 403),
        (lambda: _AuthenticationError("bad key", status_code=401), 401),
    ],
)
async def test_auth_circuit_breaker_trips_after_threshold_and_fast_fails_subsequent_calls(
    monkeypatch, exc_factory, expected_status
) -> None:
    upstream_calls = 0

    async def fake_acompletion(**_kwargs):
        nonlocal upstream_calls
        upstream_calls += 1
        raise exc_factory()

    monkeypatch.setattr(
        gateway, "_import_litellm", lambda: SimpleNamespace(acompletion=fake_acompletion)
    )

    client = AnthropicClient("sk-ant-secret", "claude-3-5-sonnet-20241022")
    extractor = JobInsightExtractor()
    extractor.llm = client

    for attempt in range(1, AUTH_CIRCUIT_BREAKER_THRESHOLD):
        with pytest.raises(LLMUpstreamError) as exc_info:
            await extractor.extract(title=f"Job {attempt}", description="Python APIs")
        assert exc_info.value.status_code == expected_status
        assert exc_info.value.abort_run is False

    # Threshold call opens the circuit and flags abort_run=True
    with pytest.raises(LLMUpstreamError) as tripped_exc:
        await extractor.extract(title="Job 3", description="Python APIs")
    assert tripped_exc.value.status_code == expected_status
    assert tripped_exc.value.abort_run is True
    assert upstream_calls == AUTH_CIRCUIT_BREAKER_THRESHOLD

    # Subsequent calls fail-fast with ZERO upstream requests
    for idx in range(10):
        with pytest.raises(LLMUpstreamError) as open_exc:
            await extractor.extract(title=f"Job fast-fail {idx}", description="Python APIs")
        assert open_exc.value.abort_run is True
        assert open_exc.value.status_code == expected_status
        assert "circuit breaker open" in str(open_exc.value)
        assert "sk-ant-secret" not in str(open_exc.value)

    assert upstream_calls == AUTH_CIRCUIT_BREAKER_THRESHOLD


@pytest.mark.asyncio
async def test_auth_circuit_breaker_resets_on_success_and_recovers_after_cooldown(
    monkeypatch,
) -> None:
    clock = [100.0]
    monkeypatch.setattr(gateway.time, "monotonic", lambda: clock[0])

    outcomes: list[object] = [
        _PermissionDeniedError(status_code=403),
        _PermissionDeniedError(status_code=403),
        _litellm_reply("ok"),  # resets consecutive count to 0
        _PermissionDeniedError(status_code=403),
        _PermissionDeniedError(status_code=403),
        _PermissionDeniedError(status_code=403),  # trips threshold=3
        _litellm_reply("recovered-after-cooldown"),
    ]
    upstream_calls = 0

    async def fake_acompletion(**_kwargs):
        nonlocal upstream_calls
        upstream_calls += 1
        outcome = outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    monkeypatch.setattr(
        gateway, "_import_litellm", lambda: SimpleNamespace(acompletion=fake_acompletion)
    )

    client = GeminiClient("gem-key", "gemini-2.5-flash")
    # 2 failures -> 1 success -> resets streak
    for _ in range(2):
        with pytest.raises(LLMUpstreamError) as err:
            await client.generate("Ping")
        assert err.value.abort_run is False
    assert await client.generate("Ping") == "ok"

    # 3 more consecutive failures -> trips
    for idx in range(3):
        with pytest.raises(LLMUpstreamError) as err:
            await client.generate("Ping")
        assert err.value.abort_run is (idx == 2)
    assert upstream_calls == 6

    # Immediately blocked without upstream call
    with pytest.raises(LLMUpstreamError) as blocked:
        await client.generate("Ping")
    assert blocked.value.abort_run is True
    assert upstream_calls == 6

    # Advance past cooldown (60s) -> half-open probe succeeds & closes circuit
    clock[0] += 61.0
    assert await client.generate("Ping") == "recovered-after-cooldown"
    assert upstream_calls == 7


@pytest.mark.asyncio
async def test_batch_adapters_mark_401_and_403_abort_run() -> None:
    transport = httpx.MockTransport(
        lambda _req: httpx.Response(403, json={"error": {"message": "Permission denied"}})
    )
    gem = GeminiBatchAdapter(
        api_key="bad",
        http_client_factory=lambda: httpx.AsyncClient(transport=transport),
    )
    with pytest.raises(LLMUpstreamError) as gem_exc:
        await gem.poll_batch("batches/1")
    assert gem_exc.value.status_code == 403
    assert gem_exc.value.abort_run is True

    ant = AnthropicBatchAdapter(
        api_key="bad",
        http_client_factory=lambda: httpx.AsyncClient(transport=transport),
    )
    with pytest.raises(LLMUpstreamError) as ant_exc:
        await ant.poll_batch("msgbatch_1")
    assert ant_exc.value.status_code == 403
    assert ant_exc.value.abort_run is True


@pytest.mark.asyncio
async def test_enrichment_run_aborts_immediately_on_403_circuit_breaker(
    monkeypatch, tmp_path
) -> None:
    db_file = tmp_path / "run_abort.db"
    engine = create_engine(
        f"sqlite:///{db_file}",
        connect_args={"check_same_thread": False, "timeout": 30},
    )
    Base.metadata.create_all(
        engine,
        tables=[
            Company.__table__,
            Job.__table__,
            ManualJobEvidence.__table__,
            *SOURCE_JOB_ATTRIBUTE_TABLES,
            EnrichmentRun.__table__,
            EnrichmentRunItem.__table__,
        ],
    )
    factory = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)

    upstream_calls = 0

    async def fake_acompletion(**_kwargs):
        nonlocal upstream_calls
        upstream_calls += 1
        raise _PermissionDeniedError("forbidden", status_code=403)

    monkeypatch.setattr(
        gateway, "_import_litellm", lambda: SimpleNamespace(acompletion=fake_acompletion)
    )
    monkeypatch.setattr(ai_enrichment_mod, "SessionLocal", factory)
    monkeypatch.setattr(
        "app.services.ai_enrichment_service.JobRecommendationService.recommend_for_job",
        lambda *_args, **_kwargs: [],
    )
    monkeypatch.setattr(
        "app.services.ai_enrichment_service.CurrentSkillEnrichment.build_skill_prompt",
        lambda *_args, **_kwargs: {
            "existing_skills": [],
            "assignable_skill_codes": [],
        },
    )

    try:
        with factory() as db:
            comp = Company(
                company_id="abort-co",
                source_site="manual",
                source_company_id="abort-co",
                name="Abort Co",
            )
            db.add(comp)
            db.flush()
            jobs = []
            for idx in range(20):
                job = Job(
                    id=cast(Any, uuid4()),
                    job_id=f"manual:abort-{idx}",
                    source_site="manual",
                    source_job_id=f"abort-{idx}",
                    company_id=comp.id,
                    title=f"Abort Role {idx}",
                    description=f"Unique Python role {idx} description text.",
                )
                db.add(job)
                db.flush()
                db.add(
                    ManualJobEvidence(
                        job_id=job.id,
                        evidence_hash=f"{idx:064x}",
                        operator_authored_fields=["title", "description"],
                    )
                )
                jobs.append(job)
            run_svc = EnrichmentRunService(db)
            run = run_svc._create_run("manual_pending", [str(j.id) for j in jobs])
            db.commit()
            assert run.id is not None
            run_id = run.id

        client = AnthropicClient("sk-ant-secret-key", "claude-3-5-sonnet-20241022")
        monkeypatch.setattr(
            "app.ai.llm_client.resolve_current_llm_runtime",
            lambda _scope="jobs": (
                client,
                {"active_provider": "anthropic", "active_model": "claude-3-5-sonnet-20241022"},
            ),
        )

        ai_service = AIEnrichmentService()
        ai_service.insight_extractor = JobInsightExtractor()

        with factory() as db:
            run_svc = EnrichmentRunService(db)
            cast(Any, run_svc)._resolve_run_concurrency = lambda: 1
            with pytest.raises(LLMUpstreamError) as exc_info:
                await run_svc.execute_run(run_id, enrichment_service=ai_service)

        assert exc_info.value.abort_run is True
        assert upstream_calls == AUTH_CIRCUIT_BREAKER_THRESHOLD

        with factory() as db:
            finished = db.get(EnrichmentRun, run_id)
            assert finished is not None
            assert finished.status == "failed"
            assert finished.pending_items == 0
            assert finished.failed_items == 20
            assert "403" in (finished.error_message or "")
            assert "sk-ant-secret-key" not in (finished.error_message or "")
    finally:
        engine.dispose()


@pytest.mark.asyncio
async def test_company_enrichment_run_aborts_immediately_on_403_circuit_breaker(
    monkeypatch, tmp_path
) -> None:
    db_file = tmp_path / "company_abort.db"
    engine = create_engine(
        f"sqlite:///{db_file}",
        connect_args={"check_same_thread": False, "timeout": 30},
    )
    for model in (Company, Job, CompanyEnrichmentRun, CompanyEnrichmentRunItem):
        model.__table__.create(engine, checkfirst=True)
    factory = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)

    upstream_calls = 0

    async def fake_acompletion(**_kwargs):
        nonlocal upstream_calls
        upstream_calls += 1
        raise _PermissionDeniedError("forbidden", status_code=403)

    monkeypatch.setattr(
        gateway, "_import_litellm", lambda: SimpleNamespace(acompletion=fake_acompletion)
    )
    monkeypatch.setattr(
        "app.services.company_enrichment_service.SessionLocal", factory
    )

    try:
        with factory() as db:
            companies = []
            for idx in range(10):
                comp = Company(
                    company_id=f"jobsdb:comp-abort-{idx}",
                    source_site="jobsdb",
                    source_company_id=f"comp-abort-{idx}",
                    name=f"Abort Employer {idx}",
                )
                db.add(comp)
                companies.append(comp)
            db.flush()
            run_svc = CompanyEnrichmentRunService(db)
            run = run_svc.create_pending_run(
                mode="generate_missing",
                requested_limit=10,
                company_ids=[str(c.id) for c in companies],
            )
            assert run is not None
            assert run.id is not None
            db.commit()
            run_id = run.id

        client = AnthropicClient("sk-ant-company-secret", "claude-3-5-sonnet-20241022")
        company_service = CompanyEnrichmentService(llm=client)

        with factory() as db:
            run_svc = CompanyEnrichmentRunService(db)
            cast(Any, run_svc)._resolve_run_concurrency = lambda: 1
            failed_run = await run_svc.execute_run(
                run_id, enrichment_service=company_service
            )

        assert failed_run.status == "failed"
        assert failed_run.failed_items == 10
        assert failed_run.pending_items == 0
        assert upstream_calls == AUTH_CIRCUIT_BREAKER_THRESHOLD
        assert "403" in (failed_run.error_message or "")
        assert "sk-ant-company-secret" not in (failed_run.error_message or "")
    finally:
        engine.dispose()
