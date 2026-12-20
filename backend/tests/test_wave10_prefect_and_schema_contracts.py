"""Wave 10F contract guards for Prefect deployments/tasks and Pydantic schemas (Issue #534)."""

from __future__ import annotations

import ast
import importlib
import inspect
import pkgutil
import re
from collections.abc import Callable
from pathlib import Path
from typing import Any, cast
from uuid import uuid4

import httpx
import pytest
from prefect.cache_policies import NO_CACHE
from pydantic import BaseModel, ValidationError

import app.schemas as schemas_pkg
from app.leads.triage_service import (
    discover_linkedin_hiring_posts_task,
    linkedin_hiring_posts_triage_flow,
    linkedin_social_capture_flow,
    triage_social_hiring_post_task,
)
from app.main import app
from app.schemas.company import CompanyClassificationUpdateSchema, CompanyCreateSchema
from app.schemas.crawl_control import (
    AutomationCreateRequestV1,
    AutomationUpdateRequestV1,
)
from app.schemas.job import ManualJobCreateSchema
from app.schemas.job_intelligence import CompanyEnrichmentRunCreateSchema
from app.schemas.leads import (
    LeadDismissRequestSchema,
    LeadPromoteRequestSchema,
    SocialCaptureConfigUpdateSchema,
    SocialCaptureTriggerRequestSchema,
)
from app.schemas.linkedin_keyword_pack import LinkedInKeywordCsvConfirmRequestV1
from app.schemas.offertoday_keyword_pack import OfferTodayKeywordCsvConfirmRequestV1
from app.schemas.scraper_pacing import ScraperPacingSettingsUpdate
from app.sources.offertoday.listing.condition_executor import (
    run_offertoday_listing_condition_task,
)
from app.sources.offertoday.listing.page_fetcher import (
    fetch_offertoday_listing_page_task,
)
from app.workflows import crawl_flows, enrichment_flows, linkedin_flows, schedule_sync
from app.workflows.prefect_runtime import (
    COMPANY_ENRICHMENT_DEPLOYMENT_NAME,
    CRAWL_DEPLOYMENT_NAME,
    CRAWLER_WORK_POOL,
    DEFAULT_WORK_POOL,
    JOB_ENRICHMENT_DEPLOYMENT_NAME,
    LINKEDIN_POSTS_TRIAGE_DEPLOYMENT_NAME,
    LINKEDIN_SOCIAL_CAPTURE_DEPLOYMENT_NAME,
    SCHEDULED_AUTOMATION_DEPLOYMENT_NAME,
    PrefectOrchestrator,
)
from scripts import serve_prefect_flows

_REPO_ROOT = Path(__file__).resolve().parents[2]
_BACKEND_DIR = Path(__file__).resolve().parents[1]
_SMOKE_SH_PATH = _REPO_ROOT / "deploy" / "nas" / "smoke.sh"


def _collect_openapi_refs(node: Any) -> set[str]:
    refs: set[str] = set()
    if isinstance(node, dict):
        ref = node.get("$ref")
        if isinstance(ref, str):
            refs.add(ref)
        for value in node.values():
            refs.update(_collect_openapi_refs(value))
    elif isinstance(node, list):
        for item in node:
            refs.update(_collect_openapi_refs(item))
    return refs


def test_prefect_deployments_match_orchestrator_pools_schedules_and_smoke_script() -> None:
    """All 9 serve_prefect_flows deployments align with PrefectOrchestrator and NAS smoke.sh."""
    deployments = serve_prefect_flows.build_deployments(work_pools=True)
    by_full_name = {f"{dep.flow_name}/{dep.name}": dep for dep in deployments}
    by_slug = {dep.name: dep for dep in deployments}

    expected_pools = {
        CRAWL_DEPLOYMENT_NAME: CRAWLER_WORK_POOL,
        SCHEDULED_AUTOMATION_DEPLOYMENT_NAME: CRAWLER_WORK_POOL,
        "nas-control-flow/nas-control": CRAWLER_WORK_POOL,
        JOB_ENRICHMENT_DEPLOYMENT_NAME: DEFAULT_WORK_POOL,
        COMPANY_ENRICHMENT_DEPLOYMENT_NAME: DEFAULT_WORK_POOL,
        "poll-batch-enrichment-runs-flow/poll-batch-enrichment-runs": DEFAULT_WORK_POOL,
        "linkedin-jobs-crawl-flow/linkedin-jobs-crawl": CRAWLER_WORK_POOL,
        LINKEDIN_POSTS_TRIAGE_DEPLOYMENT_NAME: DEFAULT_WORK_POOL,
        LINKEDIN_SOCIAL_CAPTURE_DEPLOYMENT_NAME: CRAWLER_WORK_POOL,
    }
    assert set(by_full_name) == set(expected_pools)
    for full_name, expected_pool in expected_pools.items():
        assert by_full_name[full_name].work_pool_name == expected_pool

    poll_dep = by_slug["poll-batch-enrichment-runs"]
    assert len(poll_dep.schedules) == 1
    assert int(poll_dep.schedules[0].schedule.interval.total_seconds()) == 300
    control = by_slug["nas-control"]
    assert len(control.schedules) == 1
    assert int(control.schedules[0].schedule.interval.total_seconds()) == 120
    for slug, dep in by_slug.items():
        if slug not in {"poll-batch-enrichment-runs", "nas-control"}:
            assert list(dep.schedules or []) == []

    smoke_text = _SMOKE_SH_PATH.read_text(encoding="utf-8")
    match = re.search(r"expected = (\{[^}]+\})", smoke_text, re.DOTALL)
    assert match is not None, f"Could not parse expected deployments in {_SMOKE_SH_PATH}"
    smoke_expected = ast.literal_eval(match.group(1))
    assert isinstance(smoke_expected, set)
    assert set(by_slug) == smoke_expected


def test_prefect_trigger_payloads_bind_cleanly_to_flow_signatures() -> None:
    """Parameters emitted by PrefectOrchestrator and schedule_sync match @flow signatures."""
    captured: list[tuple[str, dict[str, Any]]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "GET" and "/deployments/name/" in path:
            slug = path.rsplit("/", 1)[-1]
            return httpx.Response(200, json={"id": f"dep-{slug}", "name": slug, "flow_id": "flow-1"})
        if request.method == "POST" and path.endswith("/create_flow_run"):
            import json

            payload = json.loads(request.content.decode("utf-8"))
            captured.append((path, payload))
            return httpx.Response(201, json={"id": "run-123"})
        if request.method in {"POST", "PATCH"}:
            return httpx.Response(200, json={"id": "dep-patched"})
        raise AssertionError(f"Unexpected Prefect request: {request.method} {path}")

    client = httpx.Client(transport=httpx.MockTransport(handler), trust_env=False)
    orchestrator = PrefectOrchestrator(
        api_url="http://prefect-server:4200/api",
        ui_base_url="http://localhost:4200",
        enabled=True,
        http_client=client,
    )
    assert orchestrator.timeout_seconds == 2.0
    assert orchestrator._client() is client

    job_id = str(uuid4())
    plan_id = str(uuid4())
    run_id = str(uuid4())
    assert orchestrator.trigger_crawl_flow(
        job_id,
        plan_id,
        source_site="jobsdb",
        crawl_phase="listing",
        crawl_mode="headless",
    ).triggered
    assert orchestrator.trigger_job_enrichment_flow(run_id, execution_mode="batch").triggered
    assert orchestrator.trigger_company_enrichment_flow(run_id, execution_mode="interactive").triggered
    assert orchestrator.trigger_linkedin_posts_triage_flow(
        queries=["python"],
        provider="serper",
        limit_per_query=5,
        date_posted="past-week",
        include_pending=False,
        retry_failed=True,
    ).triggered
    assert orchestrator.trigger_linkedin_social_capture_flow(
        run_id,
        provider="linkedin_cdp",
        trigger_source="scheduled",
    ).triggered

    flows_in_order: list[Any] = [
        crawl_flows.crawl_dispatch_flow,
        enrichment_flows.job_enrichment_run_flow,
        enrichment_flows.canonical_employer_enrichment_flow,
        linkedin_hiring_posts_triage_flow,
        linkedin_social_capture_flow,
    ]
    assert len(captured) == len(flows_in_order)
    for flow_obj, (_path, payload) in zip(flows_in_order, captured, strict=True):
        fn = cast(Callable[..., Any], getattr(flow_obj, "fn", flow_obj))
        inspect.signature(fn).bind(**payload["parameters"])

    schedule_fn = cast(
        Callable[..., Any],
        getattr(
            crawl_flows.scheduled_automation_dispatch_flow,
            "fn",
            crawl_flows.scheduled_automation_dispatch_flow,
        ),
    )
    inspect.signature(schedule_fn).bind(automation_id=str(uuid4()))
    assert callable(schedule_sync.sync_schedule_deployment)
    assert callable(schedule_sync.sync_social_capture_schedule)


def test_prefect_task_retries_delays_and_cache_policies_follow_safety_rules() -> None:
    """Browser/fetch tasks never auto-retry blindly; idempotent side-effect tasks bound retries."""
    no_retry_tasks: tuple[Any, ...] = (
        crawl_flows.run_listing_task,
        crawl_flows.run_detail_task,
        linkedin_flows.fetch_linkedin_search_page_task,
        linkedin_flows.fetch_linkedin_job_detail_task,
        fetch_offertoday_listing_page_task,
        run_offertoday_listing_condition_task,
    )
    for no_retry_task in no_retry_tasks:
        assert no_retry_task.retries == 0

    no_cache_tasks: tuple[Any, ...] = (
        crawl_flows.run_listing_task,
        crawl_flows.run_detail_task,
        crawl_flows.ingest_crawled_job_task,
        crawl_flows.sync_meilisearch_task,
        linkedin_flows.fetch_linkedin_search_page_task,
        linkedin_flows.fetch_linkedin_job_detail_task,
        linkedin_flows.ingest_linkedin_job_task,
    )
    for no_cache_task in no_cache_tasks:
        assert no_cache_task.cache_policy is NO_CACHE

    bounded_retry_tasks: tuple[tuple[Any, int, int], ...] = (
        (crawl_flows.ingest_crawled_job_task, 2, 10),
        (crawl_flows.sync_meilisearch_task, 2, 5),
        (linkedin_flows.ingest_linkedin_job_task, 2, 5),
        (enrichment_flows.submit_job_batch_enrichment_task, 1, 15),
        (discover_linkedin_hiring_posts_task, 1, 30),
        (triage_social_hiring_post_task, 1, 15),
    )
    for retry_task, expected_retries, expected_delay in bounded_retry_tasks:
        assert retry_task.retries == expected_retries
        assert retry_task.retry_delay_seconds == expected_delay

    owned_client = PrefectOrchestrator(enabled=False)._client()
    try:
        assert owned_client.timeout.read == 2.0
    finally:
        owned_client.close()


def test_pydantic_schemas_have_no_legacy_config_or_dead_classes_and_valid_json_schema() -> None:
    """Every app/schemas BaseModel uses ConfigDict, builds JSON schema, and is referenced."""
    schemas_dir = _BACKEND_DIR / "app" / "schemas"
    schema_texts = {
        path.name: path.read_text(encoding="utf-8")
        for path in sorted(schemas_dir.glob("*.py"))
    }
    external_texts = "\n".join(
        path.read_text(encoding="utf-8")
        for root_name in ("app", "tests", "scripts")
        for path in (_BACKEND_DIR / root_name).rglob("*.py")
        if "schemas" not in path.parts
    )

    total_models = 0
    for mod_info in sorted(pkgutil.iter_modules(schemas_pkg.__path__), key=lambda m: m.name):
        mod = importlib.import_module(f"app.schemas.{mod_info.name}")
        models = [
            (name, obj)
            for name, obj in inspect.getmembers(mod, inspect.isclass)
            if issubclass(obj, BaseModel)
            and obj is not BaseModel
            and obj.__module__ == mod.__name__
        ]
        assert models, f"Schema module app.schemas.{mod_info.name} defines no BaseModel classes"
        for name, model_cls in models:
            total_models += 1
            assert not hasattr(model_cls, "Config"), (
                f"{mod_info.name}.{name} must use ConfigDict instead of legacy class Config"
            )
            json_schema = model_cls.model_json_schema()
            assert isinstance(json_schema, dict)
            fname = f"{mod_info.name}.py"
            used_externally = name in external_texts
            used_in_other_schemas = any(
                name in txt for other_name, txt in schema_texts.items() if other_name != fname
            )
            used_within_module = schema_texts[fname].count(name) > 1
            assert used_externally or used_in_other_schemas or used_within_module, (
                f"Dead/unused Pydantic schema class detected: {fname}::{name}"
            )

    assert total_models >= 120
    for exported_name in schemas_pkg.__all__:
        assert hasattr(schemas_pkg, exported_name), f"Missing schemas.__all__ symbol: {exported_name}"


def test_mutation_schemas_forbid_extra_fields_and_openapi_refs_resolve() -> None:
    """Mutation/command schemas reject extra fields and every OpenAPI $ref resolves cleanly."""
    strict_mutation_models: tuple[type[BaseModel], ...] = (
        CompanyCreateSchema,
        CompanyClassificationUpdateSchema,
        ManualJobCreateSchema,
        CompanyEnrichmentRunCreateSchema,
        LeadDismissRequestSchema,
        LeadPromoteRequestSchema,
        SocialCaptureConfigUpdateSchema,
        SocialCaptureTriggerRequestSchema,
        AutomationCreateRequestV1,
        AutomationUpdateRequestV1,
        ScraperPacingSettingsUpdate,
        LinkedInKeywordCsvConfirmRequestV1,
        OfferTodayKeywordCsvConfirmRequestV1,
    )
    for model_cls in strict_mutation_models:
        assert model_cls.model_config.get("extra") == "forbid", (
            f"{model_cls.__name__} must declare extra='forbid'"
        )
        with pytest.raises(ValidationError):
            model_cls.model_validate({"__unexpected_wave10_field__": True})

    spec = app.openapi()
    component_schemas = (spec.get("components") or {}).get("schemas") or {}
    refs = _collect_openapi_refs(spec)
    assert refs
    for ref in sorted(refs):
        prefix = "#/components/schemas/"
        assert ref.startswith(prefix), f"Unexpected OpenAPI $ref format: {ref}"
        schema_name = ref.removeprefix(prefix)
        assert schema_name in component_schemas, f"Dangling OpenAPI $ref: {ref}"


def test_work_pool_reapply_preserves_paused_and_inactive_schedules(monkeypatch):
    from types import SimpleNamespace

    module = serve_prefect_flows
    monkeypatch.setattr(module, "ensure_work_pools", lambda _: None)
    seen = []
    deployment = SimpleNamespace(
        name="nas-control", flow_name="nas-control-flow", work_pool_name="crawler",
        paused=False, schedules=[SimpleNamespace(active=True)],
        apply=lambda **_: seen.append((deployment.paused, deployment.schedules[0].active)),
    )
    monkeypatch.setattr(module, "build_deployments", lambda **_: [deployment])
    real_client = httpx.Client
    state = {"paused": True, "schedules": [{"active": False}]}
    transport = httpx.MockTransport(lambda _: httpx.Response(200, json=state))
    monkeypatch.setattr(httpx, "Client", lambda **kwargs: real_client(transport=transport, **kwargs))
    module.deploy_work_pool_deployments("http://prefect.test/api")
    assert seen == [(True, False)]
    state["schedules"] = [{"active": True}, {"active": True}]
    with pytest.raises(ValueError, match="Unexpected timer inventory"):
        module.deploy_work_pool_deployments("http://prefect.test/api")
    assert len(seen) == 1
