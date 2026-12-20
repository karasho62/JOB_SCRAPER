from __future__ import annotations

import json
import os
from pathlib import Path
from uuid import UUID, uuid4

import httpx
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.api.settings import router as settings_router
from app.config import Settings
from app.crawl_control.contracts import (
    AuthoredCrawlScopeV1,
    DetailSettingsV1,
    EntireSnapshotDetailLimitV1,
    ListingBatchBacklogScopeV1,
    ListingSettingsV1,
)
from app.crawl_control.dispatch_plan_contracts import OneOffRunV1
from app.crawl_control.dispatch_plan_service import DispatchPlanService
from app.crawl_control.runtime_authority import load_worker_startup_input
from app.database import Base, get_db
from app.models.crawl_dispatch_plan import CRAWL_DISPATCH_PLAN_TABLES
from app.models.crawl_job import CrawlJob, CrawlJobEvent
from app.models.crawl_job_execution import CrawlJobExecution
from app.models.crawl_job_listing import CrawlJobListing
from app.models.crawl_run import CrawlRun
from app.models.schedule import (
    AutomationDeleteReview,
    ScheduleExecution,
    ScrapeSchedule,
)
from app.models.scraper_pacing_settings import ScraperPacingSettings
from app.models.source_classification import SourceClassification
from app.repositories.crawl_job_repository import CrawlJobRepository
from app.scraper.category_scraper import CategoryListScraper
from app.scraper.jobsdb_browser_detail_scraper import JobsDBBrowserDetailScraper
from app.scraper.manual_action import (
    ManualActionRequiredError,
    build_session_recovery_manual_action,
    normalize_manual_action_payload,
)
from app.services.crawl_job_dispatch_service import CrawlJobDispatchService
from app.services.runtime_capabilities_service import (
    _host_manual_action_helper_capability,
)
from app.services.scraper_pacing_settings_service import POLITE_PACING_BY_SOURCE
from app.services.source_classification_registry import SourceClassificationRegistry
from app.source_classifications.adapters.jobsdb import (
    JobsDBSourceClassificationAdapter,
    JobStreetSGSourceClassificationAdapter,
)
from app.workflows import crawl_flows
from app.workflows.prefect_runtime import PrefectOrchestrator, PrefectTriggerResult
from scripts import jobsdb_standalone_crawl as jobsdb_crawl
from scripts import prepare_headed_crawl_worker_host as host_prep
from scripts import serve_prefect_flows


@compiles(PG_UUID, "sqlite")
def _compile_pg_uuid_sqlite(_type, _compiler, **_kwargs):
    return "CHAR(36)"


def _create_dispatch_db():
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    tables = (
        SourceClassification.__table__,
        ScrapeSchedule.__table__,
        CrawlJob.__table__,
        CrawlJobEvent.__table__,
        CrawlJobExecution.__table__,
        CrawlRun.__table__,
        CrawlJobListing.__table__,
        *CRAWL_DISPATCH_PLAN_TABLES,
        ScheduleExecution.__table__,
        AutomationDeleteReview.__table__,
        ScraperPacingSettings.__table__,
    )
    Base.metadata.create_all(engine, tables=tables)
    factory = sessionmaker(bind=engine)
    return engine, factory


def test_polite_pacing_presets_api_persists_all_five_sources() -> None:
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(
        engine,
        tables=(ScraperPacingSettings.__table__, CrawlJob.__table__),
    )
    factory = sessionmaker(bind=engine)

    app = FastAPI()
    app.include_router(settings_router)

    def _override_db():
        db = factory()
        try:
            yield db
        finally:
            db.close()

    app.dependency_overrides[get_db] = _override_db
    client = TestClient(app)

    try:
        bulk = client.post("/api/settings/scraper-pacing/polite-preset")
        assert bulk.status_code == 200
        payload = bulk.json()
        assert payload["active_detail_task_count"] == 0
        items_by_source = {item["source_site"]: item for item in payload["items"]}
        from app.services.source_sites import ACTIVE_CRAWL_SOURCE_SITES

        assert set(items_by_source) == set(ACTIVE_CRAWL_SOURCE_SITES)
        for source_site, expected in POLITE_PACING_BY_SOURCE.items():
            item = items_by_source[source_site]
            assert item["interval_min_seconds"] == expected.interval_min_seconds
            assert item["interval_max_seconds"] == expected.interval_max_seconds
            assert item["burst_size"] == expected.burst_size
            assert item["burst_pause_seconds"] == expected.burst_pause_seconds

        # Reset one source to aggressive defaults, then re-apply single-source polite preset.
        reset_resp = client.post("/api/settings/scraper-pacing/linkedin/reset")
        assert reset_resp.status_code == 200
        assert reset_resp.json()["interval_min_seconds"] == 1.0

        single_resp = client.post("/api/settings/scraper-pacing/linkedin/polite-preset")
        assert single_resp.status_code == 200
        single_data = single_resp.json()
        assert single_data["source_site"] == "linkedin"
        assert single_data["interval_min_seconds"] == 5.0
        assert single_data["interval_max_seconds"] == 10.0
        assert single_data["burst_size"] == 8
        assert single_data["burst_pause_seconds"] == 90.0

        # Confirm persistence on GET.
        get_resp = client.get("/api/settings/scraper-pacing")
        assert get_resp.status_code == 200
        persisted = {item["source_site"]: item for item in get_resp.json()["items"]}
        assert persisted["linkedin"]["burst_pause_seconds"] == 90.0
        assert persisted["jobsdb"]["interval_min_seconds"] == 4.0
        assert persisted["jobstreet_sg"]["interval_max_seconds"] == 8.0
        assert persisted["ctgoodjobs"]["interval_min_seconds"] == 3.5
        assert persisted["offertoday"]["burst_size"] == 15

        bad_resp = client.post("/api/settings/scraper-pacing/unknown_source/polite-preset")
        assert bad_resp.status_code == 422
    finally:
        engine.dispose()


def test_config_defaults_and_source_isolated_manual_action_profiles() -> None:
    fresh_settings = Settings(_env_file=None)
    assert fresh_settings.scraper_min_delay == 3.0
    assert fresh_settings.scraper_max_delay == 6.0
    assert fresh_settings.jobsdb_headed_browser_user_data_dir is not None
    assert fresh_settings.jobsdb_headed_browser_user_data_dir.endswith(
        "jobsdb-browser-profile"
    )

    shared_default = str(
        Path("backend/runtime/manual_actions/jobsdb-browser-profile")
    )
    sg_payload = normalize_manual_action_payload(
        {
            "source_site": "jobstreet_sg",
            "classification": "waf_challenge",
            "resume_supported": True,
        },
        source_site="jobstreet_sg",
        default_browser_channel="msedge",
        default_browser_profile_path=shared_default,
    )
    ct_payload = normalize_manual_action_payload(
        {
            "source_site": "ctgoodjobs",
            "classification": "waf_challenge",
            "resume_supported": True,
        },
        source_site="ctgoodjobs",
        default_browser_channel="msedge",
        default_browser_profile_path=shared_default,
    )
    assert Path(sg_payload["browser_profile_path"]).name == "jobstreet-sg-browser-profile"
    assert Path(ct_payload["browser_profile_path"]).name == "ctgoodjobs-browser-profile"

    # Explicit profile on event is never overwritten.
    explicit = normalize_manual_action_payload(
        {
            "source_site": "ctgoodjobs",
            "classification": "waf_challenge",
            "resume_supported": True,
            "browser_profile_path": "/custom/explicit/profile",
        },
        source_site="ctgoodjobs",
        default_browser_channel="msedge",
        default_browser_profile_path=shared_default,
    )
    assert explicit["browser_profile_path"] == "/custom/explicit/profile"


def test_prepare_headed_host_reuses_backend_venv_without_requirements_file(
    tmp_path: Path,
) -> None:
    paths = host_prep.resolve_runtime_paths(repo_root=tmp_path, browser_channel="msedge")
    assert not paths.requirements_file.exists()

    project_venv_dir = paths.backend_dir / ".venv"
    project_venv_python = host_prep._venv_python_path(project_venv_dir)
    project_venv_python.parent.mkdir(parents=True, exist_ok=True)
    project_venv_python.write_text("", encoding="utf-8")

    commands: list[list[str]] = []
    result = host_prep.ensure_headed_host_runtime(
        paths,
        command_runner=lambda cmd, **_kwargs: commands.append(cmd),
        project_venv_probe=lambda py: py == project_venv_python,
    )

    assert commands == []
    assert result.venv_dir == project_venv_dir
    assert result.venv_python == project_venv_python
    assert result.profile_dir.is_dir()
    for dir_name in host_prep.MANUAL_ACTION_PROFILE_DIRS:
        assert (paths.backend_dir / "runtime" / "manual_actions" / dir_name).is_dir()


def test_prepare_headed_host_provisions_from_inline_packages_without_requirements_file(
    tmp_path: Path,
) -> None:
    paths = host_prep.resolve_runtime_paths(repo_root=tmp_path, browser_channel="chromium")
    assert not paths.requirements_file.exists()

    commands: list[list[str]] = []

    def fake_runner(cmd: list[str], **_kwargs) -> None:
        commands.append(cmd)
        if "-m" in cmd and "venv" in cmd:
            paths.venv_python.parent.mkdir(parents=True, exist_ok=True)
            paths.venv_python.write_text("", encoding="utf-8")
            (paths.venv_dir / "pyvenv.cfg").write_text(
                f"include-system-site-packages = true\nexecutable = {os.path.abspath(__file__)}\n",
                encoding="utf-8",
            )

    result = host_prep.ensure_headed_host_runtime(
        paths,
        bootstrap_python=["python3"],
        command_runner=fake_runner,
        project_venv_probe=lambda _py: False,
    )

    assert result.venv_dir == paths.venv_dir
    assert len(commands) == 2
    assert commands[0][:4] == ["python3", "-m", "venv", "--system-site-packages"]
    assert commands[1][:6] == [
        str(paths.venv_python),
        "-m",
        "pip",
        "install",
        "--prefer-binary",
        "--disable-pip-version-check",
    ]
    for pkg in host_prep.HEADED_HOST_PACKAGES:
        assert pkg in commands[1]
    assert paths.requirements_marker_file.exists()

    # Second call with identical package hash skips pip install.
    commands.clear()
    host_prep.ensure_headed_host_runtime(
        paths,
        bootstrap_python=["python3"],
        command_runner=fake_runner,
        project_venv_probe=lambda _py: False,
    )
    assert commands == []


def test_runtime_capabilities_expose_quick_start_and_windows_commands() -> None:
    cap = _host_manual_action_helper_capability()
    assert cap["manual_start_command"] == (
        "python3 scripts/prepare_headed_crawl_worker_host.py && "
        ".host_worker_venv/bin/python -m app.workers.run_manual_action_helper"
    )
    assert (
        cap["quick_start_command"]
        == "python3 backend/scripts/prepare_headed_crawl_worker_host.py --serve"
    )
    assert (
        cap["windows_start_command"]
        == "py -3 backend\\scripts\\prepare_headed_crawl_worker_host.py --serve"
    )


@pytest.mark.asyncio
async def test_jobstreet_sg_category_detail_and_standalone_targeting() -> None:
    assert jobsdb_crawl._parse_category_ids("jobstreet_sg:6281,jobsdb:1200,6281") == [
        "jobstreet_sg:6281",
        "jobsdb:1200",
        6281,
    ]

    captured_requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured_requests.append(request)
        return httpx.Response(
            200,
            request=request,
            headers={"content-type": "application/json"},
            json={"totalCount": 1, "data": [{"id": "sg-job-1"}]},
        )

    scraper = CategoryListScraper(source_site="jobstreet_sg")
    assert scraper.source_site == "jobstreet_sg"
    assert scraper.base_url == "https://sg.jobstreet.com"
    assert scraper.search_api_url == "https://sg.jobstreet.com/api/jobsearch/v5/search"

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        page = await scraper.fetch_page(6281, page=1, client=client)

    assert page["data"] == [{"id": "sg-job-1"}]
    assert len(captured_requests) == 1
    req = captured_requests[0]
    assert req.url.host == "sg.jobstreet.com"
    assert req.url.params["siteKey"] == "SG-Main"
    assert req.url.params["locale"] == "en-SG"

    # 429 block raises ManualActionRequiredError attributed to jobstreet_sg.
    def blocked_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(429, request=request, text="Too Many Requests")

    async with httpx.AsyncClient(transport=httpx.MockTransport(blocked_handler)) as client:
        with pytest.raises(ManualActionRequiredError) as blocked:
            await scraper.fetch_page(6281, page=1, client=client)
    assert blocked.value.source_site == "jobstreet_sg"
    assert blocked.value.blocked_url.startswith("https://sg.jobstreet.com")

    # Detail scraper targets sg.jobstreet.com and derives isolated SG profile.
    fetched_urls: list[str] = []

    async def fake_fetch(url: str) -> str:
        fetched_urls.append(url)
        redux = {
            "jobdetails": {
                "result": {
                    "job": {
                        "id": "998877",
                        "title": "Senior Backend Engineer",
                        "abstract": "Build APIs",
                        "content": "<p>Python & FastAPI</p>",
                        "advertiser": {"id": "adv-sg", "name": "SG Tech Pte Ltd"},
                        "location": {"label": "Singapore"},
                        "workTypes": {"label": "Full time"},
                        "salary": {"label": "$8,000 - $10,000"},
                        "tracking": {
                            "classificationInfo": {
                                "classificationId": "6281",
                                "classification": "Information & Communication Technology",
                            }
                        },
                    }
                }
            }
        }
        return f"<html><script>window.SEEK_REDUX_DATA = {json.dumps(redux)};</script></html>"

    detail_scraper = JobsDBBrowserDetailScraper(
        source_site="jobstreet_sg",
        page_content_fetcher=fake_fetch,
    )
    assert detail_scraper.source_site == "jobstreet_sg"
    assert detail_scraper.user_data_dir is not None
    assert Path(detail_scraper.user_data_dir).name == "jobstreet-sg-browser-profile"

    detail = await detail_scraper.fetch_job_detail("998877")
    assert fetched_urls == ["https://sg.jobstreet.com/job/998877"]
    assert detail is not None
    assert detail["source_site"] == "jobstreet_sg"
    assert detail["country_code"] == "SG"


def test_load_worker_startup_input_accepts_jobstreet_sg_on_seek_worker() -> None:
    engine, factory = _create_dispatch_db()
    try:
        with factory() as db:
            sg_adapter = JobStreetSGSourceClassificationAdapter()
            SourceClassificationRegistry(db).synchronize_catalog(
                sg_adapter.discover(),
                complete=True,
                compiler=sg_adapter,
            )
            db.commit()

            preparation = DispatchPlanService(db).prepare_run(
                OneOffRunV1(
                    scope=AuthoredCrawlScopeV1(
                        source_site="jobstreet_sg",
                        mode="selected",
                        classification_ids=("jobstreet_sg:6281",),
                    ),
                    listing_settings=ListingSettingsV1(
                        crawl_mode="headless",
                        page_depth=1,
                        run_page_cap=10,
                    ),
                ),
                prepared_by="operator@example.com",
            )
            dispatch_result = CrawlJobDispatchService(
                prefect_orchestrator=PrefectOrchestrator(enabled=False),
            ).dispatch_prepared_plan(
                db,
                plan_id=preparation.plan.plan_id,
                confirmation_token=preparation.confirmation_token,
                requested_by="operator@example.com",
            )

            startup = load_worker_startup_input(
                db,
                crawl_job_id=dispatch_result.crawl_job.id,
                default_source_site="jobsdb",
            )
            assert startup.source_site == "jobstreet_sg"
            assert startup.listing_runtime_plan is not None
            assert startup.listing_runtime_plan.source_site == "jobstreet_sg"
    finally:
        engine.dispose()


def test_resume_crawl_job_supports_listing_and_detail_with_unique_idempotency_suffix() -> None:
    engine, factory = _create_dispatch_db()
    try:
        with factory() as db:
            hk_adapter = JobsDBSourceClassificationAdapter()
            SourceClassificationRegistry(db).synchronize_catalog(
                hk_adapter.discover(),
                complete=True,
                compiler=hk_adapter,
            )
            db.commit()

            recorded_triggers: list[dict[str, object]] = []

            class _SpyPrefect(PrefectOrchestrator):
                def __init__(self) -> None:
                    super().__init__(enabled=False)

                def resume_crawl_flow_run(self, flow_run_id, *, run_input=None) -> bool:
                    _ = (flow_run_id, run_input)
                    return False

                def trigger_crawl_flow(
                    self,
                    crawl_job_id,
                    dispatch_plan_id=None,
                    *,
                    source_site=None,
                    crawl_phase=None,
                    crawl_mode=None,
                    idempotency_suffix=None,
                ) -> PrefectTriggerResult:
                    recorded_triggers.append(
                        {
                            "crawl_job_id": str(crawl_job_id),
                            "crawl_phase": crawl_phase,
                            "idempotency_suffix": idempotency_suffix,
                        }
                    )
                    return PrefectTriggerResult(
                        triggered=True,
                        flow_run_id=f"flow-{crawl_phase}-{idempotency_suffix or 'init'}",
                    )

            spy = _SpyPrefect()
            dispatch_service = CrawlJobDispatchService(prefect_orchestrator=spy)

            # 1) Listing-phase resume
            listing_prep = DispatchPlanService(db).prepare_run(
                OneOffRunV1(
                    scope=AuthoredCrawlScopeV1(
                        source_site="jobsdb",
                        mode="selected",
                        classification_ids=("jobsdb:6281",),
                    ),
                    listing_settings=ListingSettingsV1(
                        crawl_mode="headless",
                        page_depth=1,
                        run_page_cap=10,
                    ),
                ),
                prepared_by="operator@example.com",
            )
            listing_job = dispatch_service.dispatch_prepared_plan(
                db,
                plan_id=listing_prep.plan.plan_id,
                confirmation_token=listing_prep.confirmation_token,
                requested_by="operator@example.com",
            ).crawl_job
            listing_job.status = "manual_action_required"
            db.commit()
            listing_event = CrawlJobRepository().append_event(
                db,
                crawl_job_id=listing_job.id,
                event_type="crawl.manual_action_required",
                payload={
                    "manual_action": build_session_recovery_manual_action(
                        source_site="jobsdb",
                        stage="category_page",
                        blocked_url="https://hk.jobsdb.com/jobs",
                        classification="waf_challenge",
                    ).to_payload(
                        crawl_mode="headless",
                        browser_channel="msedge",
                        browser_profile_path="/tmp/jobsdb-profile",
                    )
                },
            )
            resumed_listing = dispatch_service.resume_crawl_job(
                db,
                crawl_job_id=listing_job.id,
                requested_by="operator@example.com",
            )
            assert resumed_listing.status == "dispatching"
            assert recorded_triggers[-1] == {
                "crawl_job_id": str(listing_job.id),
                "crawl_phase": "listing",
                "idempotency_suffix": f"resume-{listing_event.sequence_no}",
            }

            # 2) Detail-phase resume
            listing_job.status = "completed"
            db.add(
                CrawlJobListing(
                    crawl_job_id=listing_job.id,
                    source_site="jobsdb",
                    source_job_id="hk-9001",
                    source_url="https://hk.jobsdb.com/job/hk-9001",
                    source_classification_id="jobsdb:6281",
                    listing_payload={"id": "hk-9001"},
                    detail_status="pending",
                )
            )
            db.commit()

            detail_prep = DispatchPlanService(db).prepare_run(
                OneOffRunV1(
                    scope=AuthoredCrawlScopeV1(
                        source_site="jobsdb",
                        mode="all",
                    ),
                    detail_settings=DetailSettingsV1(
                        crawl_mode="headed",
                        backlog_scope=ListingBatchBacklogScopeV1(
                            source_listing_crawl_job_id=listing_job.id,
                        ),
                        limit=EntireSnapshotDetailLimitV1(),
                    ),
                ),
                prepared_by="operator@example.com",
            )
            detail_job = dispatch_service.dispatch_prepared_plan(
                db,
                plan_id=detail_prep.plan.plan_id,
                confirmation_token=detail_prep.confirmation_token,
                requested_by="operator@example.com",
            ).crawl_job
            detail_job.status = "manual_action_required"
            db.commit()
            detail_event = CrawlJobRepository().append_event(
                db,
                crawl_job_id=detail_job.id,
                event_type="crawl.manual_action_required",
                payload={
                    "manual_action": build_session_recovery_manual_action(
                        source_site="jobsdb",
                        stage="detail_page",
                        blocked_url="https://hk.jobsdb.com/job/hk-9001",
                        classification="waf_challenge",
                    ).to_payload(
                        crawl_mode="headed",
                        browser_channel="msedge",
                        browser_profile_path="/tmp/jobsdb-profile",
                    )
                },
            )
            resumed_detail = dispatch_service.resume_crawl_job(
                db,
                crawl_job_id=detail_job.id,
                requested_by="operator@example.com",
            )
            assert resumed_detail.status == "dispatching"
            assert recorded_triggers[-1] == {
                "crawl_job_id": str(detail_job.id),
                "crawl_phase": "detail",
                "idempotency_suffix": f"resume-{detail_event.sequence_no}",
            }

        # 3) PrefectOrchestrator encodes idempotency_suffix into REST idempotency_key.
        sent_bodies: list[dict[str, object]] = []
        dep_id = str(uuid4())
        run_id = str(uuid4())

        def prefect_handler(request: httpx.Request) -> httpx.Response:
            if request.url.path.endswith("/deployments/name/crawl-dispatch-flow/crawl-dispatch"):
                return httpx.Response(200, json={"id": dep_id})
            if request.url.path.endswith(f"/deployments/{dep_id}/create_flow_run"):
                sent_bodies.append(json.loads(request.content.decode("utf-8")))
                return httpx.Response(201, json={"id": run_id})
            return httpx.Response(404)

        client = httpx.Client(transport=httpx.MockTransport(prefect_handler))
        orchestrator = PrefectOrchestrator(
            api_url="http://prefect.test/api",
            enabled=True,
            http_client=client,
        )
        job_id = UUID("11111111-1111-1111-1111-111111111111")
        orchestrator.trigger_crawl_flow(job_id, source_site="jobsdb")
        orchestrator.trigger_crawl_flow(
            job_id,
            source_site="jobsdb",
            idempotency_suffix="resume-7",
        )
        client.close()

        assert sent_bodies[0]["idempotency_key"] == f"crawl-job:{job_id}"
        assert sent_bodies[1]["idempotency_key"] == f"crawl-job:{job_id}:resume-7"
    finally:
        engine.dispose()


def test_crawl_dispatch_flow_pauses_when_subprocess_marks_db_manual_action_required(
    monkeypatch,
) -> None:
    assert crawl_flows.run_listing_task.retries == 0
    assert crawl_flows.run_detail_task.retries == 0

    engine, factory = _create_dispatch_db()
    try:
        with factory() as db:
            hk_adapter = JobsDBSourceClassificationAdapter()
            SourceClassificationRegistry(db).synchronize_catalog(
                hk_adapter.discover(),
                complete=True,
                compiler=hk_adapter,
            )
            db.commit()

            preparation = DispatchPlanService(db).prepare_run(
                OneOffRunV1(
                    scope=AuthoredCrawlScopeV1(
                        source_site="jobsdb",
                        mode="selected",
                        classification_ids=("jobsdb:6281",),
                    ),
                    listing_settings=ListingSettingsV1(
                        crawl_mode="headless",
                        page_depth=1,
                        run_page_cap=10,
                    ),
                ),
                prepared_by="operator@example.com",
            )
            dispatch_result = CrawlJobDispatchService(
                prefect_orchestrator=PrefectOrchestrator(enabled=False),
            ).dispatch_prepared_plan(
                db,
                plan_id=preparation.plan.plan_id,
                confirmation_token=preparation.confirmation_token,
                requested_by="operator@example.com",
            )
            crawl_job_id = str(dispatch_result.crawl_job.id)
            assert dispatch_result.dispatch_plan is not None
            plan_id = str(dispatch_result.dispatch_plan.plan_id)

        class _SubprocessManualActionTask:
            def with_options(self, **_kwargs):
                return self

            def __call__(self, *, crawl_job_id, **_kwargs):
                with factory() as inner_db:
                    row = CrawlJobRepository().get_crawl_job_by_id(
                        inner_db,
                        UUID(str(crawl_job_id)),
                    )
                    assert row is not None
                    row.status = "manual_action_required"
                    row.error_message = "Cloudflare challenge hit in subprocess"
                    inner_db.commit()
                return {
                    "source_site": "jobsdb",
                    "crawl_job_id": str(crawl_job_id),
                    "returncode": 1,
                }

        paused_reasons: list[str] = []
        monkeypatch.setattr(
            crawl_flows,
            "run_listing_task",
            _SubprocessManualActionTask(),
        )
        def _pause_for_manual_action(reason: str, timeout: int = 86400) -> bool:
            paused_reasons.append(reason)
            return True

        monkeypatch.setattr(
            crawl_flows,
            "_pause_for_manual_action",
            _pause_for_manual_action,
        )

        outcome = crawl_flows.crawl_dispatch_flow.fn(
            crawl_job_id=crawl_job_id,
            dispatch_plan_id=plan_id,
            session_factory=factory,
        )

        assert outcome == {
            "status": "paused_for_manual_action",
            "paused": True,
            "crawl_job_id": crawl_job_id,
            "dispatch_plan_id": plan_id,
            "source_site": "jobsdb",
            "crawl_phase": "listing",
            "reason": "Cloudflare challenge hit in subprocess",
        }
        assert paused_reasons == ["Cloudflare challenge hit in subprocess"]
    finally:
        engine.dispose()


def test_crawl_dispatch_flow_delegates_linkedin_source(monkeypatch) -> None:
    from app.source_classifications.adapters.linkedin import (
        LinkedInSourceClassificationAdapter,
    )
    from app.workflows import linkedin_flows

    engine, factory = _create_dispatch_db()
    try:
        with factory() as db:
            li_adapter = LinkedInSourceClassificationAdapter()
            SourceClassificationRegistry(db).synchronize_catalog(
                li_adapter.discover(),
                complete=True,
                compiler=li_adapter,
            )
            db.commit()

            preparation = DispatchPlanService(db).prepare_run(
                OneOffRunV1(
                    scope=AuthoredCrawlScopeV1(
                        source_site="linkedin",
                        mode="selected",
                        classification_ids=("linkedin:it",),
                    ),
                    listing_settings=ListingSettingsV1(
                        crawl_mode="headless",
                        page_depth=2,
                        run_page_cap=10,
                    ),
                ),
                prepared_by="operator@example.com",
            )
            dispatch_result = CrawlJobDispatchService(
                prefect_orchestrator=PrefectOrchestrator(enabled=False),
            ).dispatch_prepared_plan(
                db,
                plan_id=preparation.plan.plan_id,
                confirmation_token=preparation.confirmation_token,
                requested_by="operator@example.com",
            )
            crawl_job_id = str(dispatch_result.crawl_job.id)
            assert dispatch_result.dispatch_plan is not None
            plan_id = str(dispatch_result.dispatch_plan.plan_id)

        observed: list[dict[str, object]] = []

        async def fake_linkedin_flow(**kwargs):
            observed.append(kwargs)
            return {
                "status": "completed",
                "source_site": "linkedin",
                "ingested_job_ids": [],
                "meilisearch_sync": {"synced_count": 0, "job_ids": []},
            }

        monkeypatch.setattr(
            linkedin_flows,
            "linkedin_jobs_crawl_flow",
            fake_linkedin_flow,
        )

        outcome = crawl_flows.crawl_dispatch_flow.fn(
            crawl_job_id=crawl_job_id,
            dispatch_plan_id=plan_id,
            session_factory=factory,
        )
        assert outcome["status"] == "completed"
        assert outcome["source_site"] == "linkedin"
        assert len(observed) == 1
        assert observed[0]["function_codes"] == ("it",)
        assert observed[0]["max_pages"] == 2
        assert observed[0]["crawl_job_id"] == crawl_job_id
    finally:
        engine.dispose()


def test_serve_prefect_flows_builds_all_nine_deployments() -> None:
    deployments = serve_prefect_flows.build_deployments()
    names = {f"{dep.flow_name}/{dep.name}" for dep in deployments}
    assert names == {
        "crawl-dispatch-flow/crawl-dispatch",
        "scheduled-automation-dispatch-flow/scheduled-automation-dispatch",
        "nas-control-flow/nas-control",
        "job-enrichment-run-flow/job-enrichment",
        "canonical-employer-enrichment-flow/canonical-employer-enrichment",
        "poll-batch-enrichment-runs-flow/poll-batch-enrichment-runs",
        "linkedin-jobs-crawl-flow/linkedin-jobs-crawl",
        "linkedin-hiring-posts-triage-flow/linkedin-posts-triage",
        "linkedin-social-capture-flow/linkedin-social-capture",
    }
