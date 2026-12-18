"""Actual standalone completion/PG persistence with scripted source responses."""

import asyncio
from dataclasses import asdict, replace
from datetime import UTC, datetime
import json
import os
from threading import get_ident
from types import SimpleNamespace
from uuid import UUID, uuid4

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest
from sqlalchemy import create_engine, event
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker

from app.api.crawl_jobs import router
from app.crawl_cancellation import CrawlCancellationRequested, CrawlOwnerChanged, crawl_flow_owner
from app.crawl_control.errors import DispatchPlanStaleError
from app.crawl_control.contracts import AuthoredCrawlScopeV1, ListingSettingsV1, QueryTargetSnapshotV1, ResolvedRunScopeV1, SelectedClassificationSnapshotV1
from app.crawl_control.dispatch_plan_contracts import DispatchPlanContentV1
from app.crawl_control.dispatch_plan_service import DispatchPlanService
from app.database import Base, get_db
from app.models.company import Company
from app.models.crawl_job import CrawlJob, CrawlJobEvent
from app.models.crawl_job_listing import CrawlJobListing
from app.models.job import Job
from app.models.schedule import ScrapeSchedule
from app.repositories.crawl_job_repository import CrawlJobRepository
from app.scraper import browser_worker_budget
from app.services.crawl_cancellation_token import CrawlCancellationToken
from app.services.crawl_job_runtime import CrawlJobRuntime
from app.source_classifications.domain import SourceQueryTarget, payload_fingerprint
from app.sources.offertoday.listing_contract import OfferTodayListingTransportResult
from app.sources.offertoday.response_policy import OfferTodayTransportError
from scripts import offertoday_standalone_crawl as crawl
from tests.db_test_helpers import bootstrap_database
from tests.test_crawl_read_responsiveness import crawl_read_state
from tests.test_dispatch_plan_service import _ready

pytestmark = pytest.mark.integration


NOTICE = "No new detail targets were discovered for this listing run."
SCENARIOS = ("empty", "published", "partial", "new", "repair", "failed", "source_failed")
FAILURE_API_CODES = {"failed": 0, "source_failed": 4321}


def task_id(scenario):
    return UUID(int=101 + SCENARIOS.index(scenario))


def prepare_listing(db, *, job_id, page_depth=4, scheduled=False, keyword=None):
    target = SourceQueryTarget(
        adapter="offertoday.category", classification_id="offertoday:118000",
        payload={
            "category_code": 118000, "search_family": "native_classification",
            "endpoint": "search", "keyword": "", "rcd_type": None,
            "target_kind": "native_top_level", "top_level_classification_id": "offertoday:118000",
            "normalized_keyword": None, "taxonomy_snapshot_fingerprint": "c" * 64,
            "keyword_catalog_fingerprint": "d" * 64,
            "keyword_catalog_updated_at": "2026-10-09T08:00:00+00:00",
        },
    )
    authored = AuthoredCrawlScopeV1(source_site="offertoday", mode="selected", classification_ids=("offertoday:118000",))
    selected = SelectedClassificationSnapshotV1(
        node_key="offertoday:118000", classification_id="offertoday:118000",
        native_label="Information Technology", native_path=("Information Technology",),
        query_semantics_hash=target.fingerprint,
    )
    targets = [target]
    if keyword:
        targets.append(SourceQueryTarget(
            adapter=target.adapter, classification_id=target.classification_id,
            payload={
                **target.payload, "search_family": "classification_keyword_pack",
                "keyword": keyword, "normalized_keyword": keyword.casefold(), "target_kind": "keyword",
            },
        ))
    cap = page_depth * len(targets)
    resolved = ResolvedRunScopeV1(
        source_site="offertoday", authored_scope=authored, selected_classifications=(selected,),
        classification_expansion_hash=payload_fingerprint([{
            "node_key": selected.node_key, "classification_id": selected.classification_id,
            "query_semantics_hash": selected.query_semantics_hash,
        }]),
        query_targets=tuple(QueryTargetSnapshotV1.from_source_target(t) for t in targets),
        query_target_count=len(targets),
    )
    automation_id = None
    if scheduled:
        automation = ScrapeSchedule(
            name="Owned repair listing", cron_expression="0 4 * * *", timezone="UTC",
            source_site="offertoday", crawl_phase="listing", crawl_mode="headless",
            scope_contract=authored.model_dump(mode="json"), lifecycle_state="paused",
            listing_page_depth=page_depth, listing_run_page_cap=cap,
        )
        db.add(automation)
        db.commit()
        automation_id = automation.id
    now = datetime.now(UTC)
    service = DispatchPlanService(db, clock=lambda: now)
    preparation = service.prepare(
        DispatchPlanContentV1(
            source_site="offertoday", crawl_phase="listing",
            trigger_kind="scheduled_automation" if scheduled else "one_off",
            automation_id=automation_id, authored_scope=authored, resolved_scope=resolved,
            listing_settings=ListingSettingsV1(crawl_mode="headless", page_depth=page_depth, run_page_cap=cap),
        ),
        readiness=_ready(now), prepared_by="owned-listing-completion",
    )
    job = CrawlJobRepository().create_crawl_job(
        db, crawl_job_id=job_id, source_site="offertoday",
        trigger_type="scheduled" if scheduled else "manual", schedule_id=automation_id,
        status="queued", request_payload={"crawl_phase": "listing", "crawl_mode": "headless"},
        dispatch_plan_id=preparation.plan.plan_id,
        dispatch_plan_fingerprint=preparation.plan.plan_fingerprint,
    )
    service.consume(
        preparation.plan.plan_id, crawl_job_id=job.id,
        confirmation_token=preparation.confirmation_token,
        expected_plan_fingerprint=preparation.plan.plan_fingerprint,
    )
    return job


async def execute_listing(factory, scenario):
    """Replace external browser transport only; run actual main/runner/runtime."""
    calls = []
    web_thread = get_ident()
    sql_on_loop = []
    held_connections = []
    engine = factory.kw["bind"]

    def capture(_conn, _cursor, sql, *_args):
        if get_ident() == web_thread:
            sql_on_loop.append(sql[:90])

    class Browser:
        def __init__(self, **_kwargs):
            self._page = SimpleNamespace(url="https://www.offertoday.com/hk/search")
            self.browser_context_hash = "e" * 64

        async def __aenter__(self):
            held_connections.append(engine.pool.checkedout())
            return self

        async def __aexit__(self, *_args):
            return None

        async def require_healthy_session(self):
            return None

        async def fetch_listing_page(self, payload, *, listing_url):
            calls.append(dict(payload))
            index = len(calls)
            rows = []
            if scenario != "empty" and (index == 1 or scenario == "partial"):
                source_id = "owned-published" if scenario in {"published", "partial"} else f"owned-{scenario}"
                rows = [{"cardType": 0, "jobId": source_id, "encryptJobId": f"enc-{source_id}", "jobName": "Owned listing", "jobFunctions": []}]
            body = {"code": 0, "data": {
                "resultList": rows, "suppleRcdList": [], "hasMore": True,
                "total": len(rows), "pageSize": 10, "sessionId": "owned-completion-session",
                "supplePage": index - 1, "suppleAmount": 0, "suppleType": 0,
            }}
            if scenario in FAILURE_API_CODES:
                body = {"code": FAILURE_API_CODES[scenario], "data": {"malformed": True}}
            return OfferTodayListingTransportResult(
                payload=body, response_url=listing_url, http_status=200,
                browser_context_hash=self.browser_context_hash,
            )

    def token(**kwargs):
        result = CrawlCancellationToken(session_factory=factory, **kwargs)

        async def immediate_wait(_seconds):
            await asyncio.to_thread(result.raise_if_cancelled)

        result.sleep = immediate_wait
        return result

    serialize = crawl._production_listing_observation_payload

    def check_audit_payload(value):
        assert get_ident() != web_thread
        payload = serialize(value)
        # Compare every field to the historical JSON, including nested cursor
        # evidence and the optional fields omitted on retries and empty pages.
        expected = json.loads(json.dumps(asdict(value)))
        for field in (
            "response_url", "cursor_evidence", "supplemental_identity_issues",
            "supplemental_identity_conflicts", "is_partial",
        ):
            if not expected.get(field):
                expected.pop(field, None)
        assert payload == expected
        return payload

    parser = crawl._build_argument_parser()
    args = parser.parse_args(["--crawl-job-id", str(task_id(scenario)), "--crawl-phase", "listing"])
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr("app.database.SessionLocal", factory)
        patch.setattr(crawl, "_production_listing_observation_payload", check_audit_payload)
        patch.setattr(
            browser_worker_budget, "_DEFAULT_COORDINATOR",
            browser_worker_budget.GlobalBrowserWorkerBudgetCoordinator(session_factory=factory),
        )
        patch.setattr(crawl, "_build_argument_parser", lambda: SimpleNamespace(parse_args=lambda _argv=None: args))
        patch.setattr(crawl, "CrawlJobRuntime", lambda: CrawlJobRuntime(db_session_factory=factory))
        patch.setattr(crawl, "CrawlCancellationToken", token)
        patch.setattr(crawl, "OfferTodayBrowserRuntime", Browser)
        event.listen(engine, "before_cursor_execute", capture)
        try:
            await crawl.main()
        finally:
            event.remove(engine, "before_cursor_execute", capture)
    assert not sql_on_loop
    assert held_connections == [0]
    assert engine.pool.checkedout() == 0
    return calls


async def seed_listing_completion(factory):
    with factory() as db:
        company = Company(company_id="owned-completion-company", name="Owned completion", source_site="offertoday", source_company_id="owned-completion-company")
        db.add(company)
        db.flush()
        db.add(Job(job_id="owned-published", source_site="offertoday", source_job_id="owned-published", company_id=company.id, title="Already published", raw_data={"jobId": "owned-published", "encryptJobId": "enc-owned-published"}))
        history = prepare_listing(db, job_id=UUID(int=1001))
        history.status = "completed"
        db.add(CrawlJobListing(crawl_job_id=history.id, source_site="offertoday", source_job_id="owned-repair", source_url="https://example.test/repair", listing_payload={"jobId": "owned-repair", "encryptJobId": "enc-owned-repair"}, detail_status="failed"))
        db.commit()
        for scenario in SCENARIOS:
            prepare_listing(db, job_id=task_id(scenario), page_depth=1 if scenario == "partial" else 4, scheduled=scenario == "repair")
    for scenario in SCENARIOS:
        calls = await execute_listing(factory, scenario)
        assert len(calls) == {"empty": 2, "published": 3, "partial": 1, "new": 3, "repair": 3, "failed": 3, "source_failed": 3}[scenario]


@pytest.fixture(scope="module")
def database():
    database_url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not database_url:
        pytest.skip("JOB_INTELLIGENCE_TEST_DATABASE_URL is required")
    if not (make_url(database_url).database or "").endswith("_test"):
        pytest.fail("Listing completion requires a dedicated *_test database")
    engine = create_engine(database_url)
    bootstrap_database(db_engine=engine)
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    try:
        asyncio.run(seed_listing_completion(factory))
        yield factory
    finally:
        Base.metadata.drop_all(engine)
        engine.dispose()


@pytest.mark.parametrize("scenario", SCENARIOS)
def test_actual_listing_completion_preserves_outcome_and_audit(database, scenario):
    app = FastAPI()
    app.include_router(router, prefix="/api")

    def session():
        with database() as db:
            yield db

    app.dependency_overrides[get_db] = session
    with database() as db:
        before = crawl_read_state(db)
        job = db.get(CrawlJob, task_id(scenario))
        assert job.dispatch_plan.state == "consumed"
        if scenario not in FAILURE_API_CODES:
            assert job.status == "completed"
            assert job.error_message is None
            assert job.metrics["new_detail_targets"] == (1 if scenario == "new" else 0)
            assert job.metrics["repair_detail_targets"] == (1 if scenario == "repair" else 0)
            assert job.metrics["listing_partial"] == (scenario == "partial")
            assert job.metrics["jobs_skipped_existing"] == (1 if scenario in {"published", "partial"} else 0)
            listings = db.query(CrawlJobListing).filter_by(crawl_job_id=job.id).all()
            assert len(listings) == (1 if scenario in {"new", "repair"} else 0)
            if listings:
                assert listings[0].detail_status == "pending"
                assert listings[0].listing_payload["detail_target_kind"] == scenario
        else:
            assert job.status == "failed"
            assert job.error_message == "OfferToday listing phase incomplete: unresolved_gap"
            assert db.query(CrawlJobListing).filter_by(crawl_job_id=job.id).count() == 0
        assert db.query(Job).count() == 1
        assert db.query(Job).one().title == "Already published"
        expected_events = [(e.event_type, dict(e.payload)) for e in db.query(CrawlJobEvent).filter_by(crawl_job_id=job.id).order_by(CrawlJobEvent.sequence_no).all()]
    with TestClient(app) as client:
        row = client.get("/api/crawl-jobs/tasks?source_site=offertoday&page_size=100").json()
        row = next(item for item in row["items"] if item["crawl_job_id"] == str(task_id(scenario)))
        detail = client.get(f"/api/crawl-jobs/tasks/{task_id(scenario)}").json()
        audit = client.get(f"/api/crawl-jobs/{task_id(scenario)}/events").json()["events"]
        inspected = client.get(
            f"/api/crawl-jobs/{task_id(scenario)}/events?view=summary"
        ).json()
        assert inspected["total"] == len(audit)
        assert [e["id"] for e in inspected["events"]] == [e["id"] for e in audit]
        for event, raw in zip(inspected["events"], audit, strict=True):
            assert event["payload"] == {
                key: value for key, value in raw["payload"].items()
                if key in {"message", "error", "failure_event_sequence", "page", "attempt",
                           "api_code", "classification"} and type(value) in {str, int}
            }
        assert [(e["event_type"], e["payload"]) for e in audit] == expected_events
        attempts = [e["payload"] for e in audit if e["event_type"] == "crawl.listing_page_attempt"]
        keys = {(a["condition_id"], a["page"]) for a in attempts}
        succeeded = {(a["condition_id"], a["page"]) for a in attempts if a["classification"] == "success"}
        workload = detail["run"]["listing_workload"]
        assert workload == row["listing_workload"]
        assert workload["pages_requested"] == len(keys)
        assert workload["page_attempts"] == len(attempts)
        assert workload["pages_succeeded"] == len(succeeded)
        if scenario not in FAILURE_API_CODES:
            assert detail["issue"] is None and row["issue_class"] is None and row["error"] is None
            terminal = audit[-1]
            assert terminal["event_type"] == "crawl.completed"
            assert terminal["payload"].get("message") == (None if scenario == "new" else NOTICE)
            if scenario == "partial":
                assert detail["listing_recovery"]["listing_partial"] is True
            else:
                assert detail["listing_recovery"] is None
        else:
            assert detail["issue"]["summary"] == row["latest_issue_text"]
            api_code = FAILURE_API_CODES[scenario]
            assert detail["issue"]["code"] == (str(api_code) if api_code else None)
            terminal = audit[-1]
            assert terminal["event_type"] == "crawl.failed"
            assert terminal["payload"]["api_code"] == api_code
            assert terminal["payload"].get("code") == (api_code or None)
            assert terminal["payload"]["error"] == job.error_message
            attempts = [e for e in audit if e["event_type"] == "crawl.listing_page_attempt"]
            assert len(attempts) == 3
            assert all(e["payload"]["api_code"] == api_code for e in attempts)
            assert all(e["event_type"] != "crawl.completed" for e in audit)
            assert all(e["payload"].get("message") != NOTICE for e in audit)
    with database() as db:
        assert crawl_read_state(db) == before

@pytest.mark.parametrize("status", ["running", "completed"])
def test_snapshot_counts_pages_per_condition_without_rewriting_old_runs(database, status):
    app = FastAPI()
    app.include_router(router, prefix="/api")

    def session():
        with database() as db:
            yield db

    app.dependency_overrides[get_db] = session
    job_id = uuid4()
    repository = CrawlJobRepository()
    with database() as db:
        job = prepare_listing(db, job_id=job_id)
        job.status = status
        # Older jobs don't have the aggregate. Live jobs can have a stale one
        # from a checkpoint taken before a successful retry.
        job.metrics = {} if status == "completed" else {
            "listing_request_summary": {
                "page_attempts": 1, "pages_requested": 1, "pages_succeeded": 0,
            },
        }
        for condition, page, result in (
            ("first", 1, "invalid_payload"),
            ("first", 1, "success"),
            ("second", 1, "success"),
            ("second", 2, "invalid_payload"),
            (None, 3, "success"),
            ("second", None, "success"),
        ):
            repository.append_event(
                db, crawl_job_id=job_id, event_type="crawl.listing_page_attempt",
                payload={"condition_id": condition, "page": page, "classification": result},
                auto_commit=False,
            )
        db.commit()
        before = crawl_read_state(db)
        metrics = dict(job.metrics)
    with TestClient(app) as client:
        tasks = client.get("/api/crawl-jobs/tasks?source_site=offertoday&page_size=100").json()
        row = next(item for item in tasks["items"] if item["crawl_job_id"] == str(job_id))
        detail = client.get(f"/api/crawl-jobs/tasks/{job_id}").json()
        workload = detail["run"]["listing_workload"]
        assert workload == row["listing_workload"]
        assert workload["pages_requested"] == 3
        assert workload["page_attempts"] == 4
        assert workload["pages_succeeded"] == 2
    with database() as db:
        assert crawl_read_state(db) == before
        assert db.get(CrawlJob, job_id).metrics == metrics


def test_event_summary_keeps_order_and_dismissal_without_raw_pages(database):
    app = FastAPI()
    app.include_router(router, prefix="/api")

    def session():
        with database() as db:
            yield db

    app.dependency_overrides[get_db] = session
    job_id = uuid4()
    with database() as db:
        prepare_listing(db, job_id=job_id)
        repo = CrawlJobRepository()
        for event_type, payload in (
            ("crawl.started", {}),
            ("crawl.listing_page_attempt", {"page": 1, "attempt": 2, "api_code": 0,
                                           "rows": [{"description": "x" * 200_000}]}),
            ("crawl.failed", {"error": "x" * 5_000, "message": {"irrelevant": "y"}}),
            ("crawl.failed_attention_dismissed", {"failure_event_sequence": 3}),
        ):
            repo.append_event(db, crawl_job_id=job_id, event_type=event_type, payload=payload,
                              auto_commit=False)
        db.commit()
    with TestClient(app) as client:
        endpoint = f"/api/crawl-jobs/{job_id}/events?limit=3"
        full = client.get(endpoint)
        compact = client.get(endpoint + "&view=summary")
        assert full.status_code == compact.status_code == 200
        assert len(compact.content) < 2_000 < 200_000 < len(full.content)
        assert compact.json()["total"] == full.json()["total"]
        assert [e["sequence_no"] for e in compact.json()["events"]] == [
            e["sequence_no"] for e in full.json()["events"]
        ]
        assert [e["payload"] for e in compact.json()["events"]] == [
            {"page": 1, "attempt": 2, "api_code": 0},
            {"error": "x" * 511 + "…"},
            {"failure_event_sequence": 3},
        ]


def _progress_plan(database, page_depth=3, keyword=None):
    with database() as db:
        job = prepare_listing(db, job_id=uuid4(), page_depth=page_depth, keyword=keyword)
        job.status = "running"
        db.commit()
        return crawl.load_worker_startup_input(
            db, crawl_job_id=job.id, default_source_site="offertoday",
        ).listing_runtime_plan


def _observer(database, plan):
    return crawl.CrawlJobListingObservationSink(
        crawl_runtime=CrawlJobRuntime(db_session_factory=database),
        crawl_job_id=plan.crawl_job_id, crawl_mode="headless",
        runtime_plan=plan,
    )


@pytest.mark.asyncio
async def test_parallel_runners_share_request_cap_including_retries(database):
    plan = _progress_plan(database)
    observer = _observer(database, plan)
    attempts = []

    class FailingTransport:
        browser_context_hash = "c" * 64

        async def fetch_listing_json(self, payload, *, listing_url=None):
            attempts.append(payload)
            await asyncio.sleep(0)
            raise OfferTodayTransportError(
                "temporary transport failure", http_status=None,
                response_url=listing_url, payload=None, error_kind="network",
            )

    async def run_one(category):
        return await crawl.OfferTodayListingRunner(FailingTransport()).run(
            conditions=[crawl.OfferTodayListingCondition(
                search_family="catalog_category", category_id=category,
                keyword="", endpoint="browse", rcd_type=7,
            )],
            stop_policy=crawl.ListingStopPolicy(
                max_pages_per_condition=3, run_page_cap=plan.run_page_cap,
                page_cap_behavior="retain-and-continue",
            ),
            retry_policy=crawl.ListingRetryPolicy(
                max_attempts_per_page=3, retry_delays_seconds=(0, 0),
            ),
            observation_sink=observer, staging_sink=SimpleNamespace(),
            session_mode="headless", request_policy=None,
            terminal_policy="cursor-terminal-empty-confirmation-v1",
        )

    results = await asyncio.gather(run_one(118000), run_one(119000))
    assert len(attempts) == observer.page_attempt_count == plan.run_page_cap == 3
    assert "run_page_cap" in {r.stop_reason for r in results}
    assert all(not r.can_proceed_to_detail for r in results)
    with database() as db:
        job = db.get(CrawlJob, plan.crawl_job_id)
        assert job.metrics["listing_requests_started"] == 3
        assert db.query(CrawlJobEvent).filter_by(
            crawl_job_id=job.id, event_type="crawl.listing_page_attempt",
        ).count() == 3


@pytest.mark.asyncio
async def test_request_reservations_survive_loss_of_worker_and_honor_old_attempts(database):
    plan = _progress_plan(database)
    with database() as db:
        CrawlJobRepository().append_event(
            db, crawl_job_id=plan.crawl_job_id,
            event_type="crawl.listing_page_attempt", payload={"page": 1, "attempt": 1},
        )

    async def request():
        # Independent workers may die between reservation and response persistence.
        return await _observer(database, plan).record_page_start(
            condition=crawl._build_request_listing_conditions("", keywords=[], runtime_plan=plan)[0],
            page=1, attempt=2, max_attempts=3,
        )

    assert await request()
    assert sum(await asyncio.gather(*(request() for _ in range(10)))) == 1
    assert not await request()
    with database() as db:
        assert db.get(CrawlJob, plan.crawl_job_id).metrics["listing_requests_started"] == 3


@pytest.mark.parametrize("change", ["owner", "plan", "manual_action_required", "cancelling", "completed", "invalid"])
def test_requests_recheck_locked_authority_and_metrics(database, change):
    plan = _progress_plan(database)
    observer = _observer(database, plan)
    with database() as db:
        job = db.get(CrawlJob, plan.crawl_job_id)
        job.prefect_flow_run_id = "new-owner" if change == "owner" else "current"
        error = CrawlCancellationRequested
        if change == "plan":
            observer = _observer(database, replace(plan, dispatch_plan_fingerprint="e" * 64))
            error = DispatchPlanStaleError
        elif change == "invalid":
            job.metrics = {"listing_requests_started": False}
            error = ValueError
        elif change == "owner":
            error = CrawlOwnerChanged
        else:
            job.status = change
        db.commit()
    with crawl_flow_owner(job.id, "current"):
        with pytest.raises(error):
            observer.progress.reserve_request()
        if change == "owner":
            with pytest.raises(CrawlOwnerChanged):
                observer.crawl_runtime.write_progress_event(
                    crawl_job_id=job.id, event_type="crawl.listing_page_attempt",
                    payload={}, emitted_by="offertoday-crawl",
                )
    with database() as db:
        assert db.query(CrawlJobEvent).filter_by(
            crawl_job_id=job.id, event_type="crawl.listing_page_attempt",
        ).count() == 0
        assert not (db.get(CrawlJob, job.id).metrics or {}).get("listing_requests_started")


class _CursorBrowser:
    browser_context_hash = "e" * 64

    def __init__(self, *, interrupted_at=None, prefix="", collision=False):
        self.calls = []
        self.health_checks = 0
        self.interrupted_at = interrupted_at
        self.prefix = prefix
        self.collision = collision

    async def require_healthy_session(self):
        self.health_checks += 1

    async def fetch_listing_page(self, payload, *, listing_url):
        self.calls.append(payload["keyword"])
        if len(self.calls) == self.interrupted_at:
            raise asyncio.CancelledError()
        index = self.calls.count(payload["keyword"])
        ids = [self.prefix + (payload["keyword"] or "native")]
        if payload["keyword"] and not self.collision:
            ids.append(self.prefix + "native")
        rows = [
            {
                "cardType": 0, "jobId": key, "jobName": "QA", "jobFunctions": [],
                "encryptJobId": "shared-route" if self.collision else f"route-{key}",
            }
            for key in ids
        ] if index == 1 else []
        return OfferTodayListingTransportResult(
            payload={"code": 0, "data": {
                "resultList": rows, "suppleRcdList": [], "hasMore": True,
                "total": len(rows), "pageSize": 10, "sessionId": "test-session",
                "supplePage": index - 1, "suppleAmount": 0, "suppleType": 0,
            }},
            response_url=listing_url, http_status=200, browser_context_hash=self.browser_context_hash,
        )


async def _cursor_phase(database, plan, browser, *, runtime=None, workers=1):
    args = crawl._build_argument_parser().parse_args([
        "--crawl-job-id", str(plan.crawl_job_id), "--crawl-phase", "listing",
    ])
    crawl._apply_listing_runtime_plan(args, plan)
    args.listing_pacing = {
        "interval_min_seconds": 0, "interval_max_seconds": 0, "burst_size": 0,
        "burst_pause_seconds": 0,
    }
    args.listing_concurrency = workers
    return await crawl._run_listing_phase(
        args, browser, runtime or CrawlJobRuntime(db_session_factory=database), plan.crawl_job_id,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("depth", [1, 4])
async def test_resuming_settled_conditions_preserves_staged_jobs_and_makes_no_requests(database, depth):
    plan = _progress_plan(database, page_depth=depth)
    browser = _CursorBrowser(prefix=f"settled-{depth}-")
    first = await _cursor_phase(database, plan, browser)
    assert first.can_proceed_to_detail
    first_page = first.observations[0]
    assert isinstance(first_page, crawl.ListingPageSummary)
    assert first_page.result_job_ids == first.accepted_job_ids
    assert not hasattr(first_page, "rows") and not hasattr(first_page, "cursor_evidence")
    with database() as db:
        audit = db.query(CrawlJobEvent).filter_by(
            crawl_job_id=plan.crawl_job_id, event_type="crawl.listing_page_attempt",
        ).order_by(CrawlJobEvent.sequence_no).first().payload
        assert audit["cursor_evidence"]["result_job_ids"] == list(first_page.result_job_ids)
        assert audit["rows"][0]["title"] == "QA"
    restart = _CursorBrowser()
    resumed = await _cursor_phase(database, plan, restart)
    assert restart.calls == [] and restart.health_checks == 0
    assert resumed.is_partial == (depth == 1)
    assert resumed.condition_outcomes == first.condition_outcomes
    assert resumed.accepted_job_ids == first.accepted_job_ids == (f"settled-{depth}-native",)
    assert resumed.id_pairs == first.id_pairs
    assert resumed.staging_sink.reconciliation == first.staging_sink.reconciliation
    assert resumed.observation_sink.page_attempt_count == len(browser.calls)
    assert resumed.observation_sink.successful_page_count == len(browser.calls)
    assert crawl._listing_metrics(resumed, resumed.staging_sink, plan) == crawl._listing_metrics(
        first, first.staging_sink, plan,
    )


@pytest.mark.asyncio
async def test_resume_after_process_loss_skips_settled_condition_and_keeps_previous_credit(database):
    plan = _progress_plan(database, page_depth=4, keyword="Python")
    first = _CursorBrowser(interrupted_at=4, prefix="interrupted-")
    with pytest.raises(asyncio.CancelledError):
        await _cursor_phase(database, plan, first)
    assert first.calls == ["", "", "", "Python"]
    resumed = _CursorBrowser(prefix="interrupted-")
    result = await _cursor_phase(database, plan, resumed)
    assert result.can_proceed_to_detail and result.is_complete
    assert resumed.calls == ["Python"] * 3
    assert result.accepted_job_ids == ("interrupted-native", "interrupted-Python")
    assert [p.job_id for p in result.id_pairs] == list(result.accepted_job_ids)
    assert [o.newly_contributed_job_id_count for o in result.condition_outcomes] == [1, 1]
    assert [o.duplicate_rate for o in result.condition_outcomes] == [0.0, 0.5]
    assert result.staging_sink.rows_created == 2
    assert result.staging_sink.raw_job_ids_collected == 2
    assert result.observation_sink.page_attempt_count == 6
    with database() as db:
        job = db.get(CrawlJob, plan.crawl_job_id)
        assert job.metrics["listing_requests_started"] == 7
        assert job.metrics["new_detail_targets"] == 2
        assert job.metrics["listing_condition_count"] == 2
        assert db.query(CrawlJobListing).filter_by(crawl_job_id=plan.crawl_job_id).count() == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("after_commit", [True, False])
async def test_cursor_replay_between_attempt_and_outcome_only_stages_missing_jobs(database, after_commit):
    plan = _progress_plan(database, page_depth=4)
    runtime = CrawlJobRuntime(db_session_factory=database)
    original = runtime.stage_listing_batch
    prefix = f"mid-stage-{after_commit}-"

    def interrupted(**kwargs):
        if after_commit:
            original(**kwargs)
        raise RuntimeError("worker exited while staging")

    runtime.stage_listing_batch = interrupted
    with pytest.raises(RuntimeError, match="while staging"):
        await _cursor_phase(database, plan, _CursorBrowser(prefix=prefix), runtime=runtime)
    restart = _CursorBrowser(prefix=prefix)
    result = await _cursor_phase(database, plan, restart)
    assert restart.calls == ["", "", ""]
    assert result.is_complete
    assert result.accepted_job_ids == (prefix + "native",)
    assert result.staging_sink.rows_created == result.staging_sink.stage_calls == 1
    assert result.staging_sink.raw_job_ids_collected == 1
    with database() as db:
        assert db.get(CrawlJob, plan.crawl_job_id).metrics["listing_requests_started"] == 4
        assert db.query(CrawlJobEvent).filter_by(
            crawl_job_id=plan.crawl_job_id, event_type="crawl.listing_observed",
        ).count() == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("collision", [False, True])
async def test_parallel_cursor_completion_uses_frozen_order_and_checks_routes(database, monkeypatch, collision):
    plan = _progress_plan(database, page_depth=3, keyword="Cloud")
    keyword_committed = asyncio.Event()
    order = []
    prefix = f"concurrent-{collision}-"

    class Browser(_CursorBrowser):
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return None

        async def fetch_listing_page(self, payload, *, listing_url):
            # The first target intentionally finishes last.
            if not payload["keyword"]:
                await asyncio.wait_for(keyword_committed.wait(), 5)
            return await super().fetch_listing_page(payload, listing_url=listing_url)

    original = crawl.CrawlJobListingObservationSink.record_condition_outcome

    async def recorded(self, outcome):
        await original(self, outcome)
        order.append(outcome.condition.keyword)
        if outcome.condition.keyword:
            keyword_committed.set()

    monkeypatch.setattr(crawl.CrawlJobListingObservationSink, "record_condition_outcome", recorded)
    monkeypatch.setattr(crawl, "OfferTodayBrowserRuntime", Browser)
    monkeypatch.setattr(crawl, "_build_offertoday_worker_runtime", lambda *_a, **_kw: Browser(
        prefix=prefix, collision=collision,
    ))
    monkeypatch.setattr("app.scraper.isolated_worker_pool.worker_startup_delay_seconds", lambda *_a, **_kw: 0)
    monkeypatch.setattr(
        browser_worker_budget, "_DEFAULT_COORDINATOR",
        browser_worker_budget.GlobalBrowserWorkerBudgetCoordinator(session_factory=database),
    )
    result = await _cursor_phase(database, plan, Browser(prefix=prefix, collision=collision), workers=2)
    assert order == ["Cloud", ""]
    assert [o.condition.keyword for o in result.condition_outcomes] == ["", "Cloud"]
    assert result.observation_sink.page_attempt_count == 6
    with database() as db:
        job = db.get(CrawlJob, plan.crawl_job_id)
        assert job.metrics["listing_requests_started"] == 6
        if collision:
            assert result.stop_reason == "identity_conflict"
            assert not result.can_proceed_to_detail
            assert not result.accepted_job_ids and not result.id_pairs
            assert set(result.staging_sink.deferred_identity_conflict_ids) == {
                prefix + "native", prefix + "Cloud",
            }
            assert job.status == "manual_action_required"
            assert {item.detail_status for item in db.query(CrawlJobListing).filter_by(
                crawl_job_id=job.id,
            )} == {"identity_conflict"}
        else:
            assert result.is_complete
            assert result.accepted_job_ids == (prefix + "native", prefix + "Cloud")
            assert [p.job_id for p in result.id_pairs] == list(result.accepted_job_ids)
            assert [o.newly_contributed_job_id_count for o in result.condition_outcomes] == [1, 1]
            assert [o.duplicate_rate for o in result.condition_outcomes] == [0.0, 0.5]


@pytest.mark.asyncio
@pytest.mark.parametrize("settled", [True, False])
async def test_standalone_restart_does_not_launch_browser_when_no_requests_remain(
    database, monkeypatch, settled,
):
    plan = _progress_plan(database, page_depth=1)
    if settled:
        result = await _cursor_phase(database, plan, _CursorBrowser(prefix="all-settled-"))
        assert result.is_partial
    else:
        assert _observer(database, plan).progress.reserve_request()
    parser = crawl._build_argument_parser()
    args = parser.parse_args(["--crawl-job-id", str(plan.crawl_job_id), "--crawl-phase", "listing"])
    monkeypatch.setattr("app.database.SessionLocal", database)
    monkeypatch.setattr(crawl, "_build_argument_parser", lambda: SimpleNamespace(parse_args=lambda _argv=None: args))
    monkeypatch.setattr(crawl, "CrawlJobRuntime", lambda: CrawlJobRuntime(db_session_factory=database))
    monkeypatch.setattr(crawl, "CrawlCancellationToken", lambda **kw: CrawlCancellationToken(
        session_factory=database, **kw,
    ))
    monkeypatch.setattr(
        crawl, "get_browser_worker_budget_coordinator",
        lambda: pytest.fail("an exhausted or complete listing must not acquire a browser slot"),
    )

    class ForbiddenBrowser:
        def __init__(self, *_args, **_kwargs):
            pytest.fail("unexpected launch")

    monkeypatch.setattr(crawl, "OfferTodayBrowserRuntime", ForbiddenBrowser)
    assert await crawl.main() == (0 if settled else 1)
    with database() as db:
        job = db.get(CrawlJob, plan.crawl_job_id)
        assert job.metrics["listing_requests_started"] == 1
        if settled:
            assert job.status == "completed"
            assert job.metrics["listings_staged"] == job.metrics["new_detail_targets"] == 1
            assert job.metrics["listing_partial"] is True
        else:
            assert job.status == "failed"
            assert "run_page_cap" in job.error_message
