from __future__ import annotations

from contextlib import asynccontextmanager
from copy import deepcopy
from types import SimpleNamespace
from typing import cast

import pytest
from sqlalchemy import Column, MetaData, String, Table, Text, create_engine
from sqlalchemy.exc import IntegrityError

from app.logging_config import redact_url
from app.models.job import Job
from app.services.crawl_job_runtime import (
    CrawlJobRuntime,
    ListingBatchPersistResult,
)
from app.services.offertoday_detail_pipeline import (
    OfferTodayDetailPipeline,
    OfferTodayDetailProcessResult,
    OfferTodayDetailTarget,
)
from app.scraper.manual_action import (
    ManualActionRequiredError,
    build_session_recovery_manual_action,
)
from app.scraper.ctgoodjobs.page_state import CTGoodJobsTerminalUnavailableError
from app.sources.vacancy_url import VacancyRedirectError
from app.scraper.ctgoodjobs_browser_page_scraper import CTGoodJobsBrowserPageScraper
from app.workflows.ingest_service import InvalidIngestPayloadError
from app.sources.offertoday.listing_runner import (
    ListingConditionOutcome,
    ListingPageObservation,
    ListingRunResult,
)
from app.sources.offertoday.response_policy import (
    OfferTodayResponseKind,
    OfferTodayTransportError,
)
from scripts import ctgoodjobs_standalone_crawl as ctgoodjobs_crawl
from scripts import jobsdb_standalone_crawl as jobsdb_crawl
from scripts import offertoday_standalone_crawl as offertoday_crawl


def _jobsdb_plan(*_args, **_kwargs):
    return SimpleNamespace(
        entries=(
            SimpleNamespace(
                node=SimpleNamespace(classification_id="jobsdb:1200"),
                target=SimpleNamespace(payload={"native_id": 1200}),
            ),
        )
    )


def _offertoday_plan(*_args, **_kwargs):
    return SimpleNamespace(
        entries=(
            SimpleNamespace(
                node=SimpleNamespace(classification_id="offertoday:118000"),
                target=SimpleNamespace(
                    payload={
                        "category_code": 118000,
                        "keyword": "",
                        "endpoint": "browse",
                        "rcd_type": 7,
                    }
                ),
            ),
        )
    )


class _EmptyTargets:
    selected_rows = 0
    skipped_existing_rows = 0
    target_rows = 0
    targets: list[dict] = []
    distinct_selected_ids = 0
    reconciled_rows = 0
    duplicate_rows = 0
    fetch_cohort_source_job_ids: tuple[str, ...] = ()
    fetch_cohort_hash = "empty"
    reconciled_source_job_ids: tuple[str, ...] = ()
    identity_conflict_ids: tuple[str, ...] = ()
    identity_conflict_evidence: tuple[dict, ...] = ()
    new_detail_targets = 0
    repair_detail_targets = 0


class _FakeRuntime:
    def __init__(self) -> None:
        self.events: list[tuple[str, dict]] = []
        self.staged_source_job_ids: set[str] = set()

    def load_detail_targets(self, **_kwargs):
        return _EmptyTargets()

    def write_progress_event(self, *, event_type, payload, **_kwargs):
        self.events.append((event_type, dict(payload)))

    def merge_metrics(self, **_kwargs):
        return None

    def mark_completed(self, **_kwargs):
        return None

    def transition_detail_running(self, *_args, **_kwargs):
        return None

    def transition_detail_outcome(self, *_args, **_kwargs):
        return None

    def stage_listing_batch(self, *, payloads, **_kwargs):
        source_job_ids = tuple(
            dict.fromkeys(
                str(payload.get("source_job_id") or "")
                for payload in payloads
                if str(payload.get("source_job_id") or "")
            )
        )
        created = tuple(
            source_job_id
            for source_job_id in source_job_ids
            if source_job_id not in self.staged_source_job_ids
        )
        preexisting = tuple(
            source_job_id
            for source_job_id in source_job_ids
            if source_job_id in self.staged_source_job_ids
        )
        self.staged_source_job_ids.update(source_job_ids)
        return ListingBatchPersistResult(
            rows_created=len(created),
            created_source_job_ids=created,
            preexisting_staged_source_job_ids=preexisting,
            published_source_job_ids=(),
            job_ids_seen=len(source_job_ids),
            skipped_existing=0,
        )


class _OneTargetRuntime(_FakeRuntime):
    @staticmethod
    def session_factory():
        return _FakeDb()

    def __init__(self, *, source_site: str) -> None:
        super().__init__()
        listing_payload = {
            "job_id": "job-1",
            "encrypted_job_id": "enc-job-1",
            "encrypted_job_id_source": "encryptJobId",
        }
        self.targets = _EmptyTargets()
        self.targets.selected_rows = 1
        self.targets.target_rows = 1
        self.targets.fetch_cohort_source_job_ids = ("job-1",)
        self.targets.fetch_cohort_hash = "one-target"
        self.targets.targets = [
            {
                "listing_id": "listing-1",
                "duplicate_listing_ids": [],
                "source_job_id": "job-1",
                "source_url": (
                    "https://jobs.ctgoodjobs.hk/job/job-1"
                    if source_site == "ctgoodjobs"
                    else "https://hk.jobsdb.com/job/job-1"
                ),
                "source_classification_id": "ct-it",
                "listing_payload": listing_payload,
            }
        ]
        self.detail_transitions: list[str] = []
        self.published_identities: list[tuple[str, str]] = []

    def load_detail_targets(self, **_kwargs):
        return self.targets

    def mark_detail_running(self, **_kwargs):
        self.detail_transitions.append("running")

    def transition_detail_completed(self, _db, **_kwargs):
        self.published_identities.append(_kwargs["published_identity"])
        self.detail_transitions.append("completed")

    def mark_detail_failed(self, **_kwargs):
        self.detail_transitions.append("failed")

    def mark_detail_manual_action_required(self, **_kwargs):
        self.detail_transitions.append("manual_action_required")

    def mark_detail_terminal_unavailable(self, **_kwargs):
        self.detail_transitions.append("terminal_unavailable")

    def mark_manual_action_required(self, **_kwargs):
        self.detail_transitions.append("crawl_manual_action_required")

    def add_second_target(self) -> None:
        second = deepcopy(self.targets.targets[0])
        second.update(
            {
                "listing_id": "listing-2",
                "source_job_id": "job-2",
                "source_url": second["source_url"].replace("job-1", "job-2"),
                "listing_payload": {
                    "job_id": "job-2",
                    "encrypted_job_id": "enc-job-2",
                    "encrypted_job_id_source": "encryptJobId",
                },
            }
        )
        self.targets.targets.append(second)
        self.targets.selected_rows = 2
        self.targets.target_rows = 2
        self.targets.fetch_cohort_source_job_ids = ("job-1", "job-2")
        self.targets.fetch_cohort_hash = "two-targets"

    def add_third_target(self) -> None:
        third = deepcopy(self.targets.targets[0])
        third.update(
            {
                "listing_id": "listing-3",
                "source_job_id": "job-3",
                "source_url": third["source_url"].replace("job-1", "job-3"),
                "listing_payload": {"job_id": "job-3"},
            }
        )
        self.targets.targets.append(third)
        self.targets.selected_rows = 3
        self.targets.target_rows = 3
        self.targets.fetch_cohort_source_job_ids = ("job-1", "job-2", "job-3")
        self.targets.fetch_cohort_hash = "three-targets"


class _FakeDb:
    def commit(self) -> None:
        return None

    def rollback(self) -> None:
        return None

    def close(self) -> None:
        return None


def _messages(caplog) -> str:
    return "\n".join(record.getMessage() for record in caplog.records)


def test_offertoday_persist_failure_keeps_safe_database_constraint_evidence() -> None:
    class Diagnostic:
        constraint_name = "job_employment_types_employment_type_code_fkey"

    class OriginalError(Exception):
        sqlstate = "23503"
        diag = Diagnostic()

    error = IntegrityError("statement-hidden", {}, OriginalError("detail-hidden"))

    message = OfferTodayDetailPipeline._persistence_failure_message(error)

    assert message == (
        "persist_failure:IntegrityError:sqlstate=23503:"
        "constraint=job_employment_types_employment_type_code_fkey"
    )
    assert "statement-hidden" not in message
    assert "detail-hidden" not in message


@pytest.mark.asyncio
async def test_jobsdb_listing_logs_page_stage_and_terminal_summary(
    monkeypatch,
    caplog,
) -> None:
    class FakeCategoryScraper:
        async def scrape_category(
            self,
            category_id,
            *,
            max_pages,
            page_sink,
            on_page_start,
        ):
            await on_page_start(
                category_id=category_id,
                category_name="Information Technology",
                page=1,
                total_pages=max_pages,
            )
            await page_sink(
                category_id=category_id,
                category_name="Information Technology",
                page=1,
                total_pages=max_pages,
                jobs=[{"id": "jobsdb-secret-listing-id"}],
            )
            return {"job_ids": ["jobsdb-secret-listing-id"]}

    monkeypatch.setattr(jobsdb_crawl, "CategoryListScraper", FakeCategoryScraper)
    monkeypatch.setattr(
        jobsdb_crawl, "load_source_query_plan", _jobsdb_plan
    )
    args = SimpleNamespace(
        crawl_job_id="jobsdb-listing-task",
        crawl_mode="headless",
        category_ids=[1200],
        max_pages=1,
        skip_existing=False,
    )

    with caplog.at_level("INFO", logger="jobsdb-crawl"):
        result = await jobsdb_crawl.run_listing_phase(args, cast(CrawlJobRuntime, _FakeRuntime()))

    messages = _messages(caplog)
    assert result.rows_created == 1
    assert messages.count("SCRAPE_LISTING_CATEGORY_START") == 1
    assert messages.count("SCRAPE_LISTING_PAGE_START") == 1
    assert messages.count("SCRAPE_LISTING_BATCH_STAGED") == 1
    assert messages.count("SCRAPE_LISTING_DONE") == 1
    assert "source=jobsdb" in messages
    assert "crawl_job_id=jobsdb-listing-task" in messages
    assert "crawl_phase=listing" in messages
    assert "crawl_mode=headless" in messages
    assert "job_ids=1" in messages
    assert "listings_staged=1" in messages
    assert "jobsdb-secret-listing-id" not in messages


@pytest.mark.asyncio
async def test_ctgoodjobs_listing_logs_page_stage_and_terminal_summary(
    monkeypatch,
    caplog,
) -> None:
    category = SimpleNamespace(
        source_classification_id="ct-it",
        ctgoodjobs_id="ct-it",
        url="https://jobs.ctgoodjobs.hk/jobs/information-technology",
        slug="information-technology",
        name="Information Technology",
    )
    monkeypatch.setattr(
        ctgoodjobs_crawl,
        "_categories_by_id",
        lambda: {"ct-it": category},
    )
    monkeypatch.setattr(
        ctgoodjobs_crawl,
        "parse_category_page",
        lambda *_args, **_kwargs: {
            "job_ids": ["ct-secret-listing-id"],
            "job_urls": [
                "https://jobs.ctgoodjobs.hk/job/ct-secret-listing-id"
            ],
        },
    )

    class FakeBrowser:
        async def fetch_page_html(self, *_args, **_kwargs):
            return "<html>secret listing body</html>"

    args = SimpleNamespace(
        crawl_job_id="ctgoodjobs-listing-task",
        crawl_mode="headed",
        category_ids=["ct-it"],
        max_pages=1,
        skip_existing=False,
    )

    with caplog.at_level("INFO", logger="ctgoodjobs-crawl"):
        result = await ctgoodjobs_crawl._run_listing_phase(
            args,
            cast(CrawlJobRuntime, _FakeRuntime()),
            FakeBrowser(),
        )

    messages = _messages(caplog)
    assert result["listings_staged"] == 1
    assert messages.count("SCRAPE_LISTING_CATEGORY_START") == 1
    assert messages.count("SCRAPE_LISTING_PAGE_START") == 1
    assert messages.count("SCRAPE_LISTING_BATCH_STAGED") == 1
    assert messages.count("SCRAPE_LISTING_DONE") == 1
    assert "source=ctgoodjobs" in messages
    assert "crawl_job_id=ctgoodjobs-listing-task" in messages
    assert "crawl_phase=listing" in messages
    assert "crawl_mode=headed" in messages
    assert "job_ids=1" in messages
    assert "listings_staged=1" in messages
    assert "ct-secret-listing-id" not in messages
    assert "secret listing body" not in messages


@pytest.mark.asyncio
async def test_offertoday_empty_listing_logs_start_stage_and_terminal_summary(
    monkeypatch,
    caplog,
) -> None:
    monkeypatch.setattr(
        offertoday_crawl,
        "load_source_query_plan",
        _offertoday_plan,
    )
    class HealthyBrowser:
        async def require_healthy_session(self) -> None:
            return None

    class EmptyListingRunner:
        async def run(self, *, conditions, observation_sink, **_kwargs):
            condition = conditions[0]
            await observation_sink.record_page_start(
                condition=condition,
                page=1,
                attempt=1,
                max_attempts=3,
            )
            observation = ListingPageObservation(
                condition_id=condition.condition_id,
                search_family=condition.search_family,
                category_id=condition.category_id,
                keyword=condition.keyword,
                endpoint=condition.endpoint,
                rcd_type=condition.rcd_type,
                page=1,
                attempt=1,
                request_fingerprint="safe-fingerprint",
                classification="success",
                api_code=0,
                reported_total=0,
                has_more=False,
                row_count=0,
                missing_job_id_count=0,
                missing_encrypted_job_id_count=0,
                job_id_fallback_count=0,
                id_pairs=(),
                rows=(),
                identity_issues=(),
                identity_conflicts=(),
                latency_ms=4,
                session_mode="headless",
                retry_reason=None,
                stop_reason="natural_exhaustion",
                response_url=(
                    "https://www.offertoday.com/wapi/geek/recommend/search/list"
                ),
            )
            await observation_sink.record_page_attempt(observation)
            outcome = ListingConditionOutcome(
                condition=condition,
                pages_observed=1,
                stop_reason="natural_exhaustion",
                is_complete=True,
            )
            await observation_sink.record_condition_outcome(outcome)
            return ListingRunResult(
                ordered_job_ids=(),
                accepted_job_ids=(),
                id_pairs=(),
                observations=(observation,),
                condition_outcomes=(outcome,),
                identity_conflicts=(),
                identity_issues=(),
                gaps=(),
                stop_reason="natural_exhaustion",
                is_complete=True,
            )

    args = SimpleNamespace(
        crawl_job_id="offertoday-listing-task",
        crawl_phase="listing",
        headed=False,
        category_ids="118000",
        keywords="python",
        max_pages=1,
        detail_limit=10,
        detail_statuses="pending,manual_action_required",
        skip_existing=False,
        resume_strategy="fresh_profile",
    )

    with caplog.at_level("INFO", logger="offertoday-crawl"):
        result = await offertoday_crawl._run_listing_phase(
            args=args,
            browser_runtime=HealthyBrowser(),
            crawl_runtime=_FakeRuntime(),
            crawl_job_id="offertoday-listing-task",
            listing_runner=EmptyListingRunner(),
        )

    messages = _messages(caplog)
    assert result.is_complete is True
    assert messages.count("SCRAPE_LISTING_CATEGORY_START") == 1
    assert messages.count("SCRAPE_LISTING_PAGE_START") == 1
    assert messages.count("SCRAPE_LISTING_BATCH_STAGED") == 1
    assert messages.count("SCRAPE_LISTING_DONE") == 1
    assert "source=offertoday" in messages
    assert "crawl_job_id=offertoday-listing-task" in messages
    assert "crawl_phase=listing" in messages
    assert "crawl_mode=headless" in messages
    assert "job_ids=0" in messages
    assert "listings_staged=0" in messages


@pytest.mark.asyncio
async def test_offertoday_listing_ip_block_logs_manual_and_terminal_summary(
    monkeypatch,
    caplog,
) -> None:
    monkeypatch.setattr(
        offertoday_crawl,
        "load_source_query_plan",
        _offertoday_plan,
    )
    blocked_url = (
        "https://www.offertoday.com/web/passport/cm/verify.html?"
        "code=-1000035&gateway=otd"
    )

    class BlockedBrowser:
        async def require_healthy_session(self) -> None:
            raise build_session_recovery_manual_action(
                source_site="offertoday",
                stage="browser_session",
                blocked_url=blocked_url,
                classification="ip_blocked",
                code=-1000035,
                evidence={"final_url": blocked_url, "reason": "session_preflight"},
            )

    args = SimpleNamespace(
        crawl_job_id="offertoday-blocked-listing",
        crawl_phase="listing",
        headed=False,
        category_ids="118000",
        keywords="python",
        max_pages=3,
        detail_limit=10,
        detail_statuses="pending,manual_action_required",
        skip_existing=False,
        resume_strategy="fresh_profile",
    )

    with caplog.at_level("INFO", logger="offertoday-crawl"):
        with pytest.raises(ManualActionRequiredError):
            await offertoday_crawl._run_listing_phase(
                args=args,
                browser_runtime=BlockedBrowser(),
                crawl_runtime=_FakeRuntime(),
                crawl_job_id="offertoday-blocked-listing",
            )

    messages = _messages(caplog)
    assert messages.count("SCRAPE_LISTING_MANUAL_ACTION") == 1
    assert messages.count("SCRAPE_LISTING_DONE") == 1
    assert "source=offertoday" in messages
    assert "crawl_job_id=offertoday-blocked-listing" in messages
    assert "crawl_phase=listing" in messages
    assert "crawl_mode=headless" in messages
    assert "classification=ip_blocked" in messages
    assert "code=-1000035" in messages
    assert "outcome=manual_action_required" in messages


@pytest.mark.asyncio
async def test_jobsdb_empty_detail_has_empty_and_terminal_summary(monkeypatch, caplog) -> None:
    monkeypatch.setattr(jobsdb_crawl, "SessionLocal", _FakeDb)
    args = SimpleNamespace(
        crawl_job_id="jobsdb-task",
        crawl_mode="headless",
        source_listing_crawl_job_id="listing-task",
        category_ids=[1200],
        detail_limit=10,
        detail_statuses=["pending", "manual_action_required"],
        skip_existing=False,
        is_resume=False,
        resume_strategy="fresh_profile",
    )

    with caplog.at_level("INFO", logger="jobsdb-crawl"):
        result = await jobsdb_crawl.run_detail_phase(args, cast(CrawlJobRuntime, _FakeRuntime()))

    messages = _messages(caplog)
    assert result["target_rows"] == 0
    assert "SCRAPE_DETAIL_TARGETS_EMPTY" in messages
    assert "SCRAPE_DETAIL_DONE" in messages
    assert "crawl_job_id=jobsdb-task" in messages


@pytest.mark.asyncio
async def test_ctgoodjobs_empty_detail_has_empty_and_terminal_summary(caplog) -> None:
    args = SimpleNamespace(
        crawl_job_id="ctgoodjobs-task",
        crawl_mode="headed",
        source_listing_crawl_job_id="listing-task",
        category_ids=["10"],
        detail_limit=10,
        detail_statuses=["pending", "manual_action_required"],
        skip_existing=False,
    )

    with caplog.at_level("INFO", logger="ctgoodjobs-crawl"):
        result = await ctgoodjobs_crawl._run_detail_phase(
            args,
            cast(CrawlJobRuntime, _FakeRuntime()),
            browser_scraper=object(),
            source_listing_crawl_job_id="listing-task",
            detail_scope="listing_batch",
        )

    messages = _messages(caplog)
    assert result["target_rows"] == 0
    assert "SCRAPE_DETAIL_TARGETS_EMPTY" in messages
    assert "SCRAPE_DETAIL_DONE" in messages
    assert "crawl_job_id=ctgoodjobs-task" in messages


@pytest.mark.asyncio
async def test_offertoday_empty_detail_has_empty_and_terminal_summary(caplog) -> None:
    args = SimpleNamespace(
        crawl_job_id="offertoday-task",
        crawl_phase="full",
        headed=False,
        source_listing_crawl_job_id="listing-task",
        category_ids="118000",
        keywords="",
        max_pages=1,
        detail_limit=10,
        detail_statuses="pending,manual_action_required",
        skip_existing=False,
        resume_strategy="fresh_profile",
    )

    with caplog.at_level("INFO", logger="offertoday-crawl"):
        result = await offertoday_crawl._run_detail_phase(
            args=args,
            browser_runtime=object(),
            crawl_runtime=cast(CrawlJobRuntime, _FakeRuntime()),
            crawl_job_id="offertoday-task",
            detail_load_result=_EmptyTargets(),
        )

    messages = _messages(caplog)
    assert result.processed_targets == 0
    assert "SCRAPE_DETAIL_TARGETS_EMPTY" in messages
    assert "SCRAPE_DETAIL_DONE" in messages
    assert "crawl_job_id=offertoday-task" in messages


def test_new_log_contract_does_not_render_session_secrets() -> None:
    secret_values = (
        "cookie-secret",
        "csrf-secret",
        "storage-state-secret",
        "full-job-description-secret",
        "query-token-secret",
    )
    event = offertoday_crawl.build_scrape_log_event(
        "SCRAPE_DETAIL_ITEM_FAIL",
        source="offertoday",
        crawl_job_id="safe-task",
        source_job_id="safe-job",
        classification="ip_blocked",
        error_type="ManualActionRequiredError",
        blocked_url=(
            "https://www.offertoday.com/web/passport/cm/verify.html?"
            "code=-1000035&token=query-token-secret"
        ),
    )

    assert all(secret not in event for secret in secret_values)
    assert (
        "blocked_url=https://www.offertoday.com/web/passport/cm/verify.html"
        in event
    )
    assert (
        redact_url("postgresql://operator:db-secret@db/jobs?sslmode=require")
        == "postgresql://operator:***@db/jobs?sslmode=require"
    )


@pytest.mark.asyncio
async def test_offertoday_detail_retry_log_keeps_common_correlation_fields(
    caplog,
) -> None:
    runtime = _OneTargetRuntime(source_site="offertoday")
    target = OfferTodayDetailTarget.from_runtime_target(runtime.targets.targets[0])
    fetch_calls = 0

    async def fetch_detail(**_kwargs):
        nonlocal fetch_calls
        fetch_calls += 1
        raise OfferTodayTransportError(
            "temporary network failure",
            http_status=None,
            response_url=(
                "https://www.offertoday.com/wapi/geek/recommend/jobDetail"
            ),
            payload=None,
            error_kind="network",
        )

    async def no_sleep(_seconds: float) -> None:
        return None

    class _Pacing:
        def __init__(self):
            self.calls = 0

        async def before_attempt(self):
            self.calls += 1

    pacing = _Pacing()

    pipeline = OfferTodayDetailPipeline(
        session_factory=_FakeDb,
        crawl_runtime=runtime,
        company_repository=object(),
        job_repository=object(),
        sleep=no_sleep,
        max_attempts=2,
        retry_delays_seconds=(0.0,),
        detail_pacing_controller=pacing,
    )

    with caplog.at_level(
        "INFO",
        logger="app.services.offertoday_detail_pipeline",
    ):
        result = await pipeline.process_target(
            target=target,
            detail_crawl_job_id="offertoday-retry-task",
            fetch_detail=fetch_detail,
            crawl_mode="headless",
        )

    messages = _messages(caplog)
    assert fetch_calls == 2
    assert pacing.calls == 2
    assert result.outcome is OfferTodayResponseKind.TRANSIENT_TRANSPORT
    assert messages.count("SCRAPE_DETAIL_RETRY") == 1
    assert "source=offertoday" in messages
    assert "crawl_job_id=offertoday-retry-task" in messages
    assert "crawl_phase=detail" in messages
    assert "crawl_mode=headless" in messages
    assert "source_job_id=job-1" in messages
    assert "attempt=1" in messages
    assert "max_attempts=2" in messages


@pytest.mark.asyncio
async def test_jobsdb_every_detail_target_has_start_result_and_done(
    monkeypatch,
    caplog,
) -> None:
    runtime = _OneTargetRuntime(source_site="jobsdb")
    projection_calls = []

    class FakeDetailScraper:
        async def fetch_job_detail(self, _source_job_id):
            return {
                "title": "Engineer",
                "description": "full-job-description-secret",
                "cookie": "cookie-secret",
            }

    @asynccontextmanager
    async def fake_detail_context(_args):
        yield FakeDetailScraper()

    class FakeIngestService:
        def _build_company_data(self, _canonical):
            return {"name": "Example"}

        def _build_job_data(self, canonical, _company_id):
            return dict(canonical)

        def project_source_attributes(self, _db, job, canonical):
            projection_calls.append((job.id, dict(canonical)))

    class FakeCompanyRepository:
        def upsert_company(self, *_args, **_kwargs):
            return SimpleNamespace(id="company-1"), "created"

    class FakeJobRepository:
        def upsert_source_job(self, *_args, **_kwargs):
            return SimpleNamespace(id="published-1", source_site="jobsdb", source_job_id="job-1"), "created"

    monkeypatch.setattr(jobsdb_crawl, "SessionLocal", _FakeDb)
    monkeypatch.setattr(jobsdb_crawl, "_detail_scraper_context", fake_detail_context)
    monkeypatch.setattr(jobsdb_crawl, "JobIngestService", FakeIngestService)
    monkeypatch.setattr(jobsdb_crawl, "CompanyRepository", FakeCompanyRepository)
    monkeypatch.setattr(jobsdb_crawl, "JobRepository", FakeJobRepository)
    monkeypatch.setattr(
        jobsdb_crawl,
        "build_jobsdb_canonical_job",
        lambda detail, **_kwargs: SimpleNamespace(
            to_dict=lambda: {"raw_data": dict(detail)}
        ),
    )
    args = SimpleNamespace(
        crawl_job_id="jobsdb-detail-task",
        crawl_mode="headless",
        source_listing_crawl_job_id="listing-task",
        category_ids=[1200],
        detail_limit=10,
        detail_statuses=["pending", "manual_action_required"],
        skip_existing=False,
        is_resume=False,
        resume_strategy="fresh_profile",
    )

    with caplog.at_level("INFO", logger="jobsdb-crawl"):
        result = await jobsdb_crawl.run_detail_phase(args, cast(CrawlJobRuntime, runtime))

    messages = _messages(caplog)
    assert result["completed"] == 1
    assert runtime.published_identities == [("jobsdb", "job-1")]
    assert projection_calls == [
        (
            "published-1",
            {
                "raw_data": {
                    "title": "Engineer",
                    "description": "full-job-description-secret",
                    "cookie": "cookie-secret",
                }
            },
        )
    ]
    assert messages.count("SCRAPE_DETAIL_ITEM_START") == 1
    assert messages.count("SCRAPE_DETAIL_ITEM_OK") == 1
    assert messages.count("SCRAPE_DETAIL_DONE") == 1
    assert "detail_index=1" in messages
    assert "detail_total=1" in messages
    assert "elapsed_ms=" in messages
    assert "cumulative_saved=1" in messages
    assert "cookie-secret" not in messages
    assert "full-job-description-secret" not in messages


@pytest.mark.asyncio
async def test_jobsdb_persistence_error_aborts_before_later_target(monkeypatch) -> None:
    runtime = _OneTargetRuntime(source_site="jobsdb")
    runtime.add_second_target()
    fetch_calls: list[str] = []

    class FakeDetailScraper:
        async def fetch_job_detail(self, source_job_id):
            fetch_calls.append(source_job_id)
            return {"title": "Engineer"}

    @asynccontextmanager
    async def fake_detail_context(_args):
        yield FakeDetailScraper()

    class BrokenIngestService:
        def _build_company_data(self, _canonical):
            raise AttributeError("deterministic interface drift")

    monkeypatch.setattr(jobsdb_crawl, "SessionLocal", _FakeDb)
    monkeypatch.setattr(jobsdb_crawl, "_detail_scraper_context", fake_detail_context)
    monkeypatch.setattr(jobsdb_crawl, "JobIngestService", BrokenIngestService)
    monkeypatch.setattr(
        jobsdb_crawl,
        "build_jobsdb_canonical_job",
        lambda detail, **_kwargs: SimpleNamespace(
            to_dict=lambda: {"raw_data": dict(detail)}
        ),
    )

    with pytest.raises(jobsdb_crawl.DetailPersistenceError):
        await jobsdb_crawl.run_detail_phase(
            SimpleNamespace(
                crawl_job_id="jobsdb-fatal-detail",
                crawl_mode="headless",
                source_listing_crawl_job_id="listing-task",
                category_ids=[1200],
                detail_limit=10,
                detail_statuses=["pending"],
                skip_existing=False,
                is_resume=False,
                resume_strategy="fresh_profile",
            ),
            cast(CrawlJobRuntime, runtime),
        )

    assert fetch_calls == ["job-1"]
    assert runtime.detail_transitions == ["running", "failed"]


@pytest.mark.asyncio
async def test_ctgoodjobs_every_detail_target_has_start_result_and_done(
    monkeypatch,
    caplog,
) -> None:
    runtime = _OneTargetRuntime(source_site="ctgoodjobs")
    category = SimpleNamespace(
        source_classification_id="ct-it",
        name="Information Technology",
        slug="information-technology",
    )
    monkeypatch.setattr(
        ctgoodjobs_crawl,
        "_categories_by_id",
        lambda: {"ct-it": category},
    )
    monkeypatch.setattr(
        ctgoodjobs_crawl,
        "parse_detail_page",
        lambda *_args, **_kwargs: {
            "description": "full-job-description-secret",
            "csrf": "csrf-secret",
        },
    )
    monkeypatch.setattr(
        ctgoodjobs_crawl,
        "merge_ctgoodjobs_job",
        lambda **_kwargs: {"title": "Engineer"},
    )
    monkeypatch.setattr(
        ctgoodjobs_crawl,
        "build_ctgoodjobs_canonical_job",
        lambda _merged: SimpleNamespace(
            to_dict=lambda: {
                "raw_data": {
                    "description": "full-job-description-secret",
                    "csrf": "csrf-secret",
                }
            }
        ),
    )

    async def fake_persist(**_kwargs):
        _kwargs["publication"].complete(None, "published-1")
        return "published-1"

    monkeypatch.setattr(
        ctgoodjobs_crawl,
        "_persist_ctgoodjobs_job",
        fake_persist,
    )

    class FakeBrowser:
        async def fetch_page_html(self, *_args, **_kwargs):
            return "<html>full-job-description-secret</html>"

    args = SimpleNamespace(
        crawl_job_id="ctgoodjobs-detail-task",
        crawl_mode="headed",
        category_ids=["ct-it"],
        detail_limit=10,
        detail_statuses=["pending", "manual_action_required"],
        skip_existing=False,
    )

    with caplog.at_level("INFO", logger="ctgoodjobs-crawl"):
        result = await ctgoodjobs_crawl._run_detail_phase(
            args,
            cast(CrawlJobRuntime, runtime),
            FakeBrowser(),
            source_listing_crawl_job_id="listing-task",
            detail_scope="listing_batch",
        )

    messages = _messages(caplog)
    assert result["completed"] == 1
    assert messages.count("SCRAPE_DETAIL_ITEM_START") == 1
    assert messages.count("SCRAPE_DETAIL_ITEM_OK") == 1
    assert messages.count("SCRAPE_DETAIL_DONE") == 1
    assert "elapsed_ms=" in messages
    assert "cumulative_saved=1" in messages
    assert "csrf-secret" not in messages
    assert "full-job-description-secret" not in messages


@pytest.mark.asyncio
async def test_ctgoodjobs_persist_uses_current_projection_contract(monkeypatch) -> None:
    projection_calls = []
    company_payloads = []

    class FakeIngestService:
        def _build_company_data(self, _canonical):
            return {"name": "Example", "location": "Job-owned location"}

        def _build_job_data(self, canonical, _company_id):
            return dict(canonical)

        def project_source_attributes(self, _db, job, canonical):
            projection_calls.append((job.id, dict(canonical)))

    class FakeCompanyRepository:
        def upsert_company(self, _db, company_data, **_kwargs):
            company_payloads.append(dict(company_data))
            return SimpleNamespace(id="company-1"), "created"

    class FakeJobRepository:
        def upsert_source_job(self, *_args, **_kwargs):
            return SimpleNamespace(id="published-1"), "created"

    monkeypatch.setattr(ctgoodjobs_crawl, "SessionLocal", _FakeDb)
    monkeypatch.setattr(ctgoodjobs_crawl, "JobIngestService", FakeIngestService)
    monkeypatch.setattr(
        ctgoodjobs_crawl,
        "CompanyRepository",
        FakeCompanyRepository,
    )
    monkeypatch.setattr(ctgoodjobs_crawl, "JobRepository", FakeJobRepository)

    canonical = {"source_job_id": "job-1", "raw_data": {"title": "Engineer"}}
    saved_job_id = await ctgoodjobs_crawl._persist_ctgoodjobs_job(
        canonical_job=canonical,
    )

    assert saved_job_id == "published-1"
    assert company_payloads == [{"name": "Example"}]
    assert projection_calls == [("published-1", canonical)]


@pytest.fixture
def location_engine():
    engine = create_engine("sqlite:///:memory:")
    try:
        yield engine
    finally:
        engine.dispose()


def test_job_location_uses_unbounded_text_storage(location_engine) -> None:
    assert isinstance(Job.__table__.c.location.type, Text)

    metadata = MetaData()
    table = Table(
        "job_location_probe",
        metadata,
        Column("location", Job.__table__.c.location.type, nullable=True),
    )
    metadata.create_all(location_engine)
    location = "Hong Kong multi-location evidence; " * 20
    assert len(location) > 255
    with location_engine.begin() as connection:
        connection.execute(table.insert().values(location=location))
        persisted = connection.execute(table.select()).scalar_one()

    assert persisted == location


def test_ctgoodjobs_rejects_location_exceeding_deployed_column_limit(location_engine) -> None:
    metadata = MetaData()
    Table(
        "jobs",
        metadata,
        Column("location", String(255), nullable=True),
    )
    metadata.create_all(location_engine)
    db = SimpleNamespace(get_bind=lambda: location_engine)
    location = "Hong Kong multi-location evidence; " * 20

    with pytest.raises(InvalidIngestPayloadError) as exc_info:
        ctgoodjobs_crawl._validate_ctgoodjobs_storage_contract(
            db,
            {"location": location},
        )

    assert exc_info.value.reason == "persistence_value_too_long"
    assert "field=location" in str(exc_info.value)
    assert "limit=255" in str(exc_info.value)
    assert f"value_length={len(location)}" in str(exc_info.value)
    assert location not in str(exc_info.value)


def test_ctgoodjobs_accepts_long_location_when_deployed_column_is_text(location_engine) -> None:
    metadata = MetaData()
    Table(
        "jobs",
        metadata,
        Column("location", Text, nullable=True),
    )
    metadata.create_all(location_engine)
    db = SimpleNamespace(get_bind=lambda: location_engine)

    ctgoodjobs_crawl._validate_ctgoodjobs_storage_contract(
        db,
        {"location": "Hong Kong multi-location evidence; " * 20},
    )


@pytest.mark.asyncio
async def test_ctgoodjobs_storage_contract_rejection_continues_later_target(
    monkeypatch,
) -> None:
    runtime = _OneTargetRuntime(source_site="ctgoodjobs")
    runtime.add_second_target()
    category = SimpleNamespace(
        source_classification_id="ct-it",
        name="Information Technology",
        slug="information-technology",
    )
    monkeypatch.setattr(
        ctgoodjobs_crawl,
        "_categories_by_id",
        lambda: {"ct-it": category},
    )
    monkeypatch.setattr(
        ctgoodjobs_crawl,
        "parse_detail_page",
        lambda *_args, **_kwargs: {},
    )
    monkeypatch.setattr(ctgoodjobs_crawl, "merge_ctgoodjobs_job", lambda **_kwargs: {})
    monkeypatch.setattr(
        ctgoodjobs_crawl,
        "build_ctgoodjobs_canonical_job",
        lambda _merged: SimpleNamespace(to_dict=lambda: {"raw_data": {}}),
    )
    calls = 0

    async def persist_sequence(**_kwargs):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise InvalidIngestPayloadError(
                "persistence_value_too_long",
                "Persistence value exceeds deployed storage contract: "
                "field=location limit=255 value_length=300",
            )
        _kwargs["publication"].complete(None, "published-2")
        return "published-2"

    monkeypatch.setattr(ctgoodjobs_crawl, "_persist_ctgoodjobs_job", persist_sequence)

    class FakeBrowser:
        async def fetch_page_html(self, *_args, **_kwargs):
            return "<html><main>detail</main></html>"

    result = await ctgoodjobs_crawl._run_detail_phase(
        SimpleNamespace(
            crawl_job_id="ctgoodjobs-storage-contract-partial",
            crawl_mode="headed",
            category_ids=["ct-it"],
            detail_limit=10,
            detail_statuses=["failed", "pending"],
            skip_existing=False,
            resume_strategy="fresh_profile",
        ),
        cast(CrawlJobRuntime, runtime),
        FakeBrowser(),
        source_listing_crawl_job_id="listing-task",
        detail_scope="listing_batch",
    )

    assert calls == 2
    assert result["failed"] == 1
    assert result["completed"] == 1
    assert runtime.detail_transitions == [
        "running",
        "failed",
        "running",
        "completed",
    ]


@pytest.mark.asyncio
async def test_ctgoodjobs_unknown_detail_error_aborts_before_later_target(
    monkeypatch,
) -> None:
    runtime = _OneTargetRuntime(source_site="ctgoodjobs")
    runtime.add_second_target()
    category = SimpleNamespace(
        source_classification_id="ct-it",
        name="Information Technology",
        slug="information-technology",
    )
    fetch_calls: list[str] = []

    monkeypatch.setattr(
        ctgoodjobs_crawl,
        "_categories_by_id",
        lambda: {"ct-it": category},
    )
    monkeypatch.setattr(
        ctgoodjobs_crawl,
        "parse_detail_page",
        lambda *_args, **_kwargs: {},
    )
    monkeypatch.setattr(ctgoodjobs_crawl, "merge_ctgoodjobs_job", lambda **_kwargs: {})
    monkeypatch.setattr(
        ctgoodjobs_crawl,
        "build_ctgoodjobs_canonical_job",
        lambda _merged: SimpleNamespace(to_dict=lambda: {"raw_data": {}}),
    )

    async def broken_persist(**_kwargs):
        raise RuntimeError("programming failure")

    monkeypatch.setattr(ctgoodjobs_crawl, "_persist_ctgoodjobs_job", broken_persist)

    class FakeBrowser:
        async def fetch_page_html(self, url, **_kwargs):
            fetch_calls.append(url)
            return "<html>detail</html>"

    with pytest.raises(RuntimeError, match="programming failure"):
        await ctgoodjobs_crawl._run_detail_phase(
            SimpleNamespace(
                crawl_job_id="ctgoodjobs-unknown-detail-error",
                crawl_mode="headed",
                category_ids=["ct-it"],
                detail_limit=10,
                detail_statuses=["pending"],
                skip_existing=False,
                resume_strategy="fresh_profile",
            ),
            cast(CrawlJobRuntime, runtime),
            FakeBrowser(),
            source_listing_crawl_job_id="listing-task",
            detail_scope="listing_batch",
        )

    assert len(fetch_calls) == 1
    assert runtime.detail_transitions == ["running", "failed"]


@pytest.mark.asyncio
async def test_ctgoodjobs_persistence_error_aborts_before_later_target(
    monkeypatch,
) -> None:
    runtime = _OneTargetRuntime(source_site="ctgoodjobs")
    runtime.add_second_target()
    category = SimpleNamespace(
        source_classification_id="ct-it",
        name="Information Technology",
        slug="information-technology",
    )
    fetch_calls: list[str] = []

    monkeypatch.setattr(
        ctgoodjobs_crawl,
        "_categories_by_id",
        lambda: {"ct-it": category},
    )
    monkeypatch.setattr(
        ctgoodjobs_crawl,
        "parse_detail_page",
        lambda *_args, **_kwargs: {},
    )
    monkeypatch.setattr(ctgoodjobs_crawl, "merge_ctgoodjobs_job", lambda **_kwargs: {})
    monkeypatch.setattr(
        ctgoodjobs_crawl,
        "build_ctgoodjobs_canonical_job",
        lambda _merged: SimpleNamespace(to_dict=lambda: {"raw_data": {}}),
    )

    async def broken_persist(**_kwargs):
        raise ctgoodjobs_crawl.DetailPersistenceError(
            source_site="ctgoodjobs",
            source_job_id="job-1",
        )

    monkeypatch.setattr(ctgoodjobs_crawl, "_persist_ctgoodjobs_job", broken_persist)

    class FakeBrowser:
        async def fetch_page_html(self, url, **_kwargs):
            fetch_calls.append(url)
            return "<html>detail</html>"

    with pytest.raises(ctgoodjobs_crawl.DetailPersistenceError):
        await ctgoodjobs_crawl._run_detail_phase(
            SimpleNamespace(
                crawl_job_id="ctgoodjobs-fatal-detail",
                crawl_mode="headed",
                category_ids=["ct-it"],
                detail_limit=10,
                detail_statuses=["pending"],
                skip_existing=False,
                resume_strategy="fresh_profile",
            ),
            cast(CrawlJobRuntime, runtime),
            FakeBrowser(),
            source_listing_crawl_job_id="listing-task",
            detail_scope="listing_batch",
        )

    assert len(fetch_calls) == 1
    assert runtime.detail_transitions == ["running", "failed"]


@pytest.mark.asyncio
async def test_offertoday_every_detail_target_has_start_result_and_done(caplog) -> None:
    runtime = _OneTargetRuntime(source_site="offertoday")

    class FakePipeline:
        async def process_target(self, *, target, **_kwargs):
            return OfferTodayDetailProcessResult(
                source_job_id=target.identity.job_id,
                outcome=OfferTodayResponseKind.SUCCESS,
                job_action="created",
                company_action="created",
            )

    args = SimpleNamespace(
        crawl_job_id="offertoday-detail-task",
        crawl_phase="full",
        headed=False,
        source_listing_crawl_job_id="listing-task",
        category_ids="118000",
        keywords="",
        max_pages=1,
        detail_limit=10,
        detail_statuses="pending,manual_action_required",
        skip_existing=False,
        resume_strategy="fresh_profile",
    )

    with caplog.at_level("INFO", logger="offertoday-crawl"):
        result = await offertoday_crawl._run_detail_phase(
            args=args,
            browser_runtime=object(),
            crawl_runtime=cast(CrawlJobRuntime, runtime),
            crawl_job_id="offertoday-detail-task",
            detail_load_result=runtime.targets,
            pipeline=FakePipeline(),
        )

    messages = _messages(caplog)
    assert result.jobs_saved == 1
    assert messages.count("SCRAPE_DETAIL_ITEM_START") == 1
    assert messages.count("SCRAPE_DETAIL_ITEM_OK") == 1
    assert messages.count("SCRAPE_DETAIL_DONE") == 1
    assert "detail_index=1" in messages
    assert "detail_total=1" in messages
    assert "elapsed_ms=" in messages
    assert "cumulative_saved=1" in messages


@pytest.mark.asyncio
async def test_jobsdb_detail_ip_block_stops_before_later_target(
    monkeypatch,
    caplog,
) -> None:
    runtime = _OneTargetRuntime(source_site="jobsdb")
    runtime.add_second_target()

    class BlockedScraper:
        def __init__(self) -> None:
            self.calls = 0

        async def fetch_job_detail(self, source_job_id):
            self.calls += 1
            raise build_session_recovery_manual_action(
                source_site="jobsdb",
                stage="detail_page",
                blocked_url=f"https://hk.jobsdb.com/job/{source_job_id}",
                classification="ip_blocked",
                evidence={"status_code": 429},
            )

    scraper = BlockedScraper()

    @asynccontextmanager
    async def fake_detail_context(_args):
        yield scraper

    monkeypatch.setattr(jobsdb_crawl, "SessionLocal", _FakeDb)
    monkeypatch.setattr(jobsdb_crawl, "_detail_scraper_context", fake_detail_context)
    args = SimpleNamespace(
        crawl_job_id="jobsdb-blocked-detail",
        crawl_mode="headless",
        source_listing_crawl_job_id="listing-task",
        category_ids=[1200],
        detail_limit=10,
        detail_statuses=["manual_action_required", "pending"],
        skip_existing=False,
        is_resume=True,
        resume_strategy="fresh_profile",
    )

    with caplog.at_level("INFO", logger="jobsdb-crawl"):
        with pytest.raises(ManualActionRequiredError):
            await jobsdb_crawl.run_detail_phase(args, cast(CrawlJobRuntime, runtime))

    assert scraper.calls == 1
    assert runtime.detail_transitions == ["running", "manual_action_required"]
    messages = _messages(caplog)
    assert messages.count("SCRAPE_DETAIL_ITEM_START") == 1
    assert messages.count("SCRAPE_DETAIL_ITEM_MANUAL_ACTION") == 1
    assert "SCRAPE_DETAIL_DONE" in messages
    assert "outcome=manual_action_required" in messages


@pytest.mark.asyncio
async def test_ctgoodjobs_detail_ip_block_stops_before_later_target(
    monkeypatch,
    caplog,
) -> None:
    runtime = _OneTargetRuntime(source_site="ctgoodjobs")
    runtime.add_second_target()
    category = SimpleNamespace(
        source_classification_id="ct-it",
        name="Information Technology",
        slug="information-technology",
    )
    monkeypatch.setattr(
        ctgoodjobs_crawl,
        "_categories_by_id",
        lambda: {"ct-it": category},
    )

    calls = 0

    async def verification_page(_url: str) -> str:
        nonlocal calls
        calls += 1
        return "Just a moment... cf-challenge. Job not found."

    browser = CTGoodJobsBrowserPageScraper(
        page_content_fetcher=verification_page,
        max_attempts=3,
    )
    args = SimpleNamespace(
        crawl_job_id="ctgoodjobs-blocked-detail",
        crawl_mode="headed",
        category_ids=["ct-it"],
        detail_limit=10,
        detail_statuses=["manual_action_required", "pending"],
        skip_existing=False,
        resume_strategy="fresh_profile",
    )

    with caplog.at_level("INFO", logger="ctgoodjobs-crawl"):
        result = await ctgoodjobs_crawl._run_detail_phase(
            args,
            cast(CrawlJobRuntime, runtime),
            browser,
            source_listing_crawl_job_id="listing-task",
            detail_scope="listing_batch",
        )

    assert result["manual_action_required"] == 1
    assert calls == 1
    assert runtime.detail_transitions == [
        "running",
        "manual_action_required",
        "crawl_manual_action_required",
    ]
    messages = _messages(caplog)
    assert messages.count("SCRAPE_DETAIL_ITEM_START") == 1
    assert messages.count("SCRAPE_DETAIL_ITEM_MANUAL_ACTION") == 1
    assert "classification=waf_challenge" in messages
    assert "SCRAPE_DETAIL_DONE" in messages


@pytest.mark.asyncio
async def test_ctgoodjobs_repeated_content_anomaly_pauses_before_third_target(
    monkeypatch,
    caplog,
) -> None:
    runtime = _OneTargetRuntime(source_site="ctgoodjobs")
    runtime.add_second_target()
    runtime.add_third_target()
    category = SimpleNamespace(
        source_classification_id="ct-it",
        name="Information Technology",
        slug="information-technology",
    )
    monkeypatch.setattr(ctgoodjobs_crawl, "_categories_by_id", lambda: {"ct-it": category})
    monkeypatch.setattr(ctgoodjobs_crawl, "parse_detail_page", lambda *_args, **_kwargs: {})
    monkeypatch.setattr(ctgoodjobs_crawl, "merge_ctgoodjobs_job", lambda **_kwargs: {})
    monkeypatch.setattr(
        ctgoodjobs_crawl,
        "build_ctgoodjobs_canonical_job",
        lambda _merged: SimpleNamespace(to_dict=lambda: {"raw_data": {}}),
    )

    persist_calls = 0

    async def anomalous_persist(**_kwargs):
        nonlocal persist_calls
        persist_calls += 1
        raise InvalidIngestPayloadError(
            "missing_company_identity",
            "Missing source company id and company name for source_site=ctgoodjobs",
        )

    monkeypatch.setattr(ctgoodjobs_crawl, "_persist_ctgoodjobs_job", anomalous_persist)

    class FakeBrowser:
        def __init__(self) -> None:
            self.calls = 0

        async def fetch_page_html(self, *_args, **_kwargs):
            self.calls += 1
            return "<html><main>unknown shape</main></html>"

    browser = FakeBrowser()
    args = SimpleNamespace(
        crawl_job_id="ctgoodjobs-content-anomaly",
        crawl_mode="headed",
        category_ids=["ct-it"],
        detail_limit=10,
        detail_statuses=["failed", "manual_action_required", "pending"],
        skip_existing=False,
        resume_strategy="fresh_profile",
    )

    with caplog.at_level("INFO", logger="ctgoodjobs-crawl"):
        result = await ctgoodjobs_crawl._run_detail_phase(
            args,
            cast(CrawlJobRuntime, runtime),
            browser,
            source_listing_crawl_job_id="listing-task",
            detail_scope="listing_batch",
        )

    assert browser.calls == 2
    assert persist_calls == 2
    assert result["failed"] == 1
    assert result["manual_action_required"] == 1
    assert runtime.detail_transitions == [
        "running",
        "failed",
        "running",
        "manual_action_required",
        "crawl_manual_action_required",
    ]
    messages = _messages(caplog)
    assert messages.count("SCRAPE_DETAIL_ITEM_FAIL") == 1
    assert messages.count("SCRAPE_DETAIL_ITEM_MANUAL_ACTION") == 1
    assert "classification=content_anomaly" in messages
    assert "consecutive_count=2" in messages


@pytest.mark.asyncio
async def test_ctgoodjobs_success_resets_content_anomaly_guard(monkeypatch) -> None:
    runtime = _OneTargetRuntime(source_site="ctgoodjobs")
    runtime.add_second_target()
    runtime.add_third_target()
    category = SimpleNamespace(
        source_classification_id="ct-it",
        name="Information Technology",
        slug="information-technology",
    )
    monkeypatch.setattr(ctgoodjobs_crawl, "_categories_by_id", lambda: {"ct-it": category})
    monkeypatch.setattr(ctgoodjobs_crawl, "parse_detail_page", lambda *_args, **_kwargs: {})
    monkeypatch.setattr(ctgoodjobs_crawl, "merge_ctgoodjobs_job", lambda **_kwargs: {})
    monkeypatch.setattr(
        ctgoodjobs_crawl,
        "build_ctgoodjobs_canonical_job",
        lambda _merged: SimpleNamespace(to_dict=lambda: {"raw_data": {}}),
    )
    outcomes = iter(("anomaly", "success", "anomaly"))

    async def persist_sequence(**_kwargs):
        if next(outcomes) == "anomaly":
            raise InvalidIngestPayloadError(
                "missing_company_identity",
                "Missing source company id and company name for source_site=ctgoodjobs",
            )
        _kwargs["publication"].complete(None, "published-2")
        return "published-2"

    monkeypatch.setattr(ctgoodjobs_crawl, "_persist_ctgoodjobs_job", persist_sequence)

    class FakeBrowser:
        async def fetch_page_html(self, *_args, **_kwargs):
            return "<html><main>detail</main></html>"

    result = await ctgoodjobs_crawl._run_detail_phase(
        SimpleNamespace(
            crawl_job_id="ctgoodjobs-anomaly-reset",
            crawl_mode="headed",
            category_ids=["ct-it"],
            detail_limit=10,
            detail_statuses=["failed", "manual_action_required", "pending"],
            skip_existing=False,
            resume_strategy="fresh_profile",
        ),
        cast(CrawlJobRuntime, runtime),
        FakeBrowser(),
        source_listing_crawl_job_id="listing-task",
        detail_scope="listing_batch",
    )

    assert result["completed"] == 1
    assert result["failed"] == 2
    assert result["manual_action_required"] == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("first", ["terminal_unavailable", "redirect", "posting_mismatch"])
async def test_ctgoodjobs_terminal_unavailable_continues_to_next_target(
    monkeypatch, first,
) -> None:
    runtime = _OneTargetRuntime(source_site="ctgoodjobs")
    runtime.add_second_target()
    category = SimpleNamespace(
        source_classification_id="ct-it",
        name="Information Technology",
        slug="information-technology",
    )
    monkeypatch.setattr(ctgoodjobs_crawl, "_categories_by_id", lambda: {"ct-it": category})
    def parsed(body, **kwargs):
        return {"errors": ["posting_identity_mismatch"]} if body == "mismatched" else {}

    monkeypatch.setattr(ctgoodjobs_crawl, "parse_detail_page", parsed)
    monkeypatch.setattr(ctgoodjobs_crawl, "merge_ctgoodjobs_job", lambda **_kwargs: {})
    monkeypatch.setattr(
        ctgoodjobs_crawl,
        "build_ctgoodjobs_canonical_job",
        lambda _merged: SimpleNamespace(to_dict=lambda: {"raw_data": {}}),
    )

    async def fake_persist(**_kwargs):
        _kwargs["publication"].complete(None, "published-2")
        return "published-2"

    monkeypatch.setattr(ctgoodjobs_crawl, "_persist_ctgoodjobs_job", fake_persist)

    class FakeBrowser:
        def __init__(self) -> None:
            self.calls = 0

        async def fetch_page_html(self, url, **_kwargs):
            self.calls += 1
            if self.calls == 1:
                if first == "redirect":
                    raise VacancyRedirectError()
                if first == "posting_mismatch":
                    return "mismatched"
                raise CTGoodJobsTerminalUnavailableError(
                    reason="http_status_410",
                    url=url,
                    status_code=410,
                )
            return "<html><main>valid detail</main></html>"

    browser = FakeBrowser()
    result = await ctgoodjobs_crawl._run_detail_phase(
        SimpleNamespace(
            crawl_job_id="ctgoodjobs-terminal-unavailable",
            crawl_mode="headed",
            category_ids=["ct-it"],
            detail_limit=10,
            detail_statuses=["pending"],
            skip_existing=False,
            resume_strategy="fresh_profile",
        ),
        cast(CrawlJobRuntime, runtime),
        browser,
        source_listing_crawl_job_id="listing-task",
        detail_scope="listing_batch",
    )

    assert browser.calls == 2
    terminal = first == "terminal_unavailable"
    assert result["terminal_unavailable"] == int(terminal)
    assert result["failed"] == int(not terminal)
    assert result["completed"] == 1
    assert runtime.detail_transitions == [
        "running",
        "terminal_unavailable" if terminal else "failed",
        "running",
        "completed",
    ]


@pytest.mark.asyncio
async def test_offertoday_detail_ip_block_stops_before_later_target(caplog) -> None:
    runtime = _OneTargetRuntime(source_site="offertoday")
    runtime.add_second_target()

    class BlockedPipeline:
        def __init__(self) -> None:
            self.calls = 0

        async def process_target(self, *, target, **_kwargs):
            self.calls += 1
            return OfferTodayDetailProcessResult(
                source_job_id=target.identity.job_id,
                outcome=OfferTodayResponseKind.IP_BLOCKED,
                stop_batch=True,
            )

    pipeline = BlockedPipeline()
    args = SimpleNamespace(
        crawl_job_id="offertoday-blocked-detail",
        crawl_phase="full",
        headed=False,
        source_listing_crawl_job_id="listing-task",
        category_ids="118000",
        keywords="",
        max_pages=1,
        detail_limit=10,
        detail_statuses="manual_action_required,pending",
        skip_existing=False,
        resume_strategy="fresh_profile",
    )

    with caplog.at_level("INFO", logger="offertoday-crawl"):
        result = await offertoday_crawl._run_detail_phase(
            args=args,
            browser_runtime=object(),
            crawl_runtime=cast(CrawlJobRuntime, runtime),
            crawl_job_id="offertoday-blocked-detail",
            detail_load_result=runtime.targets,
            pipeline=pipeline,
        )

    assert result.stop_batch is True
    assert pipeline.calls == 1
    assert "crawl_manual_action_required" in runtime.detail_transitions
    messages = _messages(caplog)
    assert messages.count("SCRAPE_DETAIL_ITEM_START") == 1
    assert messages.count("SCRAPE_DETAIL_ITEM_MANUAL_ACTION") == 1
    assert "SCRAPE_DETAIL_DONE" in messages


def test_resume_payloads_exclude_completed_detail_targets() -> None:
    statuses = ["manual_action_required", "pending"]
    common_args = SimpleNamespace(
        crawl_job_id="detail-task",
        crawl_mode="headed",
        source_listing_crawl_job_id="listing-task",
        category_ids=[1200],
        detail_limit=10,
        detail_statuses=statuses,
        skip_existing=False,
        resume_strategy="fresh_profile",
        headed=True,
        keywords="",
        max_pages=1,
    )

    jobsdb_payload = jobsdb_crawl._build_detail_request_payload(common_args)
    ctgoodjobs_payload = ctgoodjobs_crawl._build_detail_request_payload(
        common_args,
        source_listing_crawl_job_id="listing-task",
    )
    offertoday_args = SimpleNamespace(
        **{
            **vars(common_args),
            "category_ids": "118000",
            "detail_statuses": "manual_action_required,pending",
        }
    )
    offertoday_payload = offertoday_crawl._build_runtime_request_payload(
        offertoday_args,
        crawl_phase="detail",
        source_listing_crawl_job_id="listing-task",
    )

    for payload in (jobsdb_payload, ctgoodjobs_payload, offertoday_payload):
        assert payload["detail_statuses"] == statuses
        assert "completed" not in payload["detail_statuses"]
        assert payload["source_listing_crawl_job_id"] == "listing-task"
