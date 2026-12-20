from __future__ import annotations

from datetime import UTC, datetime, timedelta
import os
import threading
from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID, uuid4

import pytest
from sqlalchemy import create_engine, event, update
from sqlalchemy.dialects.postgresql import UUID as PostgreSQLUUID
from sqlalchemy.engine import make_url
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import sessionmaker

from tests.db_test_helpers import COMPANY_TABLES
from app.crawl_control.automation_contracts import AutomationConfigurationV1
from app.crawl_control.automation_repository import AutomationRepository
from app.crawl_control.automation_service import AutomationService
from app.crawl_control.contracts import (
    AuthoredCrawlScopeV1,
    DetailSettingsV1,
    ListingSettingsV1,
    QueryTargetSnapshotV1,
    ResolvedRunScopeV1,
    SelectedClassificationSnapshotV1,
)
from app.crawl_control.dispatch_plan_contracts import (
    DispatchPlanContentV1,
    DispatchPlanReadinessV1,
    ExecutionResumeContextV1,
    OneOffRunV1,
    SavedAutomationRunV1,
)
from app.crawl_control.dispatch_plan_repository import DispatchPlanRepository
from app.crawl_control.dispatch_plan_service import DispatchPlanService
from app.crawl_control.detail_runtime import DetailBacklogSnapshotBuilder
from app.crawl_control.errors import (
    DetailRunConflictError,
    DispatchPlanAlreadyConsumedError,
    DispatchPlanExpiredError,
    DispatchPlanFingerprintMismatchError,
    DispatchPlanStaleError,
    BacklogSafetyCapExceededError,
    WorkloadCapExceededError,
)
from app.crawl_control.runtime_authority import (
    load_worker_startup_input,
)
from app.database import Base
from app.models.crawl_dispatch_plan import (
    CRAWL_DISPATCH_PLAN_TABLES,
    CrawlDispatchPlan,
)
from app.models.crawl_job import CrawlJob, CrawlJobEvent
from app.models.crawl_job_execution import CrawlJobExecution
from app.models.crawl_job_listing import CrawlJobListing
from app.models.crawl_run import CrawlRun
from app.models.job import Job
from app.models.schedule import (
    ScheduleExecution,
    ScrapeSchedule,
)
from app.models.scraper_pacing_settings import ScraperPacingSettings
from app.repositories.crawl_job_listing_repository import (
    CrawlJobListingRepository,
)
from app.repositories.crawl_job_repository import CrawlJobRepository
from app.scraper.manual_action import build_session_recovery_manual_action
from app.services.crawl_job_dispatch_service import CrawlJobDispatchService
from app.services.crawl_job_cancellation_service import CrawlJobCancellationService
from app.services.crawl_job_runtime import CrawlJobRuntime
from app.source_classifications.domain import SourceQueryTarget, payload_fingerprint
from app.workflows.prefect_runtime import (
    HeadedCrawlWorkerUnavailableError,
    PrefectOrchestrator,
    PrefectTriggerResult,
)


@compiles(PostgreSQLUUID, "sqlite")
def compile_uuid_for_sqlite(_type, _compiler, **_kwargs):
    return "CHAR(32)"


def _dispatch_test_tables():
    return (
        *COMPANY_TABLES,
        Job.__table__,
        ScrapeSchedule.__table__,
        CrawlJob.__table__,
        CrawlJobEvent.__table__,
        CrawlJobExecution.__table__,
        CrawlRun.__table__,
        CrawlJobListing.__table__,
        *CRAWL_DISPATCH_PLAN_TABLES,
        ScheduleExecution.__table__,
        ScraperPacingSettings.__table__,
    )


@pytest.fixture
def dispatch_db():
    engine = create_engine("sqlite:///:memory:")

    @event.listens_for(engine, "connect")
    def enable_foreign_keys(dbapi_connection, _connection_record):
        cursor = dbapi_connection.cursor()
        cursor.execute("PRAGMA foreign_keys=ON")
        cursor.close()

    tables = _dispatch_test_tables()
    Base.metadata.create_all(engine, tables=tables)
    factory = sessionmaker(bind=engine)
    db = factory()
    revision = _classification_fixture()
    db.add(
        ScraperPacingSettings(
            source_site="jobsdb",
            interval_min_seconds=1,
            interval_max_seconds=3,
            burst_size=20,
            burst_pause_seconds=30,
        )
    )
    db.commit()
    try:
        yield engine, factory, db, revision
    finally:
        db.close()
        engine.dispose()


@pytest.fixture
def postgres_dispatch_db():
    database_url = os.getenv("CRAWL_CONTROL_POSTGRES_TEST_URL")
    if not database_url:
        pytest.skip(
            "CRAWL_CONTROL_POSTGRES_TEST_URL is required for PostgreSQL evidence"
        )
    database_name = make_url(database_url).database
    if database_name is None or not database_name.endswith("_test"):
        raise RuntimeError(
            "CRAWL_CONTROL_POSTGRES_TEST_URL database name must end in _test"
        )

    engine = create_engine(database_url, pool_pre_ping=True)
    tables = _dispatch_test_tables()
    Base.metadata.drop_all(engine, tables=tables, checkfirst=True)
    Base.metadata.create_all(engine, tables=tables)
    factory = sessionmaker(bind=engine)
    db = factory()
    revision = _classification_fixture()
    db.add(
        ScraperPacingSettings(
            source_site="jobsdb",
            interval_min_seconds=1,
            interval_max_seconds=3,
            burst_size=20,
            burst_pause_seconds=30,
        )
    )
    db.commit()
    try:
        yield engine, factory, db, revision
    finally:
        db.close()
        Base.metadata.drop_all(engine, tables=tables, checkfirst=True)
        engine.dispose()


def _classification_fixture() -> SimpleNamespace:
    return SimpleNamespace(id=uuid4(), fingerprint="b" * 64)


def _scope(_revision_id: UUID) -> AuthoredCrawlScopeV1:
    return AuthoredCrawlScopeV1(
        source_site="jobsdb",
        mode="all",
    )


def _resolved_scope(revision: SimpleNamespace) -> ResolvedRunScopeV1:
    scope = _scope(revision.id)
    source_target = SourceQueryTarget(
        adapter="jobsdb.classification",
        classification_id="jobsdb:6281",
        payload={"native_id": 6281},
    )
    selected = SelectedClassificationSnapshotV1(
        node_key="jobsdb:6281",
        classification_id="jobsdb:6281",
        native_label="Information Technology",
        native_path=("Information Technology",),
        query_semantics_hash=source_target.fingerprint,
    )
    return ResolvedRunScopeV1(
        source_site="jobsdb",
        authored_scope=scope,
        selected_classifications=(selected,),
        classification_expansion_hash=payload_fingerprint(
            [
                {
                    "node_key": selected.node_key,
                    "classification_id": selected.classification_id,
                    "query_semantics_hash": selected.query_semantics_hash,
                }
            ]
        ),
        query_targets=(QueryTargetSnapshotV1.from_source_target(source_target),),
        query_target_count=1,
    )


def _listing_content(revision: SimpleNamespace) -> DispatchPlanContentV1:
    resolved = _resolved_scope(revision)
    return DispatchPlanContentV1(
        source_site="jobsdb",
        crawl_phase="listing",
        trigger_kind="one_off",
        authored_scope=resolved.authored_scope,
        resolved_scope=resolved,
        listing_settings=ListingSettingsV1(
            crawl_mode="headless",
            page_depth=2,
            run_page_cap=10,
        ),
    )


def _detail_content(revision: SimpleNamespace) -> DispatchPlanContentV1:
    resolved = _resolved_scope(revision)
    return DispatchPlanContentV1(
        source_site="jobsdb",
        crawl_phase="detail",
        trigger_kind="one_off",
        authored_scope=resolved.authored_scope,
        resolved_scope=resolved,
        detail_settings=DetailSettingsV1.model_validate(
            {
                "crawl_mode": "headless",
                "backlog_scope": {"kind": "source_backlog"},
                "limit": {"kind": "stop_after", "detail_run_cap": 10},
            }
        ),
    )


def _detail_content_with_settings(
    revision: SimpleNamespace,
    settings: dict,
) -> DispatchPlanContentV1:
    content = _detail_content(revision)
    return DispatchPlanContentV1.model_validate(
        {
            **content.model_dump(mode="json"),
            "detail_settings": settings,
        }
    )


def _ready(now: datetime) -> DispatchPlanReadinessV1:
    return DispatchPlanReadinessV1(
        status="ready",
        checked_at=now,
        capabilities={"headed_worker_ready": True},
    )


def _service(db, now: list[datetime], *, repository=None) -> DispatchPlanService:
    return DispatchPlanService(
        db,
        repository=repository,
        clock=lambda: now[0],
        token_factory=lambda: "confirmation-token-0123456789",
    )


class _FixtureScopeService:
    def __init__(self, revision: SimpleNamespace) -> None:
        self.resolved_scope = _resolved_scope(revision)

    def preview(self, scope, *, listing_settings=None):
        assert scope == self.resolved_scope.authored_scope
        return SimpleNamespace(
            resolved_scope=self.resolved_scope,
            listing_workload=None,
        )

    def resolve_for_run(self, scope, *, listing_settings=None):
        assert scope == self.resolved_scope.authored_scope
        return self.resolved_scope


class _MutableRuntimeReadiness:
    def __init__(self) -> None:
        self.available = True

    def __call__(self, *, crawl_mode, source_site) -> None:
        if not self.available:
            raise HeadedCrawlWorkerUnavailableError(
                f"{source_site}:{crawl_mode} runtime unavailable"
            )


class _RecordingPrefectOrchestrator(PrefectOrchestrator):
    def __init__(self, *, factory=None) -> None:
        super().__init__(enabled=False)
        self.factory = factory
        self.triggered_job_ids: list[UUID] = []
        self.resumed_flow_run_ids: list[str] = []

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
        _ = (dispatch_plan_id, source_site, crawl_phase, crawl_mode, idempotency_suffix)
        if self.factory is not None:
            verification_db = self.factory()
            try:
                plan = verification_db.query(CrawlDispatchPlan).one()
                assert plan.state == "consumed"
                assert verification_db.query(CrawlJobEvent).count() == 1
            finally:
                verification_db.close()
        self.triggered_job_ids.append(crawl_job_id)
        return PrefectTriggerResult(
            triggered=True,
            flow_run_id=f"flow-{crawl_job_id}",
        )

    def resume_crawl_flow_run(self, flow_run_id, *, run_input=None) -> bool:
        _ = run_input
        if flow_run_id:
            self.resumed_flow_run_ids.append(str(flow_run_id))
            return True
        return False


class _FailingEventCrawlJobRepository(CrawlJobRepository):
    def append_event(self, *args, **kwargs):
        raise RuntimeError("injected requested-event failure")


class _TrackingAutomationRepository(AutomationRepository):
    def __init__(self) -> None:
        self.locked_automation_ids: list[UUID] = []

    def get(self, db, automation_id, *, for_update=False):
        if for_update:
            self.locked_automation_ids.append(automation_id)
        return super().get(
            db,
            automation_id,
            for_update=for_update,
        )


def _request_plan_service(
    db,
    now: list[datetime],
    revision: SimpleNamespace,
    *,
    readiness_check=None,
    automation_repository=None,
) -> DispatchPlanService:
    return DispatchPlanService(
        db,
        clock=lambda: now[0],
        token_factory=lambda: "confirmation-token-0123456789",
        scope_service=_FixtureScopeService(revision),
        runtime_readiness_check=(
            readiness_check or _MutableRuntimeReadiness()
        ),
        automation_repository=automation_repository,
    )


def _one_off_listing_run(revision: SimpleNamespace) -> OneOffRunV1:
    return OneOffRunV1(
        scope=_scope(revision.id),
        listing_settings=ListingSettingsV1(
            crawl_mode="headless",
            page_depth=2,
            run_page_cap=10,
        ),
    )


def _one_off_detail_run(revision: SimpleNamespace) -> OneOffRunV1:
    return OneOffRunV1(
        scope=_scope(revision.id),
        detail_settings=DetailSettingsV1.model_validate(
            {
                "crawl_mode": "headless",
                "backlog_scope": {"kind": "source_backlog"},
                "limit": {"kind": "stop_after", "detail_run_cap": 10},
            }
        ),
    )


def _listing_automation_configuration(
    revision: SimpleNamespace,
) -> AutomationConfigurationV1:
    return AutomationConfigurationV1(
        name="JobsDB listing",
        cron_expression="0 4 * * *",
        timezone="Asia/Hong_Kong",
        scope=_scope(revision.id),
        listing_settings=ListingSettingsV1(
            crawl_mode="headless",
            page_depth=2,
            run_page_cap=10,
        ),
    )


def _detail_automation_configuration(
    revision: SimpleNamespace,
) -> AutomationConfigurationV1:
    return AutomationConfigurationV1(
        name="JobsDB detail",
        cron_expression="0 5 * * *",
        timezone="Asia/Hong_Kong",
        scope=_scope(revision.id),
        detail_settings=DetailSettingsV1.model_validate(
            {
                "crawl_mode": "headless",
                "backlog_scope": {"kind": "source_backlog"},
                "limit": {"kind": "stop_after", "detail_run_cap": 10},
            }
        ),
    )


def _create_linked_job(db, preparation, *, payload=None) -> CrawlJob:
    return CrawlJobRepository().create_crawl_job(
        db,
        source_site="jobsdb",
        trigger_type="manual",
        request_payload=payload or {"crawl_phase": "listing"},
        dispatch_plan_id=preparation.plan.plan_id,
        dispatch_plan_fingerprint=preparation.plan.plan_fingerprint,
    )


def _staging_row(
    *,
    source_job_id: str,
    crawl_job_id: UUID,
    created_at: datetime,
    classification_id: str | None = "jobsdb:6281",
    listing_rank: int | None = None,
    detail_status: str = "pending",
) -> CrawlJobListing:
    return CrawlJobListing(
        crawl_job_id=cast(Any, crawl_job_id),
        source_site="jobsdb",
        source_job_id=source_job_id,
        source_url=f"https://example.test/jobs/{source_job_id}",
        source_classification_id=classification_id,
        source_classification_name=(
            "Information Technology" if classification_id else None
        ),
        listing_rank=listing_rank,
        listing_payload={"source_job_id": source_job_id},
        detail_status=detail_status,
        created_at=created_at,
        updated_at=created_at,
    )


def test_prepare_consume_is_single_use_and_payload_is_not_authority(dispatch_db):
    _engine, _factory, db, revision = dispatch_db
    now = [datetime(2026, 7, 20, 10, 0, tzinfo=UTC)]
    service = _service(db, now)
    preparation = service.prepare(
        _listing_content(revision),
        readiness=_ready(now[0]),
        prepared_by="operator@example.com",
    )
    crawl_job = _create_linked_job(
        db,
        preparation,
        payload={
            "crawl_phase": "detail",
            "category_ids": ["attacker-controlled"],
            "run_page_cap": 999999,
        },
    )

    with pytest.raises(DispatchPlanStaleError) as bad_token:
        service.consume(
            preparation.plan.plan_id,
            crawl_job_id=crawl_job.id,
            confirmation_token="wrong-confirmation-token",
        )
    assert bad_token.value.code == "DISPATCH_PLAN_STALE"
    assert service.get(preparation.plan.plan_id).state == "prepared"

    consumed = service.consume(
        preparation.plan.plan_id,
        crawl_job_id=crawl_job.id,
        confirmation_token=preparation.confirmation_token,
        expected_plan_fingerprint=preparation.plan.plan_fingerprint,
    )
    assert consumed.state == "consumed"
    assert consumed.crawl_job_id == crawl_job.id

    with pytest.raises(DispatchPlanAlreadyConsumedError) as reused:
        service.consume(
            preparation.plan.plan_id,
            crawl_job_id=crawl_job.id,
            confirmation_token=preparation.confirmation_token,
        )
    assert reused.value.code == "DISPATCH_PLAN_ALREADY_CONSUMED"

    authority = service.load_execution_authority(crawl_job.id)
    assert authority is not None
    assert authority.dispatch_plan.content.crawl_phase == "listing"
    assert authority.dispatch_plan.content.listing_settings.run_page_cap == 10


def test_prepare_rejects_listing_workload_above_reviewed_cap(dispatch_db):
    _engine, _factory, db, revision = dispatch_db
    now = [datetime(2026, 7, 20, 10, 0, tzinfo=UTC)]
    content = _listing_content(revision).model_copy(
        update={
            "listing_settings": ListingSettingsV1(
                crawl_mode="headless",
                page_depth=2,
                run_page_cap=1,
            )
        }
    )

    with pytest.raises(WorkloadCapExceededError) as over_cap:
        _service(db, now).prepare(
            content,
            readiness=_ready(now[0]),
            prepared_by="operator@example.com",
        )

    assert over_cap.value.context == {
        "estimated_max_pages": 2,
        "run_page_cap": 1,
        "system_run_page_cap": 5000,
    }


def test_listing_dispatch_payload_always_skips_published_jobs(dispatch_db):
    _engine, _factory, db, revision = dispatch_db
    now = [datetime(2026, 7, 20, 10, 0, tzinfo=UTC)]
    preparation = _service(db, now).prepare(
        _listing_content(revision),
        readiness=_ready(now[0]),
        prepared_by="operator@example.com",
    )

    payload = CrawlJobDispatchService._build_plan_request_payload(
        preparation.plan
    )

    assert payload["skip_existing"] is True


def test_expiry_is_durable_and_cleanup_deletes_only_expired_plans(dispatch_db):
    _engine, _factory, db, revision = dispatch_db
    now = [datetime(2026, 7, 20, 10, 0, tzinfo=UTC)]
    service = _service(db, now)
    preparation = service.prepare(
        _listing_content(revision),
        readiness=_ready(now[0]),
        prepared_by="operator@example.com",
        ttl=timedelta(minutes=1),
    )
    crawl_job = _create_linked_job(db, preparation)
    pacing = db.get(ScraperPacingSettings, "jobsdb")
    pacing.interval_min_seconds = 2
    now[0] += timedelta(minutes=2)

    with pytest.raises(DispatchPlanExpiredError) as expired:
        service.consume(
            preparation.plan.plan_id,
            crawl_job_id=crawl_job.id,
            confirmation_token=preparation.confirmation_token,
        )
    assert expired.value.code == "DISPATCH_PLAN_EXPIRED"
    assert service.get(preparation.plan.plan_id).state == "expired"
    db.expire_all()
    assert db.get(ScraperPacingSettings, "jobsdb").interval_min_seconds == 1

    db.delete(crawl_job)
    db.commit()
    result = service.cleanup_expired(retention=timedelta(0))
    assert result.expired_count == 0
    assert result.deleted_count == 1
    assert db.query(CrawlDispatchPlan).count() == 0


def test_cleanup_retains_recent_expired_plan(dispatch_db):
    _engine, _factory, db, revision = dispatch_db
    now = [datetime(2026, 7, 20, 10, 0, tzinfo=UTC)]
    service = _service(db, now)
    preparation = service.prepare(
        _listing_content(revision),
        readiness=_ready(now[0]),
        prepared_by="operator@example.com",
        ttl=timedelta(minutes=1),
    )
    now[0] += timedelta(minutes=2)

    result = service.cleanup_expired(retention=timedelta(days=7))

    assert result.expired_count == 1
    assert result.deleted_count == 0
    assert service.get(preparation.plan.plan_id).state == "expired"


def test_snapshot_reconstructs_deterministic_target_and_row_order(
    dispatch_db,
    caplog,
):
    _engine, _factory, db, revision = dispatch_db
    now = [datetime(2026, 7, 20, 10, 0, tzinfo=UTC)]
    source_job_ids = ("z-target", "a-target", "z-target")
    listing_ranks = (2, 3, 1)
    rows = [
        CrawlJobListing(
            crawl_job_id=uuid4(),
            source_site="jobsdb",
            source_job_id=source_job_ids[index],
            source_url=f"https://example.test/jobs/{index}",
            listing_payload={"index": index},
            listing_rank=listing_ranks[index],
            detail_status="pending",
            created_at=now[0] - timedelta(minutes=1),
            updated_at=now[0] - timedelta(minutes=1),
        )
        for index in range(3)
    ]
    db.add_all(rows)
    db.commit()
    preparation = _service(db, now).prepare(
        _detail_content(revision),
        readiness=_ready(now[0]),
        prepared_by="operator@example.com",
    )

    snapshot = _service(db, now).get(preparation.plan.plan_id)
    assert [target.source_job_id for target in snapshot.targets] == [
        "z-target",
        "a-target",
    ]
    assert [
        row.crawl_job_listing_id for row in snapshot.targets[0].rows
    ] == [rows[2].id, rows[0].id]
    assert snapshot.content.detail_settings.backlog_snapshot.selected_target_count == 2
    assert snapshot.content.detail_settings.backlog_snapshot.selected_row_count == 3
    assert "z-target" not in caplog.text
    assert "a-target" not in caplog.text


def test_detail_backlog_scopes_freeze_duplicates_nulls_batches_and_cutoff(
    dispatch_db,
):
    _engine, _factory, db, revision = dispatch_db
    now = [datetime(2026, 7, 20, 10, 0, tzinfo=UTC)]
    batch_one = uuid4()
    batch_two = uuid4()
    rows = (
        _staging_row(
            source_job_id="duplicate",
            crawl_job_id=batch_one,
            created_at=now[0] - timedelta(minutes=5),
            listing_rank=1,
        ),
        _staging_row(
            source_job_id="duplicate",
            crawl_job_id=batch_two,
            created_at=now[0] - timedelta(minutes=4),
            listing_rank=2,
        ),
        _staging_row(
            source_job_id="null-classification",
            crawl_job_id=batch_one,
            classification_id=None,
            created_at=now[0] - timedelta(minutes=3),
            listing_rank=3,
        ),
        _staging_row(
            source_job_id="other-classification",
            crawl_job_id=batch_one,
            classification_id="jobsdb:9999",
            created_at=now[0] - timedelta(minutes=2),
            listing_rank=4,
        ),
        _staging_row(
            source_job_id="after-cutoff",
            crawl_job_id=batch_one,
            created_at=now[0] + timedelta(minutes=1),
            listing_rank=0,
        ),
    )
    db.add_all(rows)
    db.commit()

    source_plan = _service(db, now).prepare(
        _detail_content_with_settings(
            revision,
            {
                "crawl_mode": "headless",
                "backlog_scope": {"kind": "source_backlog"},
                "limit": {"kind": "entire_snapshot"},
            },
        ),
        readiness=_ready(now[0]),
        prepared_by="operator@example.com",
    ).plan
    assert [target.source_job_id for target in source_plan.targets] == [
        "duplicate",
        "null-classification",
        "other-classification",
    ]
    assert [
        row.crawl_job_listing_id for row in source_plan.targets[0].rows
    ] == [rows[0].id, rows[1].id]
    source_snapshot = source_plan.content.detail_settings.backlog_snapshot
    assert source_snapshot is not None
    assert source_snapshot.eligible_target_count == 3
    assert source_snapshot.selected_row_count == 4

    crawl_scope_plan = _service(db, now).prepare(
        _detail_content_with_settings(
            revision,
            {
                "crawl_mode": "headless",
                "backlog_scope": {
                    "kind": "crawl_scope",
                    "scope": _scope(revision.id).model_dump(mode="json"),
                },
                "limit": {"kind": "entire_snapshot"},
            },
        ),
        readiness=_ready(now[0]),
        prepared_by="operator@example.com",
    ).plan
    assert [target.source_job_id for target in crawl_scope_plan.targets] == [
        "duplicate"
    ]

    listing_batch_plan = _service(db, now).prepare(
        _detail_content_with_settings(
            revision,
            {
                "crawl_mode": "headless",
                "backlog_scope": {
                    "kind": "listing_batch",
                    "source_listing_crawl_job_id": str(batch_one),
                },
                "limit": {"kind": "entire_snapshot"},
            },
        ),
        readiness=_ready(now[0]),
        prepared_by="operator@example.com",
    ).plan
    assert [target.source_job_id for target in listing_batch_plan.targets] == [
        "duplicate",
        "null-classification",
        "other-classification",
    ]
    assert [
        row.crawl_job_listing_id for row in listing_batch_plan.targets[0].rows
    ] == [rows[0].id]
    assert all(
        target.source_job_id != "after-cutoff"
        for plan in (source_plan, crawl_scope_plan, listing_batch_plan)
        for target in plan.targets
    )


def test_entire_detail_snapshot_fails_closed_above_absolute_safety_cap(
    dispatch_db,
):
    _engine, _factory, db, revision = dispatch_db
    now = [datetime(2026, 7, 20, 10, 0, tzinfo=UTC)]
    db.add_all(
        [
            _staging_row(
                source_job_id=f"job-{index}",
                crawl_job_id=uuid4(),
                created_at=now[0] - timedelta(minutes=1),
                listing_rank=index,
            )
            for index in range(2)
        ]
    )
    db.commit()
    service = DispatchPlanService(
        db,
        clock=lambda: now[0],
        token_factory=lambda: "confirmation-token-0123456789",
        detail_backlog_builder=DetailBacklogSnapshotBuilder(
            absolute_safety_cap=1
        ),
    )

    with pytest.raises(BacklogSafetyCapExceededError) as over_cap:
        service.prepare(
            _detail_content_with_settings(
                revision,
                {
                    "crawl_mode": "headless",
                    "backlog_scope": {"kind": "source_backlog"},
                    "limit": {"kind": "entire_snapshot"},
                },
            ),
            readiness=_ready(now[0]),
            prepared_by="operator@example.com",
        )

    assert over_cap.value.code == "BACKLOG_SAFETY_CAP_EXCEEDED"
    assert over_cap.value.context["eligible_target_count"] == 2
    assert db.query(CrawlDispatchPlan).count() == 0


def test_offertoday_future_terminal_sibling_cannot_change_snapshot_cutoff(
    dispatch_db,
):
    _engine, _factory, db, _revision = dispatch_db
    cutoff = datetime(2026, 7, 20, 10, 0, tzinfo=UTC)
    pending = CrawlJobListing(
        crawl_job_id=uuid4(),
        source_site="offertoday",
        source_job_id="same-job",
        source_url="https://www.offertoday.com/jobs/same-job",
        listing_payload={"job_id": "same-job"},
        detail_status="pending",
        created_at=cutoff - timedelta(minutes=1),
        updated_at=cutoff - timedelta(minutes=1),
    )
    future_terminal = CrawlJobListing(
        crawl_job_id=uuid4(),
        source_site="offertoday",
        source_job_id="same-job",
        source_url="https://www.offertoday.com/jobs/same-job",
        listing_payload={"job_id": "same-job"},
        detail_status="terminal_unavailable",
        created_at=cutoff + timedelta(minutes=1),
        updated_at=cutoff + timedelta(minutes=1),
    )
    db.add_all((pending, future_terminal))
    db.commit()

    selected = CrawlJobListingRepository().list_detail_candidates(
        db,
        source_site="offertoday",
        detail_scope="global",
        eligible_at_or_before=cutoff,
    )

    assert [row.id for row in selected] == [pending.id]


def test_offertoday_detail_scope_matches_source_qualified_category_ids(dispatch_db):
    _engine, _factory, db, _revision = dispatch_db
    cutoff = datetime(2026, 7, 20, 10, 0, tzinfo=UTC)
    pending = CrawlJobListing(
        crawl_job_id=uuid4(),
        source_site="offertoday",
        source_job_id="offertoday-job",
        source_url="https://www.offertoday.com/jobs/offertoday-job",
        source_classification_id="118000",
        listing_payload={"job_id": "offertoday-job"},
        detail_status="pending",
        created_at=cutoff - timedelta(minutes=1),
        updated_at=cutoff - timedelta(minutes=1),
    )
    db.add(pending)
    db.commit()

    selected = CrawlJobListingRepository().list_detail_candidates(
        db,
        source_site="offertoday",
        category_ids=("offertoday:118000",),
        eligible_at_or_before=cutoff,
    )

    assert [row.id for row in selected] == [pending.id]

    native_selected = CrawlJobListingRepository().list_detail_candidates(
        db,
        source_site="offertoday",
        category_ids=(118000,),
        eligible_at_or_before=cutoff,
    )

    assert [row.id for row in native_selected] == [pending.id]


def test_empty_detail_snapshot_is_persisted_as_blocked_review(dispatch_db):
    _engine, _factory, db, revision = dispatch_db
    now = [datetime(2026, 7, 20, 10, 0, tzinfo=UTC)]

    preparation = _service(db, now).prepare(
        _detail_content_with_settings(
            revision,
            {
                "crawl_mode": "headless",
                "backlog_scope": {"kind": "source_backlog"},
                "limit": {"kind": "entire_snapshot"},
            },
        ),
        readiness=_ready(now[0]),
        prepared_by="operator@example.com",
    )

    assert preparation.plan.targets == ()
    assert preparation.plan.readiness.status == "blocked"
    assert preparation.plan.readiness.blocking_errors[0].code == (
        "DETAIL_BACKLOG_EMPTY"
    )
    assert preparation.confirmation_token is None


def test_detail_review_reclaims_rows_left_running_by_terminal_run(dispatch_db):
    _engine, _factory, db, revision = dispatch_db
    now = [datetime(2026, 7, 20, 10, 0, tzinfo=UTC)]
    previous_run = CrawlJobRepository().create_crawl_job(
        db,
        source_site="jobsdb",
        trigger_type="manual",
        request_payload={"crawl_phase": "detail"},
    )
    previous_run.status = "completed"
    previous_run.completed_at = now[0]
    stale_running = _staging_row(
        source_job_id="stale-running",
        crawl_job_id=uuid4(),
        created_at=now[0] - timedelta(minutes=1),
        detail_status="running",
    )
    stale_running.last_detail_crawl_job_id = previous_run.id
    active_owner = CrawlJobRepository().create_crawl_job(
        db,
        source_site="jobsdb",
        trigger_type="manual",
        request_payload={"crawl_phase": "detail"},
    )
    active_owner.status = "completed"
    active_owner.completed_at = now[0]
    active_running = _staging_row(
        source_job_id="active-running",
        crawl_job_id=uuid4(),
        created_at=now[0] - timedelta(minutes=1),
        detail_status="running",
    )
    active_running.last_detail_crawl_job_id = active_owner.id
    db.add(stale_running)
    db.add(active_running)
    db.add(
        CrawlJobExecution(
            crawl_job_id=active_owner.id,
            generation=uuid4(),
            launcher_instance_id="fixture",
            status="running",
            command=["fixture"],
        )
    )
    db.commit()

    preparation = _service(db, now).prepare(
        _detail_content_with_settings(
            revision,
            {
                "crawl_mode": "headless",
                "backlog_scope": {"kind": "source_backlog"},
                "limit": {"kind": "stop_after", "detail_run_cap": 100},
            },
        ),
        readiness=_ready(now[0]),
        prepared_by="operator@example.com",
    )

    assert [target.source_job_id for target in preparation.plan.targets] == [
        "stale-running"
    ]


@pytest.mark.parametrize(
    "database",
    [
        "dispatch_db",
        pytest.param("postgres_dispatch_db", marks=pytest.mark.integration),
    ],
)
def test_detail_runtime_uses_only_frozen_membership_and_tracks_future(
    request, database,
):
    _engine, factory, db, revision = request.getfixturevalue(database)
    now = [datetime(2026, 7, 20, 10, 0, tzinfo=UTC)]
    listing_jobs = tuple(
        CrawlJobRepository().create_crawl_job(
            db,
            source_site="jobsdb",
            trigger_type="manual",
            request_payload={"crawl_phase": "listing"},
        )
        for _index in range(2)
    )
    duplicate_rows = (
        _staging_row(
            source_job_id="frozen-duplicate",
            crawl_job_id=listing_jobs[0].id,
            created_at=now[0] - timedelta(minutes=2),
            listing_rank=1,
        ),
        _staging_row(
            source_job_id="frozen-duplicate",
            crawl_job_id=listing_jobs[1].id,
            created_at=now[0] - timedelta(minutes=1),
            listing_rank=2,
        ),
    )
    db.add_all(duplicate_rows)
    db.commit()
    service = _service(db, now)
    preparation = service.prepare(
        _detail_content_with_settings(
            revision,
            {
                "crawl_mode": "headless",
                "backlog_scope": {"kind": "source_backlog"},
                "limit": {"kind": "stop_after", "detail_run_cap": 1},
            },
        ),
        readiness=_ready(now[0]),
        prepared_by="operator@example.com",
    )
    crawl_job = _create_linked_job(
        db,
        preparation,
        payload={
            "crawl_phase": "listing",
            "source_job_ids": ["attacker-controlled"],
            "detail_limit": 999999,
        },
    )
    service.consume(
        preparation.plan.plan_id,
        crawl_job_id=crawl_job.id,
        confirmation_token=preparation.confirmation_token,
    )
    future_row = _staging_row(
        source_job_id="future-job",
        crawl_job_id=uuid4(),
        created_at=now[0] + timedelta(minutes=1),
        listing_rank=0,
    )
    db.add(future_row)
    db.commit()

    startup = load_worker_startup_input(
        db,
        crawl_job_id=crawl_job.id,
        default_source_site="jobsdb",
    )
    assert startup.request_payload == {}
    assert startup.listing_runtime_plan is None
    assert startup.detail_runtime_plan is not None
    runtime = CrawlJobRuntime(factory)
    with pytest.raises(DispatchPlanStaleError) as unbound:
        runtime.load_detail_targets(
            source_site="jobsdb",
            request_payload={"source_job_ids": ["future-job"]},
            detail_crawl_job_id=crawl_job.id,
        )
    assert unbound.value.context["reason"] == "detail_runtime_authority_mismatch"
    assert db.get(CrawlJobListing, future_row.id).detail_status == "pending"
    loaded = runtime.load_detail_targets(
        source_site="jobsdb",
        request_payload={"source_job_ids": ["future-job"]},
        detail_crawl_job_id=crawl_job.id,
        detail_runtime_plan=startup.detail_runtime_plan,
    )

    assert loaded.fetch_cohort_source_job_ids == ("frozen-duplicate",)
    assert loaded.targets[0]["listing_ids"] == tuple(
        row.id for row in duplicate_rows
    )
    assert loaded.snapshot_target_count == 1
    assert loaded.snapshot_remaining_target_count == 1
    assert loaded.live_future_eligible_target_count == 1
    runtime.mark_detail_running(
        listing_ids=loaded.targets[0]["listing_ids"],
        detail_crawl_job_id=crawl_job.id,
    )
    db.expire_all()
    assert {
        db.query(CrawlJobListing).filter(CrawlJobListing.id == row.id).one().detail_status
        for row in duplicate_rows
    } == {"running"}
    assert crawl_job.metrics["detail_snapshot_remaining_count"] == 1
    assert crawl_job.metrics["detail_live_future_eligible_count"] == 1

    # A newly failed owner is still a replacement. Neither the browser
    # runtime nor an inline connector may reclaim it with the prior plan.
    from sqlalchemy.orm.exc import StaleDataError
    from app.workflows.detail_backlog import apply_listing_status

    replacement = uuid4()
    duplicate_rows[1].last_detail_crawl_job_id = replacement
    duplicate_rows[1].detail_status = "failed"
    db.commit()
    with pytest.raises(StaleDataError):
        runtime.mark_detail_running(
            listing_ids=loaded.targets[0]["listing_ids"], detail_crawl_job_id=crawl_job.id,
        )
    with pytest.raises(StaleDataError), factory.begin() as session:
        apply_listing_status(
            session, listing_ids=loaded.targets[0]["listing_ids"], crawl_job_uuid=crawl_job.id,
            status="completed", attempt_started_at=datetime(2035, 1, 1, tzinfo=UTC),
        )
    db.expire_all()
    assert duplicate_rows[0].detail_attempts == 1
    assert duplicate_rows[1].last_detail_crawl_job_id == replacement
    duplicate_rows[0].listing_payload = {"tampered": True}
    db.commit()
    with pytest.raises(DispatchPlanStaleError) as changed_inputs:
        runtime.load_detail_targets(
            source_site="jobsdb",
            request_payload={},
            detail_crawl_job_id=crawl_job.id,
            detail_runtime_plan=startup.detail_runtime_plan,
        )
    assert changed_inputs.value.context["reason"] == (
        "detail_target_inputs_changed"
    )


def test_plan_cancellation_releases_only_frozen_running_membership(
    dispatch_db,
):
    _engine, factory, db, revision = dispatch_db
    now = [datetime(2026, 7, 20, 10, 0, tzinfo=UTC)]
    frozen_running = _staging_row(
        source_job_id="frozen-running",
        crawl_job_id=uuid4(),
        created_at=now[0] - timedelta(minutes=2),
        listing_rank=1,
    )
    frozen_settled = _staging_row(
        source_job_id="frozen-settled",
        crawl_job_id=uuid4(),
        created_at=now[0] - timedelta(minutes=1),
        listing_rank=2,
    )
    db.add_all((frozen_running, frozen_settled))
    db.commit()
    preparation = _service(db, now).prepare(
        _detail_content_with_settings(
            revision,
            {
                "crawl_mode": "headless",
                "backlog_scope": {"kind": "source_backlog"},
                "limit": {"kind": "entire_snapshot"},
            },
        ),
        readiness=_ready(now[0]),
        prepared_by="operator@example.com",
    )
    crawl_job = _create_linked_job(
        db,
        preparation,
        payload={"crawl_phase": "detail"},
    )
    _service(db, now).consume(
        preparation.plan.plan_id,
        crawl_job_id=crawl_job.id,
        confirmation_token=preparation.confirmation_token,
    )
    rogue = _staging_row(
        source_job_id="not-in-plan",
        crawl_job_id=uuid4(),
        created_at=now[0] + timedelta(minutes=1),
        listing_rank=3,
    )
    db.add(rogue)
    db.flush()
    frozen_running.detail_status = "running"
    frozen_running.last_detail_crawl_job_id = crawl_job.id
    frozen_settled.detail_status = "completed"
    frozen_settled.last_detail_crawl_job_id = crawl_job.id
    rogue.detail_status = "running"
    rogue.last_detail_crawl_job_id = crawl_job.id
    crawl_job.status = "cancelling"
    db.commit()

    assert CrawlJobCancellationService(
        session_factory=factory
    ).acknowledge_cancelled(crawl_job_id=crawl_job.id)
    db.expire_all()
    assert db.get(CrawlJobListing, frozen_running.id).detail_status == "pending"
    assert db.get(CrawlJobListing, frozen_settled.id).detail_status == "completed"
    assert db.get(CrawlJobListing, rogue.id).detail_status == "running"
    db.refresh(crawl_job)
    assert crawl_job.status == "cancelled"


def test_content_anomaly_resume_retries_failed_and_manual_membership(
    dispatch_db,
):
    _engine, factory, db, revision = dispatch_db
    now = [datetime(2026, 7, 20, 10, 0, tzinfo=UTC)]
    rows = (
        _staging_row(
            source_job_id="completed-before-resume",
            crawl_job_id=uuid4(),
            created_at=now[0] - timedelta(minutes=2),
            listing_rank=1,
        ),
        _staging_row(
            source_job_id="failed-before-resume",
            crawl_job_id=uuid4(),
            created_at=now[0] - timedelta(minutes=1),
            listing_rank=2,
        ),
        _staging_row(
            source_job_id="manual-before-resume",
            crawl_job_id=uuid4(),
            created_at=now[0] - timedelta(seconds=30),
            listing_rank=3,
        ),
        _staging_row(
            source_job_id="running-before-resume",
            crawl_job_id=uuid4(),
            created_at=now[0] - timedelta(seconds=15),
            listing_rank=4,
        ),
    )
    db.add_all(rows)
    db.commit()
    plan_service = _service(db, now)
    preparation = plan_service.prepare(
        _detail_content_with_settings(
            revision,
            {
                "crawl_mode": "headless",
                "backlog_scope": {"kind": "source_backlog"},
                "limit": {"kind": "entire_snapshot"},
            },
        ),
        readiness=_ready(now[0]),
        prepared_by="operator@example.com",
    )
    crawl_job = _create_linked_job(
        db,
        preparation,
        payload={"crawl_phase": "listing", "detail_limit": 999999},
    )
    plan_service.consume(
        preparation.plan.plan_id,
        crawl_job_id=crawl_job.id,
        confirmation_token=preparation.confirmation_token,
    )
    rows[0].detail_status = "completed"
    rows[0].last_detail_crawl_job_id = crawl_job.id
    rows[1].detail_status = "failed"
    rows[1].last_detail_crawl_job_id = crawl_job.id
    rows[2].detail_status = "manual_action_required"
    rows[2].last_detail_crawl_job_id = crawl_job.id
    rows[3].detail_status = "running"
    rows[3].last_detail_crawl_job_id = crawl_job.id
    crawl_job.status = "manual_action_required"
    db.commit()
    manual_action = build_session_recovery_manual_action(
        source_site="jobsdb",
        stage="detail",
        blocked_url="https://example.test/jobs/manual-before-resume",
        classification="content_anomaly",
        resume_context={
            "crawl_phase": "detail",
            "source_job_ids": ["attacker-controlled"],
            "detail_limit": 999999,
        },
    ).to_payload(
        crawl_mode="headless",
        browser_channel=None,
        browser_profile_path=None,
    )
    CrawlJobRepository().append_event(
        db,
        crawl_job_id=crawl_job.id,
        event_type="crawl.manual_action_required",
        payload={"manual_action": manual_action},
    )
    original_payload = dict(crawl_job.request_payload)

    resumed = CrawlJobDispatchService(
        prefect_orchestrator=_RecordingPrefectOrchestrator(),
    ).resume_crawl_job(
        db,
        crawl_job_id=crawl_job.id,
        requested_by="operator@example.com",
    )

    assert resumed.status == "dispatching"
    assert resumed.request_payload == original_payload
    assert resumed.resume_context["detail_statuses"] == [
        "failed",
        "manual_action_required",
        "pending",
    ]
    startup = load_worker_startup_input(
        db,
        crawl_job_id=crawl_job.id,
        default_source_site="jobsdb",
    )
    assert startup.detail_runtime_plan is not None
    loaded = CrawlJobRuntime(factory).load_detail_targets(
        source_site="jobsdb",
        request_payload={"source_job_ids": ["attacker-controlled"]},
        detail_crawl_job_id=crawl_job.id,
        detail_runtime_plan=startup.detail_runtime_plan,
    )
    assert loaded.fetch_cohort_source_job_ids == (
        "failed-before-resume",
        "manual-before-resume",
        "running-before-resume",
    )


def test_plan_and_execution_link_tamper_fail_closed(dispatch_db):
    _engine, _factory, db, revision = dispatch_db
    now = [datetime(2026, 7, 20, 10, 0, tzinfo=UTC)]
    service = _service(db, now)
    preparation = service.prepare(
        _listing_content(revision),
        readiness=_ready(now[0]),
        prepared_by="operator@example.com",
    )
    crawl_job = _create_linked_job(db, preparation)
    service.consume(
        preparation.plan.plan_id,
        crawl_job_id=crawl_job.id,
        confirmation_token=preparation.confirmation_token,
    )
    execution = ScheduleExecution(
        schedule_id=None,
        crawl_job_id=crawl_job.id,
        dispatch_plan_id=preparation.plan.plan_id,
        dispatch_plan_fingerprint="0" * 64,
        status="pending",
    )
    db.add(execution)
    db.commit()

    with pytest.raises(DispatchPlanFingerprintMismatchError):
        service.load_execution_authority(crawl_job.id)

    db.delete(execution)
    db.commit()
    db.execute(
        update(CrawlDispatchPlan)
        .where(CrawlDispatchPlan.id == preparation.plan.plan_id)
        .values(prepared_by="tampered@example.com")
    )
    db.commit()
    with pytest.raises(DispatchPlanFingerprintMismatchError) as tampered:
        service.get(preparation.plan.plan_id)
    assert tampered.value.code == "DISPATCH_PLAN_FINGERPRINT_MISMATCH"


def test_consumption_failure_rolls_back_plan_lifecycle(dispatch_db):
    _engine, _factory, db, revision = dispatch_db
    now = [datetime(2026, 7, 20, 10, 0, tzinfo=UTC)]
    preparation = _service(db, now).prepare(
        _listing_content(revision),
        readiness=_ready(now[0]),
        prepared_by="operator@example.com",
    )
    crawl_job = _create_linked_job(db, preparation)

    class FailingRepository(DispatchPlanRepository):
        def mark_consumed(self, plan, *, crawl_job_id, consumed_at):
            super().mark_consumed(
                plan,
                crawl_job_id=crawl_job_id,
                consumed_at=consumed_at,
            )
            raise RuntimeError("injected consumption failure")

    service = _service(db, now, repository=FailingRepository())
    with pytest.raises(RuntimeError, match="injected consumption failure"):
        service.consume(
            preparation.plan.plan_id,
            crawl_job_id=crawl_job.id,
            confirmation_token=preparation.confirmation_token,
        )
    assert _service(db, now).get(preparation.plan.plan_id).state == "prepared"


def test_worker_rejects_jobs_without_complete_execution_authority(dispatch_db):
    _engine, _factory, db, revision = dispatch_db
    now = [datetime(2026, 7, 20, 10, 0, tzinfo=UTC)]
    preparation = _service(db, now).prepare(
        _listing_content(revision),
        readiness=_ready(now[0]),
        prepared_by="operator@example.com",
    )
    repository = CrawlJobRepository()
    with pytest.raises(ValueError, match="supplied together"):
        repository.create_crawl_job(
            db,
            source_site="jobsdb",
            trigger_type="manual",
            request_payload={"crawl_phase": "listing"},
            dispatch_plan_id=preparation.plan.plan_id,
        )

    partial = CrawlJob(
        source_site="jobsdb",
        trigger_type="manual",
        request_payload={"crawl_phase": "listing"},
        dispatch_plan_id=preparation.plan.plan_id,
    )
    db.add(partial)
    with pytest.raises(IntegrityError):
        db.commit()
    db.rollback()

    unplanned = repository.create_crawl_job(
        db,
        source_site="jobsdb",
        trigger_type="manual",
        request_payload={"crawl_phase": "listing"},
    )
    with pytest.raises(DispatchPlanStaleError) as missing_authority:
        load_worker_startup_input(
            db,
            crawl_job_id=unplanned.id,
            default_source_site="jobsdb",
        )
    assert missing_authority.value.context["reason"] == (
        "execution_authority_missing"
    )


def test_resume_overlay_contract_cannot_carry_scope_or_limits():
    overlay = ExecutionResumeContextV1(
        manual_action_event_sequence=3,
        requested_at=datetime(2026, 7, 20, 10, 0, tzinfo=UTC),
        resume_strategy="fresh_profile",
        manual_action_classification="ip_blocked",
        detail_statuses=("manual_action_required", "pending"),
    )

    assert set(overlay.model_dump()) == {
        "is_resume",
        "manual_action_event_sequence",
        "requested_at",
        "resume_strategy",
        "manual_action_classification",
        "detail_statuses",
        "browser_channel",
        "browser_profile_path",
    }


def test_consumed_listing_plan_worker_ignores_compatibility_payload(
    dispatch_db,
):
    _engine, _factory, db, revision = dispatch_db
    now = [datetime(2026, 7, 20, 10, 0, tzinfo=UTC)]
    service = _service(db, now)
    preparation = service.prepare(
        _listing_content(revision),
        readiness=_ready(now[0]),
        prepared_by="operator@example.com",
    )
    crawl_job = _create_linked_job(
        db,
        preparation,
        payload={"crawl_phase": "detail", "max_pages": 999999},
    )
    service.consume(
        preparation.plan.plan_id,
        crawl_job_id=crawl_job.id,
        confirmation_token=preparation.confirmation_token,
    )
    original_payload = dict(crawl_job.request_payload)
    startup = load_worker_startup_input(
        db,
        crawl_job_id=crawl_job.id,
        default_source_site="jobsdb",
    )
    assert startup.request_payload == {}
    assert startup.listing_runtime_plan is not None
    assert startup.listing_runtime_plan.page_depth == 2
    assert startup.listing_runtime_plan.run_page_cap == 10
    assert [
        target.classification_id
        for target in startup.listing_runtime_plan.targets
    ] == ["jobsdb:6281"]
    with pytest.raises(DispatchPlanStaleError) as wrong_worker:
        load_worker_startup_input(
            db,
            crawl_job_id=crawl_job.id,
            default_source_site="ctgoodjobs",
        )
    assert wrong_worker.value.context["reason"] == "worker_source_mismatch"
    crawl_job.request_payload = {"crawl_phase": "listing"}
    with pytest.raises(ValueError, match="request snapshot"):
        db.commit()
    db.rollback()
    db.refresh(crawl_job)
    assert crawl_job.request_payload == original_payload


def test_worker_startup_missing_job_fails_closed(dispatch_db):
    _engine, _factory, db, _revision = dispatch_db

    with pytest.raises(DispatchPlanStaleError) as missing:
        load_worker_startup_input(
            db,
            crawl_job_id=uuid4(),
            default_source_site="jobsdb",
        )

    assert missing.value.context["reason"] == "crawl_job_missing"


def test_worker_wraps_malformed_resume_context_as_stale(dispatch_db):
    _engine, _factory, db, revision = dispatch_db
    now = [datetime(2026, 7, 20, 10, 0, tzinfo=UTC)]
    service = _service(db, now)
    preparation = service.prepare(
        _listing_content(revision),
        readiness=_ready(now[0]),
        prepared_by="operator@example.com",
    )
    crawl_job = _create_linked_job(db, preparation)
    service.consume(
        preparation.plan.plan_id,
        crawl_job_id=crawl_job.id,
        confirmation_token=preparation.confirmation_token,
    )
    crawl_job.resume_context = {"is_resume": True, "detail_limit": 999999}
    db.commit()

    with pytest.raises(DispatchPlanStaleError) as invalid_resume:
        load_worker_startup_input(
            db,
            crawl_job_id=crawl_job.id,
            default_source_site="jobsdb",
        )

    assert invalid_resume.value.context["reason"] == "resume_context_invalid"


def test_resume_cannot_rewrite_request_payload(dispatch_db):
    _engine, _factory, db, revision = dispatch_db
    now = [datetime(2026, 7, 20, 10, 0, tzinfo=UTC)]
    plan_service = _service(db, now)
    preparation = plan_service.prepare(
        _listing_content(revision),
        readiness=_ready(now[0]),
        prepared_by="operator@example.com",
    )
    crawl_job = _create_linked_job(
        db,
        preparation,
        payload={"crawl_phase": "detail", "max_pages": 999999},
    )
    plan_service.consume(
        preparation.plan.plan_id,
        crawl_job_id=crawl_job.id,
        confirmation_token=preparation.confirmation_token,
    )
    crawl_job.status = "manual_action_required"
    db.commit()
    manual_action = build_session_recovery_manual_action(
        source_site="jobsdb",
        stage="listing",
        blocked_url="https://example.test/jobs",
        classification="ip_blocked",
        resume_context={
            "crawl_phase": "detail",
            "category_ids": ["tampered"],
            "detail_limit": 999999,
        },
    ).to_payload(
        crawl_mode="headless",
        browser_channel="msedge",
        browser_profile_path="/tmp/profile",
    )
    CrawlJobRepository().append_event(
        db,
        crawl_job_id=crawl_job.id,
        event_type="crawl.manual_action_required",
        payload={"manual_action": manual_action},
    )
    original_payload = dict(crawl_job.request_payload)

    resumed = CrawlJobDispatchService(
        prefect_orchestrator=_RecordingPrefectOrchestrator(),
    ).resume_crawl_job(
        db,
        crawl_job_id=crawl_job.id,
        requested_by="operator@example.com",
    )

    assert resumed.status == "dispatching"
    assert resumed.request_payload == original_payload
    assert resumed.resume_context is not None
    assert "category_ids" not in resumed.resume_context
    assert "detail_limit" not in resumed.resume_context
    startup = load_worker_startup_input(
        db,
        crawl_job_id=crawl_job.id,
        default_source_site="jobsdb",
    )
    assert startup.listing_runtime_plan is not None
    assert startup.listing_runtime_plan.page_depth == 2
    assert [
        target.classification_id
        for target in startup.listing_runtime_plan.targets
    ] == ["jobsdb:6281"]


def test_one_off_detail_dispatch_commits_plan_job_event_outbox_and_claims_before_publish(
    dispatch_db,
):
    _engine, factory, db, revision = dispatch_db
    now = [datetime(2026, 7, 20, 10, 0, tzinfo=UTC)]
    source_listing_job = CrawlJobRepository().create_crawl_job(
        db,
        source_site="jobsdb",
        trigger_type="manual",
        request_payload={"crawl_phase": "listing"},
        status="completed",
    )
    row = _staging_row(
        source_job_id="job-atomic",
        crawl_job_id=source_listing_job.id,
        created_at=now[0] - timedelta(minutes=1),
    )
    db.add(row)
    db.commit()

    readiness = _MutableRuntimeReadiness()
    plan_service = _request_plan_service(
        db,
        now,
        revision,
        readiness_check=readiness,
    )
    preparation = plan_service.prepare_run(
        _one_off_detail_run(revision),
        prepared_by="operator@example.com",
    )
    assert preparation.plan.state == "prepared"
    assert preparation.confirmation_token is not None

    pacing_snapshot = {
        "interval_min_seconds": 1.0,
        "interval_max_seconds": 3.0,
        "burst_size": 20,
        "burst_pause_seconds": 30.0,
    }
    db.query(ScraperPacingSettings).filter_by(source_site="jobsdb").update(
        {"interval_min_seconds": 5, "interval_max_seconds": 7}
    )
    db.commit()

    orchestrator = _RecordingPrefectOrchestrator(factory=factory)
    dispatch_service = CrawlJobDispatchService(
        prefect_orchestrator=orchestrator,
        dispatch_plan_service_factory=lambda current_db: _request_plan_service(
            current_db,
            now,
            revision,
            readiness_check=readiness,
        ),
    )
    result = dispatch_service.dispatch_prepared_plan(
        db,
        plan_id=preparation.plan.plan_id,
        confirmation_token=preparation.confirmation_token,
        requested_by="operator@example.com",
    )

    assert result.dispatch_plan is not None
    assert result.dispatch_plan.state == "consumed"
    assert result.schedule_execution is None
    assert result.crawl_job.dispatch_plan_id == preparation.plan.plan_id
    assert result.crawl_job.request_payload["detail_pacing"] == pacing_snapshot
    assert result.crawl_job.prefect_flow_run_id == f"flow-{result.crawl_job.id}"
    assert orchestrator.triggered_job_ids == [result.crawl_job.id]
    db.refresh(row)
    assert row.detail_status == "running"
    assert row.last_detail_crawl_job_id == result.crawl_job.id


def test_expired_prepared_dispatch_rolls_back_unrelated_pending_mutations(
    dispatch_db,
):
    _engine, _factory, db, revision = dispatch_db
    now = [datetime(2026, 7, 20, 10, 0, tzinfo=UTC)]
    plan_service = _request_plan_service(db, now, revision)
    preparation = plan_service.prepare_run(
        _one_off_listing_run(revision),
        prepared_by="operator@example.com",
        ttl=timedelta(minutes=1),
    )
    pacing = db.get(ScraperPacingSettings, "jobsdb")
    pacing.interval_min_seconds = 2
    now[0] += timedelta(minutes=2)
    dispatch_service = CrawlJobDispatchService(
        prefect_orchestrator=_RecordingPrefectOrchestrator(),
        dispatch_plan_service_factory=lambda current_db: _request_plan_service(
            current_db,
            now,
            revision,
        ),
    )

    with pytest.raises(DispatchPlanExpiredError):
        dispatch_service.dispatch_prepared_plan(
            db,
            plan_id=preparation.plan.plan_id,
            confirmation_token=preparation.confirmation_token,
            requested_by="operator@example.com",
        )

    db.expire_all()
    assert db.get(ScraperPacingSettings, "jobsdb").interval_min_seconds == 1
    assert db.get(CrawlDispatchPlan, preparation.plan.plan_id).state == "expired"
    assert db.query(CrawlJob).count() == 0


def test_prepared_dispatch_failure_rolls_back_job_event_plan_and_detail_claims(
    dispatch_db,
):
    _engine, _factory, db, revision = dispatch_db
    now = [datetime(2026, 7, 20, 10, 0, tzinfo=UTC)]
    source_listing_job = CrawlJobRepository().create_crawl_job(
        db,
        source_site="jobsdb",
        trigger_type="manual",
        request_payload={"crawl_phase": "listing"},
        status="completed",
    )
    row = _staging_row(
        source_job_id="job-rollback",
        crawl_job_id=source_listing_job.id,
        created_at=now[0] - timedelta(minutes=1),
    )
    db.add(row)
    db.commit()
    plan_service = _request_plan_service(db, now, revision)
    preparation = plan_service.prepare_run(
        _one_off_detail_run(revision),
        prepared_by="operator@example.com",
    )
    baseline_job_count = db.query(CrawlJob).count()

    dispatch_service = CrawlJobDispatchService(
        crawl_job_repository=_FailingEventCrawlJobRepository(),
        prefect_orchestrator=_RecordingPrefectOrchestrator(),
        dispatch_plan_service_factory=lambda current_db: _request_plan_service(
            current_db,
            now,
            revision,
        ),
    )
    with pytest.raises(RuntimeError, match="injected requested-event failure"):
        dispatch_service.dispatch_prepared_plan(
            db,
            plan_id=preparation.plan.plan_id,
            confirmation_token=preparation.confirmation_token,
            requested_by="operator@example.com",
        )

    db.expire_all()
    assert plan_service.get(preparation.plan.plan_id).state == "prepared"
    assert db.query(CrawlJob).count() == baseline_job_count
    assert db.query(CrawlJobEvent).count() == 0
    db.refresh(row)
    assert row.detail_status == "pending"
    assert row.last_detail_crawl_job_id is None


def test_prepared_detail_dispatch_rechecks_eligibility_and_active_conflict(
    dispatch_db,
):
    _engine, _factory, db, revision = dispatch_db
    now = [datetime(2026, 7, 20, 10, 0, tzinfo=UTC)]
    source_listing_job = CrawlJobRepository().create_crawl_job(
        db,
        source_site="jobsdb",
        trigger_type="manual",
        request_payload={"crawl_phase": "listing"},
        status="completed",
    )
    row = _staging_row(
        source_job_id="job-stale",
        crawl_job_id=source_listing_job.id,
        created_at=now[0] - timedelta(minutes=1),
    )
    db.add(row)
    db.commit()
    plan_service = _request_plan_service(db, now, revision)
    eligibility_plan = plan_service.prepare_run(
        _one_off_detail_run(revision),
        prepared_by="operator@example.com",
    )
    row.detail_status = "failed"
    db.commit()
    dispatch_service = CrawlJobDispatchService(
        prefect_orchestrator=_RecordingPrefectOrchestrator(),
        dispatch_plan_service_factory=lambda current_db: _request_plan_service(
            current_db,
            now,
            revision,
        ),
    )
    with pytest.raises(DispatchPlanStaleError) as eligibility_stale:
        dispatch_service.dispatch_prepared_plan(
            db,
            plan_id=eligibility_plan.plan.plan_id,
            confirmation_token=eligibility_plan.confirmation_token,
            requested_by="operator@example.com",
        )
    assert eligibility_stale.value.context["reason"] == (
        "detail_target_eligibility_changed"
    )

    row.detail_status = "pending"
    row.updated_at = now[0]
    db.commit()
    conflict_plan = plan_service.prepare_run(
        _one_off_detail_run(revision),
        prepared_by="operator@example.com",
    )
    conflict_job = CrawlJobRepository().create_crawl_job(
        db,
        source_site="jobsdb",
        trigger_type="manual",
        request_payload={"crawl_phase": "detail"},
        status="running",
    )
    with pytest.raises(DetailRunConflictError) as conflict:
        dispatch_service.dispatch_prepared_plan(
            db,
            plan_id=conflict_plan.plan.plan_id,
            confirmation_token=conflict_plan.confirmation_token,
            requested_by="operator@example.com",
        )
    assert conflict.value.context["crawl_job_id"] == str(conflict_job.id)
    assert plan_service.get(conflict_plan.plan.plan_id).state == "prepared"


def test_prepared_dispatch_rechecks_runtime_readiness(dispatch_db):
    _engine, _factory, db, revision = dispatch_db
    now = [datetime(2026, 7, 20, 10, 0, tzinfo=UTC)]
    readiness = _MutableRuntimeReadiness()
    plan_service = _request_plan_service(
        db,
        now,
        revision,
        readiness_check=readiness,
    )
    preparation = plan_service.prepare_run(
        _one_off_listing_run(revision),
        prepared_by="operator@example.com",
    )
    readiness.available = False
    dispatch_service = CrawlJobDispatchService(
        prefect_orchestrator=_RecordingPrefectOrchestrator(),
        dispatch_plan_service_factory=lambda current_db: _request_plan_service(
            current_db,
            now,
            revision,
            readiness_check=readiness,
        ),
    )

    with pytest.raises(DispatchPlanStaleError) as stale:
        dispatch_service.dispatch_prepared_plan(
            db,
            plan_id=preparation.plan.plan_id,
            confirmation_token=preparation.confirmation_token,
            requested_by="operator@example.com",
        )
    assert stale.value.context["reason"] == "runtime_readiness_changed"
    assert plan_service.get(preparation.plan.plan_id).state == "prepared"


def test_saved_automation_plan_freezes_configuration_without_revision(
    dispatch_db,
):
    _engine, _factory, db, revision = dispatch_db
    now = [datetime(2026, 7, 20, 10, 0, tzinfo=UTC)]
    scope_service = _FixtureScopeService(revision)
    automation_service = AutomationService(db, scope_service=scope_service)
    created = automation_service.create(
        _listing_automation_configuration(revision),
        actor="operator@example.com",
        initial_state="paused",
    )
    automation_id = created.snapshot.automation_id
    plan_service = _request_plan_service(db, now, revision)
    stale_preparation = plan_service.prepare_run(
        SavedAutomationRunV1(
            automation_id=automation_id,
        ),
        prepared_by="operator@example.com",
    )
    automation_service.update_configuration(
        automation_id,
        configuration=_listing_automation_configuration(revision).model_copy(
            update={"name": "JobsDB listing v2"}
        ),
        actor="operator@example.com",
    )
    dispatch_service = CrawlJobDispatchService(
        prefect_orchestrator=_RecordingPrefectOrchestrator(),
        dispatch_plan_service_factory=lambda current_db: _request_plan_service(
            current_db,
            now,
            revision,
        ),
    )
    result = dispatch_service.dispatch_prepared_plan(
        db,
        plan_id=stale_preparation.plan.plan_id,
        confirmation_token=stale_preparation.confirmation_token,
        requested_by="operator@example.com",
    )
    assert result.schedule_execution is not None
    assert result.schedule_execution.automation_id_snapshot == automation_id
    assert result.schedule_execution.dispatch_plan_id == stale_preparation.plan.plan_id
    frozen = result.schedule_execution.automation_snapshot
    assert frozen["configuration"]["listing_settings"] == (
        stale_preparation.plan.content.listing_settings.model_dump(mode="json")
    )
    assert "revision" not in frozen


def test_saved_detail_automation_plan_freezes_pacing_before_confirmation(
    dispatch_db,
):
    _engine, _factory, db, revision = dispatch_db
    now = [datetime(2026, 7, 20, 10, 0, tzinfo=UTC)]
    source_listing_job = CrawlJobRepository().create_crawl_job(
        db,
        source_site="jobsdb",
        trigger_type="manual",
        request_payload={"crawl_phase": "listing"},
        status="completed",
    )
    db.add(
        _staging_row(
            source_job_id="saved-detail-pacing",
            crawl_job_id=source_listing_job.id,
            created_at=now[0] - timedelta(minutes=1),
        )
    )
    db.commit()
    created = AutomationService(
        db,
        scope_service=_FixtureScopeService(revision),
    ).create(
        _detail_automation_configuration(revision),
        actor="operator@example.com",
        initial_state="paused",
    )
    plan_service = _request_plan_service(db, now, revision)
    preparation = plan_service.prepare_run(
        SavedAutomationRunV1(
            automation_id=created.snapshot.automation_id,
        ),
        prepared_by="operator@example.com",
    )
    assert DispatchPlanService.detail_pacing_payload(preparation.plan) == {
        "interval_min_seconds": 1.0,
        "interval_max_seconds": 3.0,
        "burst_size": 20,
        "burst_pause_seconds": 30.0,
    }

    db.query(ScraperPacingSettings).filter_by(source_site="jobsdb").update(
        {"interval_min_seconds": 5, "interval_max_seconds": 7}
    )
    db.commit()
    result = CrawlJobDispatchService(
        prefect_orchestrator=_RecordingPrefectOrchestrator(),
        dispatch_plan_service_factory=lambda current_db: _request_plan_service(
            current_db,
            now,
            revision,
        ),
    ).dispatch_prepared_plan(
        db,
        plan_id=preparation.plan.plan_id,
        confirmation_token=preparation.confirmation_token,
        requested_by="operator@example.com",
    )

    assert result.crawl_job.request_payload["detail_pacing"] == {
        "interval_min_seconds": 1.0,
        "interval_max_seconds": 3.0,
        "burst_size": 20,
        "burst_pause_seconds": 30.0,
    }


def test_scheduled_automation_prepares_and_consumes_in_one_transaction(
    dispatch_db,
):
    _engine, _factory, db, revision = dispatch_db
    now = [datetime(2026, 7, 20, 10, 0, tzinfo=UTC)]
    scope_service = _FixtureScopeService(revision)
    created = AutomationService(db, scope_service=scope_service).create(
        _listing_automation_configuration(revision),
        actor="operator@example.com",
        initial_state="active",
    )
    schedule = db.get(ScrapeSchedule, created.snapshot.automation_id)
    dispatch_service = CrawlJobDispatchService(
        prefect_orchestrator=_RecordingPrefectOrchestrator(),
        dispatch_plan_service_factory=lambda current_db: _request_plan_service(
            current_db,
            now,
            revision,
        ),
    )
    result = dispatch_service.dispatch_schedule_crawl_job(
        db,
        schedule=schedule,
    )

    assert result.dispatch_plan is not None
    assert result.dispatch_plan.state == "consumed"
    assert result.dispatch_plan.content.trigger_kind == "scheduled_automation"
    assert result.dispatch_plan.confirmation_required is False
    assert result.schedule_execution is not None
    assert result.schedule_execution.crawl_job_id == result.crawl_job.id
    assert result.schedule_execution.dispatch_plan_id == (
        result.dispatch_plan.plan_id
    )
    db.refresh(schedule)
    assert schedule.last_run_at.replace(tzinfo=UTC) == now[0]


def test_recover_scheduled_delivery_after_commit_before_prefect(dispatch_db, monkeypatch):
    from app.models.unattended import DeferredSchedule, SourceVerification, VerificationMember
    from app.services.deferred_schedules import TickSkipped
    from app.utils.time import utc_now

    engine, factory, db, revision = dispatch_db
    Base.metadata.create_all(engine, tables=[
        DeferredSchedule.__table__, SourceVerification.__table__, VerificationMember.__table__,
    ])
    db.info.pop("runtime_table_names", None)
    now = [utc_now()]
    created = AutomationService(db, scope_service=_FixtureScopeService(revision)).create(
        _listing_automation_configuration(revision),
        actor="operator@example.com",
        initial_state="active",
    )
    schedule = db.get(ScrapeSchedule, created.snapshot.automation_id)
    prefect = _RecordingPrefectOrchestrator()
    dispatch = CrawlJobDispatchService(
        prefect_orchestrator=prefect,
        dispatch_plan_service_factory=lambda current_db: _request_plan_service(
            current_db, now, revision,
        ),
    )

    def crash(*_args):
        raise RuntimeError("process stopped")

    with monkeypatch.context() as patch:
        patch.setattr(dispatch, "_submit_crawl", crash)
        with pytest.raises(RuntimeError, match="process stopped"):
            dispatch.dispatch_schedule_crawl_job(db, schedule=schedule, triggered_at=now[0])
    job = db.query(CrawlJob).one()
    job_id = job.id
    assert db.get(DeferredSchedule, schedule.id).crawl_job_id == job_id
    assert job.status == "queued" and not job.prefect_flow_run_id
    job.updated_at = utc_now() - timedelta(minutes=3)
    db.commit()
    prefect.enabled = True
    for expected in ("dispatched", "idle"):
        with factory() as restarted:
            assert dispatch.repair_schedule_delivery(restarted) == expected
    assert prefect.triggered_job_ids == [job_id]
    with pytest.raises(TickSkipped, match="already_delivered"):
        dispatch.dispatch_schedule_crawl_job(db, schedule=schedule, triggered_at=now[0])
    assert db.query(CrawlJob).count() == db.query(ScheduleExecution).count() == 1
    assert db.query(CrawlDispatchPlan).one().state == "consumed"


def test_scheduled_dispatch_reloads_automation_for_update(dispatch_db):
    _engine, _factory, db, revision = dispatch_db
    now = [datetime(2026, 7, 20, 10, 0, tzinfo=UTC)]
    created = AutomationService(
        db,
        scope_service=_FixtureScopeService(revision),
    ).create(
        _listing_automation_configuration(revision),
        actor="operator@example.com",
        initial_state="active",
    )
    schedule = db.get(ScrapeSchedule, created.snapshot.automation_id)
    tracking_repository = _TrackingAutomationRepository()
    dispatch_service = CrawlJobDispatchService(
        prefect_orchestrator=_RecordingPrefectOrchestrator(),
        dispatch_plan_service_factory=lambda current_db: _request_plan_service(
            current_db,
            now,
            revision,
            automation_repository=tracking_repository,
        ),
    )

    dispatch_service.dispatch_schedule_crawl_job(db, schedule=schedule)

    assert tracking_repository.locked_automation_ids == [schedule.id]


@pytest.fixture(
    params=["dispatch_db", pytest.param("postgres_dispatch_db", marks=pytest.mark.integration)]
)
def scheduled_detail_db(request, monkeypatch):
    from app.models.unattended import DeferredSchedule, SourceVerification, VerificationMember
    from app.utils.time import utc_now

    engine, factory, db, revision = request.getfixturevalue(request.param)
    tables = [DeferredSchedule.__table__, SourceVerification.__table__, VerificationMember.__table__]
    Base.metadata.create_all(engine, tables=tables)
    db.info.pop("runtime_table_names", None)
    monkeypatch.setattr(AutomationService, "_best_effort_reconcile", lambda *_args: None)
    now = [utc_now()]
    service = AutomationService(db, scope_service=_FixtureScopeService(revision))
    rule = service.create(
        _detail_automation_configuration(revision), actor="operator", initial_state="active",
    )
    schedule = db.get(ScrapeSchedule, rule.snapshot.automation_id)
    prefect = _RecordingPrefectOrchestrator()
    readiness = _MutableRuntimeReadiness()
    dispatch = CrawlJobDispatchService(
        prefect_orchestrator=prefect,
        dispatch_plan_service_factory=lambda session: _request_plan_service(
            session, now, revision, readiness_check=readiness,
        ),
    )
    try:
        yield db, factory, schedule, dispatch, readiness, prefect, service, revision, now[0]
    finally:
        db.close()
        Base.metadata.drop_all(engine, tables=tables)


def test_empty_schedule_skips_once_without_a_plan_or_worker(scheduled_detail_db):
    from app.models.unattended import DeferredSchedule
    from app.services.deferred_schedules import TickSkipped

    db, factory, rule, dispatch, _, prefect, _, _, now = scheduled_detail_db
    key = rule.id
    with pytest.raises(TickSkipped, match="detail_backlog_empty"):
        dispatch.dispatch_schedule_crawl_job(db, schedule=rule, triggered_at=now)
    with factory() as other:
        row = other.get(DeferredSchedule, key)
        assert row.consumed_at and row.crawl_job_id is None
        assert not other.query(CrawlDispatchPlan).count()
        assert not other.query(CrawlJob).count()
        assert not other.query(ScheduleExecution).count()
        assert not other.get(ScrapeSchedule, key).last_run_at
    assert prefect.triggered_job_ids == []
    with pytest.raises(TickSkipped, match="already_delivered"):
        dispatch.dispatch_schedule_crawl_job(db, schedule=rule, triggered_at=now)


@pytest.mark.parametrize("condition", ["disabled", "other_source", "moved", "already_consumed"])
def test_only_pending_active_listing_can_delay_empty_detail(scheduled_detail_db, condition):
    from app.models.unattended import DeferredSchedule
    from app.services.deferred_schedules import TickSkipped

    db, _, rule, dispatch, _, prefect, service, revision, now = scheduled_detail_db
    created = service.create(
        _listing_automation_configuration(revision), actor="operator", initial_state="active",
    )
    listing = db.get(ScrapeSchedule, created.snapshot.automation_id)
    pending = DeferredSchedule(
        schedule_id=listing.id, source_site="jobsdb", crawl_phase="listing",
        triggered_at=now - timedelta(days=3),
    )
    if condition == "disabled":
        listing.is_active = False
        listing.lifecycle_state = "paused"
    elif condition == "other_source":
        listing.source_site = pending.source_site = "ctgoodjobs"
    elif condition == "moved":
        listing.source_site = "ctgoodjobs"
    else:
        pending.consumed_at = now
    db.add(pending)
    db.commit()
    with pytest.raises(TickSkipped, match="detail_backlog_empty"):
        dispatch.dispatch_schedule_crawl_job(db, schedule=rule, triggered_at=now)
    assert db.get(DeferredSchedule, rule.id).consumed_at
    assert bool(pending.consumed_at) == (condition == "already_consumed")
    assert prefect.triggered_job_ids == []


def test_empty_recovery_preserves_runtime_block_and_then_drains_once(scheduled_detail_db):
    from app.models.unattended import DeferredSchedule
    from app.services.deferred_schedules import TickSkipped, catch_up_one

    db, factory, rule, dispatch, readiness, prefect, _, _, now = scheduled_detail_db
    key = rule.id
    instant = now - timedelta(days=3)
    db.add(DeferredSchedule(
        schedule_id=key, source_site="jobsdb", crawl_phase="detail", triggered_at=instant,
    ))
    db.commit()
    readiness.available = False
    with pytest.raises(DispatchPlanStaleError, match="runtime-ready"):
        dispatch.dispatch_schedule_crawl_job(
            db, schedule=rule, triggered_at=instant, catch_up=True,
        )
    assert db.get(DeferredSchedule, key).consumed_at is None
    db.rollback()
    readiness.available = True
    assert catch_up_one(factory, dispatch) == "idle"
    with factory() as other:
        row = other.get(DeferredSchedule, key)
        assert row.consumed_at and row.crawl_job_id is None
        assert not other.query(CrawlDispatchPlan).count()
    assert catch_up_one(factory, None) == "idle"
    with pytest.raises(TickSkipped, match="already_delivered"):
        dispatch.dispatch_schedule_crawl_job(db, schedule=rule, triggered_at=instant)
    assert prefect.triggered_job_ids == []


def test_empty_recovery_waits_for_same_source_listing_then_delivers(scheduled_detail_db):
    from app.models.unattended import DeferredSchedule
    from app.services.deferred_schedules import TickSkipped, catch_up_one

    db, factory, rule, dispatch, _, prefect, service, revision, now = scheduled_detail_db
    key = rule.id
    listing = service.create(
        _listing_automation_configuration(revision), actor="operator", initial_state="active",
    )
    listing_key = listing.snapshot.automation_id
    instant = now - timedelta(days=3)
    for job, phase, t in [(key, "detail", instant), (listing_key, "listing", instant + timedelta(hours=2))]:
        db.add(DeferredSchedule(
            schedule_id=job, source_site="jobsdb", crawl_phase=phase, triggered_at=t,
        ))
    db.commit()
    with pytest.raises(TickSkipped, match="listing_pending"):
        dispatch.dispatch_schedule_crawl_job(
            db, schedule=rule, triggered_at=instant, catch_up=True,
        )
    assert catch_up_one(factory, dispatch) == "dispatched"
    assert len(prefect.triggered_job_ids) == 1
    assert not db.get(DeferredSchedule, key).consumed_at
    owner = db.get(CrawlJob, db.get(DeferredSchedule, listing_key).crawl_job_id)
    assert owner is not None
    owner.status = "completed"
    db.add(_staging_row(
        source_job_id="after-new-listing", crawl_job_id=owner.id,
        created_at=now - timedelta(minutes=1),
    ))
    db.commit()
    assert catch_up_one(factory, dispatch) == "dispatched"
    assert len(prefect.triggered_job_ids) == 2
    assert db.get(DeferredSchedule, key).crawl_job_id is not None
    assert db.query(CrawlDispatchPlan).count() == 2


def test_scheduled_detail_automation_freezes_pacing_in_atomic_dispatch(dispatch_db):
    _engine, _factory, db, revision = dispatch_db
    now = [datetime(2026, 7, 20, 10, 0, tzinfo=UTC)]
    source_listing_job = CrawlJobRepository().create_crawl_job(
        db,
        source_site="jobsdb",
        trigger_type="manual",
        request_payload={"crawl_phase": "listing"},
        status="completed",
    )
    db.add(
        _staging_row(
            source_job_id="scheduled-detail-pacing",
            crawl_job_id=source_listing_job.id,
            created_at=now[0] - timedelta(minutes=1),
        )
    )
    db.commit()
    created = AutomationService(
        db,
        scope_service=_FixtureScopeService(revision),
    ).create(
        _detail_automation_configuration(revision),
        actor="operator@example.com",
        initial_state="active",
    )
    schedule = db.get(ScrapeSchedule, created.snapshot.automation_id)
    result = CrawlJobDispatchService(
        prefect_orchestrator=_RecordingPrefectOrchestrator(),
        dispatch_plan_service_factory=lambda current_db: _request_plan_service(
            current_db,
            now,
            revision,
        ),
    ).dispatch_schedule_crawl_job(db, schedule=schedule)

    assert result.dispatch_plan is not None
    assert DispatchPlanService.detail_pacing_payload(result.dispatch_plan) == {
        "interval_min_seconds": 1.0,
        "interval_max_seconds": 3.0,
        "burst_size": 20,
        "burst_pause_seconds": 30.0,
    }
    assert result.crawl_job.request_payload["detail_pacing"] == {
        "interval_min_seconds": 1.0,
        "interval_max_seconds": 3.0,
        "burst_size": 20,
        "burst_pause_seconds": 30.0,
    }


def test_scheduled_dispatch_failure_rolls_back_plan_and_run_artifacts(
    dispatch_db,
):
    _engine, _factory, db, revision = dispatch_db
    now = [datetime(2026, 7, 20, 10, 0, tzinfo=UTC)]
    scope_service = _FixtureScopeService(revision)
    created = AutomationService(db, scope_service=scope_service).create(
        _listing_automation_configuration(revision),
        actor="operator@example.com",
        initial_state="active",
    )
    schedule = db.get(ScrapeSchedule, created.snapshot.automation_id)
    dispatch_service = CrawlJobDispatchService(
        crawl_job_repository=_FailingEventCrawlJobRepository(),
        prefect_orchestrator=_RecordingPrefectOrchestrator(),
        dispatch_plan_service_factory=lambda current_db: _request_plan_service(
            current_db,
            now,
            revision,
        ),
    )

    with pytest.raises(RuntimeError, match="injected requested-event failure"):
        dispatch_service.dispatch_schedule_crawl_job(
            db,
            schedule=schedule,
        )

    db.expire_all()
    assert db.query(CrawlDispatchPlan).count() == 0
    assert db.query(ScheduleExecution).count() == 0
    assert db.query(CrawlJob).count() == 0
    assert db.query(CrawlJobEvent).count() == 0
    assert db.get(ScrapeSchedule, created.snapshot.automation_id).last_run_at is None


@pytest.mark.integration
def test_postgres_scheduled_detail_failure_rolls_back_every_dispatch_artifact(
    postgres_dispatch_db,
):
    _engine, _factory, db, revision = postgres_dispatch_db
    now = [datetime(2026, 7, 20, 10, 0, tzinfo=UTC)]
    source_listing_job = CrawlJobRepository().create_crawl_job(
        db,
        source_site="jobsdb",
        trigger_type="manual",
        request_payload={"crawl_phase": "listing"},
        status="completed",
    )
    row = _staging_row(
        source_job_id="postgres-scheduled-rollback",
        crawl_job_id=source_listing_job.id,
        created_at=now[0] - timedelta(minutes=1),
    )
    db.add(row)
    db.commit()
    baseline_job_count = db.query(CrawlJob).count()
    created = AutomationService(
        db,
        scope_service=_FixtureScopeService(revision),
    ).create(
        _detail_automation_configuration(revision),
        actor="operator@example.com",
        initial_state="active",
    )
    schedule = db.get(ScrapeSchedule, created.snapshot.automation_id)
    dispatch_service = CrawlJobDispatchService(
        crawl_job_repository=_FailingEventCrawlJobRepository(),
        prefect_orchestrator=_RecordingPrefectOrchestrator(),
        dispatch_plan_service_factory=lambda current_db: _request_plan_service(
            current_db,
            now,
            revision,
        ),
    )

    with pytest.raises(RuntimeError, match="injected requested-event failure"):
        dispatch_service.dispatch_schedule_crawl_job(db, schedule=schedule)

    db.expire_all()
    assert db.query(CrawlDispatchPlan).count() == 0
    assert db.query(ScheduleExecution).count() == 0
    assert db.query(CrawlJob).count() == baseline_job_count
    assert db.query(CrawlJobEvent).count() == 0
    assert db.get(CrawlJobListing, row.id).detail_status == "pending"
    assert db.get(CrawlJobListing, row.id).last_detail_crawl_job_id is None
    assert db.get(ScrapeSchedule, created.snapshot.automation_id).last_run_at is None


@pytest.mark.integration
def test_postgres_concurrent_dispatch_consumes_one_plan_once(
    postgres_dispatch_db,
):
    _engine, factory, db, revision = postgres_dispatch_db
    now = [datetime(2026, 7, 20, 10, 0, tzinfo=UTC)]
    revision_snapshot = SimpleNamespace(
        id=revision.id,
        fingerprint=revision.fingerprint,
    )
    preparation = _request_plan_service(db, now, revision_snapshot).prepare_run(
        _one_off_listing_run(revision_snapshot),
        prepared_by="operator@example.com",
    )
    barrier = threading.Barrier(2)
    outcomes: list[str] = []
    failures: list[BaseException] = []

    def dispatch() -> None:
        with factory() as thread_db:
            service = CrawlJobDispatchService(
                prefect_orchestrator=_RecordingPrefectOrchestrator(),
                dispatch_plan_service_factory=(
                    lambda current_db: _request_plan_service(
                        current_db,
                        now,
                        revision_snapshot,
                    )
                ),
            )
            try:
                barrier.wait(timeout=5)
                service.dispatch_prepared_plan(
                    thread_db,
                    plan_id=preparation.plan.plan_id,
                    confirmation_token=preparation.confirmation_token,
                    requested_by="operator@example.com",
                )
                outcomes.append("consumed")
            except DispatchPlanAlreadyConsumedError:
                outcomes.append("already_consumed")
            except BaseException as exc:  # pragma: no cover - diagnostic capture
                failures.append(exc)

    threads = [threading.Thread(target=dispatch) for _ in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=10)

    assert not any(thread.is_alive() for thread in threads)
    assert failures == []
    assert sorted(outcomes) == ["already_consumed", "consumed"]
    db.expire_all()
    plan = db.get(CrawlDispatchPlan, preparation.plan.plan_id)
    assert plan.state == "consumed"
    assert db.query(CrawlJob).count() == 1
    assert db.query(CrawlJobEvent).count() == 1


@pytest.mark.integration
def test_postgres_recovery_lock_cannot_overwrite_concurrent_terminal_outcome(
    postgres_dispatch_db,
):
    _engine, factory, db, revision = postgres_dispatch_db
    now = [datetime(2026, 7, 20, 10, 0, tzinfo=UTC)]
    source_listing_job = CrawlJobRepository().create_crawl_job(
        db,
        source_site="jobsdb",
        trigger_type="manual",
        request_payload={"crawl_phase": "listing"},
        status="completed",
    )
    row = _staging_row(
        source_job_id="postgres-recovery-lock",
        crawl_job_id=source_listing_job.id,
        created_at=now[0] - timedelta(minutes=1),
    )
    db.add(row)
    db.commit()
    preparation = _request_plan_service(db, now, revision).prepare_run(
        _one_off_detail_run(revision),
        prepared_by="operator@example.com",
    )
    result = CrawlJobDispatchService(
        prefect_orchestrator=_RecordingPrefectOrchestrator(),
        dispatch_plan_service_factory=lambda current_db: _request_plan_service(
            current_db,
            now,
            revision,
        ),
    ).dispatch_prepared_plan(
        db,
        plan_id=preparation.plan.plan_id,
        confirmation_token=preparation.confirmation_token,
        requested_by="operator@example.com",
    )
    row_id = row.id
    crawl_job_id = result.crawl_job.id
    plan_id = result.dispatch_plan.plan_id
    db.rollback()

    recovery_locked = threading.Event()
    release_recovery = threading.Event()
    completion_finished = threading.Event()
    failures: list[BaseException] = []

    def recover() -> None:
        with factory() as recovery_db:
            try:
                records = CrawlJobCancellationService().release_running_detail_rows(
                    recovery_db,
                    crawl_job_id=crawl_job_id,
                    dispatch_plan_id=plan_id,
                    timestamp=now[0],
                )
                assert [record["listing_id"] for record in records] == [
                    str(row_id)
                ]
                recovery_locked.set()
                assert release_recovery.wait(timeout=5)
                recovery_db.commit()
            except BaseException as exc:  # pragma: no cover - diagnostic capture
                failures.append(exc)
                recovery_locked.set()

    def complete() -> None:
        assert recovery_locked.wait(timeout=5)
        with factory() as completion_db:
            try:
                CrawlJobListingRepository().mark_detail_completed(
                    completion_db,
                    listing_id=row_id,
                    detail_crawl_job_id=crawl_job_id,
                )
                completion_finished.set()
            except BaseException as exc:  # pragma: no cover - diagnostic capture
                failures.append(exc)

    recovery_thread = threading.Thread(target=recover)
    completion_thread = threading.Thread(target=complete)
    recovery_thread.start()
    completion_thread.start()
    assert recovery_locked.wait(timeout=5)
    try:
        assert not completion_finished.wait(timeout=0.2)
    finally:
        release_recovery.set()
    recovery_thread.join(timeout=10)
    completion_thread.join(timeout=10)

    assert not recovery_thread.is_alive()
    assert not completion_thread.is_alive()
    assert failures == []
    db.expire_all()
    settled = db.get(CrawlJobListing, row_id)
    assert settled.detail_status == "completed"
    assert settled.last_detail_crawl_job_id == crawl_job_id


def test_listing_plan_retains_reviewed_pacing_across_settings_edits(dispatch_db):
    _, _, db, revision = dispatch_db
    now = [datetime(2026, 7, 20, 10, 0, tzinfo=UTC)]
    service = _request_plan_service(db, now, revision)
    settings = db.get(ScraperPacingSettings, "jobsdb")
    settings.listing_interval_min_seconds = 4
    settings.listing_interval_max_seconds = 9
    settings.listing_burst_size = 7
    settings.listing_burst_pause_seconds = 45
    settings.listing_concurrency = 3
    settings.lightweight_page_mode = True
    db.commit()
    prepared = service.prepare_run(_one_off_listing_run(revision), prepared_by="operator")
    settings.listing_concurrency = 1
    settings.listing_interval_min_seconds = 1
    settings.lightweight_page_mode = False
    db.commit()
    job = _create_linked_job(db, prepared)
    service.consume(
        prepared.plan.plan_id, crawl_job_id=job.id,
        confirmation_token=prepared.confirmation_token,
    )
    startup = load_worker_startup_input(db, crawl_job_id=job.id, default_source_site="jobsdb")
    plan = startup.listing_runtime_plan
    assert plan.listing_concurrency == 3 and plan.lightweight_page_mode
    assert plan.listing_pacing == {
        "interval_min_seconds": 4, "interval_max_seconds": 9,
        "burst_size": 7, "burst_pause_seconds": 45,
    }


@pytest.mark.integration
@pytest.mark.parametrize("change", ["plan", "execution", "target", "member", "delete"])
def test_postgres_detail_progress_refreshes_links_and_never_caches_counts(
    postgres_dispatch_db, change,
):
    from app.models.crawl_dispatch_plan import CrawlDispatchPlanTarget, CrawlDispatchPlanTargetRow

    engine, factory, db, revision = postgres_dispatch_db
    now = [datetime(2026, 7, 20, 10, 0, tzinfo=UTC)]
    listing = CrawlJobRepository().create_crawl_job(
        db, source_site="jobsdb", trigger_type="manual", request_payload={"crawl_phase": "listing"},
    )
    listing_id = listing.id
    members = [
        _staging_row(
            source_job_id=f"frozen-{rank}", crawl_job_id=listing_id,
            created_at=now[0] - timedelta(minutes=2), listing_rank=rank,
        )
        for rank in range(1, 4)
    ]
    db.add_all(members)
    db.commit()
    service = _service(db, now)
    prepared = service.prepare(
        _detail_content_with_settings(
            revision,
            {
                "crawl_mode": "headless",
                "backlog_scope": {"kind": "source_backlog"},
                "limit": {"kind": "stop_after", "detail_run_cap": 3},
            },
        ),
        readiness=_ready(now[0]), prepared_by="operator@example.com",
    )
    detail_id = _create_linked_job(db, prepared).id
    plan_id = prepared.plan.plan_id
    service.consume(
        plan_id, crawl_job_id=detail_id,
        confirmation_token=prepared.confirmation_token,
    )
    db.commit()
    runtime = CrawlJobRuntime(db_session_factory=factory)
    first, second, third = [member.id for member in members]

    def complete(member_id):
        with factory.begin() as session:
            runtime.transition_detail_completed(
                session, listing_ids=(member_id,), detail_crawl_job_id=detail_id,
                detail_payload={"title": "Done"},
            )

    complete(first)
    # Multiple batches with the same new ID count as one future target. A
    # newly seen duplicate of a frozen source ID must never become eligible.
    for name in ("future", "future", "\tfuture\xa0", "frozen-1", " \u3000frozen-1", "\t "):
        db.add(_staging_row(
            source_job_id=name, crawl_job_id=uuid4(), created_at=now[0] + timedelta(minutes=2),
        ))
    db.commit()
    statements = []

    def capture(_connection, _cursor, statement, *_args):
        statements.append(statement)

    event.listen(engine, "before_cursor_execute", capture)
    try:
        complete(second)
    finally:
        event.remove(engine, "before_cursor_execute", capture)
    assert not any("crawl_dispatch_plan_targets.status_metadata" in s for s in statements)
    assert not any("FROM crawl_runs " in s for s in statements)
    metrics = db.get(CrawlJob, detail_id).metrics
    assert metrics["detail_snapshot_fetched_count"] == 2
    assert metrics["detail_snapshot_remaining_count"] == 1
    assert metrics["detail_live_future_eligible_count"] == 1

    if change == "plan":
        db.execute(update(CrawlDispatchPlan).where(CrawlDispatchPlan.id == plan_id)
                   .values(prepared_by="changed@example.com"))
    elif change == "execution":
        db.add(ScheduleExecution(
            crawl_job_id=detail_id, dispatch_plan_id=plan_id,
            dispatch_plan_fingerprint="0" * 64, status="pending",
        ))
    elif change == "target":
        db.execute(update(CrawlDispatchPlanTarget)
                   .where(CrawlDispatchPlanTarget.source_job_id == "frozen-2")
                   .values(eligibility_status="changed"))
    elif change == "member":
        db.execute(update(CrawlDispatchPlanTargetRow)
                   .where(CrawlDispatchPlanTargetRow.crawl_job_listing_id == second)
                   .values(eligibility_fingerprint="1" * 64))
    else:
        db.query(CrawlDispatchPlanTarget).filter_by(source_job_id="frozen-3").delete()
    db.commit()
    with pytest.raises(DispatchPlanFingerprintMismatchError):
        complete(third)
    db.expire_all()
    assert db.get(CrawlJobListing, third).detail_status == "pending"
    assert db.get(CrawlJob, listing_id).metrics["detail_completed"] == 2


@pytest.mark.parametrize(
    "database",
    [
        "dispatch_db",
        pytest.param("postgres_dispatch_db", marks=pytest.mark.integration),
    ],
)
@pytest.mark.parametrize("outcome", [
    "missing", "lookup_timeout", "bad_deployment", "post_timeout", "bad_id",
    "already_claimed", "claimed_before_response", "completed", "disabled",
])
def test_scheduled_detail_submission_releases_only_unsubmitted_untouched_claims(
    request, database, outcome,
):
    import httpx

    engine, factory, db, revision = request.getfixturevalue(database)
    now = [datetime(2026, 7, 20, 10, 0, tzinfo=UTC)]
    source = CrawlJobRepository().create_crawl_job(
        db, source_site="jobsdb", trigger_type="manual",
        request_payload={"crawl_phase": "listing"}, status="completed",
    )
    row = _staging_row(
        source_job_id="scheduled-dispatch", crawl_job_id=source.id,
        created_at=now[0] - timedelta(minutes=1),
    )
    db.add(row)
    db.commit()
    created = AutomationService(db, scope_service=_FixtureScopeService(revision)).create(
        _detail_automation_configuration(revision), actor="operator", initial_state="active",
    )
    schedule = db.get(ScrapeSchedule, created.snapshot.automation_id)
    requests = []

    def reply(req):
        requests.append(req.method)
        if database == "postgres_dispatch_db":
            assert engine.pool.checkedout() == 0
        if req.method == "GET":
            if outcome == "missing":
                return httpx.Response(404)
            if outcome == "lookup_timeout":
                raise httpx.ReadTimeout("unavailable")
            if outcome == "bad_deployment":
                return httpx.Response(200, json={"id": ["wrong type"]})
            if outcome in {"already_claimed", "completed"}:
                with factory.begin() as worker:
                    job = worker.query(CrawlJob).filter_by(trigger_type="schedule").one()
                    if outcome == "already_claimed":
                        job.prefect_flow_run_id = "actual-owner"
                    else:
                        job.status = "completed"
                        worker.query(CrawlJobListing).one().detail_status = "completed"
                return httpx.Response(404)
            return httpx.Response(200, json={"id": "deploy-1"})
        if req.url.path.endswith("/flow_runs/filter"):
            return httpx.Response(200, json=[])
        assert req.url.path.endswith("/deployments/deploy-1/create_flow_run")
        if outcome == "bad_id":
            return httpx.Response(201, json={"id": "x" * 65})
        if outcome == "claimed_before_response":
            with factory.begin() as worker:
                job = worker.query(CrawlJob).filter_by(trigger_type="schedule").one()
                job.prefect_flow_run_id = "actual-owner"
            return httpx.Response(201, json={"id": "late-receipt"})
        raise httpx.ReadTimeout("lost after acceptance")

    with httpx.Client(transport=httpx.MockTransport(reply)) as client:
        service = CrawlJobDispatchService(
            prefect_orchestrator=PrefectOrchestrator(
                enabled=outcome != "disabled", api_url="http://local.test/api", http_client=client,
            ),
            dispatch_plan_service_factory=lambda current: _request_plan_service(current, now, revision),
        )
        result = service.dispatch_schedule_crawl_job(db, schedule=schedule)
    job = result.crawl_job
    execution = result.schedule_execution
    assert result.dispatch_plan.state == "consumed"
    assert execution.crawl_job_id == job.id == row.last_detail_crawl_job_id
    events = db.query(CrawlJobEvent).filter_by(crawl_job_id=job.id).order_by(CrawlJobEvent.sequence_no).all()
    assert events[0].event_type == "crawl.requested"
    if outcome in {"missing", "lookup_timeout", "bad_deployment"}:
        assert requests == ["GET"]
        assert result.dispatch_status == job.status == execution.status == "failed"
        assert job.completed_at and execution.completed_at
        assert execution.error_message == job.error_message == result.dispatch_reason
        assert events[-1].event_type == "crawl.failed"
        assert events[-1].payload["released_detail_rows"] == 1
        assert row.detail_status == "pending" and row.detail_started_at is None
    elif outcome in {"bad_id", "post_timeout"}:
        assert requests == ["GET", "POST", "POST"]
        assert result.dispatch_status == "unconfirmed" and result.dispatch_reason
        assert job.status == "queued" and execution.status == "pending"
        assert row.detail_status == "running"
        assert events[-1].event_type == "crawl.dispatch_unconfirmed"
    else:
        assert len(events) == 1 and result.dispatch_status == "dispatched"
        if outcome == "completed":
            assert row.detail_status == job.status == "completed"
        elif outcome == "disabled":
            assert not requests and row.detail_status == "running"
        else:
            assert job.prefect_flow_run_id == "actual-owner"
            assert row.detail_status == "running"


@pytest.mark.parametrize(
    "database",
    [
        "dispatch_db",
        pytest.param("postgres_dispatch_db", marks=pytest.mark.integration),
    ],
)
def test_capped_detail_plan_loads_only_selected_siblings_and_preserves_original_hash(request, database):
    from app.crawl_control.dispatch_plan_contracts import dispatch_plan_fingerprint
    from app.crawl_control.detail_runtime import detail_membership_fingerprint

    engine, _factory, db, revision = request.getfixturevalue(database)
    moment = datetime(2026, 7, 29, 8, 0, tzinfo=UTC)
    rows = [
        _staging_row(
            source_job_id=key, crawl_job_id=uuid4(), created_at=moment - timedelta(minutes=1),
            listing_rank=rank, detail_status=status,
        )
        for key, rank, status in [
            ("job-1", 1, "pending"),
            ("job-2", None, "failed"),
            ("job-3", 10, "pending"),
            (" \t\u3000", 1, "manual_action_required"),
            ("\u3000職位-甲\t", 11, "manual_action_required"),
            ("職位-甲", None, "pending"),
            ("job-4", 1, "completed"),
            ("job-2", 17, "pending"),
        ]
    ]
    for row in rows:
        row.detail_payload = {"previous": "x" * 4096}
    db.add_all(rows)
    db.flush()
    ids = [r.id for r in rows]
    db.commit()
    db.expunge_all()
    content = _detail_content_with_settings(revision, {
        "crawl_mode": "headless", "backlog_scope": {"kind": "source_backlog"},
        "limit": {"kind": "stop_after", "detail_run_cap": 2},
    })
    builder = DetailBacklogSnapshotBuilder()
    queries = []
    loaded = []

    def observe_sql(_connection, _cursor, statement, *_args):
        queries.append(statement)

    def observe_rows(_session, instance):
        if isinstance(instance, CrawlJobListing):
            loaded.append(instance.id)

    event.listen(db, "loaded_as_persistent", observe_rows)
    event.listen(engine, "before_cursor_execute", observe_sql)
    try:
        preview = builder.preview(db, content=content, eligible_at_or_before=moment)
        assert (preview.eligible_target_count, preview.selected_target_count) == (4, 2)
        assert len(queries) == 1 and not loaded
        assert "listing_payload" not in queries[0] and "detail_payload" not in queries[0]
        frozen = builder.freeze(db, content=content, cutoff_at=moment)
        assert len(queries) == 2 and "detail_payload" not in queries[1]
    finally:
        event.remove(db, "loaded_as_persistent", observe_rows)
        event.remove(engine, "before_cursor_execute", observe_sql)

    assert set(loaded) == {ids[4], ids[5], ids[1], ids[7]}
    snapshot = frozen.content.detail_settings.backlog_snapshot
    assert (snapshot.eligible_target_count, snapshot.selected_target_count, snapshot.selected_row_count) == (4, 2, 4)
    assert [t.source_job_id for t in frozen.targets] == ["職位-甲", "job-2"]
    assert [[row.crawl_job_listing_id for row in t.rows] for t in frozen.targets] == [
        [ids[4], ids[5]], [ids[1], ids[7]],
    ]
    for targets in (frozen.targets, ()):
        serialized = [target.model_dump(mode="json") for target in targets]
        assert detail_membership_fingerprint(targets) == payload_fingerprint(serialized)
        plan_id = uuid4()
        expires_at = moment + timedelta(minutes=15)
        readiness = _ready(moment)
        assert dispatch_plan_fingerprint(
            plan_id=plan_id, content=frozen.content, readiness=readiness, targets=targets,
            confirmation_required=True, prepared_by="操作員\n\"targets\":[]", prepared_at=moment,
            expires_at=expires_at,
        ) == payload_fingerprint({
            "plan_id": str(plan_id), "content": frozen.content.model_dump(mode="json"),
            "readiness": readiness.model_dump(mode="json"), "targets": serialized,
            "confirmation_required": True, "prepared_by": "操作員\n\"targets\":[]",
            "prepared_at": moment.isoformat(), "expires_at": expires_at.isoformat(),
        })


@pytest.mark.parametrize(
    "database",
    [
        "dispatch_db",
        pytest.param("postgres_dispatch_db", marks=pytest.mark.integration),
    ],
)
def test_multi_batch_detail_claim_checks_last_member_before_writes_and_rolls_back(request, database):
    engine, _factory, db, revision = request.getfixturevalue(database)
    moment = datetime(2026, 7, 29, 8, 0, tzinfo=UTC)
    db.add_all([
        _staging_row(
            source_job_id=f"job-{n}", crawl_job_id=uuid4(), created_at=moment - timedelta(minutes=2),
            listing_rank=n + 1,
        )
        for n in range(503)
    ])
    db.commit()
    content = _detail_content_with_settings(revision, {
        "crawl_mode": "headless", "backlog_scope": {"kind": "source_backlog"},
        "limit": {"kind": "entire_snapshot"},
    })
    frozen = DetailBacklogSnapshotBuilder().freeze(db, content=content, cutoff_at=moment)
    ids = sorted((t.rows[0].crawl_job_listing_id for t in frozen.targets), key=str)
    plan = SimpleNamespace(content=frozen.content, targets=frozen.targets, plan_id=uuid4())
    owner = uuid4()
    service = _service(db, [moment])
    db.execute(update(CrawlJobListing).where(CrawlJobListing.id == ids[-1]).values(listing_payload={"changed": True}))
    writes = []

    def capture(_connection, _cursor, statement, _args, _context, many):
        if statement.lstrip().startswith("UPDATE crawl_job_listings"):
            writes.append(many)

    event.listen(engine, "before_cursor_execute", capture)
    try:
        with pytest.raises(DispatchPlanStaleError) as stale:
            service.claim_detail_membership(plan, crawl_job_id=owner)
        assert stale.value.context["reason"] == "detail_target_inputs_changed"
        assert not writes
        db.rollback()

        observed = [db.get(CrawlJobListing, key) for key in (ids[0], ids[-1])]
        service.claim_detail_membership(plan, crawl_job_id=owner)
        assert writes == [False, False]
        assert all(r.detail_status == "running" and r.last_detail_crawl_job_id == owner for r in observed)
        assert db.query(CrawlJobListing).filter_by(last_detail_crawl_job_id=owner).count() == len(ids)
        db.rollback()
        assert db.query(CrawlJobListing).filter_by(detail_status="pending").count() == len(ids)
    finally:
        event.remove(engine, "before_cursor_execute", capture)


@pytest.mark.parametrize(
    "database",
    [
        "dispatch_db",
        pytest.param("postgres_dispatch_db", marks=pytest.mark.integration),
    ],
)
def test_streamed_plan_membership_is_atomic_and_missing_rows_fail_closed(request, database):
    from app.models.crawl_dispatch_plan import CrawlDispatchPlanTarget, CrawlDispatchPlanTargetRow

    engine, _factory, db, revision = request.getfixturevalue(database)
    moment = datetime(2026, 7, 30, 10, 0, tzinfo=UTC)
    db.add_all([
        _staging_row(
            source_job_id=f"t-{n}", crawl_job_id=uuid4(), created_at=moment - timedelta(minutes=1),
            listing_rank=n + 1,
        )
        for n in range(1003)
    ])
    db.commit()
    content = _detail_content_with_settings(revision, {
        "crawl_mode": "headless", "backlog_scope": {"kind": "source_backlog"},
        "limit": {"kind": "entire_snapshot"},
    })
    service = _service(db, [moment])
    inserts = 0

    def stop_second_segment(_connection, _cursor, statement, *_args):
        nonlocal inserts
        if statement.startswith("INSERT INTO crawl_dispatch_plan_target_rows"):
            inserts += 1
            if inserts == 2:
                raise RuntimeError("Interrupted membership write")

    event.listen(engine, "before_cursor_execute", stop_second_segment)
    try:
        with pytest.raises(RuntimeError, match="Interrupted membership write"):
            service.prepare(content, readiness=_ready(moment), prepared_by="qa")
    finally:
        event.remove(engine, "before_cursor_execute", stop_second_segment)
    assert inserts == 2
    for model in (CrawlDispatchPlanTargetRow, CrawlDispatchPlanTarget, CrawlDispatchPlan):
        assert db.query(model).count() == 0

    saved = service.prepare(content, readiness=_ready(moment), prepared_by="qa").plan
    assert len(saved.targets) == 1003
    selects = []

    def count_reads(_connection, _cursor, statement, *_args):
        if statement.lstrip().startswith("SELECT"):
            selects.append(statement)

    event.listen(engine, "before_cursor_execute", count_reads)
    try:
        assert service.get(saved.plan_id) == saved
    finally:
        event.remove(engine, "before_cursor_execute", count_reads)
    assert len(selects) == 2
    row_id = saved.targets[-1].rows[0].crawl_job_listing_id
    db.query(CrawlDispatchPlanTargetRow).filter_by(crawl_job_listing_id=row_id).delete()
    db.commit()
    with pytest.raises(DispatchPlanFingerprintMismatchError):
        service.get(saved.plan_id)


@pytest.mark.parametrize(
    "database",
    [
        "dispatch_db",
        pytest.param("postgres_dispatch_db", marks=pytest.mark.integration),
    ],
)
def test_multi_source_counts_use_same_eligibility_and_trim_as_frozen_plans(request, database):
    engine, _factory, db, _revision = request.getfixturevalue(database)
    now = datetime(2026, 7, 30, 10, 0, tzinfo=UTC)
    previous, active = uuid4(), uuid4()
    db.add_all([
        CrawlJob(id=job_id, trigger_type="manual", source_site="jobsdb", status="failed", request_payload={})
        for job_id in (previous, active)
    ])
    db.flush()
    db.add(CrawlJobExecution(
        crawl_job_id=active, generation=uuid4(), launcher_instance_id="local", status="stop_requested",
    ))
    for index, (source, key, status, owner) in enumerate([
        ("jobsdb", "claimable", "running", previous),
        ("jobsdb", "still-active", "running", active),
        ("jobsdb", "\t\u3000", "pending", None),
        ("jobsdb", "one", "failed", None),
        ("jobsdb", "one\xa0", "pending", None),
        ("offertoday", "blocked", "pending", None),
        ("offertoday", "\tblocked", "terminal_unavailable", None),
        ("offertoday", "another", "pending", None),
        ("offertoday", "   ", "identity_conflict", None),
        ("offertoday", "future", "pending", None),
    ]):
        row = _staging_row(
            source_job_id=key, crawl_job_id=uuid4(), listing_rank=index + 1, detail_status=status,
            created_at=now + timedelta(seconds=1 if key == "future" else -1),
        )
        row.source_site = source
        row.last_detail_crawl_job_id = owner
        db.add(row)
    db.commit()
    statements = []

    def capture(_connection, _cursor, statement, *_args):
        statements.append(statement)

    repo = CrawlJobListingRepository()
    event.listen(engine, "before_cursor_execute", capture)
    try:
        counts = repo.count_eligible_targets_by_source(db, source_sites=("jobsdb", "offertoday"), cutoff=now)
    finally:
        event.remove(engine, "before_cursor_execute", capture)
    assert len(statements) == 1
    assert "listing_payload" not in statements[0]
    assert counts == {"jobsdb": 2, "offertoday": 1}
    for source, count in counts.items():
        assert repo.count_eligible_detail_targets(db, source_site=source, eligible_at_or_before=now) == count
        # The live projection has no cutoff and must omit all blank keys.
        assert repo.count_future_detail_targets(
            db, source_site=source, source_listing_crawl_job_id=None,
            detail_scope="global" if source == "offertoday" else None, category_ids=(),
            dispatch_plan_id=uuid4(),
        ) == 2
        assert {row[0] for row in repo.detail_snapshot_rows(
            db, source_site=source, eligible_at_or_before=now, target_limit=50,
        )} == ({"claimable", "one"} if source == "jobsdb" else {"another"})
