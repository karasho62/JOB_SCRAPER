"""Restart each check from a fresh session and leave provider I/O stubbed."""
from __future__ import annotations

import os
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from threading import Barrier
from types import SimpleNamespace
from uuid import UUID, uuid4

import pytest
from pydantic import ValidationError
from sqlalchemy import create_engine, func, select
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker

from app.database import Base
from app.models import JobAutomation, JobReservation, RunMeasurement
from app.models.app_runtime_settings import AppRuntimeSettings
from app.models.company import Company
from app.models.enrichment_run import EnrichmentRun, EnrichmentRunItem
from app.models.job import Job
from app.models.manual_job import ManualJobEvidence
from app.models.related_jobs_snapshot import JobRelatedJobsSnapshot
from app.models.source_job_attributes import JobSourceAttributeProjection
from app.services import job_automation as auto
from app.services.ai_runtime_settings_service import AIRuntimeSettingsService
from app.services.enrichment_run_service import ActiveEnrichmentRunError, EnrichmentRunService
from app.workflows.prefect_runtime import PrefectTriggerResult
from tests.db_test_helpers import bootstrap_database
from tests.test_ai_enrichment_runs import make_job
from tests.test_issue360_ai_enrichment_optimization import _make_sqlite_db

NOW = datetime(2026, 12, 19, 15, 50, tzinfo=UTC)
SETTINGS = auto.AutomationSettings(
    enabled=True, source_sites=[], daily_limit=112, batch_size=100, concurrency=4,
)


class Dispatcher:
    def __init__(self):
        self.keys: list[tuple[str, int]] = []
        self.state = "RUNNING"
        self.missing_ack = False

    def trigger_job_enrichment_flow(self, key, *, execution_mode, recovery=0):
        assert execution_mode == "interactive"
        self.keys.append((key, recovery))
        if self.missing_ack:
            raise TimeoutError("lost acknowledgement")
        return PrefectTriggerResult(True, f"flow-{key}-{recovery}")

    def get_flow_run_state_type(self, owner):
        return self.state


@pytest.fixture
def profile(monkeypatch):
    meta = SimpleNamespace(is_ready=True, config_fingerprint="profile-a", last_tested_at=NOW.isoformat())

    def read(_, scope):
        assert scope == "jobs"
        return meta

    monkeypatch.setattr(AIRuntimeSettingsService, "get_profile_runtime_metadata", read)
    return meta


@pytest.fixture
def store(profile):
    engine, factory = _make_sqlite_db(*[model.__table__ for model in (
        Company, Job, JobSourceAttributeProjection, ManualJobEvidence, JobRelatedJobsSnapshot,
        AppRuntimeSettings, JobAutomation, JobReservation, EnrichmentRun, EnrichmentRunItem, RunMeasurement,
    )])
    yield factory
    engine.dispose()


def seed(factory, recent, older, settings=SETTINGS):
    keys = []
    with factory.begin() as db:
        company = Company(company_id="co", name="Example", source_site="jobsdb", source_company_id="co")
        db.add(company)
        db.flush()
        for i in range(recent+older):
            stamp = NOW - (timedelta(hours=2) if i < recent else timedelta(days=7)) + timedelta(seconds=i)
            job = make_job(db, company, job_id=str(uuid4()), created_at=stamp.replace(tzinfo=None))
            job.description = "Engineer in Hong Kong"
            keys.append(str(job.id))
        # A missing description and an incomplete projection must not take quota.
        for projected in (False, True):
            make_job(db, company, job_id=str(uuid4()), projected=projected)
        db.add(AppRuntimeSettings(ai_enrichment_run_concurrency=3))
        db.flush()
        auto.configure(db, settings)
    return keys


def finish(factory, key, stamp=NOW):
    with factory.begin() as db:
        run = db.get(EnrichmentRun, key)
        run.status = "completed"
        run.completed_items = run.total_items
        run.pending_items = 0
        run.completed_at = stamp.replace(tzinfo=None)
        for item in db.scalars(select(EnrichmentRunItem).where(EnrichmentRunItem.run_id == key)):
            item.status = "completed"
            item.completed_at = stamp.replace(tzinfo=None)
            db.get(Job, item.job_id).ai_enriched_at = stamp.replace(tzinfo=None)
            db.add(JobRelatedJobsSnapshot(
                source_job_id=item.job_id, source_evidence_hash="0"*64, model_provenance={},
            ))


def test_automatic_selection_filters_descriptions_after_freshness_and_before_limit(store):
    keys = seed(store, 0, 6)
    with store.begin() as db:
        jobs = [db.get(Job, UUID(key)) for key in keys]
        jobs[0].description = None
        jobs[1].description = " " * 12000
        for i in (2, 3, 4):
            jobs[i].ai_enriched_at = NOW.replace(tzinfo=None)
            jobs[i].source_enrichment_input_hash = "a" * 64
            jobs[i].description = "Long engineering description. " * 1600
        for i, saved_hash in [(2, "a"), (4, "b")]:
            db.add(JobRelatedJobsSnapshot(
                source_job_id=jobs[i].id, source_evidence_hash=saved_hash * 64,
                model_provenance={},
            ))

    with store() as db:
        service = EnrichmentRunService(db)
        policy = db.get(JobAutomation, 1)
        # Missing and stale snapshots remain eligible. Empty descriptions
        # and current jobs must not occupy a place in the limited slice.
        assert auto._select(service, policy, NOW, 0, 2) == (keys[3:5], 0)
        assert auto._select(service, policy, NOW, 0, 6) == (keys[3:], 0)
        # The optional automation constraint must not redefine manual filters.
        assert service.count_pending_jobs(job_ids=keys) == 5
        assert auto.status(db, now=NOW).reserved == 0


@pytest.mark.parametrize("recent, older, expected", [(150, 100, 70), (0, 140, 0), (120, 0, 100), (3, 120, 3)])
def test_capacity_fills_other_band_and_pauses_survive_hk_rollover(store, recent, older, expected):
    keys = seed(store, recent, older)
    sender = Dispatcher()
    assert auto.tick(store, now=NOW, orchestrator=sender) == "dispatched"
    first = sender.keys[0][0]
    with store() as db:
        run = db.get(EnrichmentRun, first)
        assert run.source_type == auto.AUTOMATIC
        assert run.run_snapshot["concurrency"] == 3
        assert set(run.job_ids) == set(keys[:expected]+keys[recent:recent+100-expected])
        assert db.get(JobReservation, first).recent == expected
        with pytest.raises(ActiveEnrichmentRunError):
            EnrichmentRunService(db)._require_active_slot()
    finish(store, first)
    assert auto.tick(store, now=NOW+timedelta(seconds=10), orchestrator=sender) == "manual_window"
    assert auto.tick(store, now=NOW+timedelta(minutes=2), orchestrator=sender) == "dispatched"
    second = sender.keys[-1][0]
    with store() as db:
        assert db.get(JobReservation, second).reserved == 12
        assert set(db.get(EnrichmentRun, first).job_ids).isdisjoint(db.get(EnrichmentRun, second).job_ids)
        assert auto.status(db, now=NOW).remaining == 0
    finish(store, second)
    assert auto.tick(store, now=NOW+timedelta(minutes=4), orchestrator=sender) == "daily_limit"
    with store.begin() as db:
        auto.configure(db, "pause")
    midnight = NOW+timedelta(minutes=10)
    assert auto.tick(store, now=midnight, orchestrator=sender) == "paused"
    assert auto.tick(store, now=midnight+timedelta(days=3), orchestrator=sender) == "paused"
    with store.begin() as db:
        assert auto.status(db, now=midnight).remaining == 112
        assert auto.status(db, now=NOW).reserved == 112
        auto.configure(db, "resume")
    assert auto.tick(store, now=midnight, orchestrator=sender) == "dispatched"
    assert len(sender.keys) == 3


def test_disabled_empty_scope_and_profile_change_never_dispatch(store, profile):
    sender = Dispatcher()
    assert auto.tick(store, orchestrator=sender) == "disabled"
    seed(store, 1, 1, SETTINGS.model_copy(update={"source_sites": ["ctgoodjobs"]}))
    assert auto.tick(store, now=NOW, orchestrator=sender) == "no_candidates"
    profile.config_fingerprint = "different"
    assert auto.tick(store, now=NOW, orchestrator=sender) == "profile_changed"
    with store.begin() as db:
        with pytest.raises(auto.AutomationConflict):
            auto.configure(db, "resume")
        assert auto.status(db, now=NOW).reserved == 0
    assert not sender.keys


def test_ambiguous_delivery_crash_and_authentication_block_are_durable(store, profile):
    seed(store, 3, 2)
    sender = Dispatcher()
    sender.missing_ack = True
    assert auto.tick(store, now=NOW, orchestrator=sender) == "delivery_pending"
    sender.missing_ack = False
    assert auto.tick(store, now=NOW, orchestrator=sender) == "dispatched"
    key = sender.keys[0][0]
    assert sender.keys == [(key, 0), (key, 0)]
    with store() as db:
        service = EnrichmentRunService(db)
        run, context = service._prepare_execution(key, claim=True)
        assert context[1] == 3
        interrupted, finished = context[0][0][0], context[0][1][0]
        service._update_item_started(key, interrupted, "in flight")
        service._update_item_started(key, finished, "published")
        service._update_item_finished(key, finished, {"status": "success"}, defer_meilisearch_sync=True)
        stamp = run.started_at.replace(tzinfo=UTC)+timedelta(minutes=5)
    sender.state = None
    assert auto.tick(store, now=stamp, orchestrator=sender) == "busy"
    sender.state = "CRASHED"
    assert auto.tick(store, now=stamp, orchestrator=sender) == "dispatched"
    assert sender.keys[-1] == (key, 1)
    with store() as db:
        assert db.scalar(select(func.count()).select_from(JobReservation)) == 1
        assert db.get(EnrichmentRunItem, interrupted).error_code == "worker_interrupted"
        assert db.get(EnrichmentRunItem, finished).status == "completed"
        service = EnrichmentRunService(db)
        run, context = service._prepare_execution(key, claim=True)
        assert len(context[0]) == 3
        failed = context[0][0][0]
        service._update_item_started(key, failed, "auth")
        service._update_item_finished(key, failed, {"status": "error", "error_code": "authentication"})
        service.mark_run_failed(key, "auth")
        db.commit()
    assert auto.tick(store, now=stamp+timedelta(days=3), orchestrator=sender) == "authentication"
    with store() as db:
        blocked = auto.status(db, now=stamp)
        with pytest.raises(auto.AutomationConflict):
            auto.configure(db, "resume")
        db.rollback()
        profile.last_tested_at = (blocked.last_tick_at + timedelta(minutes=1)).isoformat()
        assert auto.configure(db, "resume").blocked_reason is None


def test_small_batches_share_capacity_and_settings_are_strict():
    assert sum(auto._recent_slots(i, 1) for i in range(10)) == 7
    for change in [{"source_sites": ["unknown"]}, {"source_sites": ["jobsdb"]*2},
                   {"concurrency": True}, {"daily_limit": 0}, {"batch_size": 101}]:
        with pytest.raises(ValidationError):
            auto.AutomationSettings.model_validate({**SETTINGS.model_dump(), **change})


@pytest.mark.integration
def test_two_postgres_tickers_share_one_reservation_and_one_worker_claim(profile):
    url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not url:
        pytest.skip("requires isolated PostgreSQL")
    assert (make_url(url).database or "").endswith("_test")
    engine = create_engine(url)
    bootstrap_database(db_engine=engine)
    factory = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
    try:
        seed(factory, 75, 50)
        sender = Dispatcher()
        start = Barrier(2)

        def check(_):
            start.wait(timeout=10)
            return auto.tick(factory, now=NOW, orchestrator=sender)

        with ThreadPoolExecutor(2) as pool:
            results = list(pool.map(check, range(2)))
        assert "dispatched" in results
        with factory() as db:
            assert db.scalar(select(func.count()).select_from(JobReservation)) == 1
            assert db.scalar(select(func.count()).select_from(EnrichmentRunItem)) == 100
            assert db.scalar(select(func.count(func.distinct(EnrichmentRunItem.job_id)))) == 100
            assert auto.status(db, now=NOW).recent_reserved == 70
            key = sender.keys[0][0]

        def claim(_):
            with factory() as db:
                start.wait(timeout=10)
                return EnrichmentRunService(db)._prepare_execution(key, claim=True)[1] is not None

        with ThreadPoolExecutor(2) as pool:
            assert sum(pool.map(claim, range(2))) == 1

        with factory() as db:
            item_id = db.scalar(
                select(EnrichmentRunItem.id).where(EnrichmentRunItem.run_id == key)
                .order_by(EnrichmentRunItem.position).limit(1)
            )
            assert item_id is not None

        def transition(phase):
            with factory() as db:
                service = EnrichmentRunService(db)
                start.wait(timeout=10)
                if phase == "start":
                    return service._update_item_started(key, item_id, "Race") is not None
                return service._update_item_finished(
                    key, item_id, {"status": "success"}, defer_meilisearch_sync=True,
                ) is not None

        with ThreadPoolExecutor(2) as pool:
            for phase in ("start", "finish"):
                assert sum(pool.map(transition, [phase, phase])) == 1
        with factory() as db:
            run = db.get(EnrichmentRun, key)
            item = db.get(EnrichmentRunItem, item_id)
            assert (run.pending_items, run.completed_items, run.current_job_title) == (99, 1, None)
            assert (item.attempt_count, item.status) == (1, "completed")
            assert auto.status(db, now=NOW).reserved == 100
    finally:
        Base.metadata.drop_all(engine)
        engine.dispose()


def test_pause_after_missing_dispatch_ack_frees_slot_without_refunding_or_claiming(store):
    seed(store, 4, 3)
    sender = Dispatcher()
    sender.missing_ack = True
    assert auto.tick(store, now=NOW, orchestrator=sender) == "delivery_pending"
    with store.begin() as db:
        auto.configure(db, "pause")
    with store() as db:
        service = EnrichmentRunService(db)
        assert service.get_active_run() is None
        assert auto.status(db, now=NOW).reserved == 7
        assert service._prepare_execution(sender.keys[0][0], claim=True)[1] is None
        assert db.scalar(select(func.sum(EnrichmentRunItem.attempt_count))) == 0


def test_policy_change_before_claim_fails_closed_and_manual_run_can_start(store, profile):
    seed(store, 1, 0)
    sender = Dispatcher()
    assert auto.tick(store, now=NOW, orchestrator=sender) == "dispatched"
    profile.config_fingerprint = "changed"
    with store() as db:
        service = EnrichmentRunService(db)
        run, context = service._prepare_execution(sender.keys[0][0], claim=True)
        assert context is None and run.status == "cancelled"
        assert service.create_manual_pending_run(limit=1).source_type == "manual_pending"


def test_retry_deferral_and_long_provider_wait_survive_new_sessions(store, monkeypatch):
    seed(store, 1, 0)
    sender = Dispatcher()
    assert auto.tick(store, now=NOW, orchestrator=sender) == "dispatched"
    with store() as db:
        service = EnrichmentRunService(db)
        key = sender.keys[0][0]
        run, context = service._prepare_execution(key, claim=True)
        current = run.started_at.replace(tzinfo=UTC)
        monkeypatch.setattr(auto, "utc_now", lambda: current)
        item_id = context[0][0][0]
        service._update_item_started(key, item_id, "wait")
        service._update_item_finished(key, item_id, {
            "status": "error", "error_code": "provider_cooldown", "retry_after": 3600,
        })
        service._finalize_execution(key)
    with store.begin() as db:
        auto.configure(db, "pause")
        auto.configure(db, "resume")
    assert auto.tick(store, now=current+timedelta(minutes=59), orchestrator=sender) == "cooldown"
    assert auto.tick(store, now=current+timedelta(minutes=61), orchestrator=sender) == "no_candidates"
    assert len(sender.keys) == 1


def test_outage_recovery_limits_reservations_until_real_generation(store, monkeypatch):
    # A provider which is still offline should not consume another 100
    # admissions just because the cooldown expired while the NAS was down.
    seed(store, 140, 70)
    sender = Dispatcher()
    stamp = NOW + timedelta(minutes=20)
    monkeypatch.setattr(auto, "utc_now", lambda: stamp)
    with store.begin() as db:
        policy = db.get(JobAutomation, 1)
        policy.next_check_at = stamp
        policy.last_outcome = "provider_unavailable"
    assert auto.tick(store, now=NOW, orchestrator=sender) == "cooldown"
    assert auto.tick(store, now=stamp, orchestrator=sender) == "dispatched"
    key = sender.keys[-1][0]
    with store() as db:
        run = db.get(EnrichmentRun, key)
        reservation = db.get(JobReservation, key)
        assert run.total_items == reservation.reserved == 3
        assert reservation.recent == 2
        assert reservation.quota_date == stamp.astimezone(auto.HK).date()
        assert auto.allowed_concurrency(db, run) == 3
    # Even if all three completed through exact reuse, there is no evidence
    # that the provider can generate anything yet.
    with store() as db:
        service = EnrichmentRunService(db)
        _, context = service._prepare_execution(key, claim=True)
        for item_id, job_id in context[0]:
            service._update_item_started(key, item_id, "reused")
            service._update_item_finished(
                key, item_id, {"status": "success", "reused_from_job_id": str(uuid4())},
                defer_meilisearch_sync=True, expected_job_id=job_id,
            )
        service._finalize_execution(key)
        assert auto.status(db, now=stamp).next_check_at == stamp
    finish(store, key, stamp=stamp)
    stamp += timedelta(minutes=2)
    assert auto.tick(store, now=stamp, orchestrator=sender) == "dispatched"
    key = sender.keys[-1][0]
    with store() as db:
        service = EnrichmentRunService(db)
        run, context = service._prepare_execution(key, claim=True)
        assert run.total_items == 3
        for item_id, _job_id in context[0]:
            service._update_item_started(key, item_id, "generated")
            service._update_item_finished(
                key, item_id, {"status": "success"}, defer_meilisearch_sync=True,
            )
        service._finalize_execution(key, generated=True)
    with store.begin() as db:
        # Align the synthetic time used by the scheduler and the worker.
        db.get(EnrichmentRun, key).completed_at = stamp.replace(tzinfo=None)
        assert auto.status(db, now=stamp).next_check_at is None
    stamp += timedelta(minutes=2)
    assert auto.tick(store, now=stamp, orchestrator=sender) == "dispatched"
    with store() as db:
        assert db.get(JobReservation, sender.keys[-1][0]).reserved == 100
        assert auto.status(db, now=stamp).reserved == 106


@pytest.mark.parametrize("exhausted", [False, True])
def test_only_exhausted_provider_errors_cool_down_a_one_item_batch(store, monkeypatch, exhausted):
    seed(store, 1, 0)
    sender = Dispatcher()
    monkeypatch.setattr(auto, "utc_now", lambda: NOW)
    assert auto.tick(store, now=NOW, orchestrator=sender) == "dispatched"
    with store() as db:
        key = sender.keys[0][0]
        service = EnrichmentRunService(db)
        _, context = service._prepare_execution(key, claim=True)
        item_id = context[0][0][0]
        service._update_item_started(key, item_id, "failed")
        service._update_item_finished(key, item_id, {"status": "error"})
        service._finalize_execution(key, exhausted=exhausted)
    with store() as db:
        retry = auto.status(db, now=NOW).next_check_at
        assert retry == (NOW + timedelta(minutes=15) if exhausted else None)
        assert auto.status(db, now=NOW).reserved == 1


@pytest.mark.parametrize("change", ["deadline", "profile", "auth"])
def test_publishing_under_previous_policy_cannot_clear_newer_hold(store, monkeypatch, change):
    seed(store, 2, 0)
    sender = Dispatcher()
    monkeypatch.setattr(auto, "utc_now", lambda: NOW)
    with store.begin() as db:
        db.get(JobAutomation, 1).next_check_at = NOW - timedelta(hours=3)
    assert auto.tick(store, now=NOW, orchestrator=sender) == "dispatched"
    with store.begin() as db:
        policy = db.get(JobAutomation, 1)
        if change == "deadline":
            # Even a newer wait which has just elapsed is distinct.
            policy.next_check_at = NOW - timedelta(minutes=1)
        elif change == "profile":
            policy.profile_fingerprint = "different"
        else:
            policy.blocked_reason = "authentication"
    with store.begin() as db:
        auto.confirm_recovery(db, db.get(EnrichmentRun, sender.keys[0][0]))
    with store() as db:
        assert auto.status(db, now=NOW).next_check_at is not None


def test_worker_records_missing_delivery_receipt_and_rejects_displaced_owner(store):
    seed(store, 1, 1)
    sender = Dispatcher()
    sender.missing_ack = True
    assert auto.tick(store, now=NOW, orchestrator=sender) == "delivery_pending"
    key = sender.keys[0][0]
    with store() as db:
        service = EnrichmentRunService(db)
        service.execution_flow_run_id = "original-flow"
        run, work = service._prepare_execution(key, claim=True)
        assert work is not None and run.prefect_flow_run_id == "original-flow"
        stamp = run.started_at.replace(tzinfo=UTC)+timedelta(minutes=4)
    sender.state = "CRASHED"
    assert auto.tick(store, now=stamp, orchestrator=sender) == "delivery_pending"
    with store() as db:
        service = EnrichmentRunService(db)
        service.execution_flow_run_id = "original-flow"
        assert service._prepare_execution(key, claim=True)[1] is None
        service.execution_flow_run_id = "replacement"
        _, replacement = service._prepare_execution(key, claim=True)
        assert replacement is not None
        (first, _), (second, _) = replacement[0]
        assert service._update_item_started(key, first, "replacement")
        # A late response, a sibling claim and the old flow's exit handlers
        # must not modify the replacement's work or count a second reservation.
        with store() as other:
            stale = EnrichmentRunService(other)
            stale.execution_flow_run_id = "original-flow"
            assert stale._update_item_finished(key, first, {"status": "error"}) is None
            assert stale._update_item_started(key, second, "late worker") is None
            stale._fail_execution(key, "late failure")
            assert stale._finalize_execution(key).status == "running"
        db.expire_all()
        assert [item.status for item in service.list_run_items(key)] == ["running", "pending"]
        assert db.scalar(select(func.count()).select_from(JobReservation)) == 1


@pytest.mark.parametrize("end", ["crash", "second_crash", "failed", "cancelled", "orphan"])
def test_uncertain_provider_calls_never_reenter_automatic_batches(store, end):
    """A later quota day cannot grant permission to repeat an in-flight paid call."""
    seed(store, 2 if end == "second_crash" else 1, 0)
    sender = Dispatcher()
    assert auto.tick(store, now=NOW, orchestrator=sender) == "dispatched"
    key = sender.keys[0][0]

    def start_one():
        with store() as db:
            service = EnrichmentRunService(db)
            run, context = service._prepare_execution(key, claim=True)
            service._update_item_started(key, context[0][0][0], "in flight")
            return run.started_at.replace(tzinfo=UTC) + timedelta(minutes=5)

    stamp = start_one()
    sender.state = "CRASHED"
    if end == "second_crash":
        assert auto.tick(store, now=stamp, orchestrator=sender) == "dispatched"
        assert sender.keys[-1] == (key, 1)
        stamp = start_one()
    if end in {"failed", "orphan"}:
        with store.begin() as db:
            service = EnrichmentRunService(db)
            if end == "failed":
                service.mark_run_failed(key, "process exited before recording a response")
            else:
                run = db.get(EnrichmentRun, key)
                run.status = "failed"
                assert service._reconcile_terminal_run_items(run) == 1
    else:
        if end == "cancelled":
            sender.state = "CANCELLED"
        assert auto.tick(store, now=stamp, orchestrator=sender) in {
            "settled", "recovery_exhausted", "stopped"
        }
    assert auto.tick(store, now=stamp+timedelta(days=3), orchestrator=sender) == "no_candidates"
    with store() as db:
        items = list(db.scalars(select(EnrichmentRunItem).filter_by(run_id=key)))
        assert len(items) == (2 if end == "second_crash" else 1)
        assert all(item.error_code == "worker_interrupted" and item.attempt_count == 1 for item in items)
        assert db.scalar(select(func.count()).select_from(JobReservation)) == 1
        # The operator still has the normal manual review and retry path.
        manual = EnrichmentRunService(db).create_manual_pending_run(
            filters=auto.PendingJobFilters(job_ids=tuple(str(item.job_id) for item in items))
        )
        assert manual and set(manual.job_ids) == {str(item.job_id) for item in items}


def test_untouched_sibling_is_eligible_after_stop_and_deferral(store):
    seed(store, 2, 0)
    sender = Dispatcher()
    assert auto.tick(store, now=NOW, orchestrator=sender) == "dispatched"
    key = sender.keys[0][0]
    with store() as db:
        service = EnrichmentRunService(db)
        run, context = service._prepare_execution(key, claim=True)
        first, untouched = context[0]
        service._update_item_started(key, first[0], "in flight")
        stamp = run.started_at.replace(tzinfo=UTC) + timedelta(minutes=5)
        service.cancel_run(key, "stopped")
        db.commit()
    assert auto.tick(store, now=stamp, orchestrator=sender) == "no_candidates"
    assert auto.tick(store, now=stamp + timedelta(days=3), orchestrator=sender) == "dispatched"
    with store() as db:
        next_run = db.get(EnrichmentRun, sender.keys[-1][0])
        assert next_run.job_ids == [str(untouched[1])]
        assert db.get(EnrichmentRunItem, untouched[0]).attempt_count == 0
        assert db.get(EnrichmentRunItem, first[0]).error_code == "worker_interrupted"
