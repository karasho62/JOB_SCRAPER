from __future__ import annotations

import os
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from threading import Barrier
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, func, select
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker

from app.crawl_cancellation import CrawlCancellationRequested
from app.crawl_control.errors import CrawlControlError
from app.database import Base
from app.models import (
    CrawlJob,
    CrawlJobEvent,
    DeferredSchedule,
    JobAutomation,
    ScrapeSchedule,
    SourceVerification,
    VerificationMember,
)
from app.repositories.crawl_job_repository import CrawlJobRepository
from app.services.crawl_cancellation_token import CrawlCancellationToken
from app.services.crawl_job_dispatch_service import CrawlJobDispatchService
from app.services.deferred_schedules import (
    TickSkipped,
    acknowledge_tick,
    admit_tick,
    catch_up_one,
    invalidate_tick,
)
from app.services.source_verification import (
    action_kind,
    current_hold,
    pause_sibling,
    recover_one,
    require_open_source,
    restore_hold,
    start_recovery,
    validate_attachment,
)
from app.utils.time import utc_now
from app.workflows.crawl_flows import _pause_for_manual_action, _worker_should_stop
from tests.test_wave8_manual_action_stale_observability import _make_session_factory


@pytest.fixture
def store():
    engine, factory = _make_session_factory()
    Base.metadata.create_all(
        engine,
        tables=[
            JobAutomation.__table__,
            SourceVerification.__table__,
            VerificationMember.__table__,
            DeferredSchedule.__table__,
        ],
    )
    yield factory
    engine.dispose()


def _job(db, source="jobsdb", status="running"):
    job = CrawlJob(
        source_site=source,
        trigger_type="manual",
        status=status,
        request_payload={"crawl_phase": "listing", "category_ids": [12], "max_pages": 10},
    )
    db.add(job)
    db.flush()
    return job


def _event(db, job_id, action=None):
    return CrawlJobRepository().record_runtime_event(
        db,
        crawl_job_id=job_id,
        status="manual_action_required",
        event_type="crawl.manual_action_required",
        payload={
            "source_site": "jobsdb",
            "manual_action": action
            or {
                "stage": "category_page",
                "classification": "waf_challenge",
                "action_type": "session_recovery",
                "resume_context": {"page": 6, "target_index": 1},
            },
        },
    )


def _rule(db, phase):
    schedule = ScrapeSchedule(
        source_site="jobsdb",
        crawl_phase=phase,
        lifecycle_state="active",
        is_active=True,
        name=phase,
        cron_expression="0 2 * * *",
        scope_contract={"mode": "all"},
    )
    db.add(schedule)
    db.flush()
    return schedule


@pytest.mark.parametrize(
    ("stage", "label", "kind"),
    [
        ("detail_page", "waf_challenge", "verification"),
        ("listing", "identity_conflict", "identity_conflict"),
        ("listing", "source_blocked", "source_blocked"),
        ("listing", "rate_limited", "rate_limited"),
        ("listing", "expired", "expired"),
        ("browser_session", None, "attachment"),
        ("reuse_open_browser_unavailable", None, "attachment"),
        ("proxy_unavailable", None, "local"),
        ("browser_profile_in_use", None, "local"),
        ("listing", "content_anomaly", "content_anomaly"),
    ],
)
def test_pause_classification(stage, label, kind):
    assert (
        action_kind({"classification": label, "action_type": "human_verification", "stage": stage})
        == kind
    )


def test_siblings_stop_at_io_while_other_sources_progress_and_no_prefect_wait(store):
    with store() as db:
        owner, sibling, queued, other = [
            _job(db),
            _job(db),
            _job(db, status="queued"),
            _job(db, "jobstreet_sg"),
        ]
        _event(db, owner.id)
        assert _worker_should_stop(store, sibling.id)
        assert not _worker_should_stop(store, other.id)
        with pytest.raises(CrawlCancellationRequested):
            CrawlCancellationToken(
                crawl_job_id=sibling.id, session_factory=store
            ).raise_if_cancelled()
        CrawlCancellationToken(crawl_job_id=other.id, session_factory=store).raise_if_cancelled()
        assert pause_sibling(db, queued)
        _event(db, sibling.id)
        assert db.scalar(select(func.count()).select_from(SourceVerification)) == 1
        assert db.scalar(select(func.count()).select_from(VerificationMember)) == 3
        events = list(db.scalars(select(CrawlJobEvent)))
        assert sum(not e.payload["manual_action"]["source_wait"] for e in events) == 1
        assert _pause_for_manual_action("waf_challenge") is False
        with pytest.raises(CrawlControlError):
            require_open_source(db, "jobsdb")
        require_open_source(db, "jobstreet_sg")
        for job in (owner, sibling, queued):
            job.updated_at = utc_now() - timedelta(hours=72)
        db.commit()
    with store() as db:
        assert CrawlJobDispatchService().reconcile_stale_manual_action_jobs(db) == 0
        assert db.get(CrawlJob, owner.id).status == "manual_action_required"
        assert db.get(CrawlJob, queued.id).request_payload["max_pages"] == 10
        with pytest.raises(CrawlControlError):
            start_recovery(db, sibling, 1)
        with pytest.raises(CrawlControlError):
            start_recovery(db, owner, 2)
        start_recovery(db, owner, 1)
        db.commit()
        assert db.get(SourceVerification, "jobsdb").phase == "recovering"
        restore_hold(db, owner)
        db.commit()
        assert db.get(SourceVerification, "jobsdb").phase == "paused"


def test_six_ticks_yield_two_catchups_after_original_and_skip_obsolete(store):
    with store() as db:
        owner = _job(db)
        rules = [_rule(db, "listing"), _rule(db, "detail")]
        disabled, moved, deleted = [_rule(db, "listing") for _ in range(3)]
        _event(db, owner.id)
        last = utc_now() - timedelta(minutes=1)
        for rule in [*rules, disabled, moved, deleted]:
            for i in (2, 1, 0):
                with pytest.raises(TickSkipped, match="source_verification_pending"):
                    admit_tick(db, rule, triggered_at=last - timedelta(days=i), catch_up=False)
        assert db.scalar(select(func.count()).select_from(DeferredSchedule)) == 5
        assert catch_up_one(store, None) == "idle"
        invalidate_tick(db, disabled.id)
        disabled.is_active = False
        moved.crawl_phase = "detail"
        db.delete(deleted)
        start_recovery(db, owner, 1)
        owner.status = "running"
        db.commit()
        assert catch_up_one(store, None) == "idle"
        owner.status = "completed"
        db.commit()
    assert recover_one(store, None) == "released"
    seen = []

    class Dispatch:
        def dispatch_schedule_crawl_job(self, db, *, schedule, triggered_at, catch_up, **kwargs):
            admit_tick(db, schedule, triggered_at=triggered_at, catch_up=catch_up)
            acknowledge_tick(db, schedule, uuid4())
            db.commit()
            seen.append((schedule.id, schedule.crawl_phase))
            return SimpleNamespace(dispatch_status="dispatched")

    for _ in range(4):
        catch_up_one(store, Dispatch())
    assert set(seen) == {(r.id, r.crawl_phase) for r in rules}
    assert len(seen) == 2
    with store() as db:
        for rule in rules:
            with pytest.raises(TickSkipped, match="already_delivered"):
                admit_tick(db, db.get(ScrapeSchedule, rule.id), triggered_at=last, catch_up=False)


@pytest.mark.integration
def test_postgres_simultaneous_challenges_and_tick_race():
    url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not url:
        pytest.skip("Requires PostgreSQL")
    assert (make_url(url).database or "").endswith("_test")
    schema = "check_" + uuid4().hex
    engine = create_engine(
        url,
        connect_args={"options": f"-csearch_path={schema},public"},
        execution_options={"schema_translate_map": {None: schema}},
    )
    factory = sessionmaker(engine, expire_on_commit=False, autoflush=False)
    try:
        with engine.begin() as conn:
            conn.exec_driver_sql(f"CREATE SCHEMA {schema}")
            conn.exec_driver_sql("CREATE EXTENSION IF NOT EXISTS pg_trgm WITH SCHEMA public")
            Base.metadata.create_all(conn)
        with factory() as db:
            keys = [_job(db).id for _ in range(2)]
            key = _rule(db, "listing").id
            db.commit()
        barrier = Barrier(2, timeout=8)

        def pause(key):
            with factory() as db:
                barrier.wait()
                _event(db, key)

        with ThreadPoolExecutor(2) as pool:
            list(pool.map(pause, keys))
        with factory() as db:
            hold = current_hold(db, "jobsdb")
            assert hold is not None
            assert db.scalar(select(func.count()).select_from(VerificationMember)) == 2
            assert (
                sum(
                    not e.payload["manual_action"]["source_wait"]
                    for e in db.scalars(select(CrawlJobEvent))
                )
                == 1
            )
            instant = utc_now()
            with pytest.raises(TickSkipped):
                admit_tick(db, db.get(ScrapeSchedule, key), triggered_at=instant, catch_up=False)
            for job_id in keys:
                db.get(CrawlJob, job_id).status = "completed"
            db.commit()
        assert recover_one(factory, None) == "released"

        def dispatch(catch_up):
            with factory() as db:
                rule = db.get(ScrapeSchedule, key)
                barrier.wait()
                try:
                    admit_tick(db, rule, triggered_at=instant, catch_up=catch_up)
                except TickSkipped:
                    return 0
                acknowledge_tick(db, rule, uuid4())
                db.commit()
                return 1

        with ThreadPoolExecutor(2) as pool:
            assert sum(pool.map(dispatch, [True, False])) == 1
    finally:
        with engine.begin() as conn:
            conn.exec_driver_sql(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        engine.dispose()


def test_separately_challenged_profiles_require_separate_confirmation(store):
    with store() as db:
        first, synthetic, second = [_job(db) for _ in range(3)]
        _event(db, first.id)
        assert pause_sibling(db, synthetic)
        _event(db, second.id)
        start_recovery(db, first, 1)
        first.status = "completed"
        db.commit()

    assert recover_one(store, None) == "operator_required"
    assert recover_one(store, None) == "idle"
    with store() as db:
        assert current_hold(db, "jobsdb").owner_job_id == second.id
        start_recovery(db, second, 1)
        db.get(CrawlJob, second.id).status = "completed"
        db.commit()

    class Dispatch:
        def resume_crawl_job(self, db, *, crawl_job_id, expected_event_sequence, **kwargs):
            assert crawl_job_id == synthetic.id
            job = db.get(CrawlJob, crawl_job_id)
            start_recovery(db, job, expected_event_sequence)
            job.status = "running"
            db.commit()

    assert recover_one(store, Dispatch()) == "resumed"
    assert recover_one(store, Dispatch()) == "idle"


def test_helper_gates_sibling_and_distinguishes_stale_from_unreachable(store, monkeypatch):
    from fastapi import HTTPException
    from app.host_manual_action_helper import _load_manual_action_payload

    with store() as db:
        first, second = [_job(db) for _ in range(2)]
        _event(db, first.id)
        assert pause_sibling(db, second)
        with pytest.raises(HTTPException) as denied:
            _load_manual_action_payload(
                db, crawl_job_id=second.id, crawl_job_repository=CrawlJobRepository()
            )
        assert denied.value.status_code == 409

    registry = SimpleNamespace(get=lambda path: SimpleNamespace(debug_port=9222))
    monkeypatch.setattr(
        "app.manual_actions.live_browser_registry.get_live_browser_registry", lambda: registry
    )
    profiles = []
    monkeypatch.setattr(
        "app.scraper.isolated_worker_pool.discover_reusable_worker_profiles",
        lambda *a, **kw: profiles,
    )
    with pytest.raises(CrawlControlError, match="No live verification browser"):
        validate_attachment({})
    profiles.append("live")
    monkeypatch.setattr(
        "app.scraper.browser_profile_recovery._probe_registry_session", lambda session: "unknown"
    )
    with pytest.raises(CrawlControlError, match="unreachable"):
        validate_attachment({})
    monkeypatch.setattr(
        "app.scraper.browser_profile_recovery._probe_registry_session", lambda session: "live"
    )
    validate_attachment({})


def test_control_tick_maintenance_and_isolation(store, monkeypatch, tmp_path):
    from app.workflows import nas_control

    monkeypatch.setenv("NAS_DISPATCH_DIR", str(tmp_path))
    gate = tmp_path / ".release-maintenance"
    gate.touch()
    assert nas_control.nas_control_flow.fn(session_factory=store) == {"status": "maintenance"}
    gate.unlink()
    assert nas_control.nas_control_flow.fn(session_factory=store)["recovery"] == "idle"

    def broken(*_):
        raise ValueError("a single source cannot recover")

    monkeypatch.setattr(nas_control, "recover_one", broken)
    assert nas_control.nas_control_flow.fn(session_factory=store) == {
        "delivery": "idle",
        "recovery": "error",
        "catch_up": "idle",
        "jobs": "disabled",
    }


def test_legacy_challenge_and_interrupted_resume_keep_cursor(store):
    from app.services.source_verification import retain_interrupted_resume
    from app.workflows.listing_checkpoint import load_resume_state

    with store() as db:
        owner = _job(db, status="manual_action_required")
        owner.updated_at = utc_now() - timedelta(days=5)
        repo = CrawlJobRepository()
        repo.append_event(
            db,
            crawl_job_id=owner.id,
            event_type="crawl.manual_action_required",
            payload={
                "source_site": "jobsdb",
                "manual_action": {
                    "classification": "waf_challenge",
                    "stage": "listing",
                    "resume_context": {"page": 6, "target_index": 0},
                },
            },
        )
        assert CrawlJobDispatchService().reconcile_stale_manual_action_jobs(db) == 0
        assert current_hold(db, "jobsdb").owner_job_id == owner.id
        start_recovery(db, owner, 1)
        owner.resume_context = {"manual_action_event_sequence": 1}
        owner.status = "dispatching"
        db.commit()
    with store() as db:
        assert retain_interrupted_resume(db, db.get(CrawlJob, owner.id))
    with store() as db:
        hold = current_hold(db, "jobsdb")
        assert hold.phase == "paused" and hold.event_sequence == 2
        cursor = load_resume_state(
            store, owner.id, {"manual_action_event_sequence": 2}, "jobsdb", "listing"
        )
        assert cursor["page"] == 6
        with pytest.raises(CrawlControlError):
            start_recovery(db, owner, 1)


def test_72_hours_keeps_frozen_detail_rows_and_excludes_local_failure(store):
    from app.models.crawl_job_listing import CrawlJobListing

    with store() as db:
        detail, other = _job(db), _job(db, "ctgoodjobs")
        detail.request_payload = {"crawl_phase": "detail", "detail_limit": 5}
        listing_id = uuid4()
        db.add(
            CrawlJobListing(
                id=listing_id,
                crawl_job_id=uuid4(),
                source_site="jobsdb",
                source_job_id="sample",
                source_url="https://example.org/jobs/sample",
                listing_payload={},
                detail_status="running",
                last_detail_crawl_job_id=detail.id,
            )
        )
        _event(db, detail.id)
        _event(db, other.id, {"stage": "browser_session", "action_type": "human_verification"})
        assert current_hold(db, "ctgoodjobs") is None
        detail.updated_at = utc_now() - timedelta(hours=72)
        other.updated_at = detail.updated_at
        db.commit()
    with store() as db:
        assert CrawlJobDispatchService().reconcile_stale_manual_action_jobs(db) == 1
        assert db.get(CrawlJob, other.id).status == "failed"
        original = db.get(CrawlJob, detail.id)
        assert original.request_payload["detail_limit"] == 5
        assert original.status == "manual_action_required"
        row = db.get(CrawlJobListing, listing_id)
        assert row.detail_status == "running" and row.last_detail_crawl_job_id == original.id
        start_recovery(db, original, 1)
        db.commit()


def test_offertoday_record_audit_and_preflight_have_different_effects(store):
    from scripts.offertoday_standalone_crawl import _build_result_manual_action_payload

    with store() as db:
        audit = _job(db, "offertoday")
        verification = _job(db, "offertoday")
        action = _build_result_manual_action_payload(
            crawl_phase="detail", classification="identity_conflict", evidence={}, request_payload={},
        )
        assert action["action_type"] == "identity_audit"
        _event(db, audit.id, action)
        require_open_source(db, "offertoday")
        assert current_hold(db, "offertoday") is None

        legacy = {
            "stage": "browser_session", "classification": "waf_challenge",
            "action_type": "session_recovery", "evidence": {"reason": "session_preflight"},
        }
        _event(db, verification.id, legacy)
        assert current_hold(db, "offertoday").owner_job_id == verification.id
        require_open_source(db, "jobsdb")


def test_jobstreet_and_jobsdb_keep_profiles_holds_and_schedule_debt_separate(store):
    from app.scraper.manual_action import derive_source_browser_profile_path

    profiles = {source: derive_source_browser_profile_path(source, "/profiles/jobsdb")
                for source in ("jobstreet_sg", "jobsdb")}
    assert len(set(profiles.values())) == 2
    with store() as db:
        hk = _job(db)
        sg = _job(db, "jobstreet_sg")
        sg_rule = _rule(db, "listing")
        sg_rule.source_site = "jobstreet_sg"
        db.commit()
        _event(db, hk.id)
        require_open_source(db, "jobstreet_sg")
        assert current_hold(db, "jobstreet_sg") is None
        _event(db, sg.id)
        for days in (3, 2, 1):
            with pytest.raises(TickSkipped, match="source_verification_pending"):
                admit_tick(db, sg_rule, triggered_at=utc_now()-timedelta(days=days), catch_up=False)
        assert db.scalar(select(func.count()).select_from(DeferredSchedule)) == 1
        assert db.scalar(select(DeferredSchedule)).source_site == "jobstreet_sg"
        assert current_hold(db, "jobstreet_sg").owner_job_id == sg.id
        assert current_hold(db, "jobsdb").owner_job_id == hk.id
