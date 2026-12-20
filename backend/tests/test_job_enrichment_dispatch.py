"""Actual PostgreSQL Job enrichment phases and cancellation Session ownership."""

import asyncio
import hashlib
import os
from threading import Event, get_ident

from fastapi import FastAPI
import httpx
import pytest
from sqlalchemy import create_engine, event, inspect, text
from sqlalchemy.engine import make_url
from sqlalchemy.orm import Session, sessionmaker

from app.ai.job_insight_extractor import CapturedJobInsight
from app.database import Base
from app.job_intelligence.source_attributes import SourceJobAttributeEvidence, SourceJobAttributes
from app.models import Company, Job
from app.models.current_taxonomy import CurrentJobSkillAssignment, CurrentTaxonomyNodeRecord
from app.models.manual_job import ManualJobEvidence
from app.models.related_jobs_snapshot import JobRelatedJobsSnapshot
from app.search.meilisearch_service import BatchedMeilisearchSyncBuffer
from app.services import ai_enrichment_service as service_module
from app.services.ai_enrichment_service import AIEnrichmentService
from app.services.enrichment_run_service import EnrichmentRunService

pytestmark = pytest.mark.integration


ORIGINS = ["manual", "jobsdb", "ctgoodjobs", "offertoday"]


def snapshot(engine):
    with engine.connect() as db:
        return {
            table: hashlib.sha256("\n".join(sorted(db.execute(text(
                f'SELECT row_to_json(t)::text FROM "{table}" t'
            )).scalars())).encode()).hexdigest()
            for table in inspect(engine).get_table_names()
        }


class Extractor:
    def __init__(self, *, invalid=False):
        self.calls = []
        self.invalid = invalid

    async def extract_with_runtime(self, **inputs):
        self.calls.append((get_ident(), inputs))
        await asyncio.sleep(0)
        insight = {
            "summary": "Published Python summary 中文",
            "experience": {
                "experience_level": "mid_level", "experience_min_years": 2,
                "experience_max_years": None, "summary": "Two years", "evidence": ["2+ years"],
            },
            "skills": [{"name": "Python", "disposition": "match_existing",
                        "existing_skill": "backend.python", "evidence": "Python required"}],
            "confidence": 0.95, "related_jobs": [],
        }
        if self.invalid:
            insight.pop("summary")
        return CapturedJobInsight(insight, {"active_provider": "owned", "active_model": "dispatch"})


@pytest.fixture
def database(monkeypatch):
    database_url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not database_url:
        pytest.skip("JOB_INTELLIGENCE_TEST_DATABASE_URL is not configured")
    if not (make_url(database_url).database or "").endswith("_test"):
        pytest.fail("Job enrichment dispatch requires a dedicated *_test database")
    engine = create_engine(database_url)
    assert not inspect(engine).get_table_names(), "Requires an empty owned schema"
    with engine.begin() as db:
        db.execute(text("CREATE EXTENSION IF NOT EXISTS vector"))
        db.execute(text("CREATE EXTENSION IF NOT EXISTS pg_trgm"))
    Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine)
    identities = {}
    with factory() as db:
        company = Company(company_id="dispatch-company", source_site="manual",
                          source_company_id="dispatch-company", name="Dispatch Company")
        db.add(company)
        db.flush()
        db.add(CurrentTaxonomyNodeRecord(taxonomy="skill", code="backend.python", level="skill",
                                        labels={"en": "Python"}, sort_order=0,
                                        is_assignable=True, is_active=True))
        for origin in ORIGINS:
            job = Job(job_id=f"dispatch-{origin}", source_site=origin,
                      source_job_id=f"dispatch-{origin}", title="Backend Engineer",
                      description="Python required. 2+ years 中文", company_id=company.id,
                      ai_summary="Prior intelligence")
            db.add(job)
            db.flush()
            identities[origin] = job.id
            if origin == "manual":
                db.add(ManualJobEvidence(job_id=job.id, evidence_hash="a" * 64,
                                        operator_authored_fields=["title", "description"]))
            else:
                SourceJobAttributes(db).project(job.id, SourceJobAttributeEvidence(source_site=origin,
                                                classification_paths=(), employment_labels=()))
        db.commit()
    monkeypatch.setattr(service_module, "SessionLocal", factory)
    try:
        yield engine, factory, identities
    finally:
        Base.metadata.drop_all(engine)
        engine.dispose()


def make_service(*, invalid=False):
    service = AIEnrichmentService()
    service.insight_extractor = Extractor(invalid=invalid)
    return service


def assert_published(factory, identity):
    with factory() as db:
        job = db.get(Job, identity)
        assert job.ai_summary == "Published Python summary 中文"
        assert job.experience_min_years == 2
        assert db.get(CurrentJobSkillAssignment, (identity, "backend.python")) is not None
        saved = db.query(JobRelatedJobsSnapshot).filter_by(source_job_id=identity).one()
        assert saved.model_provenance == {"provider": "owned", "name": "dispatch"}


def test_guarded_claim_and_finish_avoid_loading_large_job_list(database):
    engine, factory, identities = database
    with factory() as db:
        owner = EnrichmentRunService(db)
        key = owner.create_post_scrape_run([str(i) for i in identities.values()]).id
        db.commit()
        _, context = owner._prepare_execution(key, claim=True)
        (first, a), (second, b) = context[0][:2]
        assert owner._update_item_started(key, first, "bad claim", expected_job_id=b) is None
        claimed = owner._update_item_started(key, first, "first", expected_job_id=a)
        assert claimed["pending_items"] == 3
        sql = []

        def record(_conn, _cursor, statement, _params, _ctx, _many):
            sql.append(statement.lower())

        event.listen(engine, "before_cursor_execute", record)
        try:
            claimed = owner._update_item_started(key, second, "second", expected_job_id=b)
            assert claimed["pending_items"] == 2 and claimed["in_progress_items"] == 2
            assert len(sql) == 2 and all("job_ids" not in query for query in sql)
            sql.clear()
            finished = owner._update_item_finished(
                key, second, {"status": "success"}, expected_job_id=b, defer_meilisearch_sync=True,
            )
            assert finished["current_job_title"] == "Backend Engineer"
            assert finished["completed_items"] == 1 and finished["in_progress_items"] == 1
            assert len(sql) == 3 and all("job_ids" not in query for query in sql)
        finally:
            event.remove(engine, "before_cursor_execute", record)
        assert owner._update_item_started(key, second, "duplicate") is None
        assert owner.get_run(key).pending_items == 2


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "fault", ["worker_lost", "item_closed", "job_changed", "write_error", "serialization", "stop"],
)
async def test_run_publication_and_progress_are_indivisible(database, monkeypatch, fault):
    engine, factory, identities = database
    identity = identities["manual"]
    service = make_service()
    indexed = []

    def sync(_db, ids):
        with factory() as reader:
            item = EnrichmentRunService(reader).list_run_items(key)[0]
            indexed.append((list(ids), item.status, reader.get(Job, identity).ai_summary))

    buffer = BatchedMeilisearchSyncBuffer(batch_size=1, manages_own_session=True, sync_fn=sync)
    monkeypatch.setattr(EnrichmentRunService, "_resolve_run_concurrency", lambda self: 1)
    with factory() as db:
        owner = EnrichmentRunService(db)
        key = owner.create_manual_job_run(str(identity)).id
        db.commit()

        def close_during_inference():
            with factory() as session:
                control = EnrichmentRunService(session)
                item = control.list_run_items(key)[0]
                assert item.status == "running"
                if fault == "worker_lost":
                    control.mark_run_failed(key, "worker lost")
                elif fault == "job_changed":
                    item.job_id = identities["jobsdb"]
                elif fault == "stop":
                    control.request_stop(key)
                else:
                    control._update_item_finished(key, item.id, {"status": "error"})
                session.commit()

        extract = service.insight_extractor.extract_with_runtime

        async def delayed(**inputs):
            response = await extract(**inputs)
            if fault in {"worker_lost", "item_closed", "job_changed", "stop"}:
                await asyncio.to_thread(close_during_inference)
            return response

        service.insight_extractor.extract_with_runtime = delayed
        hits = []

        def inject(conn, _cursor, statement, _params, _ctx, _many):
            if (fault in {"write_error", "serialization"} and not hits
                    and statement.lower().startswith("update enrichment_run_items")
                    and "completed_at" in statement.lower()):
                hits.append(statement)
                code = "40001" if fault == "serialization" else "23514"
                conn.exec_driver_sql(f"DO $$ BEGIN RAISE EXCEPTION 'interrupt' USING ERRCODE = '{code}'; END $$")

        event.listen(engine, "before_cursor_execute", inject)
        try:
            result = await owner.execute_run(key, service, meilisearch_sync_buffer=buffer)
        finally:
            event.remove(engine, "before_cursor_execute", inject)
        assert len(service.insight_extractor.calls) == 1
        assert len(hits) == int(fault in {"write_error", "serialization"})
        item = owner.list_run_items(key)[0]
        if fault in {"serialization", "stop"}:
            assert_published(factory, identity)
            assert item.status == "completed" and result.completed_items == 1
            assert indexed == [([identity], "completed", "Published Python summary 中文")]
        else:
            assert item.status == "failed" and result.completed_items == 0
            if fault == "write_error":
                assert item.error_code == "worker_interrupted"
            assert db.get(Job, identity).ai_summary == "Prior intelligence"
            assert db.get(Job, identity).ai_enriched_at is None
            assert db.get(ManualJobEvidence, identity).enriched_evidence_hash is None
            assert db.get(CurrentJobSkillAssignment, (identity, "backend.python")) is None
            assert db.query(JobRelatedJobsSnapshot).filter_by(source_job_id=identity).count() == 0
            assert indexed == []


@pytest.mark.asyncio
@pytest.mark.parametrize("origin", ORIGINS)
@pytest.mark.parametrize("phase", ["capture", "publication"])
async def test_held_actual_job_lock_keeps_generation_loop_available(database, origin, phase):
    engine, factory, identities = database
    service = make_service()
    entered, release, expired = Event(), Event(), Event()
    locks, threads = [], []
    loop_thread = get_ident()

    def hold(_connection, _cursor, statement, _params, _context, _many):
        if "for update of jobs" in statement.lower():
            locks.append(statement)
            if len(locks) == (1 if phase == "capture" else 2):
                threads.append(get_ident())
                entered.set()
                if not release.wait(5.0):
                    expired.set()

    app = FastAPI()

    @app.get("/ping")
    async def ping():
        return {"thread": get_ident()}

    event.listen(engine, "before_cursor_execute", hold)
    pending = asyncio.create_task(service.enrich_job_id(identities[origin]))
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://owned") as client:
        try:
            assert await asyncio.to_thread(entered.wait, 5.0)
            assert (await client.get("/ping")).json() == {"thread": loop_thread}
            assert not expired.is_set(), "Job enrichment SQL blocked its async loop until hold expiry"
            assert threads == [threads[0]] and threads[0] != loop_thread
            assert not pending.done()
            assert len(service.insight_extractor.calls) == (0 if phase == "capture" else 1)
        finally:
            release.set()
            result = await pending
            event.remove(engine, "before_cursor_execute", hold)
    assert result["status"] == "success"
    assert len(locks) == 2
    assert [thread for thread, _inputs in service.insight_extractor.calls] == [loop_thread]
    assert_published(factory, identities[origin])


@pytest.mark.asyncio
@pytest.mark.parametrize("phase", ["load", "capture", "publication", "commit", "rollback", "close"])
async def test_owned_phases_drain_repeated_cancellation_before_close(database, monkeypatch, phase):
    engine, factory, identities = database
    entered, release, expired = Event(), Event(), Event()
    order, threads = [], []
    state = {"locks": 0, "held": False}
    service = make_service(invalid=phase == "rollback")
    before = snapshot(engine)
    loop_thread = get_ident()

    def hold():
        state["held"] = True
        threads.append(get_ident())
        entered.set()
        if not release.wait(2):
            expired.set()
        order.append("phase-finished")

    class OwnedSession(Session):
        def commit(self):
            if phase == "commit":
                hold()
            return super().commit()

        def rollback(self):
            if phase == "rollback" and service.insight_extractor.calls and not state["held"]:
                hold()
            order.append("rollback")
            return super().rollback()

        def close(self):
            if phase == "close":
                hold()
            order.append("close")
            return super().close()

    owned_factory = sessionmaker(bind=engine, class_=OwnedSession)
    monkeypatch.setattr(service_module, "SessionLocal", owned_factory)

    def hold_sql(_connection, _cursor, statement, _params, _context, _many):
        if "for update of jobs" in statement.lower():
            state["locks"] += 1
            if phase == "capture" and state["locks"] == 1 or phase == "publication" and state["locks"] == 2:
                hold()
        elif phase == "load" and not state["held"] and "from jobs" in statement.lower():
            hold()

    event.listen(engine, "before_cursor_execute", hold_sql)
    published = []
    buffer = BatchedMeilisearchSyncBuffer(
        batch_size=1, manages_own_session=True,
        sync_fn=lambda _db, ids: published.append((list(ids), engine.pool.checkedout())),
    )
    pending = asyncio.create_task(service.enrich_job_id(
        identities["manual"], meilisearch_sync_buffer=buffer,
    ))
    try:
        assert await asyncio.to_thread(entered.wait, 3)
        assert not expired.is_set() and threads == [threads[0]] and threads[0] != loop_thread
        pending.cancel()
        await asyncio.sleep(0.02)
        pending.cancel()
        await asyncio.sleep(0.02)
        assert not pending.done(), "Cancellation abandoned the active Job database phase"
        assert "close" not in order
    finally:
        release.set()
        try:
            await pending
        except asyncio.CancelledError:
            pass
        event.remove(engine, "before_cursor_execute", hold_sql)
    assert pending.cancelled()
    assert order.index("phase-finished") < order.index("close")
    assert order.count("close") == 1
    assert len(service.insight_extractor.calls) == (0 if phase in {"load", "capture"} else 1)
    if phase in {"publication", "commit", "close"}:
        assert_published(factory, identities["manual"])
        assert published == [([identities["manual"]], 0)]
    else:
        assert snapshot(engine) == before
        assert published == []


@pytest.mark.asyncio
async def test_missing_id_and_batch_progress_keep_existing_shapes(database):
    _engine, factory, identities = database
    from uuid import uuid4

    missing = uuid4()
    service = make_service()
    assert await service.enrich_job_id(missing) == {
        "job_id": str(missing), "status": "error", "error": "job not found",
    }
    progress = []
    result = await service.enrich_batch([missing, identities["manual"]], lambda *values: progress.append(values))
    assert result["total"] == 2 and result["success"] == 1 and result["failed"] == 0
    assert len(result["jobs"]) == 1 and progress == [(1, 2), (2, 2)]
    assert_published(factory, identities["manual"])


@pytest.mark.asyncio
async def test_expired_borrowed_job_identity_and_all_sql_stay_off_loop(database):
    engine, factory, identities = database
    service = make_service()
    loop_thread = get_ident()
    sql_threads = []
    with factory() as db:
        job = db.get(Job, identities["manual"])
        db.expire_all()

        def record(_connection, _cursor, _statement, _params, _context, _many):
            sql_threads.append(get_ident())
            assert get_ident() != loop_thread, "An expired ORM field or SQL escaped the worker phase"

        event.listen(engine, "before_cursor_execute", record)
        try:
            result = await service.enrich_job(job, db)
        finally:
            event.remove(engine, "before_cursor_execute", record)
    assert result["status"] == "success" and sql_threads
    assert service.insight_extractor.calls[0][0] == loop_thread
    assert_published(factory, identities["manual"])


@pytest.mark.asyncio
async def test_cancelled_provider_rolls_back_borrowed_session_without_publishing(database):
    engine, factory, identities = database
    before = snapshot(engine)
    entered, release = asyncio.Event(), asyncio.Event()
    service = make_service()
    original = service.insight_extractor.extract_with_runtime

    async def waiting(**inputs):
        entered.set()
        await release.wait()
        return await original(**inputs)

    service.insight_extractor.extract_with_runtime = waiting
    with factory() as db:
        pending = asyncio.create_task(service.enrich_job(db.get(Job, identities["manual"]), db))
        try:
            await asyncio.wait_for(entered.wait(), 2)
            pending.cancel()
            with pytest.raises(asyncio.CancelledError):
                await pending
            assert not db.in_transaction()
            assert not service.insight_extractor.calls
        finally:
            release.set()
            if not pending.done():
                pending.cancel()
                try:
                    await pending
                except asyncio.CancelledError:
                    pass
    assert snapshot(engine) == before


@pytest.mark.asyncio
async def test_cancelled_expired_identity_rolls_back_borrowed_session(database):
    engine, factory, identities = database
    before = snapshot(engine)
    service = make_service()
    entered, release = Event(), Event()
    threads = []
    loop_thread = get_ident()
    with factory() as db:
        job = db.get(Job, identities["manual"])
        db.expire_all()

        def hold(_connection, _cursor, statement, _params, _context, _many):
            if not entered.is_set() and "from jobs" in statement.lower():
                threads.append(get_ident())
                entered.set()
                assert release.wait(2)

        event.listen(engine, "before_cursor_execute", hold)
        pending = asyncio.create_task(service.enrich_job(job, db))
        try:
            assert await asyncio.to_thread(entered.wait, 1)
            assert threads[0] != loop_thread
            pending.cancel()
            await asyncio.sleep(0.02)
            pending.cancel()
            await asyncio.sleep(0.02)
            assert not pending.done()
        finally:
            release.set()
            try:
                await pending
            except asyncio.CancelledError:
                pass
            event.remove(engine, "before_cursor_execute", hold)
        assert pending.cancelled() and not db.in_transaction()
        assert not service.insight_extractor.calls
    assert snapshot(engine) == before


@pytest.mark.asyncio
async def test_legacy_unenriched_selection_preserves_projection_predicate(database):
    engine, factory, identities = database
    service = make_service()
    loop_thread = get_ident()
    sql_threads = []

    def record(_connection, _cursor, _statement, _params, _context, _many):
        sql_threads.append(get_ident())
        assert get_ident() != loop_thread

    event.listen(engine, "before_cursor_execute", record)
    try:
        result = await service.enrich_unenriched(limit=100)
    finally:
        event.remove(engine, "before_cursor_execute", record)
    assert result["total"] == 3 and result["success"] == 3 and result["failed"] == 0
    assert {row["job_id"] for row in result["jobs"]} == {str(identities[origin]) for origin in ORIGINS[1:]}
    assert sql_threads and len(service.insight_extractor.calls) == 3
    for identity in [identities[origin] for origin in ORIGINS[1:]]:
        assert_published(factory, identity)
    with factory() as db:
        assert db.get(Job, identities["manual"]).ai_summary == "Prior intelligence"
