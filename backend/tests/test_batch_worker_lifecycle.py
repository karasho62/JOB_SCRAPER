"""Provider round trips must not pin a database worker or accept obsolete output."""

import asyncio
from datetime import datetime, timedelta
import os
from threading import get_ident
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, event, inspect
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker

from app.database import Base
from app.models import Company, Job
from app.models.canonical_employer import CanonicalEmployer
from app.models.company_enrichment_run import CompanyEnrichmentRun, CompanyEnrichmentRunItem
from app.models.enrichment_run import EnrichmentRun, EnrichmentRunItem
from app.models.manual_job import ManualJobEvidence
from app.workflows import enrichment_flows as flows
from tests.db_test_helpers import bootstrap_database
from tests.test_audit_fix_1c_ai_linkedin_leads import _valid_job_insight_payload

pytestmark = pytest.mark.integration


@pytest.fixture()
def factory(request):
    url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not url:
        pytest.skip("Requires a dedicated PostgreSQL database")
    if not (make_url(url).database or "").endswith("_test"):
        pytest.fail("Batch lifecycle tests require a dedicated *_test database")
    engine = create_engine(url, pool_size=getattr(request, "param", 1), max_overflow=0, pool_timeout=1)
    bootstrap_database(db_engine=engine)
    try:
        yield sessionmaker(engine, autoflush=False)
    finally:
        Base.metadata.drop_all(engine)
        engine.dispose()


@pytest.fixture()
def synced(monkeypatch):
    calls = []
    monkeypatch.setattr(
        flows, "sync_meilisearch_task",
        lambda ids, **kwargs: calls.extend(ids) or {"synced_count": len(ids)},
    )
    monkeypatch.setattr(
        "app.services.ai_enrichment_service.sync_job_id_best_effort",
        lambda *args: pytest.fail("The poller owns search sync after a successful commit"),
    )
    return calls


def _jobs(factory, count=1):
    key = str(uuid4())
    with factory.begin() as db:
        company = Company(company_id=f"manual:{key}", source_site="manual", source_company_id=key, name="Batch team")
        db.add(company)
        db.flush()
        ids = []
        for i in range(count):
            source_id = f"{key}-{i}"
            job = Job(
                job_id=f"manual:{source_id}", source_site="manual", source_job_id=source_id, company_id=company.id,
                title="Backend Engineer", description="Build Python services. 5+ years Python.",
            )
            db.add(job)
            db.flush()
            db.add(ManualJobEvidence(job_id=job.id, evidence_hash="1" * 64, operator_authored_fields=[]))
            ids.append(job.id)
        run = EnrichmentRun(
            id=key, source_type="manual_pending", status="pending", execution_mode="batch",
            job_ids=list(map(str, ids)), total_items=count, pending_items=count, run_snapshot={"origin": "test"},
        )
        db.add(run)
        db.flush()
        for index, job_id in enumerate(ids):
            db.add(EnrichmentRunItem(run_id=key, job_id=job_id, position=index, status="pending"))
    return key, ids


class Adapter:
    provider_name = "test"

    def __init__(self, factory):
        self.pool = factory.kw["bind"].pool
        self.submissions = {}

    async def submit_batch(self, items, *, display_name, **_kwargs):
        assert self.pool.checkedout() == 0
        assert display_name not in self.submissions
        self.submissions[display_name] = items
        return {"batch_id": display_name}

    async def poll_batch(self, identifier):
        assert self.pool.checkedout() == 0
        return {"status": "completed", "provider_batch_id": identifier}

    async def fetch_results(self, identifier, **_kwargs):
        assert self.pool.checkedout() == 0
        return [
            {"custom_id": item.custom_id, "parsed_output": _valid_job_insight_payload("Provider result")}
            for item in self.submissions[identifier]
        ]


async def _submit(factory, key, adapter):
    return await flows.submit_job_batch_enrichment_task.fn(key, session_factory=factory, batch_adapter=adapter)


async def _poll(factory, adapter):
    return await flows.poll_batch_enrichment_runs_flow.fn(session_factory=factory, batch_adapter=adapter)


@pytest.mark.asyncio
async def test_changed_evidence_is_not_overwritten_and_no_provider_wait_holds_a_connection(factory, synced):
    key, ids = _jobs(factory, 2)
    adapter = Adapter(factory)
    loop_thread = get_ident()
    blocked = []

    def track_db(*_args):
        if get_ident() == loop_thread:
            blocked.append(True)

    def edit():
        with factory.begin() as db:
            run = db.get(EnrichmentRun, key)
            assert "run_snapshot" in inspect(run).unloaded
            assert run.run_snapshot["origin"] == "test"
            assert run.run_snapshot["batch_input_fingerprints"][str(ids[0])] == "1" * 64
            db.get(ManualJobEvidence, ids[0]).evidence_hash = "2" * 64
            job = db.get(Job, ids[0])
            job.description = "New position details."
            job.ai_summary = "Updated while waiting"

    engine = factory.kw["bind"]
    event.listen(engine, "before_cursor_execute", track_db)
    try:
        assert (await _submit(factory, key, adapter))["submitted_items"] == 2
        await asyncio.to_thread(edit)
        result = await _poll(factory, adapter)
    finally:
        event.remove(engine, "before_cursor_execute", track_db)
    assert blocked == []
    assert result["settled_runs"] == [key]
    assert synced == [str(ids[1])]
    with factory() as db:
        assert db.get(Job, ids[0]).ai_summary == "Updated while waiting"
        assert db.get(Job, ids[1]).ai_summary == "Provider result"
        items = db.query(EnrichmentRunItem).order_by(EnrichmentRunItem.position).all()
        assert [row.status for row in items] == ["failed", "completed"]
        assert "evidence changed" in items[0].error_message


@pytest.mark.asyncio
@pytest.mark.parametrize("factory", [1, 2], indirect=True)
async def test_concurrent_pollers_publish_once_and_ignore_duplicate_entries(factory, synced):
    key, ids = _jobs(factory)
    barrier = asyncio.Barrier(2)

    class ConcurrentAdapter(Adapter):
        async def poll_batch(self, identifier):
            # The other poller can still be loading its adapter on this pool.
            return {"status": "completed", "provider_batch_id": identifier}

        async def fetch_results(self, identifier, **kwargs):
            await asyncio.wait_for(barrier.wait(), timeout=5)
            return 2 * (await super().fetch_results(identifier, **kwargs))

    adapter = ConcurrentAdapter(factory)
    await _submit(factory, key, adapter)
    polls = await asyncio.gather(_poll(factory, adapter), _poll(factory, adapter))
    assert sum((p["settled_runs"] for p in polls), []) == [key]
    assert synced == [str(ids[0])]
    with factory() as db:
        assert db.get(EnrichmentRun, key).completed_items == 1


@pytest.mark.asyncio
async def test_poll_discards_output_if_owner_changed_during_provider_request(factory, synced):
    key, ids = _jobs(factory)

    class ReplacedAdapter(Adapter):
        async def poll_batch(self, identifier):
            with factory.begin() as db:
                db.get(EnrichmentRun, key).provider_batch_id = "replacement"
            return await super().poll_batch(identifier)

    adapter = ReplacedAdapter(factory)
    await _submit(factory, key, adapter)
    assert (await _poll(factory, adapter))["settled_runs"] == []
    with factory() as db:
        assert db.get(EnrichmentRun, key).status == "running"
        assert db.query(EnrichmentRunItem).one().status == "pending"
        assert db.get(Job, ids[0]).ai_summary is None
    assert synced == []


@pytest.mark.asyncio
async def test_cancellation_drains_inflight_submission_and_retry_does_not_resubmit(factory):
    key, _ = _jobs(factory)
    entered = asyncio.Event()
    release = asyncio.Event()

    class SlowAdapter(Adapter):
        async def submit_batch(self, *args, **kwargs):
            result = await super().submit_batch(*args, **kwargs)
            entered.set()
            await release.wait()
            return result

    adapter = SlowAdapter(factory)
    owner = asyncio.create_task(_submit(factory, key, adapter))
    await asyncio.wait_for(entered.wait(), timeout=5)
    owner.cancel()
    await asyncio.sleep(0)
    owner.cancel()
    release.set()
    with pytest.raises(asyncio.CancelledError):
        await owner
    again = await _submit(factory, key, adapter)
    assert again["provider_batch_id"] == f"job-enrichment-{key}"
    assert len(adapter.submissions) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("factory", [2], indirect=True)
@pytest.mark.parametrize("phase", ["preparing", "submitting", "rejected", "cancelled", "reassigned", "new_claim"])
async def test_stop_during_submission_keeps_receipt_without_reopening_run(factory, monkeypatch, phase):
    key, _ = _jobs(factory, 2)
    with factory.begin() as db:
        db.get(EnrichmentRun, key).prefect_flow_run_id = "original"

    def stop():
        with factory() as db:
            service = flows.EnrichmentRunService(db)
            monkeypatch.setattr(service, "_is_prefect_flow_terminal", lambda _flow_id: False)
            assert service.request_stop(key).status == "stopping"
            db.commit()

    if phase == "preparing":
        prepare = flows.prepare_job_request

        def during_preparation(*args, **kwargs):
            result = prepare(*args, **kwargs)
            stop()
            return result

        monkeypatch.setattr(flows, "prepare_job_request", during_preparation)

    class StoppedAdapter(Adapter):
        async def submit_batch(self, *args, **kwargs):
            assert phase != "preparing"
            response = await super().submit_batch(*args, **kwargs)
            if phase in ("submitting", "rejected"):
                stop()
                if phase == "rejected":
                    raise RuntimeError("provider rejected")
            else:
                with factory.begin() as db:
                    run = db.get(EnrichmentRun, key)
                    if phase == "cancelled":
                        flows.EnrichmentRunService(db).cancel_run(key, "Stopped while submitting")
                    elif phase == "reassigned":
                        run.prefect_flow_run_id = "replacement"
                    elif phase == "new_claim":
                        run.started_at += timedelta(seconds=1)
            return response

    adapter = StoppedAdapter(factory)
    result = await _submit(factory, key, adapter)
    assert len(adapter.submissions) == int(phase != "preparing")
    with factory() as db:
        run = db.get(EnrichmentRun, key)
        replaced = phase in ("reassigned", "new_claim")
        assert result["status"] == run.status == ("running" if replaced else "cancelled")
        assert run.cancelled_items == (0 if replaced else 2)
        assert run.provider_batch_id == (
            f"job-enrichment-{key}" if phase in ("submitting", "cancelled") else None
        )
        assert db.query(EnrichmentRunItem).filter_by(run_id=key, status="cancelled").count() == run.cancelled_items
    assert (await _poll(factory, adapter))["checked"] == 0
    assert (await _submit(factory, key, adapter))["status"] == result["status"]
    assert len(adapter.submissions) == int(phase != "preparing")


@pytest.mark.asyncio
async def test_missing_identifier_fails_run_and_remote_stop_cannot_be_undone(factory):
    class EmptyAdapter(Adapter):
        def submit_batch(self, *args, **kwargs):
            assert get_ident() != loop_thread
            return {"provider_batch_id": "  "}

    loop_thread = get_ident()
    key, _ = _jobs(factory)
    with pytest.raises(ValueError, match="invalid batch identifier"):
        await _submit(factory, key, EmptyAdapter(factory))
    with factory() as db:
        assert db.get(EnrichmentRun, key).status == "failed"
        assert db.query(EnrichmentRunItem).one().status == "failed"

    key, _ = _jobs(factory)

    class StoppedAdapter(Adapter):
        async def submit_batch(self, *args, **kwargs):
            with factory.begin() as db:
                db.get(EnrichmentRun, key).status = "cancelled"
            return await super().submit_batch(*args, **kwargs)

    assert (await _submit(factory, key, StoppedAdapter(factory)))["status"] == "cancelled"
    with factory() as db:
        assert db.get(EnrichmentRun, key).status == "cancelled"


@pytest.mark.asyncio
async def test_failure_after_commit_syncs_only_completed_work_and_next_poll_resumes(factory, synced, monkeypatch):
    key, ids = _jobs(factory, 3)
    adapter = Adapter(factory)
    await _submit(factory, key, adapter)
    monkeypatch.setattr(flows, "_BATCH_COMMIT_SIZE", 1)
    publish = flows.publish_job_batch_entry
    seen = []

    def fail_once(**kwargs):
        seen.append(kwargs["job_id"])
        if len(seen) == 2:
            raise RuntimeError("publication interrupted")
        return publish(**kwargs)

    monkeypatch.setattr(flows, "publish_job_batch_entry", fail_once)
    with pytest.raises(RuntimeError, match="publication interrupted"):
        await _poll(factory, adapter)
    assert synced == [str(ids[0])]
    assert (await _poll(factory, adapter))["settled_runs"] == [key]
    assert seen == [ids[0], ids[1], ids[1], ids[2]]
    assert synced == list(map(str, ids))


@pytest.mark.asyncio
async def test_other_runs_finish_and_sync_when_an_independent_provider_call_fails(factory, synced):
    first, _ = _jobs(factory)
    second, ids = _jobs(factory)

    class PartialAdapter(Adapter):
        async def poll_batch(self, identifier):
            if identifier.endswith(first):
                raise RuntimeError("remote temporarily unavailable")
            return await super().poll_batch(identifier)

    adapter = PartialAdapter(factory)
    for key in (first, second):
        await _submit(factory, key, adapter)
    with pytest.raises(RuntimeError, match="remote temporarily unavailable"):
        await _poll(factory, adapter)
    assert synced == [str(ids[0])]
    with factory() as db:
        assert db.get(EnrichmentRun, first).status == "running"
        assert db.get(EnrichmentRun, second).status == "completed"


@pytest.mark.asyncio
async def test_company_submit_groups_recent_evidence_by_frozen_employer_in_bounded_queries(factory):
    key = str(uuid4())
    count = 20
    with factory.begin() as db:
        db.add(CompanyEnrichmentRun(
            id=key, status="pending", total_items=count, pending_items=count,
            requested_limit=count, execution_mode="batch",
        ))
        db.flush()
        targets = []
        for index in range(count):
            employer_id = None
            if index % 2 == 0:
                employer = CanonicalEmployer(canonical_name=f"Example {index}", normalized_key=f"example{index}")
                db.add(employer)
                db.flush()
                employer_id = employer.id
            sources = []
            for sibling in range(2 if employer_id else 1):
                sid = f"batch-{index}-{sibling}"
                source = Company(
                    company_id=f"jobsdb:{sid}", source_site="jobsdb", source_company_id=sid,
                    name=f"Team {index}/{sibling}", canonical_employer_id=employer_id,
                )
                sources.append(source)
                db.add(source)
            db.flush()
            targets.append(str(employer_id or sources[0].id))
            db.add(CompanyEnrichmentRunItem(
                run_id=key, company_id=sources[0].id, canonical_employer_id=employer_id, position=index,
            ))
            for offset in range(8):
                sid = f"{index}-{offset}"
                db.add(Job(
                    job_id=f"jobsdb:{sid}", source_site="jobsdb", source_job_id=sid,
                    company_id=sources[offset % len(sources)].id, title=f"Role {index}/{offset}",
                    posted_date=datetime(2026, 1, 1) + timedelta(days=offset), is_deleted=offset == 7,
                    description="Evidence " * 100,
                ))

    statements = []
    engine = factory.kw["bind"]
    adapter = Adapter(factory)

    def capture(_conn, _cursor, query, *_args):
        if query.lstrip().upper().startswith("SELECT"):
            statements.append(query)

    event.listen(engine, "before_cursor_execute", capture)
    try:
        result = await flows.canonical_employer_enrichment_flow.fn(
            key, execution_mode="batch", session_factory=factory, batch_adapter=adapter,
        )
    finally:
        event.remove(engine, "before_cursor_execute", capture)
    assert result["submitted_items"] == count
    assert len(statements) <= 12
    submitted = adapter.submissions[result["provider_batch_id"]]
    assert [item.custom_id for item in submitted] == targets
    for index, item in enumerate(submitted):
        assert f"Team {index}/0" in item.user_prompt
        assert (f"Team {index}/1" in item.user_prompt) == (index % 2 == 0)
        titles = [s.split(" |")[0] for s in item.user_prompt.splitlines() if s.startswith("- ")]
        assert titles == [f"- Role {index}/{i}" for i in range(6, 1, -1)]
        assert ("Evidence " * 40) not in item.user_prompt


@pytest.mark.asyncio
async def test_related_job_validation_uses_submitted_ids_and_does_not_rerank_on_publish(factory, synced, monkeypatch):
    key, ids = _jobs(factory, 3)
    calls = []

    def candidates(_service, job_id, **_kwargs):
        calls.append(job_id)
        return [{"id": str(ids[2]), "title": "Frozen candidate"}] if job_id != ids[2] else []

    monkeypatch.setattr(
        "app.services.ai_enrichment_service.JobRecommendationService.recommend_for_job", candidates,
    )

    class Selections(Adapter):
        async def fetch_results(self, identifier, **kwargs):
            rows = await super().fetch_results(identifier, **kwargs)
            for idx, target in enumerate((ids[2], ids[0])):
                rows[idx]["parsed_output"]["related_jobs"] = [{"job_id": str(target), "reason": "Similar work"}]
            return rows

    adapter = Selections(factory)
    await _submit(factory, key, adapter)
    assert calls == ids
    assert (await _poll(factory, adapter))["settled_runs"] == [key]
    assert calls == ids
    assert synced == [str(ids[0]), str(ids[2])]
    with factory() as db:
        item = db.query(EnrichmentRunItem).filter_by(job_id=ids[1]).one()
        assert item.status == "failed"
        assert "outside the frozen candidate set" in item.error_message


@pytest.mark.asyncio
@pytest.mark.parametrize("replaced", [True, False])
async def test_prefect_reconciliation_releases_connection_and_checks_flow_identity(factory, monkeypatch, replaced):
    key, _ = _jobs(factory)
    with factory.begin() as db:
        run = db.get(EnrichmentRun, key)
        run.status = "stopping"
        run.prefect_flow_run_id = "current"

    checked = []

    def terminal(_service, flow_id):
        assert factory.kw["bind"].pool.checkedout() == 0
        checked.append(flow_id)
        if replaced:
            with factory.begin() as db:
                db.get(EnrichmentRun, key).prefect_flow_run_id = "replacement"
        return True

    monkeypatch.setattr(flows.EnrichmentRunService, "_is_prefect_flow_terminal", terminal)
    assert (await _poll(factory, Adapter(factory)))["checked"] == 0
    assert checked == ["current"]
    with factory() as db:
        assert db.get(EnrichmentRun, key).status == ("stopping" if replaced else "cancelled")
