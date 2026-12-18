"""Bounded SQL and independent provider waits for crawler search synchronization."""

from datetime import datetime
import json
import os
from types import SimpleNamespace
from uuid import UUID, uuid4

import pytest
from sqlalchemy import create_engine, event, update
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker, undefer

from app.database import Base
from app.models import Company, Job
from app.search.meilisearch_service import MeilisearchSyncService
from tests.db_test_helpers import COMPANY_TABLES, bootstrap_database


@pytest.fixture(
    params=[
        "sqlite",
        pytest.param("postgresql", marks=pytest.mark.integration),
    ]
)
def index_factory(request, tmp_path):
    if request.param == "sqlite":
        url = f"sqlite:///{tmp_path / 'index-test.db'}"
    else:
        url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
        if not url:
            pytest.skip("PostgreSQL index test requires a disposable database")
        if not (make_url(url).database or "").endswith("_test"):
            pytest.fail("Index tests require a dedicated *_test database")
    engine = create_engine(url, pool_size=1, max_overflow=0, pool_timeout=1)
    if request.param == "sqlite":
        Base.metadata.create_all(engine, tables=[*COMPANY_TABLES, Job.__table__])
    else:
        bootstrap_database(db_engine=engine)
    try:
        yield sessionmaker(engine, autoflush=False)
    finally:
        if request.param != "sqlite":
            Base.metadata.drop_all(engine)
        engine.dispose()


def _seed(factory, *, active=9, removed=4):
    ids = [UUID(int=(0xA << 124) + value) for value in range(1, active + removed + 1)]
    company_id = uuid4()
    with factory.begin() as db:
        db.add(Company(
            id=company_id, name="Batch Co", company_id="jobstreet_sg:co",
            source_site="jobstreet_sg", source_company_id="co",
        ))
        db.flush()
        for i, identity in enumerate(ids):
            db.add(Job(
                id=identity, company_id=company_id, title=f"Role {i}", source_site="jobstreet_sg",
                job_id=f"jobstreet_sg:job/{i}", source_job_id=f"job/{i}",
                description="A role in Singapore", country_code="HK", location="Singapore",
                raw_data={"country_code": "AU" if i % 2 else None, "country": "CA", "other": "x" * 20_000},
                salary_range="S$4,000", salary_currency="SGD", normalized_monthly_salary_min=4000,
                created_at=datetime(2026, 1, 1), is_deleted=i >= active,
            ))
        db.flush()
        # Legacy rows can have no timestamp, including a whole trailing page.
        db.execute(update(Job).where(Job.id.in_(ids[active - 3:active])).values(created_at=None))
    return company_id, ids


class RecordingIndex:
    def __init__(self, factory):
        self.pool = factory.kw["bind"].pool
        self.docs = []
        self.deletions = []
        self.vectors = []

    def add_documents(self, docs, *, primary_key):
        assert self.pool.checkedout() == 0
        assert primary_key == "id"
        self.docs.append(docs)

    def delete_documents(self, *, filter):
        assert self.pool.checkedout() == 0
        assert filter.startswith("db_id IN ") and len(filter.encode()) <= 32 * 1024
        ids = json.loads(filter.removeprefix("db_id IN "))
        assert 1 <= len(ids) <= 512
        assert all(str(UUID(value)) == value for value in ids)
        self.deletions.append(ids)

    def embed_texts(self, texts):
        assert self.pool.checkedout() == 0
        self.vectors.append(len(texts))
        return [[1.0, 0.0] for _ in texts]

    def get_stats(self):
        return {"numberOfDocuments": sum(map(len, self.docs))}

    def service(self):
        service = MeilisearchSyncService(vector_provider=self, index_name="offline_batched")
        service._settings_applied = True
        service._client = SimpleNamespace(index=lambda _: self)
        service.ensure_index_settings = lambda **_kwargs: None
        return service


def test_reindex_releases_sql_before_embeddings_and_deletes_in_bounded_groups(index_factory):
    _, ids = _seed(index_factory)
    index = RecordingIndex(index_factory)
    sql = []

    @event.listens_for(index_factory.kw["bind"], "before_cursor_execute")
    def capture(_conn, _cursor, query, *_args):
        if "FROM jobs" in query:
            sql.append(query)

    with index_factory() as db:
        result = index.service().reindex_all(db, batch_size=3, wait=False)
        assert not db.in_transaction()
    assert result == {"indexed": 9, "deleted": 4, "batches": 3, "total_in_index": 9}
    assert index.vectors == [3, 3, 3]
    assert list(map(len, index.deletions)) == [3, 1]
    assert {key for group in index.deletions for key in group} == set(map(str, ids[9:]))
    assert sql and all("jobs.raw_data AS jobs_raw_data" not in query for query in sql)
    if index_factory.kw["bind"].dialect.name == "postgresql":
        assert all("OFFSET" not in query for query in sql)
    docs = [doc for batch in index.docs for doc in batch]
    assert [doc["country_code"] for doc in docs] == ["CA", "AU"] * 4 + ["CA"]
    assert [doc["title"] for doc in docs] == [f"Role {i}" for i in range(9)]
    assert all(doc["company_name"] == "Batch Co" and doc["_vectors"] for doc in docs)



def test_removing_an_earlier_row_cannot_skip_a_live_job_or_pin_a_connection(index_factory):
    _, ids = _seed(index_factory)
    service = MeilisearchSyncService(embedding_backend="disabled")
    with index_factory() as db:
        batches = service.iter_job_document_batches(db, batch_size=2)
        first = next(batches)
        assert not db.in_transaction()
        with index_factory.begin() as other:
            other.get(Job, ids[0]).is_deleted = True
        docs = first + [doc for batch in batches for doc in batch]
    assert [d["db_id"] for d in docs] == list(map(str, ids[:9]))


def test_lean_and_full_documents_match_and_an_existing_transaction_is_not_committed(index_factory):
    _, ids = _seed(index_factory)
    service = MeilisearchSyncService(embedding_backend="disabled")
    with index_factory() as db:
        rows = (
            db.query(Job, Company)
            .join(Company, Company.id == Job.company_id)
            .options(undefer(Job.source_site), undefer(Job.source_job_id))
            .filter(Job.is_deleted.is_(False))
            .order_by(Job.id)
            .all()
        )
        expected = service.build_documents_for_rows(db, rows)
    with index_factory() as db:
        docs = [d for group in service.iter_job_document_batches(db, batch_size=4) for d in group]
        assert docs == expected
        db.get(Job, ids[0]).title = "Uncommitted"
        db.flush()
        result = next(service.iter_job_document_batches(db, job_ids=[ids[0]]))
        assert result[0]["title"] == "Uncommitted" and db.in_transaction()
        db.rollback()
        assert db.get(Job, ids[0]).title == "Role 0"


def test_incremental_and_company_sync_bound_deletion_and_report_only_known_ids(index_factory):
    company, ids = _seed(index_factory)
    index = RecordingIndex(index_factory)
    service = index.service()
    with index_factory() as db:
        result = service.sync_job_ids(db, [ids[0], uuid4(), *ids[1:], ids[0]], batch_size=2)
        assert result == {"indexed": 9, "deleted": 4, "synced_ids": list(map(str, ids))}
        assert sum(map(len, index.docs)) == 9 and max(map(len, index.docs)) <= 2
        assert sum(map(len, index.deletions)) == 4 and max(map(len, index.deletions)) <= 2
        assert not db.in_transaction()
        index.docs.clear()
        assert service.sync_company_jobs(db, company, batch_size=4) == {"indexed": 9, "deleted": 0}
        assert list(map(len, index.docs)) == [4, 4, 1]
        assert service.sync_job_id(db, ids[0])
        assert service.sync_job_id(db, "jobstreet_sg:job/1")
        assert not db.in_transaction()



@pytest.mark.parametrize("result_type", ["raise", "prefect", "native"])
def test_search_buffer_retries_only_unconfirmed_ids_in_fixed_batches(result_type):
    from app.search.meilisearch_service import BatchedMeilisearchSyncBuffer

    ids = [uuid4() for _ in range(5)]
    calls = []

    def sync(_session, batch):
        calls.append(list(batch))
        if len(calls) == 1:
            if result_type == "raise":
                raise RuntimeError("search offline")
            if result_type == "prefect":
                return {"synced_count": 1, "job_ids": [str(ids[0])]}
            return {"indexed": 1, "deleted": 0, "synced_ids": [str(ids[0])]}
        return {"indexed": len(batch), "deleted": 0}

    buffer = BatchedMeilisearchSyncBuffer(batch_size=3, sync_fn=sync, manages_own_session=True)
    for identity in ids:
        buffer.add(identity)
    confirmed = 0 if result_type == "raise" else 1
    assert buffer.total_flushed == confirmed
    assert buffer.pending_count == len(ids) - confirmed
    assert buffer.flush() == len(ids) - confirmed
    assert buffer.pending_count == 0 and buffer.total_flushed == len(ids)
    assert [item for batch in calls[1:] for item in batch] == ids[confirmed:]
    assert max(map(len, calls)) == 3
    assert buffer.flush() == 0


def test_unavailable_index_does_not_spin_or_discard_a_partial_batch():
    from app.search.meilisearch_service import BatchedMeilisearchSyncBuffer

    calls = []

    def unavailable(_session, batch):
        calls.append(batch)
        return {"indexed": 0, "deleted": 0}

    buffer = BatchedMeilisearchSyncBuffer(batch_size=3, sync_fn=unavailable, manages_own_session=True)
    key = uuid4()
    buffer.add(key)
    for attempt in range(1, 4):
        assert buffer.flush() == 0
        assert buffer.pending_count == 1 and buffer.total_flushed == 0 and len(calls) == attempt
        buffer.add(key)


def test_session_factory_failure_cannot_fail_a_committed_job_and_is_retried():
    from app.search.meilisearch_service import BatchedMeilisearchSyncBuffer

    called = []
    closed = []

    def create():
        called.append(True)
        if len(called) == 1:
            raise RuntimeError("could not open session")
        return SimpleNamespace(close=lambda: closed.append(True))

    buffer = BatchedMeilisearchSyncBuffer(
        batch_size=1, sync_fn=lambda _db, _ids: None, session_factory=create,
    )
    assert buffer.add(uuid4()) == 0
    assert buffer.pending_count == 1
    assert buffer.flush() == 1
    assert buffer.total_flushed == 1 and buffer.pending_count == 0
    assert closed == [True]


def test_sync_task_excludes_nonexistent_uuid_from_result(index_factory, monkeypatch):
    from app.workflows import crawl_flows

    _, ids = _seed(index_factory)
    service = RecordingIndex(index_factory).service()
    monkeypatch.setattr(crawl_flows, "sync_job_ids_best_effort", service.sync_job_ids)
    result = crawl_flows.sync_meilisearch_task.fn(
        [str(ids[0]), str(uuid4()), str(ids[-1]), str(ids[0])], session_factory=index_factory,
    )
    assert result == {"synced_count": 2, "job_ids": [str(ids[0]), str(ids[-1])]}



def test_index_health_coalesces_concurrent_probes_and_forced_check_bypasses_both_ttls(monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    from app.search import meilisearch_service as search

    service = MeilisearchSyncService(url="http://127.0.0.1:1", api_key="qa")
    samples = []
    clock = [20.0]
    up = [True]
    entered = Barrier(8)

    def health(self):
        samples.append(clock[0])
        return {"status": "available" if up[0] else "unavailable"}

    monkeypatch.setattr(search.meilisearch.Client, "health", health)
    monkeypatch.setattr(search, "time_module", SimpleNamespace(monotonic=lambda: clock[0]))

    def check(_):
        entered.wait(timeout=5)
        return service.is_available()

    with ThreadPoolExecutor(8) as pool:
        assert all(pool.map(check, range(8)))
    assert samples == [20.0]
    up[0] = False
    assert service.is_available()
    clock[0] += 1
    assert not service.is_available()
    assert not service.is_available()
    assert samples == [20.0, 21.0]
    up[0] = True
    assert service.is_available(force_check=True)
    assert service.is_available(force_check=True)
    assert samples == [20.0, 21.0, 21.0, 21.0]


def test_failed_index_transport_invalidates_the_last_good_probe(monkeypatch, caplog):
    from app.search import meilisearch_service as search

    checks = []
    service = MeilisearchSyncService(url="http://127.0.0.1:1", api_key="qa")
    monkeypatch.setattr(
        search.meilisearch.Client, "health",
        lambda _self: checks.append(1) or {"status": "available"},
    )

    def outage(*args, **kwargs):
        raise search.requests.ConnectionError("private request with provider credentials")

    assert service.is_available()
    monkeypatch.setattr(service, "delete_job_id", outage)
    assert not search.delete_job_id_best_effort("manual:test", service=service)
    assert service.is_available()
    assert checks == [1, 1]
    assert "ConnectionError" in caplog.text
    assert "private request" not in caplog.text


def test_index_sql_failure_releases_owned_read_and_never_discards_caller_changes(index_factory, caplog):
    from sqlalchemy import text
    from sqlalchemy.exc import SQLAlchemyError

    from app.search.meilisearch_service import sync_job_ids_best_effort

    def broken(db, _ids, **_kwargs):
        db.execute(text("SELECT * FROM private_missing_relation"))

    service = SimpleNamespace(sync_job_ids=broken)
    with index_factory() as db:
        result = sync_job_ids_best_effort(db, [uuid4()], service=service)
        assert result == {"indexed": 0, "deleted": 0}
        assert not db.in_transaction()
        assert "private_missing_relation" not in caplog.text
        assert db.scalar(text("SELECT 1")) == 1
        db.rollback()
        with db.begin():
            with pytest.raises(SQLAlchemyError):
                sync_job_ids_best_effort(db, [uuid4()], service=service)
            assert db.in_transaction()
            db.rollback()
