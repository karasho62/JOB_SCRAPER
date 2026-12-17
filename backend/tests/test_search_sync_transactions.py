"""Index publication follows root transaction ownership, including nested savepoints."""

from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session
from sqlalchemy.pool import QueuePool

from app.search import meilisearch_service as search


@pytest.fixture()
def session(monkeypatch):
    engine = create_engine("sqlite://", poolclass=QueuePool, pool_size=1, max_overflow=0, pool_timeout=0.2)
    sends = []

    def record(db, kind, ids):
        assert engine.pool.checkedout() == 0
        assert db.scalar(select(1)) == 1
        db.rollback()
        sends.append((kind, ids))
        return {"indexed": 1, "deleted": 0}

    service = SimpleNamespace(
        is_available=lambda: True,
        sync_job_ids=lambda db, ids, wait: record(db, "jobs", list(ids)),
        sync_company_jobs=lambda db, key, wait: record(db, "company", key),
    )
    monkeypatch.setattr(search, "_is_sqlite_session", lambda db: False)
    monkeypatch.setattr(search, "get_meilisearch_service", lambda: service)
    try:
        with Session(engine) as db:
            db.scalar(select(1))
            yield db, sends
    finally:
        engine.dispose()


def test_savepoint_commit_does_not_publish_an_outer_rollback(session):
    db, sends = session
    search.schedule_post_commit_job_sync(db, uuid4())
    with db.begin_nested():
        search.schedule_post_commit_company_sync(db, uuid4())
    assert sends == []
    db.rollback()
    db.commit()
    assert sends == []


def test_inner_rollback_discards_only_its_ids_and_root_releases_connection(session):
    db, sends = session
    outer, nested, company = uuid4(), uuid4(), uuid4()
    search.schedule_post_commit_job_sync(db, outer)
    with db.begin_nested():
        search.schedule_post_commit_job_sync(db, nested)
        with db.begin_nested():
            search.schedule_post_commit_job_sync(db, outer)
            search.schedule_post_commit_company_sync(db, company)
    with db.begin_nested() as failed:
        search.schedule_post_commit_job_sync(db, uuid4())
        search.schedule_post_commit_company_sync(db, uuid4())
        failed.rollback()
    assert not sends
    db.commit()
    assert sends == [("jobs", [outer, nested]), ("company", company)]
    db.commit()
    assert len(sends) == 2


def test_close_or_failed_savepoint_cannot_leak_work_into_reused_session(session):
    db, sends = session
    search.schedule_post_commit_job_sync(db, uuid4())
    db.close()
    with db.begin():
        with pytest.raises(ValueError), db.begin_nested():
            with db.begin_nested():
                search.schedule_post_commit_job_sync(db, uuid4())
            raise ValueError("discard nested changes")
        with search.suppress_post_commit_meilisearch_sync(db):
            search.schedule_post_commit_company_sync(db, uuid4())
    assert sends == []
    fresh = uuid4()
    search.schedule_post_commit_job_sync(db, fresh)
    db.commit()
    assert sends == [("jobs", [fresh])]


def test_search_outage_after_commit_does_not_fail_the_write(session, monkeypatch):
    db, sends = session

    def offline():
        raise OSError("test search offline")

    monkeypatch.setattr(search, "get_meilisearch_service", offline)
    search.schedule_post_commit_job_sync(db, uuid4())
    db.commit()
    assert not db.in_transaction()
    assert sends == []
