from __future__ import annotations

import os
import csv
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from io import StringIO
import json
from threading import Event
import time
from unittest.mock import Mock

from fastapi import FastAPI
from fastapi.testclient import TestClient
import httpx
import pytest
from sqlalchemy import create_engine, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import DBAPIError
from sqlalchemy.orm import sessionmaker

from app.api import jobs as jobs_api, retrieval
from app.database import Base, get_db
from app.job_intelligence.foundation import Provenance
from app.job_intelligence.source_attributes import (
    EMPLOYMENT_TYPE_SEEDS,
    JobsDBSourceEvidenceAdapter,
)
from app.models import Company, Job
from app.models.source_job_attributes import EmploymentType
from app.repositories.job_repository import JobRepository
from app.search.embedding_contract import EMBEDDING_DIMENSIONS
from app.services.jobsdb_detail_repair_service import JobsDBDetailRepairService
from app.services.retrieval_client import RetrievalClient
from app.services.retrieval_service import RetrievalService
from app.sources.contracts import build_jobsdb_listing_canonical_job
from app.sources.jobsdb.parsers import parse_search_response
from app.workflows.ingest_service import JobIngestService

pytestmark = pytest.mark.integration


@pytest.fixture()
def database():
    database_url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not database_url:
        pytest.skip("JOB_INTELLIGENCE_TEST_DATABASE_URL is not configured")
    if not (make_url(database_url).database or "").endswith("_test"):
        pytest.fail("Collected Job lifecycle tests require a dedicated *_test database")
    engine = create_engine(database_url)
    with engine.begin() as connection:
        connection.execute(text("CREATE EXTENSION IF NOT EXISTS vector"))
        connection.execute(text("CREATE EXTENSION IF NOT EXISTS pg_trgm"))
    Base.metadata.drop_all(engine)
    Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
    with factory() as db:
        db.add_all(
            EmploymentType(code=code, label=label, sort_order=order)
            for code, label, order in EMPLOYMENT_TYPE_SEEDS
        )
        db.commit()
    try:
        yield factory
    finally:
        Base.metadata.drop_all(engine)
        engine.dispose()


def _create(database, *, source_site="jobsdb", description="Build Python platforms"):
    with database() as db:
        company = Company(
            company_id=f"{source_site}-company",
            source_site=source_site,
            source_company_id="company",
            name="Collected Lifecycle Company",
        )
        db.add(company)
        db.flush()
        job, action = JobRepository().upsert_source_job(
            db,
            {
                "job_id": f"{source_site}-lifecycle",
                "source_site": source_site,
                "source_job_id": "lifecycle",
                "title": "Collected Platform Engineer",
                "description": description,
                "company_id": company.id,
            },
            auto_commit=False,
        )
        assert action == "created"
        db.commit()
        return job.id


@pytest.mark.parametrize("source_site", ["jobsdb", "ctgoodjobs", "offertoday"])
def test_direct_source_creation_persists_description(
    database, source_site
):
    identity = _create(database, source_site=source_site)
    with database() as db:
        job = db.get(Job, identity)
        assert job.description == "Build Python platforms"


def _seed_vector(_database, _identity):
    return None


def _repair_detail(**changes):
    return {
        "title": "Repaired Platform Engineer",
        "description_html": "<p>Operate Kubernetes clusters</p>",
        "source_attribute_evidence": JobsDBSourceEvidenceAdapter()
        .extract(
            {
                "workTypes": ["Contract"],
            },
            provenance=Provenance(
                method="test-repaired-detail",
                source_site="jobsdb",
                evidence_refs=(),
                captured_at=datetime(2026, 10, 7, tzinfo=UTC),
            ),
        )
        .to_payload(),
        **changes,
    }


def test_jobsdb_repaired_description_invalidates_old_vector_and_schedules_rebuild(
    database,
):
    identity = _create(database)
    _seed_vector(database, identity)
    with database() as db:
        JobsDBDetailRepairService(db).apply_parsed_detail(
            db.get(Job, identity), _repair_detail()
        )
        db.commit()
    with database() as db:
        assert db.get(Job, identity).description == "<p>Operate Kubernetes clusters</p>"


def _upsert(db, identity, changes, *, auto_commit=False, skip_existing=False):
    job = db.get(Job, identity)
    return JobRepository().upsert_source_job(
        db,
        {
            "source_site": job.source_site,
            "source_job_id": job.source_job_id,
            **changes,
        },
        auto_commit=auto_commit,
        skip_existing=skip_existing,
    )


@pytest.mark.parametrize("source_site", ["jobsdb", "ctgoodjobs", "offertoday"])
@pytest.mark.parametrize("auto_commit", [False, True])
def test_description_update_atomically_removes_old_search_and_enqueues_current_work(
    database,
    source_site,
    auto_commit,
):
    identity = _create(database, source_site=source_site)
    _seed_vector(database, identity)
    with database() as db:
        _, action = _upsert(
            db,
            identity,
            {"description": "Operate Kubernetes clusters"},
            auto_commit=auto_commit,
        )
        assert action == "updated"
        if not auto_commit:
            # Other readers see the old facts until this write commits.
            with database() as reader:
                assert reader.get(Job, identity).description == "Build Python platforms"
            db.commit()
    with database() as db:
        assert db.get(Job, identity).description == "Operate Kubernetes clusters"


@pytest.mark.parametrize(
    "changes,skip_existing",
    [
        ({"description": "Build Python platforms"}, False),
        ({"description": "<p>Build Python platforms</p>"}, False),
        ({"title": "New title", "salary_min": 30000, "location": "Hong Kong"}, False),
        ({"description": "Skipped replacement"}, True),
    ],
)
def test_replay_equivalent_description_other_facts_and_skips_keep_current_vector(
    database,
    changes,
    skip_existing,
):
    identity = _create(database)
    _seed_vector(database, identity)
    with database() as db:
        _upsert(db, identity, changes, skip_existing=skip_existing)
        db.commit()
    with database() as db:
        assert db.get(Job, identity) is not None


@pytest.mark.parametrize("writer", ["upsert", "repair"])
def test_description_write_rollback_retains_facts(database, writer):
    identity = _create(database)
    _seed_vector(database, identity)
    with database() as db:
        if writer == "upsert":
            _upsert(db, identity, {"description": "Operate Kubernetes clusters"})
        else:
            JobsDBDetailRepairService(db).apply_parsed_detail(
                db.get(Job, identity), _repair_detail()
            )
        db.rollback()
    with database() as db:
        assert db.get(Job, identity).description == "Build Python platforms"


@pytest.mark.parametrize("writer", ["upsert", "repair"])
def test_stale_session_reloads_current_description_before_comparing(database, writer):
    identity = _create(database)
    with database() as stale:
        job = stale.get(Job, identity)
        stale.commit()  # Keep the old ORM object without holding a transaction.
        with database() as current:
            _upsert(current, identity, {"description": "Operate Kubernetes clusters"})
            current.commit()
        _seed_vector(database, identity)
        assert job.description == "Build Python platforms"
        if writer == "upsert":
            _upsert(stale, identity, {"description": "Build Python platforms"})
        else:
            JobsDBDetailRepairService(stale).apply_parsed_detail(
                job,
                _repair_detail(
                    description_html="Build Python platforms",
                ),
            )
        stale.commit()
    with database() as db:
        assert db.get(Job, identity).description == "Build Python platforms"


@pytest.mark.parametrize("description", [None, "<p> &nbsp; </p>"])
def test_blank_source_creation_persists_cleanly(database, description):
    identity = _create(database, description=description)
    with database() as db:
        assert db.get(Job, identity) is not None


def test_invalid_repair_evidence_cannot_mutate_job_even_if_caller_commits(database):
    identity = _create(database)
    _seed_vector(database, identity)
    with database() as db:
        with pytest.raises(ValueError, match="no Source Job Attribute evidence"):
            JobsDBDetailRepairService(db).apply_parsed_detail(
                db.get(Job, identity),
                _repair_detail(
                    source_attribute_evidence=None,
                ),
            )
        db.commit()
    with database() as db:
        assert db.get(Job, identity).description == "Build Python platforms"


def test_normal_ingest_persists_canonical_job(database):
    parsed = parse_search_response(
        {
            "data": [
                {
                    "id": "normal-ingest",
                    "title": "Ingest Platform Engineer",
                    "teaser": "Build Python platforms",
                    "companyName": "Ingest Lifecycle Company",
                    "advertiser": {
                        "id": "ingest-company",
                        "description": "Ingest Lifecycle Company",
                    },
                    "workTypes": ["Contract"],
                }
            ]
        }
    )["jobs"][0]
    canonical = build_jobsdb_listing_canonical_job(
        parsed,
        source_url="https://hk.jobsdb.com/job/normal-ingest",
    ).to_dict()
    ingest = JobIngestService(session_factory=database)
    result = ingest.ingest_payload({"job": canonical}, sync_meilisearch=False)
    assert result is not None
    assert result.action == "created"
    with database() as db:
        job = db.query(Job).filter(Job.source_job_id == "normal-ingest").one()
        assert str(job.id) == result.job_id
        assert job.source_site == "jobsdb"


@pytest.mark.parametrize("skip_existing", [False, True])
def test_owned_job_skip_releases_lock_before_return(database, skip_existing):
    identity = _create(database)
    _seed_vector(database, identity)
    with database() as db:
        result, action = _upsert(
            db, identity,
            {"description": "Ignored replacement" if skip_existing else "Build Python platforms"},
            auto_commit=True, skip_existing=skip_existing,
        )
        assert result.id == identity and action == "skipped"
        assert result.description == "Build Python platforms"
        with database() as contender:
            contender.query(Job).filter(Job.id == identity).with_for_update(nowait=True, of=Job).one()


@pytest.mark.parametrize("auto_commit", [False, True])
def test_locked_job_read_timeout_obeys_transaction_owner(database, monkeypatch, auto_commit):
    identity = _create(database)
    _seed_vector(database, identity)
    with database() as holder, database() as db:
        holder.query(Job).filter(Job.id == identity).with_for_update(of=Job).one()
        db.execute(text("SET LOCAL statement_timeout = '100ms'"))
        rollback = Mock(wraps=db.rollback)
        monkeypatch.setattr(db, "rollback", rollback)
        with pytest.raises(DBAPIError) as failure:
            _upsert(db, identity, {}, auto_commit=auto_commit)
        assert failure.value.orig.pgcode == "57014"
        if auto_commit:
            rollback.assert_called_once()
            assert db.execute(text("SELECT 1")).scalar_one() == 1
        else:
            rollback.assert_not_called()
            with pytest.raises(DBAPIError) as aborted:
                db.execute(text("SELECT 1"))
            assert aborted.value.orig.pgcode == "25P02"
            db.rollback()
        holder.rollback()
    with database() as observer:
        assert observer.get(Job, identity).description == "Build Python platforms"


def test_minimal_blank_job_skip_releases_owned_lock(database):
    identity = _create(database, description="")
    with database() as db:
        result, action = _upsert(db, identity, {}, auto_commit=True)
        assert result.id == identity and action == "skipped"
        with database() as contender:
            contender.query(Job).filter(Job.id == identity).with_for_update(nowait=True, of=Job).one()


@pytest.mark.parametrize("skip_existing", [False, True])
@pytest.mark.parametrize("settle", ["commit", "rollback"])
def test_caller_owned_job_skip_holds_lock_until_outer_settlement(
    database, skip_existing, settle,
):
    identity = _create(database)
    _seed_vector(database, identity)
    ready = Event()
    contender_pids = []

    def competing_write():
        with database() as writer:
            writer.execute(text("SET LOCAL statement_timeout = '5s'"))
            contender_pids.append(
                writer.execute(text("SELECT pg_backend_pid()")).scalar_one()
            )
            ready.set()
            writer.execute(
                text("UPDATE jobs SET title='Concurrent title' WHERE id=:identity"),
                {"identity": identity},
            )
            writer.commit()

    with database() as db, ThreadPoolExecutor(max_workers=1) as executor:
        result, action = _upsert(
            db, identity,
            {"description": "Ignored replacement" if skip_existing else "Build Python platforms"},
            skip_existing=skip_existing,
        )
        assert result.id == identity and action == "skipped"
        owner_pid = db.execute(text("SELECT pg_backend_pid()")).scalar_one()
        future = executor.submit(competing_write)
        try:
            assert ready.wait(3)
            blocking_observed = False
            deadline = time.monotonic() + 3
            with database() as probe:
                while time.monotonic() < deadline:
                    blockers = probe.execute(
                        text("SELECT pg_blocking_pids(:pid)"),
                        {"pid": contender_pids[0]},
                    ).scalar_one()
                    if owner_pid in blockers:
                        blocking_observed = True
                        break
                    if future.done():
                        break
                    time.sleep(0.01)
            assert blocking_observed, "Caller-owned Job skip must retain its lock"
            assert not future.done()
        finally:
            if settle == "commit":
                db.commit()
            else:
                db.rollback()
            future.result(timeout=6)
    with database() as observer:
        row = observer.get(Job, identity)
        assert row.title == "Concurrent title"
        assert row.description == "Build Python platforms"


def test_caller_owned_job_read_timeout_recovers_only_the_savepoint(database, monkeypatch):
    identity = _create(database)
    _seed_vector(database, identity)
    with database() as holder, database() as db:
        holder.query(Job).filter(Job.id == identity).with_for_update(of=Job).one()
        marker = Company(company_id="outer-marker", name="Outer transaction survives")
        db.add(marker)
        db.flush()
        marker_id = marker.id
        db.execute(text("SET LOCAL statement_timeout = '100ms'"))
        rollback = Mock(wraps=db.rollback)
        monkeypatch.setattr(db, "rollback", rollback)
        with pytest.raises(DBAPIError) as failure:
            with db.begin_nested():
                _upsert(db, identity, {}, auto_commit=False)
        assert failure.value.orig.pgcode == "57014"
        rollback.assert_not_called()
        assert db.execute(text("SELECT 1")).scalar_one() == 1
        assert db.get(Company, marker_id).name == "Outer transaction survives"
        db.commit()
        holder.rollback()
    with database() as observer:
        assert observer.get(Company, marker_id).name == "Outer transaction survives"
        assert observer.get(Job, identity).description == "Build Python platforms"


def _complete_table_snapshot(database):
    with database() as db:
        return {
            table.name: sorted(
                json.dumps(dict(row._mapping), default=str, sort_keys=True)
                for row in db.execute(select(table))
            )
            for table in Base.metadata.sorted_tables
        }


@pytest.mark.parametrize("source_site", ["jobsdb", "ctgoodjobs", "offertoday"])
@pytest.mark.parametrize("skip_existing", [False, True])
def test_owned_job_skip_preserves_public_detail_search_and_csv(
    database, monkeypatch, source_site, skip_existing,
):
    identity = _create(database, source_site=source_site)
    original_url = {
        "jobsdb": "https://hk.jobsdb.com/job/lifecycle",
        "ctgoodjobs": "https://jobs.ctgoodjobs.hk/job/lifecycle",
        "offertoday": "https://www.offertoday.com/hk/job/lifecycle",
    }[source_site]
    with database() as db:
        db.get(Job, identity).raw_data = {"canonical_job_url": original_url}
        db.commit()
    _seed_vector(database, identity)
    before = _complete_table_snapshot(database)
    with database() as db:
        result, action = _upsert(
            db, identity,
            {"description": "Ignored replacement" if skip_existing else "Build Python platforms"},
            auto_commit=True, skip_existing=skip_existing,
        )
        assert result.id == identity and action == "skipped"
        assert result.description == "Build Python platforms"
    assert _complete_table_snapshot(database) == before

    def owned_session():
        with database() as db:
            yield db

    class QueryModel:
        def encode(self, value, *, normalize_embeddings):
            assert value == "Python" and normalize_embeddings is True
            return [1.0] + [0.0] * (EMBEDDING_DIMENSIONS - 1)

    app = FastAPI()
    app.include_router(jobs_api.router, prefix="/api")
    app.include_router(retrieval.router, prefix="/api")
    app.dependency_overrides[get_db] = owned_session
    monkeypatch.setattr(
        RetrievalService, "_get_query_embedding_model", lambda _self: QueryModel(),
    )
    monkeypatch.setattr(
        jobs_api, "RetrievalClient", lambda **_kwargs: RetrievalClient(
            base_url="http://testserver", transport=httpx.ASGITransport(app=app),
        ),
    )
    with TestClient(app) as client:
        detail = client.get(f"/api/jobs/{identity}")
        assert detail.status_code == 200, detail.text
        assert detail.json()["id"] == str(identity)
        assert detail.json()["description"] == "Build Python platforms"
        assert detail.json()["original_job_url"] == original_url
        for mode in ["lexical", "semantic", "hybrid"]:
            payload = {
                "scope": {"layers": [{
                    "client_id": "settled-job", "text_expression": "Python",
                    "structured_filters": {"source_site": source_site},
                }]},
                "retrieval_mode": mode, "page": 1, "page_size": 20,
                "include_facets": False,
            }
            search = client.post("/api/jobs/search", json=payload)
            assert search.status_code == 200, search.text
            assert search.json()["total"] == 1
            assert search.json()["jobs"][0]["id"] == str(identity)
            assert search.json()["jobs"][0]["job_id"] == f"{source_site}-lifecycle"
            assert search.json()["jobs"][0]["description"] == "Build Python platforms"
            assert search.json()["jobs"][0]["company_name"] == "Collected Lifecycle Company"
            exported = client.post("/api/jobs/search/export", json=payload)
            assert exported.status_code == 200, exported.text
            rows = list(csv.DictReader(StringIO(exported.text)))
            assert len(rows) == 1
            assert rows[0]["job_id"] == f"{source_site}-lifecycle"
            assert rows[0]["description_text"] == "Build Python platforms"
            assert rows[0]["original_job_url"] == original_url
    assert _complete_table_snapshot(database) == before, "Public reads must leave every table unchanged"
