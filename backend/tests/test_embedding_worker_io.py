"""Guarded PostgreSQL tests for Meilisearch post-commit sync hooks & JobDescriptionProjection."""

from __future__ import annotations

import os
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy import create_engine
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker

from app.database import Base
from app.models.company import Company
from app.models.job import Job
from app.search import meilisearch_service as meili_module
from app.services.embedding_document_builder import EmbeddingDocumentBuilder
from app.services.job_description_projection import JobDescriptionProjection
from tests.db_test_helpers import bootstrap_database

pytestmark = pytest.mark.integration


@pytest.fixture
def database():
    database_url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not database_url:
        pytest.skip("JOB_INTELLIGENCE_TEST_DATABASE_URL is not configured")
    if not (make_url(database_url).database or "").endswith("_test"):
        pytest.fail("Projection sync tests require a dedicated *_test database")
    engine = create_engine(database_url)
    bootstrap_database(db_engine=engine)
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    try:
        yield engine, factory
    finally:
        Base.metadata.drop_all(engine)
        engine.dispose()


def test_job_description_projection_schedules_post_commit_meilisearch_sync(
    database, monkeypatch
):
    _engine, factory = database
    synced_batches: list[list] = []
    fake_service = SimpleNamespace(
        is_available=lambda: True,
        sync_job_ids=lambda _db, ids, wait=False: (
            synced_batches.append(list(ids)) or {"indexed": len(ids), "deleted": 0}
        ),
        sync_company_jobs=lambda _db, _cid, wait=False: {"indexed": 0, "deleted": 0},
    )
    monkeypatch.setattr(meili_module, "get_meilisearch_service", lambda: fake_service)

    with factory() as db:
        company = Company(
            company_id="proj-pg-co",
            source_site="jobsdb",
            source_company_id="proj-pg-co",
            name="Projection PG Co",
        )
        db.add(company)
        db.flush()
        job = Job(
            id=uuid4(),
            job_id="jobsdb:proj-pg-1",
            source_site="jobsdb",
            source_job_id="proj-pg-1",
            company_id=company.id,
            title="Platform Engineer",
            description="Build Python platforms",
        )
        db.add(job)
        db.flush()
        doc = EmbeddingDocumentBuilder().build_for_job(job)

        JobDescriptionProjection(db).sync(job, previous_hash=doc.document_hash)
        db.commit()
        assert synced_batches == []

        JobDescriptionProjection(db).sync(job, previous_hash="0" * 64)
        db.commit()

        assert synced_batches == [[job.id]]
