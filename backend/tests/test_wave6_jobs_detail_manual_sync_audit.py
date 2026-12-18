from __future__ import annotations

from uuid import uuid4

from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, event
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import QueuePool, StaticPool

from app.api import jobs as jobs_api
from app.database import Base, get_db
from app.models.canonical_employer import CanonicalEmployer, CompanyIndustry
from app.models.company import Company
from app.models.current_taxonomy import (
    CurrentJobSkillAssignment,
    CurrentJobSkillMention,
    CurrentSkillCandidate,
    CurrentTaxonomyNodeRecord,
)
from app.models.job import Job
from app.models.manual_job import ManualJobEvidence, ManualJobMutationReceipt
from app.models.related_jobs_snapshot import (
    JobRelatedJobsSnapshot,
    JobRelatedJobsSnapshotItem,
)
from app.models.social_hiring import SocialPostJobEvidence
from app.models.source_job_attributes import (
    EmploymentType,
    JobEmploymentType,
    JobSourceAttributeProjection,
    JobSourceClassificationPath,
    JobSourceClassificationPathNode,
)
from app.services.job_detail_read_service import (
    compose_current_job_detail,
    compose_current_job_detail_by_id,
    reset_table_existence_cache,
)


def _sqlite_session():
    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    tables = [
        CompanyIndustry.__table__,
        CanonicalEmployer.__table__,
        Company.__table__,
        Job.__table__,
        ManualJobEvidence.__table__,
        ManualJobMutationReceipt.__table__,
        JobRelatedJobsSnapshot.__table__,
        JobRelatedJobsSnapshotItem.__table__,
        SocialPostJobEvidence.__table__,
        JobSourceAttributeProjection.__table__,
        EmploymentType.__table__,
        JobSourceClassificationPath.__table__,
        JobSourceClassificationPathNode.__table__,
        JobEmploymentType.__table__,
        CurrentTaxonomyNodeRecord.__table__,
        CurrentJobSkillAssignment.__table__,
        CurrentJobSkillMention.__table__,
        CurrentSkillCandidate.__table__,
    ]
    Base.metadata.create_all(engine, tables=tables)
    return sessionmaker(bind=engine, expire_on_commit=False), engine


def test_get_job_detail_uses_single_active_snapshot_query_and_returns_404_when_deleted():
    SessionLocal, engine = _sqlite_session()
    db = SessionLocal()
    try:
        company = Company(
            company_id=f"co-{uuid4()}",
            source_site="jobsdb",
            source_company_id=f"sc-{uuid4()}",
            name="Detail Co",
        )
        db.add(company)
        db.flush()
        active_job = Job(
            job_id="jobsdb:active-1",
            source_site="jobsdb",
            source_job_id="active-1",
            company=company,
            title="Active Detail Role",
        )
        deleted_job = Job(
            job_id="jobsdb:deleted-1",
            source_site="jobsdb",
            source_job_id="deleted-1",
            company=company,
            title="Deleted Detail Role",
            is_deleted=True,
        )
        db.add_all([active_job, deleted_job])
        db.commit()

        reset_table_existence_cache()
        app = FastAPI()
        app.include_router(jobs_api.router, prefix="/api")
        app.dependency_overrides[get_db] = lambda: db

        # Prime table-existence cache first so we measure steady-state GET SQL count.
        compose_current_job_detail_by_id(db, active_job.id)

        statements: list[str] = []

        def _capture(_conn, _cursor, sql, _params, _context, _many):
            statements.append(sql)

        event.listen(engine, "before_cursor_execute", _capture)
        try:
            with TestClient(app) as client:
                ok_res = client.get(f"/api/jobs/{active_job.id}")
                assert ok_res.status_code == 200
                assert ok_res.json()["id"] == str(active_job.id)
                assert ok_res.json()["title"] == "Active Detail Role"

                deleted_res = client.get(f"/api/jobs/{deleted_job.id}")
                assert deleted_res.status_code == 404

                missing_res = client.get(f"/api/jobs/{uuid4()}")
                assert missing_res.status_code == 404
        finally:
            event.remove(engine, "before_cursor_execute", _capture)

        # Exactly 1 primary FROM jobs snapshot query for the active GET + 1 each for the two 404s.
        primary_job_queries = [
            sql for sql in statements if "FROM jobs" in sql and "LEFT OUTER JOIN companies" in sql
        ]
        legacy_full_job_queries = [
            sql for sql in statements if "FROM jobs" in sql and "LEFT OUTER JOIN" not in sql
        ]
        assert len(primary_job_queries) == 3
        assert legacy_full_job_queries == []

        assert compose_current_job_detail_by_id(db, deleted_job.id) is None
        assert compose_current_job_detail_by_id(db, uuid4()) is None
        assert compose_current_job_detail(db, active_job).id == active_job.id
    finally:
        reset_table_existence_cache()
        db.close()
        engine.dispose()


def test_manual_create_and_patch_use_single_post_commit_detail_read(monkeypatch):
    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=QueuePool,
        pool_size=1,
        max_overflow=0,
        pool_timeout=0.5,
    )
    tables = [
        CompanyIndustry.__table__,
        CanonicalEmployer.__table__,
        Company.__table__,
        Job.__table__,
        ManualJobEvidence.__table__,
        ManualJobMutationReceipt.__table__,
        JobRelatedJobsSnapshot.__table__,
        JobRelatedJobsSnapshotItem.__table__,
        SocialPostJobEvidence.__table__,
        JobSourceAttributeProjection.__table__,
        EmploymentType.__table__,
        JobSourceClassificationPath.__table__,
        JobSourceClassificationPathNode.__table__,
        JobEmploymentType.__table__,
        CurrentTaxonomyNodeRecord.__table__,
        CurrentJobSkillAssignment.__table__,
        CurrentJobSkillMention.__table__,
        CurrentSkillCandidate.__table__,
    ]
    Base.metadata.create_all(engine, tables=tables)
    SessionLocal = sessionmaker(bind=engine, expire_on_commit=False)

    def _get_db():
        session = SessionLocal()
        try:
            yield session
        finally:
            session.close()

    sync_calls: list[tuple[str, bool, int]] = []

    def _sync(db, job_id):
        sync_calls.append((str(job_id), db.in_transaction(), engine.pool.checkedout()))
        return True

    monkeypatch.setattr("app.api.jobs_routes.manual.sync_job_id_best_effort", _sync)

    app = FastAPI()
    app.include_router(jobs_api.router, prefix="/api")
    app.dependency_overrides[get_db] = _get_db

    statements: list[str] = []

    def _capture(_conn, _cursor, sql, _params, _context, _many):
        statements.append(sql)

    try:
        reset_table_existence_cache()
        with SessionLocal() as seed_db:
            company = Company(
                company_id=f"co-{uuid4()}",
                source_site="manual",
                source_company_id=f"sc-{uuid4()}",
                name="Manual Co",
            )
            seed_db.add(company)
            seed_db.commit()
            company_id = str(company.id)

        with TestClient(app) as client:
            created = client.post(
                "/api/jobs/manual",
                json={
                    "title": "Manual Staff Engineer",
                    "description": "Own manual job detail consistency.",
                    "company": {"mode": "existing", "company_id": company_id},
                },
                headers={"Idempotency-Key": "wave6-manual-create"},
            )
            assert created.status_code == 200, created.text
            job_id = created.json()["id"]

            statements.clear()
            event.listen(engine, "before_cursor_execute", _capture)
            try:
                updated = client.patch(
                    f"/api/jobs/manual/{job_id}",
                    json={
                        "title": "Manual Principal Engineer",
                        "description": "Own manual job detail consistency updated.",
                        "company": {"mode": "existing", "company_id": company_id},
                    },
                    headers={"Idempotency-Key": "wave6-manual-patch"},
                )
            finally:
                event.remove(engine, "before_cursor_execute", _capture)
            assert updated.status_code == 200, updated.text
            assert updated.json()["title"] == "Manual Principal Engineer"

        assert sync_calls == [(job_id, False, 0), (job_id, False, 0)]
        post_commit_detail_reads = [
            sql
            for sql in statements
            if "FROM jobs" in sql
            and "LEFT OUTER JOIN companies" in sql
            and "is_deleted IS 0" in sql.replace("false", "0")
        ]
        assert len(post_commit_detail_reads) == 1
    finally:
        reset_table_existence_cache()
        engine.dispose()
