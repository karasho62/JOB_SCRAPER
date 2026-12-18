"""Wave 15B unit contract tests for CSV export serialization, limits, and stream safety."""

from __future__ import annotations

import csv
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from io import StringIO
from typing import Any, cast
from uuid import uuid4

import httpx
import pytest
from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from app.api import jobs as jobs_api
from app.api.jobs_routes import export as export_api
from app.database import Base, get_db
from app.models import CanonicalEmployer, Company, Job
from app.models.canonical_employer import CompanyIndustry
from app.models.current_taxonomy import (
    CurrentJobSkillAssignment,
    CurrentJobSkillMention,
    CurrentSkillCandidate,
    CurrentTaxonomyAliasRecord,
    CurrentTaxonomyNodeRecord,
)
from app.models.source_job_attributes import (
    EmploymentType,
    JobEmploymentType,
    JobSourceAttributeProjection,
)
from app.schemas.job_search import JobSearchRequestSchema, JobSearchScopeSchema
from app.search.csv_export import (
    EXPORT_ROW_COUNT_HEADER,
    JOB_SEARCH_EXPORT_FILENAME,
    JOB_SEARCH_EXPORT_MAX_ROWS,
    JobSearchCsvExport,
)
from app.services.retrieval_client import (
    RetrievalClient,
    RetrievalClientResponseError,
    RetrievalClientUnavailableError,
)


@compiles(PG_UUID, "sqlite")
def _compile_pg_uuid_for_sqlite(_type: Any, _compiler: Any, **_kwargs: Any) -> str:
    return "CHAR(32)"


@contextmanager
def _export_sqlite_session() -> Iterator[tuple[Session, sessionmaker[Session]]]:
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    tables = (
        CompanyIndustry.__table__,
        CanonicalEmployer.__table__,
        Company.__table__,
        Job.__table__,
        EmploymentType.__table__,
        JobEmploymentType.__table__,
        JobSourceAttributeProjection.__table__,
        CurrentTaxonomyNodeRecord.__table__,
        CurrentTaxonomyAliasRecord.__table__,
        CurrentJobSkillAssignment.__table__,
        CurrentSkillCandidate.__table__,
        CurrentJobSkillMention.__table__,
    )
    Base.metadata.create_all(engine, tables=tables)
    factory = sessionmaker(bind=engine, autocommit=False, autoflush=False)
    db = factory()
    try:
        yield db, factory
    finally:
        db.close()
        engine.dispose()


def test_strip_html_serialize_empty_and_quoting_unicode_round_trip() -> None:
    assert export_api._strip_html_text(None) == ""
    assert export_api._strip_html_text("") == ""
    assert (
        export_api._strip_html_text("<p>Lead <b>Python</b> &amp; Go</p>\n<p>HK &lt;Central&gt;</p>")
        == "Lead Python & Go HK <Central>"
    )

    empty_resp = export_api._build_csv_export_response([])
    assert empty_resp.media_type == "text/csv"
    assert empty_resp.headers[EXPORT_ROW_COUNT_HEADER] == "0"
    assert (
        empty_resp.headers["content-disposition"]
        == f'attachment; filename="{JOB_SEARCH_EXPORT_FILENAME}"'
    )
    empty_reader = list(csv.reader(StringIO(bytes(empty_resp.body).decode("utf-8"))))
    assert empty_reader == [export_api.JOB_SEARCH_EXPORT_FIELDNAMES]

    sample_row = {name: "" for name in export_api.JOB_SEARCH_EXPORT_FIELDNAMES}
    sample_row.update(
        {
            "job_id": "jobsdb:quote-1",
            "title": 'Senior "Platform" Engineer, Core 🚀',
            "company_name": "Acme, Ltd. (香港)",
            "description_text": "Line 1, comma\nLine 2 \"quoted\"\r\nLine 3",
            "skills": "Python | FastAPI",
        }
    )
    csv_text = export_api._serialize_export_rows([sample_row])
    parsed = list(csv.DictReader(StringIO(csv_text)))
    assert len(parsed) == 1
    assert parsed[0]["title"] == 'Senior "Platform" Engineer, Core 🚀'
    assert parsed[0]["company_name"] == "Acme, Ltd. (香港)"
    assert parsed[0]["description_text"] == "Line 1, comma\nLine 2 \"quoted\"\r\nLine 3"
    assert parsed[0]["skills"] == "Python | FastAPI"


def test_build_export_rows_from_results_detached_session_urls_and_null_fields() -> None:
    # Empty results with db=None is safe
    assert export_api._build_export_rows_from_results([], db=None) == []

    # Non-empty results attached to no session fail explicitly rather than silently dropping skills
    detached_job = Job(
        id=cast(Any, uuid4()),
        job_id="jobsdb:detached",
        source_site="jobsdb",
        source_job_id="detached",
        title="Detached Role",
    )
    with pytest.raises(RuntimeError, match="detached from their Session"):
        export_api._build_export_rows_from_results([(detached_job, None)], db=None)

    with _export_sqlite_session() as (db, _factory):
        skill_node = CurrentTaxonomyNodeRecord(
            taxonomy="skill",
            code="python",
            parent_code=None,
            level="skill",
            labels={"en": "Python"},
            sort_order=1,
            is_active=True,
            is_assignable=True,
        )
        canonical = CanonicalEmployer(
            canonical_name="Acme SG",
            normalized_key="acme sg",
            ai_description="Canonical SG tech overview",
        )
        db.add_all([skill_node, canonical])
        db.flush()

        co_sg = Company(
            id=cast(Any, uuid4()),
            company_id="jobstreet_sg:co-1",
            source_site="jobstreet_sg",
            source_company_id="co-1",
            name="Acme SG",
            canonical_employer_id=canonical.id,
        )
        db.add(co_sg)
        db.flush()

        job_sg = Job(
            id=cast(Any, uuid4()),
            job_id="jobstreet_sg:998877",
            source_site="jobstreet_sg",
            source_job_id="998877",
            company_id=co_sg.id,
            title="Staff Engineer (SG)",
            description="<p>SG &amp; APAC scope</p>",
            posted_date=datetime(2026, 12, 18, 8, 30, tzinfo=UTC),
            salary_min=None,
            experience_min_years=0,
            experience_max_years=None,
            raw_data={
                "canonical_job_url": "https://hk.jobsdb.com/job/wrong-host",
                "is_expired": False,
            },
        )
        job_manual = Job(
            id=cast(Any, uuid4()),
            job_id="manual:abc",
            source_site="manual",
            source_job_id="abc",
            company_id=co_sg.id,
            title="Manual Entry Role",
            description="",
        )
        job_social = Job(
            id=cast(Any, uuid4()),
            job_id="social_post:lead-1",
            source_site="social_post",
            source_job_id="lead-1",
            company_id=co_sg.id,
            title="Social Post Lead",
            raw_data={
                "post_url": "https://www.linkedin.com/feed/update/urn:li:activity:42/",
                "is_expired": True,
            },
        )
        db.add_all([job_sg, job_manual, job_social])
        db.flush()
        db.add(
            CurrentJobSkillAssignment(
                job_id=cast(Any, job_sg.id),
                skill_code="python",
                taxonomy="skill",
                source="llm",
                confidence=cast(Any, 0.9),
                provenance={},
                mention_count=1,
            )
        )
        db.commit()

        built = export_api._build_export_rows_from_results(
            [(job_sg, co_sg), (job_manual, None), (job_social, None)],
            db=db,
        )
        by_id = {row["job_id"]: row for row in built}

        sg_row = by_id["jobstreet_sg:998877"]
        assert sg_row["original_job_url"] == "https://sg.jobstreet.com/job/jobstreet_sg:998877" or (
            "jobstreet.com/job/" in sg_row["original_job_url"]
        )
        assert sg_row["is_expired"] == "false"
        assert sg_row["salary_min"] == ""
        assert sg_row["experience_min_years"] == "0"
        assert sg_row["experience_max_years"] == ""
        assert sg_row["skills"] == "Python"
        assert sg_row["company_ai_description"] == "Canonical SG tech overview"
        assert sg_row["description_text"] == "SG & APAC scope"

        manual_row = by_id["manual:abc"]
        assert manual_row["original_job_url"] == ""
        assert manual_row["company_name"] == ""
        assert manual_row["is_expired"] == ""
        assert manual_row["description_text"] == ""

        social_row = by_id["social_post:lead-1"]
        assert (
            social_row["original_job_url"]
            == "https://www.linkedin.com/feed/update/urn:li:activity:42/"
        )
        assert social_row["is_expired"] == "true"


def test_export_row_limit_and_optional_row_count_header() -> None:
    export_api._validate_export_row_limit(JOB_SEARCH_EXPORT_MAX_ROWS)
    with pytest.raises(HTTPException) as too_large:
        export_api._validate_export_row_limit(JOB_SEARCH_EXPORT_MAX_ROWS + 1)
    assert too_large.value.status_code == 422
    assert isinstance(too_large.value.detail, dict)
    assert too_large.value.detail["code"] == "job_search_export_too_large"

    unknown_count = export_api._csv_export_response(
        JobSearchCsvExport(content="job_id,title\r\n1,中文\r\n".encode("utf-8"), row_count=None)
    )
    assert EXPORT_ROW_COUNT_HEADER not in {k for k in unknown_count.headers}
    assert bytes(unknown_count.body).decode("utf-8") == "job_id,title\r\n1,中文\r\n"


async def test_export_route_error_unwrapping_retrieval_client_and_empty_db_round_trip(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    req = JobSearchRequestSchema(scope=JobSearchScopeSchema(layers=[]), retrieval_mode="hybrid")

    class _NestedErrorClient:
        def __init__(self, **_kwargs: Any) -> None:
            pass

        async def export_jobs_csv(self, _payload: dict[str, Any]) -> JobSearchCsvExport:
            raise RetrievalClientResponseError(
                status_code=422,
                detail={"detail": {"code": "invalid_scope", "message": "Bad scope"}},
            )

    monkeypatch.setattr(jobs_api, "RetrievalClient", _NestedErrorClient)
    with pytest.raises(HTTPException) as nested_exc:
        await export_api._export_via_retrieval_api(req)
    assert nested_exc.value.status_code == 422
    assert nested_exc.value.detail == {"code": "invalid_scope", "message": "Bad scope"}

    class _UnavailableClient:
        def __init__(self, **_kwargs: Any) -> None:
            pass

        async def export_jobs_csv(self, _payload: dict[str, Any]) -> JobSearchCsvExport:
            raise RetrievalClientUnavailableError("retrieval down")

    monkeypatch.setattr(jobs_api, "RetrievalClient", _UnavailableClient)
    with pytest.raises(HTTPException) as unavail_exc:
        await export_api._export_via_retrieval_api(req)
    assert unavail_exc.value.status_code == 503
    assert isinstance(unavail_exc.value.detail, dict)
    assert unavail_exc.value.detail["code"] == "retrieval_api_unavailable"

    # RetrievalClient unit safety: unconfigured URL, RequestError, non-JSON error, invalid header count
    with pytest.raises(RetrievalClientUnavailableError, match="not configured"):
        await RetrievalClient(base_url=None).export_jobs_csv({})

    def _raise_connect(_request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("refused")

    with pytest.raises(RetrievalClientUnavailableError, match="ConnectError"):
        await RetrievalClient(
            base_url="http://retrieval.internal",
            transport=httpx.MockTransport(_raise_connect),
        ).export_jobs_csv({})

    def _bad_text_502(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(502, text="bad gateway plain text")

    with pytest.raises(RetrievalClientResponseError) as err_502:
        await RetrievalClient(
            base_url="http://retrieval.internal",
            transport=httpx.MockTransport(_bad_text_502),
        ).export_jobs_csv({})
    assert err_502.value.status_code == 502
    assert err_502.value.detail == {
        "code": "retrieval_api_error",
        "message": "bad gateway plain text",
    }

    def _bad_header_csv(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            content="job_id,title\r\nj-1,架構師\r\n".encode("utf-8"),
            headers={EXPORT_ROW_COUNT_HEADER: "-5"},
        )

    fetched = await RetrievalClient(
        base_url="http://retrieval.internal",
        transport=httpx.MockTransport(_bad_header_csv),
    ).export_jobs_csv({"retrieval_mode": "hybrid"})
    assert fetched.row_count is None
    assert fetched.content == "job_id,title\r\nj-1,架構師\r\n".encode("utf-8")

    # End-to-end empty SQLite DB export via FastAPI route returns header-only CSV + X-Export-Row-Count: 0
    with _export_sqlite_session() as (_db, factory):
        app = FastAPI()
        app.include_router(export_api.router, prefix="/api/jobs")

        def _override_db() -> Iterator[Session]:
            with factory() as session:
                yield session

        app.dependency_overrides[get_db] = _override_db
        with TestClient(app) as client:
            resp = client.post(
                "/api/jobs/search/export",
                json={"scope": {"layers": []}, "retrieval_mode": "lexical"},
            )
            assert resp.status_code == 200
            assert resp.headers[EXPORT_ROW_COUNT_HEADER] == "0"
            assert resp.headers["content-type"].startswith("text/csv")
            rows = list(csv.reader(StringIO(resp.text)))
            assert rows == [export_api.JOB_SEARCH_EXPORT_FIELDNAMES]
