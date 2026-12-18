"""Edge-case unit tests for Meilisearch fallbacks, search helpers, and crawl deduplication."""

from __future__ import annotations

import json
import math
from datetime import date
from types import SimpleNamespace
from typing import Any, cast
from uuid import uuid4

import pytest
import requests
from meilisearch.errors import MeilisearchApiError, MeilisearchCommunicationError
from sqlalchemy import create_engine
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.api.job_search_parser import ParsedSearchClause
from app.database import Base
from app.models.crawl_job import CrawlJob
from app.models.crawl_job_listing import CrawlJobListing
from app.models.job import Job
from app.schemas.job_search import JobSearchLayerSchema, JobSearchScopeSchema
from app.search import meilisearch_service as ms_mod
from app.search.deterministic_order import apply_deterministic_lexical_order
from app.search.experience_bounds import (
    experience_levels_matching_window,
    normalize_experience_level,
)
from app.search.meilisearch_service import (
    MeilisearchSyncService,
    _build_in_filter,
    _escape_filter_string,
    _membership_filter,
    _try_index_write,
    encode_meilisearch_doc_id,
    sanitize_finite_vector,
)
from app.search.posted_date_filters import apply_posted_date_filters
from app.search.semantic_query import (
    build_semantic_candidate_scope,
    extract_meilisearch_query_text,
    extract_semantic_query_text,
    format_clauses_for_meilisearch,
)
from app.services.crawl_listing_deduplication_service import (
    APPROVED_CRAWL_JOB_SOURCES,
    CrawlListingDeduplicationService,
)


@compiles(PG_UUID, "sqlite")
def _compile_pg_uuid_sqlite(_type: Any, _compiler: Any, **_kwargs: Any) -> str:
    return "CHAR(32)"


def _api_error(code: str, message: str = "error", *, status_code: int = 404) -> MeilisearchApiError:
    response = requests.Response()
    response.status_code = status_code
    response._content = json.dumps({"code": code, "message": message}).encode("utf-8")
    return MeilisearchApiError(message, response)


def test_meilisearch_vector_and_filter_sanitization_edge_cases() -> None:
    assert sanitize_finite_vector(None) is None
    assert sanitize_finite_vector([]) is None
    assert sanitize_finite_vector([1.0, float("nan")]) is None
    assert sanitize_finite_vector([1.0, float("inf")]) is None
    assert sanitize_finite_vector([1.0, "not-a-float"]) is None
    assert sanitize_finite_vector([1, "2.5"]) == [1.0, 2.5]

    assert _escape_filter_string('a\\b"c') == '"a\\\\b\\"c"'
    assert _build_in_filter("id", ["1", 'x"2']) == 'id IN ["1", "x\\"2"]'
    assert _membership_filter([]) is None
    assert _membership_filter([{"db_id": None}, {"db_id": ""}]) is None
    assert _membership_filter(
        [{"db_id": "id-1"}, {"db_id": "id-1"}, {"db_id": None, "job_id": "legacy-2"}]
    ) == '(db_id IN ["id-1"] OR job_id IN ["legacy-2"])'

    doc_id = encode_meilisearch_doc_id("jobsdb:123/45")
    assert doc_id == encode_meilisearch_doc_id("jobsdb:123/45")
    assert "/" not in doc_id and "=" not in doc_id


def test_meilisearch_availability_probe_cache_and_try_index_write_fallbacks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = {"count": 0, "healthy": True}

    class _FakeClient:
        def __init__(self, *_args: Any, **_kwargs: Any) -> None:
            pass

        def health(self) -> dict[str, str]:
            calls["count"] += 1
            if not calls["healthy"]:
                raise requests.ConnectionError("meili down")
            return {"status": "available"}

    monkeypatch.setattr(ms_mod.meilisearch, "Client", _FakeClient)
    svc = MeilisearchSyncService(url="http://127.0.0.1:7700", api_key="test-key")

    assert svc.is_available(force_check=True) is True
    assert svc.is_available() is True
    assert calls["count"] == 1

    calls["healthy"] = False
    svc._invalidate_successful_probe()
    assert svc.is_available() is False
    assert calls["count"] == 2

    # SQLite session skips best-effort Meilisearch sync cleanly.
    sqlite_engine = create_engine("sqlite:///:memory:")
    factory = sessionmaker(bind=sqlite_engine)
    with factory() as sqlite_db:
        assert _try_index_write(sqlite_db, None, "sync", lambda _s: 99, 0) == 0

    # Communication errors invalidate healthy cache and return fallback cleanly.
    calls["healthy"] = True
    assert svc.is_available(force_check=True) is True

    def _raise_comm(_service: MeilisearchSyncService) -> int:
        raise MeilisearchCommunicationError("connection reset")

    assert _try_index_write(None, svc, "batch", _raise_comm, -1) == -1
    assert svc._probe_until == 0.0

    # Caller-owned active SQLAlchemy transactions must re-raise SQLAlchemyError.
    with factory() as active_db, active_db.begin():
        def _raise_sql(_service: MeilisearchSyncService) -> int:
            raise OperationalError("SELECT 1", {}, Exception("boom"))

        with pytest.raises(OperationalError):
            _try_index_write(active_db, svc, "sql-fail", _raise_sql, -1)


def test_get_similar_jobs_handles_api_codes_and_non_finite_scores(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    svc = MeilisearchSyncService(url="http://127.0.0.1:7700", api_key="test-key")
    assert svc.get_similar_jobs("job-1", limit=0) == []

    for benign_code in (
        "not_found_similar_id",
        "invalid_similar_id",
        "index_not_found",
        "invalid_similar_embedder",
    ):
        fake_idx = SimpleNamespace(
            get_similar_documents=lambda _p, code=benign_code: (_ for _ in ()).throw(_api_error(code))
        )
        monkeypatch.setattr(svc, "_client", SimpleNamespace(index=lambda _name, idx=fake_idx: idx))
        assert svc.get_similar_jobs("job-1", limit=5) == []

    err_idx = SimpleNamespace(
        get_similar_documents=lambda _p: (_ for _ in ()).throw(
            _api_error("internal_error", status_code=500)
        )
    )
    monkeypatch.setattr(svc, "_client", SimpleNamespace(index=lambda _name: err_idx))
    with pytest.raises(MeilisearchApiError):
        svc.get_similar_jobs("job-1", limit=5)

    ok_idx = SimpleNamespace(
        get_similar_documents=lambda _p: {
            "hits": [
                {"id": "d1", "db_id": "u1", "job_id": "j1", "title": "A", "_rankingScore": math.nan},
                {"id": "d2", "db_id": None, "job_id": "j2", "title": "B", "_rankingScore": 1.4},
                {"id": "d3", "db_id": "u3", "job_id": "j3", "title": "C", "_rankingScore": 0.1},
            ]
        }
    )
    monkeypatch.setattr(svc, "_client", SimpleNamespace(index=lambda _name: ok_idx))
    hits = svc.get_similar_jobs("job-1", limit=5)
    assert [hit.job_id for hit in hits] == ["j1", "j2", "j3"]
    assert hits[0].ranking_score == 0.5 and hits[0].cosine_score == 0.0
    assert hits[1].cosine_score == 1.0
    assert hits[2].cosine_score == 0.0


def test_search_bounds_posted_date_max_semantic_query_and_lexical_order() -> None:
    assert normalize_experience_level(None) == "not_specified"
    assert normalize_experience_level("  Intern ") == "internship"
    assert "mid_level" in experience_levels_matching_window(4, 6)
    assert "senior_level" in experience_levels_matching_window(12, None)
    assert "internship" not in experience_levels_matching_window(3, 5)

    engine = create_engine("sqlite:///:memory:")
    Base.metadata.create_all(engine, tables=[Job.__table__])
    factory = sessionmaker(bind=engine)
    with factory() as db:
        q = apply_posted_date_filters(
            db.query(Job),
            posted_date_from=date(2026, 1, 1),
            posted_date_to=date.max,
        )
        assert q.all() == []
        ordered = apply_deterministic_lexical_order(
            db.query(Job),
            prefix_job_ids=[uuid4()],
            sort_by="experience_asc",
        )
        sql = str(ordered.statement)
        assert "CASE" in sql and "ORDER BY" in sql

    clauses = [
        ParsedSearchClause(clause_type="phrase", value='a"b'),
        ParsedSearchClause(clause_type="exact", value="C++"),
        ParsedSearchClause(clause_type="term", value="   "),
        ParsedSearchClause(clause_type="term", value="python"),
    ]
    assert format_clauses_for_meilisearch(clauses) == '"ab" "C++" python'

    scope = JobSearchScopeSchema(
        layers=[
            JobSearchLayerSchema(client_id="l1", text_expression='"machine learning"'),
            JobSearchLayerSchema(client_id="l2", text_expression="=FastAPI backend"),
        ]
    )
    assert extract_meilisearch_query_text(scope, exclude_last_layer=True) == '"machine learning"'
    assert extract_semantic_query_text(scope) == "FastAPI backend"
    candidate_scope = build_semantic_candidate_scope(scope)
    assert candidate_scope.layers[-1].text_expression == ""
    assert scope.layers[-1].text_expression == "=FastAPI backend"


def test_crawl_listing_deduplication_service_fences_missing_status_and_counts() -> None:
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(engine, tables=[CrawlJob.__table__, CrawlJobListing.__table__, Job.__table__])
    factory = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)

    with factory() as db:
        service = CrawlListingDeduplicationService(db)
        with pytest.raises(ValueError, match="expected matched-row count"):
            service.run(execute=True, expected_matched_rows={})

        with pytest.raises(RuntimeError, match="do not exist"):
            service.run(execute=False)

        for crawl_job_id, source_site in APPROVED_CRAWL_JOB_SOURCES.items():
            db.add(
                CrawlJob(
                    id=cast(Any, crawl_job_id),
                    source_site=source_site,
                    trigger_type="manual",
                    status="running" if source_site == "jobsdb" else "completed",
                    request_payload={},
                )
            )
        db.commit()

        with pytest.raises(RuntimeError, match="must be completed before cleanup"):
            service.run(execute=False)

        for crawl_job_id in APPROVED_CRAWL_JOB_SOURCES:
            row = db.get(CrawlJob, cast(Any, crawl_job_id))
            assert row is not None
            row.status = "completed"
        db.commit()

        mismatch_expected = {crawl_job_id: 99 for crawl_job_id in APPROVED_CRAWL_JOB_SOURCES}
        with pytest.raises(RuntimeError, match="matched-row fence changed"):
            service.run(execute=True, expected_matched_rows=mismatch_expected)
