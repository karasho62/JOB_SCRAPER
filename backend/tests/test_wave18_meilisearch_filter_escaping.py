"""Wave 18C regression tests for Meilisearch filter escaping, empty/whitespace collections, and sort total-ordering guards."""

from __future__ import annotations

from typing import Any, cast

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from app.database import Base
from app.models.company import Company
from app.models.job import Job
from app.schemas.job_search import (
    JobSearchFiltersSchema,
    JobSearchLayerSchema,
    JobSearchScopeSchema,
)
from app.search.meilisearch_service import (
    _build_in_filter,
    _escape_filter_string,
    _resolve_meilisearch_sort,
    _sort_ranked_hits,
    build_meilisearch_filter,
)


def _sqlite_location_session() -> Session:
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(engine, tables=(Company.__table__, Job.__table__))
    return sessionmaker(bind=engine)()


def test_escape_filter_string_handles_quotes_backslashes_parens_and_control_chars() -> None:
    payload = 'HK (Central) \\ "Tower"\nLine2\r\tEnd\x00\x07\x1b\x7f'
    escaped = _escape_filter_string(payload)
    assert escaped == '"HK (Central) \\\\ \\"Tower\\"\\nLine2\\r\\tEnd"'
    assert "\x00" not in escaped
    assert "\n" not in escaped
    assert "\r" not in escaped
    assert "\t" not in escaped

    injection_attempt = 'jobsdb" OR db_id != "'
    assert _escape_filter_string(injection_attempt) == '"jobsdb\\" OR db_id != \\""'


def test_build_in_filter_validates_field_names_and_supports_empty_sequences() -> None:
    assert _build_in_filter("source_site", []) == "source_site IN []"
    assert (
        _build_in_filter("company.industry_code", ['fin"a', "tech\\b"])
        == 'company.industry_code IN ["fin\\"a", "tech\\\\b"]'
    )

    for bad_field in (
        "",
        "   ",
        "123bad",
        "source_site = 1 OR id",
        "field\ninjected",
        "field;drop",
    ):
        with pytest.raises(ValueError, match="Invalid Meilisearch filter field name"):
            _build_in_filter(bad_field, ["jobsdb"])


def test_build_meilisearch_filter_omits_whitespace_lists_and_rejects_bool_numerics() -> None:
    blank_filters = JobSearchFiltersSchema.model_construct(
        source_site=cast(Any, "   "),
        source_sites=cast(Any, ["  ", "\t", ""]),
        country_code="  ",
        employer_kind=cast(Any, "   "),
        source_classification_ids=["  ", ""],
        employment_type_codes=cast(Any, ["   "]),
        district=" \n ",
        region=" \r ",
        location="   ",
        effective_salary_currency="   ",
        experience_years_from=cast(Any, True),
        experience_years_to=cast(Any, False),
        salary_min=cast(Any, True),
        salary_max=cast(Any, False),
    )
    blank_scope = JobSearchScopeSchema.model_construct(
        layers=[
            JobSearchLayerSchema.model_construct(
                client_id="l1",
                text_expression="",
                structured_filters=blank_filters,
            )
        ]
    )
    assert build_meilisearch_filter(blank_scope) == (None, False)

    dirty_filters = JobSearchFiltersSchema.model_construct(
        source_sites=cast(Any, ["  ", " jobsdb ", "jobsdb", "linkedin"]),
        country_code=" hk ",
        district='Central "A"\nDistrict\x00',
        source_classification_ids=[" ", "jobsdb:it", "jobsdb:it"],
        employment_type_codes=cast(Any, ["  ", "full_time"]),
    )
    dirty_scope = JobSearchScopeSchema.model_construct(
        layers=[
            JobSearchLayerSchema.model_construct(
                client_id="l1",
                text_expression="",
                structured_filters=dirty_filters,
            )
        ]
    )
    expr, impossible = build_meilisearch_filter(dirty_scope)
    assert impossible is False
    assert expr == (
        'source_site IN ["jobsdb", "linkedin"] '
        'AND country_code = "HK" '
        'AND source_classification_ids IN ["jobsdb:it"] '
        'AND employment_type_codes IN ["full_time"] '
        'AND district = "Central \\"A\\"\\nDistrict"'
    )


def test_build_meilisearch_filter_location_escapes_sql_wildcards_and_quotes() -> None:
    db = _sqlite_location_session()
    try:
        company = Company(
            company_id="manual:co-loc",
            source_site="manual",
            source_company_id="co-loc",
            name="Loc Corp",
        )
        db.add(company)
        db.flush()
        db.add_all(
            [
                Job(
                    job_id="manual:loc-1",
                    source_site="manual",
                    source_job_id="loc-1",
                    company_id=company.id,
                    title="Engineer",
                    location='100% "Central"\nHK\\Suite_1',
                ),
                Job(
                    job_id="manual:loc-2",
                    source_site="manual",
                    source_job_id="loc-2",
                    company_id=company.id,
                    title="Other",
                    location="1000 Central HK Suite 1",
                ),
            ]
        )
        db.commit()

        scope = JobSearchScopeSchema(
            layers=[
                JobSearchLayerSchema(
                    client_id="l1",
                    structured_filters=JobSearchFiltersSchema(location='100% "Central"'),
                )
            ]
        )
        expr, impossible = build_meilisearch_filter(scope, db=db)
        assert impossible is False
        assert expr == 'location IN ["100% \\"Central\\"\\nHK\\\\Suite_1"]'
    finally:
        db.close()


def test_sort_ranked_hits_places_bool_nan_inf_and_invalid_values_last() -> None:
    hits: list[dict[str, Any]] = [
        {"job_id": "nan-num", "posted_date_ts": float("nan")},
        {"job_id": "bool-true", "posted_date_ts": True},
        {"job_id": "inf-num", "posted_date_ts": float("inf")},
        {"job_id": "valid-low", "posted_date_ts": 100},
        {"job_id": "bad-str", "posted_date_ts": "not-a-num"},
        {"job_id": "valid-high", "posted_date_ts": 300},
        {"job_id": "nan-str", "posted_date_ts": "nan"},
        {"job_id": "none-val", "posted_date_ts": None},
    ]

    desc_ids = [
        hit["job_id"] for hit in _sort_ranked_hits(hits, ["posted_date_ts:desc"])
    ]
    assert desc_ids == [
        "valid-high",
        "valid-low",
        "nan-num",
        "bool-true",
        "inf-num",
        "bad-str",
        "nan-str",
        "none-val",
    ]

    asc_ids = [
        hit["job_id"] for hit in _sort_ranked_hits(hits, ["posted_date_ts:asc"])
    ]
    assert asc_ids == [
        "valid-low",
        "valid-high",
        "nan-num",
        "bool-true",
        "inf-num",
        "bad-str",
        "nan-str",
        "none-val",
    ]

    # Empty directives preserve input order cleanly
    assert [hit["job_id"] for hit in _sort_ranked_hits(hits, [" :desc "])] == [
        hit["job_id"] for hit in hits
    ]
    assert (
        _resolve_meilisearch_sort("relevance", effective_mode="lexical", query_text="   ")
        == ["posted_date_ts:desc", "created_at_ts:desc"]
    )
    assert (
        _resolve_meilisearch_sort("relevance", effective_mode="lexical", query_text="python")
        is None
    )
    assert (
        _resolve_meilisearch_sort(cast(Any, True), effective_mode="lexical", query_text="")
        is None
    )
