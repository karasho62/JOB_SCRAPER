"""Wave 22B regression tests for CSV formula injection, lone-surrogate Unicode, and export bounds (Refs #665)."""

from __future__ import annotations

import csv
from io import StringIO
from types import SimpleNamespace
from typing import Any, cast
from uuid import uuid4

from fastapi import HTTPException
import pytest

from app.api.jobs_routes import export as export_api
from app.search.csv_export import JobSearchCsvExport
from app.services.linkedin_keyword_catalog import LinkedInKeywordCatalog
from app.services.offertoday_keyword_catalog import OfferTodayKeywordCatalog


@pytest.mark.parametrize(
    ("raw_value", "expected_prefix"),
    [
        ("=CMD|'/C calc'!A0", "'=CMD|'/C calc'!A0"),
        ("+SUM(1,2)", "'+SUM(1,2)"),
        ("-2+3", "'-2+3"),
        ("@SUM(1+1)*cmd|' /C calc'!A0", "'@SUM(1+1)*cmd|' /C calc'!A0"),
        ("\t=1+1", "'\t=1+1"),
        ("\r=1+1", "'\r=1+1"),
        ("   =HYPERLINK(\"https://evil.example\")", "'   =HYPERLINK(\"https://evil.example\")"),
    ],
)
def test_job_export_neutralizes_spreadsheet_formula_injection_cells(
    raw_value: str,
    expected_prefix: str,
) -> None:
    row = {name: "" for name in export_api.JOB_SEARCH_EXPORT_FIELDNAMES}
    row.update(
        {
            "job_id": "jobsdb:formula-1",
            "title": raw_value,
            "company_name": "Safe Co",
        }
    )

    csv_text = export_api._serialize_export_rows([row])
    parsed = list(csv.DictReader(StringIO(csv_text, newline="")))
    assert len(parsed) == 1
    assert parsed[0]["title"] == expected_prefix
    assert parsed[0]["company_name"] == "Safe Co"


def test_job_export_sanitizes_lone_surrogates_and_nul_bytes_for_utf8_response() -> None:
    row = {name: "" for name in export_api.JOB_SEARCH_EXPORT_FIELDNAMES}
    row.update(
        {
            "job_id": "jobsdb:surrogate-1",
            "title": "Backend \ud800 Engineer\x00",
            "description_text": "Line\udfffText",
        }
    )

    response = export_api._build_csv_export_response([row])
    encoded = bytes(response.body)
    decoded = encoded.decode("utf-8")
    parsed = list(csv.DictReader(StringIO(decoded, newline="")))
    assert len(parsed) == 1
    assert parsed[0]["title"] == "Backend \ufffd Engineer"
    assert parsed[0]["description_text"] == "Line\ufffdText"

    raw_response = export_api._csv_export_response(
        JobSearchCsvExport(content="job_id,title\r\n1,Role\ud800\x00\r\n", row_count=1)
    )
    assert bytes(raw_response.body).decode("utf-8") == "job_id,title\r\n1,Role\ufffd\r\n"


def test_job_export_guards_missing_skill_state_and_invalid_row_count() -> None:
    job = SimpleNamespace(
        id=uuid4(),
        job_id="jobsdb:missing-skill-key",
        source_site="jobsdb",
        source_job_id="missing-skill-key",
        title="Platform Engineer",
        location="Hong Kong",
        employment_type=None,
        posted_date=None,
        expiry_date=None,
        is_expired=None,
        salary_range=None,
        salary_min=None,
        salary_max=None,
        salary_currency=None,
        source_classification_name=None,
        source_subclassification_name=None,
        ai_summary=None,
        experience_level=None,
        experience_min_years=None,
        experience_max_years=None,
        experience_summary=None,
        description=None,
        raw_data=None,
    )

    class _EmptyProductReader:
        def __init__(self, _db: Any) -> None:
            pass

        def get_governed_skill_name_states(self, _job_ids: list[Any]) -> dict[Any, Any]:
            return {}

    original_reader = export_api.JobIntelligenceProductReadModel
    cast(Any, export_api).JobIntelligenceProductReadModel = _EmptyProductReader
    try:
        rows = export_api._build_export_rows_from_results(
            [(job, None)],
            db=cast(Any, object()),
        )
    finally:
        cast(Any, export_api).JobIntelligenceProductReadModel = original_reader

    assert len(rows) == 1
    assert rows[0]["skills"] == ""

    for bad_count in (-1, cast(Any, True), cast(Any, False)):
        with pytest.raises(HTTPException) as exc_info:
            export_api._validate_export_row_limit(bad_count)
        assert exc_info.value.status_code == 422


def test_keyword_catalog_exports_guard_formulas_and_lone_surrogates() -> None:
    class _FakeOfferTodayCatalog(OfferTodayKeywordCatalog):
        def __init__(self) -> None:
            pass

        def list_entries(self) -> tuple[dict[str, Any], ...]:
            return (
                {
                    "classification_id": "offertoday:1",
                    "classification_label": "Tech",
                    "keyword": "=1+1",
                    "enabled": True,
                    "notes": "Bad\ud800Note\x00",
                    "last_new_job_ids": 2,
                    "last_duplicate_rate": 0.5,
                    "last_run_at": None,
                },
            )

    class _FakeLinkedInCatalog(LinkedInKeywordCatalog):
        def __init__(self) -> None:
            pass

        def list_entries(self) -> tuple[dict[str, Any], ...]:
            return (
                {
                    "classification_id": "linkedin:it",
                    "classification_label": "@Tech",
                    "keyword": "python\ud800",
                    "enabled": False,
                    "notes": "+cmd",
                    "last_new_job_ids": 0,
                    "last_duplicate_rate": None,
                    "last_run_at": None,
                },
            )

    ot_csv = _FakeOfferTodayCatalog().export_csv()
    ot_rows = list(csv.DictReader(StringIO(ot_csv, newline="")))
    assert ot_rows[0]["keyword"] == "'=1+1"
    assert ot_rows[0]["notes"] == "Bad\ufffdNote"
    ot_csv.encode("utf-8")

    li_csv = _FakeLinkedInCatalog().export_csv()
    li_rows = list(csv.DictReader(StringIO(li_csv, newline="")))
    assert li_rows[0]["classification_label"] == "'@Tech"
    assert li_rows[0]["keyword"] == "python\ufffd"
    assert li_rows[0]["notes"] == "'+cmd"
    li_csv.encode("utf-8")
