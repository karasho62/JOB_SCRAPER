"""Exact Source monetary tokens, real persistence and public range membership."""

import csv
from io import StringIO
import os

import pytest
from sqlalchemy import create_engine
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker

from app.database import Base
from app.models import Job
from app.repositories.job_repository import JobRepository
from app.services.jobsdb_detail_repair_service import JobsDBDetailRepairService
from app.utils.data_mapper import parse_salary_range
from tests.db_test_helpers import bootstrap_database
from tests import test_source_salary_currency as currency


broker = currency.broker
LABELS = [
    ("HK$25.5K - HK$30K per month", (25500, 30000, "HKD")),
    ("US$30.5K - US$40.25K per month", (30500, 40250, "USD")),
    ("HK$25,500.00 – HK$30,000.00", (25500, 30000, "HKD")),
    ("HK$0.001K", (1, 1, "HKD")),
    ("HK$0.000K", (0, 0, "HKD")),
    ("HK$2147483647.00", (2147483647, 2147483647, "HKD")),
    ("HK$30K to HK$40K", (30000, 40000, "HKD")),
    ("HK$30K至HK$40K", (30000, 40000, "HKD")),
    ("HK$25.50 per hour", (None, None, "HKD")),
    ("HK$25.5000000000000000000000000001K", (None, None, "HKD")),
    ("HK$2147483648", (None, None, "HKD")),
    ("HK$2147483.648K", (None, None, "HKD")),
    ("HK$-30K", (None, None, "HKD")),
    ("HK$25,50 - HK$30,000", (None, None, "HKD")),
    ("HK$25..5K - HK$30K", (None, None, "HKD")),
    ("HK$25.5.6K - HK$30K", (None, None, "HKD")),
    ("HK$30K - HK$20K", (None, None, "HKD")),
    ("HK$30K + HK$5K bonus", (None, None, "HKD")),
    ("HK$30K - HK$40K plus HK$5K bonus", (None, None, "HKD")),
    ("HK$30K - HK$invalid", (None, None, "HKD")),
    ("HK$25.5KK - HK$30K", (None, None, "HKD")),
    ("HK$25.5K - 30K", (None, None, "HKD")),
    ("$25.5K - $30K", (25500, 30000, None)),
    ("HK$25.5K - US$30K", (None, None, None)),
    ("HK$30K - negotiable", (None, None, "HKD")),
]


@pytest.mark.parametrize("label,expected", LABELS)
def test_source_salary_tokens_are_complete_exact_and_representable(label, expected):
    assert parse_salary_range(label) == expected


@pytest.fixture
def database():
    database_url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not database_url:
        pytest.skip("JOB_INTELLIGENCE_TEST_DATABASE_URL is not configured")
    if not (make_url(database_url).database or "").endswith("_test"):
        pytest.fail("Source salary amount tests require a dedicated *_test database")
    engine = create_engine(database_url)
    bootstrap_database(db_engine=engine)
    try:
        yield engine, sessionmaker(bind=engine)
    finally:
        Base.metadata.drop_all(engine)
        engine.dispose()


@pytest.mark.integration
@pytest.mark.parametrize("source", ["jobsdb", "ctgoodjobs", "offertoday"])
@pytest.mark.parametrize("label,expected", [LABELS[0], LABELS[8], LABELS[10], LABELS[13], LABELS[16], LABELS[22]])
def test_real_ingest_preserves_posting_and_public_amount_membership(database, broker, source, label, expected):
    job_id = currency.ingest(database, broker, label=label, source=source)
    # ADR 0007 keeps the native marker empty while monthly filters use the HK projection.
    inferred = label == "$25.5K - $30K"
    effective_currency = "HKD" if inferred else expected[2]
    with database[1]() as db:
        job = db.get(Job, job_id)
        assert (job.salary_min, job.salary_max, job.salary_currency) == expected
        assert job.salary_range == label
        assert job.effective_salary_currency == effective_currency
        assert job.currency_inferred is inferred
    with currency.client_for(database[1]) as client:
        detail = client.get(f"/api/jobs/{job_id}")
        assert detail.status_code == 200, detail.text
        assert tuple(detail.json()[key] for key in ("salary_min", "salary_max", "salary_currency")) == expected
        assert detail.json()["salary_range"] == label
        unfiltered = client.post("/api/jobs/search", json=currency.scope())
        assert unfiltered.status_code == 200 and unfiltered.json()["total"] == 1
        export = client.post("/api/jobs/search/export", json=currency.scope())
        assert export.status_code == 200, export.text
        row = list(csv.DictReader(StringIO(export.text)))[0]
        assert row["salary_range"] == label
        assert [row[key] for key in ("salary_min", "salary_max", "salary_currency")] == [
            str(expected[0]) if expected[0] is not None else "",
            str(expected[1]) if expected[1] is not None else "", expected[2] or "",
        ]
        for point in (10000, 25500, 30000, 30001):
            filters = {"salary_min": point, "salary_max": point}
            matched = int(effective_currency == "HKD" and expected[0] is not None
                          and expected[0] <= point <= expected[1])
            for result in (client.post("/api/jobs/search", json=currency.scope(filters)),
                           client.get("/api/jobs/search", params=filters)):
                assert result.status_code == 200, result.text
                assert result.json()["total"] == matched
            facets = client.post("/api/jobs/search/facets", json=currency.scope(filters))
            assert facets.status_code == 200, facets.text
            assert next(item["count"] for item in facets.json()["sources"] if item["id"] == source) == matched
            export = client.post("/api/jobs/search/export", json=currency.scope(filters))
            assert export.status_code == 200, export.text
            assert len(list(csv.DictReader(StringIO(export.text)))) == matched


@pytest.mark.integration
@pytest.mark.parametrize("label,expected", [LABELS[0], LABELS[8], LABELS[10], LABELS[13], LABELS[16]])
def test_jobsdb_repair_and_rollback_preserve_exact_amount_facts(database, broker, label, expected):
    job_id = currency.ingest(database, broker, label="HK$30,000 - HK$40,000")
    with database[1]() as db:
        job = db.get(Job, job_id)
        data = {"salary": label, "source_attribute_evidence": currency.canonical()["source_attribute_evidence"]}
        JobsDBDetailRepairService(db).apply_parsed_detail(job, data)
        db.flush()
        assert (job.salary_min, job.salary_max, job.salary_currency) == expected
        db.rollback()
        job = db.get(Job, job_id)
        assert (job.salary_min, job.salary_max) == (30000, 40000)
        JobsDBDetailRepairService(db).apply_parsed_detail(job, data)
        db.commit()
    with database[1]() as db:
        job = db.get(Job, job_id)
        assert (job.salary_min, job.salary_max, job.salary_currency) == expected
        assert job.salary_range == label


@pytest.mark.parametrize("label,expected", [LABELS[0], LABELS[1], LABELS[10], LABELS[13]])
def test_all_direct_and_compatibility_label_consumers_retain_exact_amounts(label, expected):
    currency.test_all_compatibility_mappers_and_direct_offertoday_keep_evidence(label, expected)


@pytest.mark.integration
def test_source_salary_update_skip_and_rollback_retain_transaction_ownership(database, broker):
    job_id = currency.ingest(database, broker, label="HK$30,000 - HK$40,000")
    with database[1]() as db:
        job = db.get(Job, job_id)
        data = {"source_site": job.source_site, "source_job_id": job.source_job_id,
                "job_id": job.job_id, "company_id": job.company_id, "title": job.title,
                "salary_range": LABELS[0][0], "salary_min": 25500, "salary_max": 30000, "salary_currency": "HKD"}
        skipped, action = JobRepository().upsert_source_job(db, data, skip_existing=True, auto_commit=False)
        assert action == "skipped" and skipped.salary_min == 30000
        updated, action = JobRepository().upsert_source_job(db, data, auto_commit=False)
        assert action == "updated" and updated.salary_min == 25500
        db.rollback()
        assert db.get(Job, job_id).salary_min == 30000
        JobRepository().upsert_source_job(db, data, auto_commit=False)
        db.commit()
    with database[1]() as db:
        assert db.get(Job, job_id).salary_min == 25500
