"""Stage 3 tests: shared SEEK SG adapter, multi-currency, HK/SG locations, and agency separation."""

from __future__ import annotations

import asyncio
import json
import os
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any, cast
from uuid import uuid4

import httpx
import pytest
from sqlalchemy import create_engine
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.api.jobs_routes.search import _build_search_response_from_results
from app.database import Base
from app.job_intelligence.source_attributes.adapters import (
    JobsDBSourceEvidenceAdapter,
    JobStreetSGSourceEvidenceAdapter,
    SeekSourceEvidenceAdapter,
)
from app.job_intelligence.source_attributes.rebuild import (
    SourceJobAttributeRebuildInspector,
)
from app.models.canonical_employer import CanonicalEmployer, CompanyIndustry
from app.models.company import Company
from app.models.job import Job
from app.models.manual_job import ManualJobEvidence
from app.models.related_jobs_snapshot import (
    JobRelatedJobsSnapshot,
    JobRelatedJobsSnapshotItem,
)
from app.models.source_job_attributes import (
    EmploymentType,
    JobEmploymentType,
    JobSourceAttributeProjection,
    JobSourceClassificationPath,
    JobSourceClassificationPathNode,
)
from app.schemas.job_search import (
    JobSearchFiltersSchema,
    JobSearchLayerSchema,
    JobSearchRequestSchema,
    JobSearchScopeSchema,
)
from app.scraper.access_block import classify_public_access_evidence
from app.scraper.manual_action import ManualActionRequiredError
from app.search.meilisearch_service import (
    MEILISEARCH_FILTERABLE_ATTRIBUTES,
    MeilisearchSyncService,
    build_job_document,
    build_meilisearch_filter,
)
from app.services.retrieval_service import RetrievalService
from app.services.source_classification_registry import (
    ObservedSourceClassification,
    SourceClassificationRegistry,
    build_source_classification_adapters,
)
from app.source_classifications.adapters import (
    JobsDBSourceClassificationAdapter,
    JobStreetSGSourceClassificationAdapter,
    SeekSourceClassificationAdapter,
)
from app.sources.contracts import (
    build_seek_canonical_job,
    build_seek_listing_canonical_job,
)
from app.sources.jobsdb.parsers import (
    parse_detail_page as parse_jobsdb_detail_page,
)
from app.sources.jobsdb.parsers import (
    parse_search_response as parse_jobsdb_search_response,
)
from app.sources.jobsdb.request import (
    build_jobsdb_search_params,
    build_jobsdb_search_url,
)
from app.sources.seek import (
    JOBSDB_HK_CONFIG,
    JOBSTREET_SG_CONFIG,
    SEEK_SITES,
    build_seek_search_params,
    build_seek_search_url,
    fetch_seek_detail_html,
    fetch_seek_listing_page,
    get_seek_site_config,
    parse_seek_detail_page,
    parse_seek_search_response,
)
from app.utils.data_mapper import (
    map_scraped_company_to_db,
    map_scraped_job_to_db,
    parse_salary_range,
)
from app.utils.location_normalizer import normalize_location
from app.utils.salary_currency import (
    detect_salary_period,
    resolve_effective_salary_and_monthly,
    salary_currency_evidence,
)
from app.workflows.ingest_service import JobIngestService


@compiles(PG_UUID, "sqlite")
def _compile_uuid_for_sqlite(_type, _compiler, **_kwargs):
    return "CHAR(32)"


MEILI_URL = os.getenv("MEILISEARCH_URL", "http://127.0.0.1:7700")
MEILI_KEY = os.getenv("MEILISEARCH_MASTER_KEY", "dev_meili_master_key_change_me")


# ---------------------------------------------------------------------------
# 1. Shared SEEK Platform Adapter & JobStreet Singapore
# ---------------------------------------------------------------------------


def test_seek_site_configs_and_isolated_profiles() -> None:
    assert set(SEEK_SITES) == {"jobsdb", "jobstreet_sg"}
    assert get_seek_site_config("jobsdb") is JOBSDB_HK_CONFIG
    assert get_seek_site_config("JOBSTREET_SG") is JOBSTREET_SG_CONFIG
    assert JOBSDB_HK_CONFIG.profile_dir != JOBSTREET_SG_CONFIG.profile_dir
    assert JOBSTREET_SG_CONFIG.base_url == "https://sg.jobstreet.com"
    assert (
        JOBSTREET_SG_CONFIG.listing_api_url
        == "https://sg.jobstreet.com/api/jobsearch/v5/search"
    )
    assert JOBSTREET_SG_CONFIG.site_key == "SG-Main"
    assert JOBSTREET_SG_CONFIG.locale == "en-SG"
    assert JOBSTREET_SG_CONFIG.country_code == "SG"
    assert JOBSTREET_SG_CONFIG.default_currency == "SGD"
    assert (
        JOBSTREET_SG_CONFIG.job_detail_url("jobstreet_sg:88001")
        == "https://sg.jobstreet.com/job/88001"
    )

    with pytest.raises(KeyError):
        get_seek_site_config("unknown_seek_market")


def test_seek_search_params_and_jobsdb_backward_compat_shim() -> None:
    sg_params = build_seek_search_params(6281, site_config=JOBSTREET_SG_CONFIG, page=2)
    assert sg_params == {
        "siteKey": "SG-Main",
        "sourcesystem": "houston",
        "classification": 6281,
        "pageSize": 32,
        "page": 2,
        "locale": "en-SG",
        "sortmode": "ListedDate",
    }
    sg_url = build_seek_search_url(6281, site_config="jobstreet_sg", page=1)
    assert sg_url.startswith("https://sg.jobstreet.com/api/jobsearch/v5/search?")
    assert "siteKey=SG-Main" in sg_url
    assert "locale=en-SG" in sg_url
    assert "classification=6281" in sg_url

    hk_params = build_jobsdb_search_params(6281, page=1)
    assert hk_params["siteKey"] == "HK-Main"
    assert hk_params["locale"] == "en-HK"
    assert build_jobsdb_search_url(6281).startswith(
        "https://hk.jobsdb.com/api/jobsearch/v5/search?"
    )


def test_jobstreet_sg_golden_listing_and_redux_detail_parsing() -> None:
    listing_payload = {
        "totalCount": 1,
        "data": [
            {
                "id": "88001",
                "title": "Senior Backend Engineer",
                "companyName": "Merlion Cloud Pte Ltd",
                "advertiser": {"id": "998877", "description": "Merlion Cloud Pte Ltd"},
                "locations": [{"label": "Jurong East, West", "countryCode": "SG"}],
                "salaryLabel": "$5,500 - $7,500 per month",
                "listingDate": "2026-11-28T09:00:00Z",
                "teaser": "Build distributed payment pipelines.",
                "bulletPoints": ["Go & Python", "Hybrid work"],
                "workTypes": ["Full-time", "Permanent"],
                "workArrangements": {"data": [{"label": {"text": "Hybrid"}}]},
                "classifications": [
                    {
                        "classification": {
                            "id": "6281",
                            "description": "Information & Communication Technology",
                        },
                        "subclassification": {
                            "id": "6287",
                            "description": "Developers/Programmers",
                        },
                    }
                ],
            }
        ],
    }

    parsed_listing = parse_seek_search_response(
        listing_payload, site_config=JOBSTREET_SG_CONFIG
    )
    assert parsed_listing["source_site"] == "jobstreet_sg"
    assert parsed_listing["total_count"] == 1
    item = parsed_listing["jobs"][0]
    assert item["source_site"] == "jobstreet_sg"
    assert item["country_code"] == "SG"
    assert item["location"] == "Jurong East, West"

    evidence = item["source_attribute_evidence"]
    assert evidence["source_site"] == "jobstreet_sg"
    path_ids = [
        [node["source_classification_id"] for node in path["nodes"]]
        for path in evidence["classification_paths"]
    ]
    assert path_ids == [["jobstreet_sg:6281", "jobstreet_sg:6287"]]
    assert (
        evidence["classification_paths"][0]["provenance"]["source_site"]
        == "jobstreet_sg"
    )
    assert evidence["employment_labels"][0]["mapping_id"] == "jobstreet_sg-label-v1:full-time"

    listing_canonical = build_seek_listing_canonical_job(
        item,
        source_url="https://sg.jobstreet.com/job/88001",
        source_site="jobstreet_sg",
    )
    assert listing_canonical.source_site == "jobstreet_sg"
    assert listing_canonical.source_job_id == "88001"

    redux_payload = {
        "jobdetails": {
            "result": {
                "job": {
                    "title": "Senior Backend Engineer",
                    "abstract": "Build payment systems in Singapore.",
                    "content": "<p>Design &amp; operate APIs.</p>",
                    "location": {"label": "Raffles Place", "countryCode": "SG"},
                    "workTypes": {"label": "Full-time"},
                    "salary": "SGD 72,000 - 84,000 per annum",
                    "listedAt": {"dateTimeUtc": "2026-11-28T09:00:00Z"},
                    "expiresAt": {"dateTimeUtc": "2026-12-28T09:00:00Z"},
                    "isExpired": False,
                    "advertiser": {"id": "998877", "name": "Merlion Cloud Pte Ltd"},
                    "status": "ACTIVE",
                    "tracking": {
                        "classificationInfo": {
                            "classificationId": "6281",
                            "classification": "Information & Communication Technology",
                            "subClassificationId": "6289",
                            "subClassification": "Engineering - Software",
                        }
                    },
                }
            }
        }
    }
    detail_html = (
        "<html><head><title>Job</title></head><body>"
        f"<script>window.SEEK_REDUX_DATA = {json.dumps(redux_payload)};</script>"
        "</body></html>"
    )
    parsed_detail = parse_seek_detail_page(
        detail_html, job_id="88001", site_config=JOBSTREET_SG_CONFIG
    )
    assert parsed_detail is not None
    assert parsed_detail["source_site"] == "jobstreet_sg"
    assert parsed_detail["country_code"] == "SG"
    assert parsed_detail["description_html"] == "<p>Design & operate APIs.</p>"
    detail_ev = parsed_detail["source_attribute_evidence"]
    assert detail_ev["source_site"] == "jobstreet_sg"
    assert [
        [n["source_classification_id"] for n in p["nodes"]]
        for p in detail_ev["classification_paths"]
    ] == [["jobstreet_sg:6281", "jobstreet_sg:6289"]]
    assert (
        detail_ev["classification_paths"][0]["provenance"]["source_site"]
        == "jobstreet_sg"
    )

    detail_canonical = build_seek_canonical_job(
        parsed_detail,
        source_url="https://sg.jobstreet.com/job/88001",
    )
    assert detail_canonical.source_site == "jobstreet_sg"
    assert detail_canonical.salary_range == "SGD 72,000 - 84,000 per annum"

    # Backward-compatible jobsdb shims still emit source_site="jobsdb" and jobsdb:<id>
    hk_parsed = parse_jobsdb_search_response(listing_payload)
    assert hk_parsed["jobs"][0]["source_attribute_evidence"]["source_site"] == "jobsdb"
    hk_detail = parse_jobsdb_detail_page(detail_html, job_id="88001")
    assert hk_detail is not None
    assert hk_detail["source_attribute_evidence"]["source_site"] == "jobsdb"


def test_jobstreet_cloudflare_block_classification_and_httpx_manual_action() -> None:
    evidence = classify_public_access_evidence(
        status_code=403,
        final_url="https://sg.jobstreet.com/job/88001",
        title="Attention Required! | Cloudflare",
        text="Sorry, you have been blocked. You are unable to access jobstreet.com",
    )
    assert evidence is not None
    assert evidence.classification == "source_blocked"

    exact_marker = classify_public_access_evidence(
        status_code=403,
        final_url="https://sg.jobstreet.com/api/jobsearch/v5/search",
        text="You are unable to access jobstreet.com at this time.",
    )
    assert exact_marker is not None
    assert exact_marker.classification == "source_blocked"
    assert exact_marker.reason == "jobstreet_access_blocked"

    def blocked_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            403,
            headers={"content-type": "text/html"},
            text=(
                "<html><title>Blocked</title>"
                "<body>You are unable to access jobstreet.com</body></html>"
            ),
            request=request,
        )

    async def _run_blocked_fetches() -> None:
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(blocked_handler)
        ) as client:
            with pytest.raises(ManualActionRequiredError) as listing_exc:
                await fetch_seek_listing_page(
                    6281, site_config=JOBSTREET_SG_CONFIG, client=client
                )
            assert listing_exc.value.source_site == "jobstreet_sg"
            assert listing_exc.value.classification == "source_blocked"

            with pytest.raises(ManualActionRequiredError) as detail_exc:
                await fetch_seek_detail_html(
                    "88001", site_config=JOBSTREET_SG_CONFIG, client=client
                )
            assert detail_exc.value.source_site == "jobstreet_sg"
            assert detail_exc.value.classification == "source_blocked"

    asyncio.run(_run_blocked_fetches())


def test_seek_classification_adapter_registry_and_smoke() -> None:
    adapters = build_source_classification_adapters()
    assert "jobsdb" in adapters
    assert "jobstreet_sg" in adapters
    assert isinstance(adapters["jobsdb"], JobsDBSourceClassificationAdapter)
    assert isinstance(adapters["jobstreet_sg"], SeekSourceClassificationAdapter)

    sg_adapter = JobStreetSGSourceClassificationAdapter()
    catalog = sg_adapter.discover()
    assert catalog.source_site == "jobstreet_sg"
    nodes = {node.classification_id: node for node in catalog.nodes}
    assert "jobstreet_sg:6281" in nodes
    compiled = sg_adapter.compile(nodes["jobstreet_sg:6281"])
    assert len(compiled) == 1
    assert compiled[0].adapter == "jobstreet_sg.classification"
    assert compiled[0].classification_id == "jobstreet_sg:6281"

    # Registry validation accepts jobstreet_sg observations
    SourceClassificationRegistry._validate(
        "jobstreet_sg",
        [
            ObservedSourceClassification(
                classification_id="jobstreet_sg:6281",
                native_id="6281",
                label="Information & Communication Technology",
                depth=0,
            )
        ],
    )

    def ok_handler(request: httpx.Request) -> httpx.Response:
        assert request.url.host == "sg.jobstreet.com"
        assert request.url.params["siteKey"] == "SG-Main"
        assert request.url.params["locale"] == "en-SG"
        assert request.url.params["classification"] == "6281"
        return httpx.Response(
            200,
            headers={"content-type": "application/json"},
            json={"totalCount": 5, "data": []},
            request=request,
        )

    smoke_adapter = SeekSourceClassificationAdapter(
        JOBSTREET_SG_CONFIG,
        client_factory=lambda: httpx.AsyncClient(
            transport=httpx.MockTransport(ok_handler)
        ),
    )
    smoke_result = asyncio.run(smoke_adapter.smoke(compiled[0]))
    assert smoke_result["status"] == "passed"
    assert smoke_result["site_key"] == "SG-Main"


def test_source_attributes_rebuild_explicit_source_dispatch_map() -> None:
    raw_sg_payload = {
        "classifications": [
            {
                "classification": {
                    "id": "6281",
                    "description": "Information & Communication Technology",
                }
            }
        ],
        "workTypes": ["Full-time"],
    }
    recovered = SourceJobAttributeRebuildInspector._recover_preserved_raw_evidence(
        raw_sg_payload,
        source_site="jobstreet_sg",
        evidence_ref={"kind": "job-raw-data"},
        captured_at=datetime(2026, 11, 29, tzinfo=UTC),
    )
    assert recovered is not None
    assert recovered.source_site == "jobstreet_sg"
    assert (
        recovered.classification_paths[0].nodes[0].source_classification_id
        == "jobstreet_sg:6281"
    )

    with pytest.raises(KeyError, match="Unsupported source_site"):
        SourceJobAttributeRebuildInspector._recover_preserved_raw_evidence(
            raw_sg_payload,
            source_site="unknown_board",
            evidence_ref={"kind": "job-raw-data"},
            captured_at=datetime(2026, 11, 29, tzinfo=UTC),
        )

    # Confirm explicit subclass & base parameterized adapters match
    assert SeekSourceEvidenceAdapter("jobstreet_sg").source_site == "jobstreet_sg"
    assert JobStreetSGSourceEvidenceAdapter().source_site == "jobstreet_sg"
    assert JobsDBSourceEvidenceAdapter().source_site == "jobsdb"


# ---------------------------------------------------------------------------
# 2. Multi-Currency, Bare-$ Outlier Guard & Normalized Monthly Salary
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("label", "expected"),
    [
        ("S$5,000 - S$7,000 per month", (5000, 7000, "SGD")),
        ("SG$5,000 - SG$7,000 per month", (5000, 7000, "SGD")),
        ("SGD 4,000 - 6,000", (4000, 6000, "SGD")),
        ("SGD 72,000 - 84,000 per annum", (72000, 84000, "SGD")),
        ("SGD 5,000 - SGD 7,000 per month", (5000, 7000, "SGD")),
        ("A$8,000 - A$10,000 per month", (8000, 10000, "AUD")),
        ("AU$8,000 - AU$10,000 per month", (8000, 10000, "AUD")),
        ("CA$7,000 - CA$9,000 per month", (7000, 9000, "CAD")),
        ("$5,000 - $7,000 per month", (5000, 7000, None)),
    ],
)
def test_multi_currency_and_iso_range_parsing(
    label: str, expected: tuple[int | None, int | None, str | None]
) -> None:
    assert parse_salary_range(label) == expected


@pytest.mark.parametrize(
    ("label", "expected_period"),
    [
        ("S$5,000 - S$7,000 per month", "monthly"),
        ("HK$30,000 /mo", "monthly"),
        ("HK$35,000 p.m.", "monthly"),
        ("月薪 HK$40,000", "monthly"),
        ("SGD 72,000 - 84,000 per annum", "annual"),
        ("$120,000 per year", "annual"),
        ("SGD 96,000 /yr", "annual"),
        ("HK$600,000 p.a.", "annual"),
        ("年薪 HK$720,000", "annual"),
        ("S$300 per day", "daily"),
        ("S$25 per hour", "hourly"),
        ("SGD 4,000 - 6,000", None),
    ],
)
def test_detect_salary_period(label: str, expected_period: str | None) -> None:
    assert detect_salary_period(label) == expected_period


def test_source_vs_effective_currency_outlier_guard_and_monthly_normalization() -> None:
    # 1. Explicit S$ monthly
    s_min, s_max, s_curr = parse_salary_range("S$5,000 - S$7,000 per month")
    proj = resolve_effective_salary_and_monthly(
        salary_label="S$5,000 - S$7,000 per month",
        salary_min=s_min,
        salary_max=s_max,
        salary_currency=s_curr,
        country_code="SG",
    )
    assert proj.salary_currency == "SGD"
    assert proj.effective_salary_currency == "SGD"
    assert proj.currency_inferred is False
    assert proj.salary_period == "monthly"
    assert (proj.normalized_monthly_salary_min, proj.normalized_monthly_salary_max) == (
        5000,
        7000,
    )

    # 2. Explicit SGD annual -> normalized monthly = annual / 12 (raw untouched)
    s_min, s_max, s_curr = parse_salary_range("SGD 72,000 - 84,000 per annum")
    assert (s_min, s_max, s_curr) == (72000, 84000, "SGD")
    proj = resolve_effective_salary_and_monthly(
        salary_label="SGD 72,000 - 84,000 per annum",
        salary_min=s_min,
        salary_max=s_max,
        salary_currency=s_curr,
        country_code="SG",
    )
    assert proj.salary_currency == "SGD"
    assert proj.effective_salary_currency == "SGD"
    assert proj.currency_inferred is False
    assert proj.salary_period == "annual"
    assert (proj.normalized_monthly_salary_min, proj.normalized_monthly_salary_max) == (
        6000,
        7000,
    )

    # 3. Unambiguous bare-$ on SG -> salary_currency=None, effective="SGD", inferred=True
    s_min, s_max, s_curr = parse_salary_range("$5,000 - $7,000 per month")
    assert (s_min, s_max, s_curr) == (5000, 7000, None)
    proj = resolve_effective_salary_and_monthly(
        salary_label="$5,000 - $7,000 per month",
        salary_min=s_min,
        salary_max=s_max,
        salary_currency=s_curr,
        source_site="jobstreet_sg",
    )
    assert proj.salary_currency is None
    assert proj.effective_salary_currency == "SGD"
    assert proj.currency_inferred is True
    assert (proj.normalized_monthly_salary_min, proj.normalized_monthly_salary_max) == (
        5000,
        7000,
    )

    # 4. Bare-$ high-value outlier guard (SG >=250k/25k, HK >=2M/200k)
    for label, country in (
        ("$300,000 - $400,000 per annum", "SG"),
        ("$30,000 - $40,000 per month", "SG"),
        ("$2,500,000 - $3,000,000 per year", "HK"),
        ("$250,000 - $300,000 per month", "HK"),
    ):
        s_min, s_max, s_curr = parse_salary_range(label)
        outlier_proj = resolve_effective_salary_and_monthly(
            salary_label=label,
            salary_min=s_min,
            salary_max=s_max,
            salary_currency=s_curr,
            country_code=country,
        )
        assert outlier_proj.salary_currency is None
        assert outlier_proj.effective_salary_currency is None
        assert outlier_proj.currency_inferred is False

    # 5. Unrecognized prefix (C$) is NOT bare-$ -> no local inference
    assert salary_currency_evidence("C$5,000 - C$7,000 per month") == frozenset({None})
    c_proj = resolve_effective_salary_and_monthly(
        salary_label="C$5,000 - C$7,000 per month",
        salary_min=5000,
        salary_max=7000,
        salary_currency=None,
        country_code="SG",
    )
    assert c_proj.effective_salary_currency is None
    assert c_proj.currency_inferred is False

    # 6. Omitted period with typical monthly SGD bounds
    o_min, o_max, o_curr = parse_salary_range("SGD 4,000 - 6,000")
    o_proj = resolve_effective_salary_and_monthly(
        salary_label="SGD 4,000 - 6,000",
        salary_min=o_min,
        salary_max=o_max,
        salary_currency=o_curr,
        country_code="SG",
    )
    assert o_proj.effective_salary_currency == "SGD"
    assert (o_proj.normalized_monthly_salary_min, o_proj.normalized_monthly_salary_max) == (
        4000,
        6000,
    )


def test_data_mapper_and_ingest_worker_project_sg_salary_and_country() -> None:
    sg_scraped = {
        "source_site": "jobstreet_sg",
        "external_id": "88001",
        "advertiser_id": "998877",
        "company_name": "Merlion Cloud Pte Ltd",
        "title": "Platform Engineer",
        "location": "Jurong East, West",
        "country_code": "SG",
        "salary_label": "SGD 72,000 - 84,000 per annum",
    }
    company_row = map_scraped_company_to_db(sg_scraped)
    assert company_row["source_site"] == "jobstreet_sg"
    assert company_row["company_id"] == "jobstreet_sg:998877"

    job_row = map_scraped_job_to_db(sg_scraped, "company-uuid")
    assert job_row["job_id"] == "jobstreet_sg:88001"
    assert job_row["country_code"] == "SG"
    assert job_row["salary_min"] == 72000
    assert job_row["salary_max"] == 84000
    assert job_row["salary_currency"] == "SGD"
    assert job_row["salary_period"] == "annual"
    assert job_row["effective_salary_currency"] == "SGD"
    assert job_row["currency_inferred"] is False
    assert job_row["normalized_monthly_salary_min"] == 6000
    assert job_row["normalized_monthly_salary_max"] == 7000

    worker = object.__new__(JobIngestService)
    built = worker._build_job_data(
        {
            "source_site": "jobstreet_sg",
            "source_job_id": "88002",
            "title": "SRE",
            "salary_range": "$5,000 - $7,000 per month",
            "location": "Raffles Place",
            "raw_data": {"country_code": "SG"},
        },
        company_id="company-uuid",
    )
    assert built["job_id"] == "jobstreet_sg:88002"
    assert built["country_code"] == "SG"
    assert built["salary_currency"] is None
    assert built["effective_salary_currency"] == "SGD"
    assert built["currency_inferred"] is True
    assert built["normalized_monthly_salary_min"] == 5000
    assert built["normalized_monthly_salary_max"] == 7000


# ---------------------------------------------------------------------------
# 3. Country-Aware HK & SG Location Normalization
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("raw", "country", "expected_country", "expected_region", "expected_district"),
    [
        ("Jurong East, West", "SG", "SG", "West", "Jurong East"),
        ("Raffles Place", "SG", "SG", "Central", "Raffles Place"),
        ("Marina Bay, Central", "SG", "SG", "Central", "Marina Bay"),
        ("Changi Business Park", "SG", "SG", "East", "Changi Business Park"),
        ("Woodlands, North", "SG", "SG", "North", "Woodlands"),
        ("Punggol, North-East", "SG", "SG", "North-East", "Punggol"),
        ("Islandwide", "SG", "SG", "Islandwide", None),
        ("Singapore", "SG", "SG", "Islandwide", None),
        ("Raffles Place", None, "SG", "Central", "Raffles Place"),
        ("Wan Chai District", "HK", "HK", "Hong Kong Island", "Wan Chai District"),
        ("Hong Kong SAR", None, "HK", "Hong Kong-wide", None),
        ("Kwun Tong District", None, "HK", "Kowloon", "Kwun Tong District"),
    ],
)
def test_country_aware_hk_and_sg_location_normalization(
    raw: str,
    country: str | None,
    expected_country: str,
    expected_region: str,
    expected_district: str | None,
) -> None:
    normalized = normalize_location(raw, country_code=country)
    assert normalized.country_code == expected_country
    assert normalized.region == expected_region
    assert normalized.district == expected_district


# ---------------------------------------------------------------------------
# 4. Meilisearch Multi-Region, Multi-Currency, Industry & Agency Separation
# ---------------------------------------------------------------------------


def test_meilisearch_document_and_filter_contracts() -> None:
    required_attrs = {
        "canonical_employer_id",
        "employer_kind",
        "company_industry_code",
        "effective_salary_currency",
        "currency_inferred",
        "normalized_monthly_salary_min",
        "normalized_monthly_salary_max",
    }
    assert required_attrs.issubset(set(MEILISEARCH_FILTERABLE_ATTRIBUTES))

    # ADR-0012: agency employer MUST NOT propagate staffing industry into job document
    agency_company = SimpleNamespace(
        id=uuid4(),
        name="Hays Singapore",
        canonical_employer_id=uuid4(),
        canonical_employer=SimpleNamespace(
            id=uuid4(),
            employer_kind="agency",
            primary_industry_code="professional_services.staffing",
        ),
    )
    sg_agency_job = SimpleNamespace(
        id=uuid4(),
        job_id="jobstreet_sg:9001",
        source_site="jobstreet_sg",
        company_id=agency_company.id,
        title="Backend Engineer (Client Role)",
        description="Hiring for our banking client.",
        location="Raffles Place",
        salary_range="S$6,000 - S$8,000 per month",
        salary_min=6000,
        salary_max=8000,
        salary_currency="SGD",
        experience_min_years=3,
        experience_max_years=6,
        experience_level="mid",
        posted_date=datetime(2026, 11, 28, tzinfo=UTC),
        created_at=datetime(2026, 11, 28, tzinfo=UTC),
        raw_data={"country_code": "SG"},
    )
    doc = build_job_document(cast(Any, sg_agency_job), company=cast(Any, agency_company))
    assert doc["country_code"] == "SG"
    assert doc["region"] == "Central"
    assert doc["district"] == "Raffles Place"
    assert doc["employer_kind"] == "agency"
    assert doc["company_industry_code"] is None
    assert doc["company_industry_codes"] == []
    assert doc["effective_salary_currency"] == "SGD"
    assert doc["currency_inferred"] is False
    assert doc["normalized_monthly_salary_min"] == 6000
    assert doc["normalized_monthly_salary_max"] == 8000

    # Filter compilation checks
    scope = JobSearchScopeSchema(
        layers=[
            JobSearchLayerSchema(
                client_id="sg-direct",
                structured_filters=JobSearchFiltersSchema(
                    country_code="SG",
                    effective_salary_currency="SGD",
                    salary_min=5500,
                    direct_employers_only=True,
                    company_industry_code="technology",
                ),
            )
        ]
    )
    expr, impossible = build_meilisearch_filter(scope)
    assert impossible is False
    assert expr is not None
    assert 'country_code = "SG"' in expr
    assert 'employer_kind = "direct"' in expr
    assert 'effective_salary_currency = "SGD"' in expr
    assert "normalized_monthly_salary_max >= 5500" in expr
    assert 'employer_kind != "agency"' in expr


@pytest.mark.integration
def test_live_meilisearch_multi_region_sgd_monthly_direct_only_and_agency_isolation() -> None:
    index_name = f"jobs_stage3_test_{uuid4().hex[:12]}"
    service = MeilisearchSyncService(
        url=MEILI_URL,
        api_key=MEILI_KEY,
        index_name=index_name,
    )
    if not service.is_available(force_check=True):
        pytest.skip(f"Live Meilisearch is not reachable at {MEILI_URL}")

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
        JobRelatedJobsSnapshot.__table__,
        JobRelatedJobsSnapshotItem.__table__,
        EmploymentType.__table__,
        JobEmploymentType.__table__,
        JobSourceAttributeProjection.__table__,
        JobSourceClassificationPath.__table__,
        JobSourceClassificationPathNode.__table__,
    ]
    Base.metadata.create_all(engine, tables=tables)
    db = sessionmaker(bind=engine, expire_on_commit=False)()

    try:
        service.ensure_index_settings(wait=True)

        co_hk = Company(
            company_id="hk-direct-1",
            source_site="jobsdb",
            source_company_id="hk-direct-1",
            name="Victoria FinTech Ltd",
        )
        co_sg_tech = Company(
            company_id="jobstreet_sg:101",
            source_site="jobstreet_sg",
            source_company_id="101",
            name="Merlion Software Pte Ltd",
        )
        co_sg_fin = Company(
            company_id="jobstreet_sg:102",
            source_site="jobstreet_sg",
            source_company_id="102",
            name="Straits Capital Pte Ltd",
        )
        co_sg_agency = Company(
            company_id="jobstreet_sg:103",
            source_site="jobstreet_sg",
            source_company_id="103",
            name="Michael Page Singapore",
        )
        db.add_all([co_hk, co_sg_tech, co_sg_fin, co_sg_agency])
        db.flush()

        now = datetime.now(UTC).replace(tzinfo=None)

        job_hk = Job(
            id=cast(Any, uuid4()),
            job_id="hk-1",
            source_site="jobsdb",
            source_job_id="hk-1",
            country_code="HK",
            company_id=co_hk.id,
            title="Senior Python Engineer",
            description="Hong Kong HKD role",
            location="Wan Chai District",
            salary_range="HK$45,000 - HK$60,000 per month",
            salary_min=45000,
            salary_max=60000,
            salary_currency="HKD",
            posted_date=now - timedelta(days=1),
            raw_data={"country_code": "HK"},
        )
        job_sg_monthly = Job(
            id=cast(Any, uuid4()),
            job_id="jobstreet_sg:201",
            source_site="jobstreet_sg",
            source_job_id="201",
            country_code="SG",
            company_id=co_sg_tech.id,
            title="Backend Software Engineer",
            description="Singapore monthly SGD role in Jurong East",
            location="Jurong East, West",
            salary_range="S$5,000 - S$6,000 per month",
            salary_min=5000,
            salary_max=6000,
            salary_currency="SGD",
            posted_date=now - timedelta(days=1),
            raw_data={"country_code": "SG"},
        )
        job_sg_annual = Job(
            id=cast(Any, uuid4()),
            job_id="jobstreet_sg:202",
            source_site="jobstreet_sg",
            source_job_id="202",
            country_code="SG",
            company_id=co_sg_fin.id,
            title="Quant Platform Engineer",
            description="Singapore annual SGD 72k-84k role (6000-7000 monthly)",
            location="Raffles Place",
            salary_range="SGD 72,000 - 84,000 per annum",
            salary_min=72000,
            salary_max=84000,
            salary_currency="SGD",
            posted_date=now - timedelta(days=2),
            raw_data={"country_code": "SG"},
        )
        job_sg_bare_inferred = Job(
            id=cast(Any, uuid4()),
            job_id="jobstreet_sg:203",
            source_site="jobstreet_sg",
            source_job_id="203",
            country_code="SG",
            company_id=co_sg_tech.id,
            title="Full Stack Engineer",
            description="Singapore bare dollar inferred SGD role",
            location="Tampines, East",
            salary_range="$5,500 - $6,500 per month",
            salary_min=5500,
            salary_max=6500,
            salary_currency=None,
            posted_date=now - timedelta(days=3),
            raw_data={"country_code": "SG"},
        )
        job_sg_bare_outlier = Job(
            id=cast(Any, uuid4()),
            job_id="jobstreet_sg:204",
            source_site="jobstreet_sg",
            source_job_id="204",
            country_code="SG",
            company_id=co_sg_fin.id,
            title="VP Engineering (Global Package)",
            description="Ambiguous high-value bare dollar executive package",
            location="Marina Bay",
            salary_range="$300,000 - $400,000 per annum",
            salary_min=300000,
            salary_max=400000,
            salary_currency=None,
            posted_date=now - timedelta(days=3),
            raw_data={"country_code": "SG"},
        )
        job_sg_agency = Job(
            id=cast(Any, uuid4()),
            job_id="jobstreet_sg:205",
            source_site="jobstreet_sg",
            source_job_id="205",
            country_code="SG",
            company_id=co_sg_agency.id,
            title="Cloud Engineer (Agency Listing)",
            description="Recruiter managed engineering vacancy",
            location="Raffles Place",
            salary_range="S$6,000 - S$8,000 per month",
            salary_min=6000,
            salary_max=8000,
            salary_currency="SGD",
            posted_date=now - timedelta(days=1),
            raw_data={"country_code": "SG"},
        )
        db.add_all(
            [
                job_hk,
                job_sg_monthly,
                job_sg_annual,
                job_sg_bare_inferred,
                job_sg_bare_outlier,
                job_sg_agency,
            ]
        )
        db.commit()

        # Build documents with canonical employer metadata (direct vs agency + 2-level industry)
        canonical_hk = SimpleNamespace(
            id=uuid4(),
            employer_kind="direct",
            primary_industry_code="fintech_payments",
        )
        canonical_sg_tech = SimpleNamespace(
            id=uuid4(),
            employer_kind="direct",
            primary_industry_code="tech_enterprise_saas",
        )
        canonical_sg_fin = SimpleNamespace(
            id=uuid4(),
            employer_kind="direct",
            primary_industry_code="banking_retail_commercial",
        )
        canonical_sg_agency = SimpleNamespace(
            id=uuid4(),
            employer_kind="agency",
            primary_industry_code="recruitment_staffing",
        )

        docs = [
            build_job_document(job_hk, company=co_hk, canonical_employer=canonical_hk),
            build_job_document(
                job_sg_monthly, company=co_sg_tech, canonical_employer=canonical_sg_tech
            ),
            build_job_document(
                job_sg_annual, company=co_sg_fin, canonical_employer=canonical_sg_fin
            ),
            build_job_document(
                job_sg_bare_inferred,
                company=co_sg_tech,
                canonical_employer=canonical_sg_tech,
            ),
            build_job_document(
                job_sg_bare_outlier,
                company=co_sg_fin,
                canonical_employer=canonical_sg_fin,
            ),
            build_job_document(
                job_sg_agency,
                company=co_sg_agency,
                canonical_employer=canonical_sg_agency,
            ),
        ]
        service.sync_documents(docs, wait=True)

        retrieval = RetrievalService(db, meilisearch_service=service)

        def _search_ids(**filter_kwargs) -> list[str]:
            req = JobSearchRequestSchema(
                scope=JobSearchScopeSchema(
                    layers=[
                        JobSearchLayerSchema(
                            client_id="root",
                            structured_filters=JobSearchFiltersSchema(**filter_kwargs),
                        )
                    ]
                ),
                retrieval_mode="lexical",
                page=1,
                page_size=20,
                include_facets=True,
            )
            res = retrieval.search(req)
            return [item.job_id for item in res.jobs]

        # 1. Country filter: SG excludes HK completely
        sg_ids = set(_search_ids(country_code="SG"))
        assert sg_ids == {
            "jobstreet_sg:201",
            "jobstreet_sg:202",
            "jobstreet_sg:203",
            "jobstreet_sg:204",
            "jobstreet_sg:205",
        }
        assert "hk-1" not in sg_ids

        # 2. SG planning region filter: West matches "Jurong East, West"
        assert _search_ids(country_code="SG", region="West") == ["jobstreet_sg:201"]

        # 3. Same-currency SGD normalized monthly salary >= 5500:
        #    - Includes monthly S$5,000-6,000 (201)
        #    - Includes annual SGD 72k-84k -> normalized 6,000-7,000 (202)
        #    - Includes bare-$ inferred SGD 5,500-6,500 (203)
        #    - Includes agency S$6,000-8,000 (205)
        #    - EXCLUDES HKD 45,000-60,000 (zero FX conversion!)
        #    - EXCLUDES bare-$ executive outlier $300k-400k (effective=None!)
        sgd_5500 = set(
            _search_ids(effective_salary_currency="SGD", salary_min=5500)
        )
        assert sgd_5500 == {
            "jobstreet_sg:201",
            "jobstreet_sg:202",
            "jobstreet_sg:203",
            "jobstreet_sg:205",
        }

        # 4. Direct Employers Only toggle excludes recruitment agency immediately
        sgd_direct = set(
            _search_ids(
                effective_salary_currency="SGD",
                salary_min=5500,
                employer_kind="direct",
            )
        )
        assert sgd_direct == {
            "jobstreet_sg:201",
            "jobstreet_sg:202",
            "jobstreet_sg:203",
        }
        assert set(
            _search_ids(
                effective_salary_currency="SGD",
                salary_min=5500,
                direct_employers_only=True,
            )
        ) == sgd_direct

        # 5. L1 Company Industry ("technology_software") matches L2 ("tech_enterprise_saas")
        assert set(_search_ids(company_industry_code="technology_software")) == {
            "jobstreet_sg:201",
            "jobstreet_sg:203",
        }

        # 6. ADR-0012 Agency staffing industry non-propagation:
        #    - Filtering by staffing industry returns 0 jobs
        #    - Industry facet distribution NEVER contains agency's staffing industry
        assert _search_ids(company_industry_code="recruitment_staffing") == []
        facet_res = service.search_documents(
            "",
            facets=["company_industry_code", "employer_kind", "country_code"],
            limit=0,
        )
        ind_dist = facet_res["facetDistribution"]["company_industry_code"]
        assert "recruitment_staffing" not in ind_dist
        assert ind_dist["tech_enterprise_saas"] == 2
        assert facet_res["facetDistribution"]["employer_kind"] == {
            "agency": 1,
            "direct": 5,
        }
        assert facet_res["facetDistribution"]["country_code"] == {"HK": 1, "SG": 5}
    finally:
        service.delete_index(wait=True)
        db.close()
        engine.dispose()


def test_cross_source_duplicate_folding_hook_exposes_alternate_sources() -> None:
    canonical_id = uuid4()
    comp_jobsdb = SimpleNamespace(
        id=uuid4(),
        name="Acme APAC Limited",
        canonical_employer_id=canonical_id,
    )
    comp_ct = SimpleNamespace(
        id=uuid4(),
        name="Acme APAC (Hong Kong) Ltd",
        canonical_employer_id=canonical_id,
    )
    primary_job = SimpleNamespace(
        id=uuid4(),
        job_id="1001",
        source_site="jobsdb",
        country_code="HK",
        title="Staff Software Engineer",
        description="Build systems",
        location="Central",
        salary_range="HK$60,000 - HK$80,000 per month",
        salary_min=60000,
        salary_max=80000,
        salary_currency="HKD",
        employment_type="Full-time",
        posted_date=datetime(2026, 11, 28, tzinfo=UTC),
        experience_level="senior",
        experience_min_years=5,
        experience_max_years=10,
        experience_evidence=None,
        source_classification_paths=[],
        employment_types=[],
    )
    duplicate_job = SimpleNamespace(
        id=uuid4(),
        job_id="ctgoodjobs:1001",
        source_site="ctgoodjobs",
        country_code="HK",
        title="Staff Software Engineer [Urgent]",
        description="Build systems",
        location="Central",
        salary_range="HK$60,000 - HK$80,000 per month",
        salary_min=60000,
        salary_max=80000,
        salary_currency="HKD",
        employment_type="Full-time",
        posted_date=datetime(2026, 11, 28, tzinfo=UTC),
        experience_level="senior",
        experience_min_years=5,
        experience_max_years=10,
        experience_evidence=None,
        source_classification_paths=[],
        employment_types=[],
    )

    folded = _build_search_response_from_results(
        [(primary_job, comp_jobsdb), (duplicate_job, comp_ct)],
        total=2,
        page=1,
        page_size=20,
        fold_duplicates=True,
    )
    assert len(folded.jobs) == 1
    assert folded.jobs[0].job_id == "1001"
    assert len(folded.jobs[0].alternate_sources) == 1
    assert folded.jobs[0].alternate_sources[0].source_site == "ctgoodjobs"
    assert folded.jobs[0].alternate_sources[0].job_id == "ctgoodjobs:1001"
    assert folded.jobs[0].effective_salary_currency == "HKD"
    assert folded.jobs[0].normalized_monthly_salary_min == 60000

    unfolded = _build_search_response_from_results(
        [(primary_job, comp_jobsdb), (duplicate_job, comp_ct)],
        total=2,
        page=1,
        page_size=20,
        fold_duplicates=False,
    )
    assert len(unfolded.jobs) == 2
    assert unfolded.jobs[0].alternate_sources == []


def test_sql_fallback_filters_match_meilisearch_multi_region_currency_and_agency_rules() -> None:
    from app.api.jobs_routes.search import _build_query_from_scope
    from app.data.company_industries import reconcile_company_industry_taxonomy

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
        JobRelatedJobsSnapshot.__table__,
        JobRelatedJobsSnapshotItem.__table__,
        EmploymentType.__table__,
        JobEmploymentType.__table__,
        JobSourceAttributeProjection.__table__,
        JobSourceClassificationPath.__table__,
        JobSourceClassificationPathNode.__table__,
    ]
    Base.metadata.create_all(engine, tables=tables)
    db = sessionmaker(bind=engine, expire_on_commit=False)()
    try:
        reconcile_company_industry_taxonomy(db)
        ce_tech = CanonicalEmployer(
            canonical_name="Merlion Tech",
            normalized_key="merlion tech",
            employer_kind="direct",
            primary_industry_code="tech_enterprise_saas",
        )
        ce_agency = CanonicalEmployer(
            canonical_name="Hays SG",
            normalized_key="hays sg",
            employer_kind="agency",
            primary_industry_code="recruitment_staffing",
        )
        db.add_all([ce_tech, ce_agency])
        db.flush()

        co_tech = Company(
            company_id="jobstreet_sg:301",
            source_site="jobstreet_sg",
            source_company_id="301",
            name="Merlion Tech Pte Ltd",
            canonical_employer_id=ce_tech.id,
        )
        co_agency = Company(
            company_id="jobstreet_sg:302",
            source_site="jobstreet_sg",
            source_company_id="302",
            name="Hays Singapore",
            canonical_employer_id=ce_agency.id,
        )
        co_hk = Company(
            company_id="303",
            source_site="jobsdb",
            source_company_id="303",
            name="Harbour Tech Ltd",
            canonical_employer_id=ce_tech.id,
        )
        db.add_all([co_tech, co_agency, co_hk])
        db.flush()

        db.add_all(
            [
                Job(
                    job_id="jobstreet_sg:sql-1",
                    source_site="jobstreet_sg",
                    source_job_id="sql-1",
                    country_code="SG",
                    company_id=co_tech.id,
                    title="SG Annual Role",
                    location="Jurong East, West",
                    salary_range="SGD 72,000 - 84,000 per annum",
                    salary_min=72000,
                    salary_max=84000,
                    salary_currency="SGD",
                    salary_period="annual",
                    effective_salary_currency="SGD",
                    currency_inferred=False,
                    normalized_monthly_salary_min=6000,
                    normalized_monthly_salary_max=7000,
                ),
                Job(
                    job_id="jobstreet_sg:sql-2",
                    source_site="jobstreet_sg",
                    source_job_id="sql-2",
                    country_code="SG",
                    company_id=co_agency.id,
                    title="SG Agency Role",
                    location="Raffles Place",
                    salary_range="S$6,000 - S$8,000 per month",
                    salary_min=6000,
                    salary_max=8000,
                    salary_currency="SGD",
                    salary_period="monthly",
                    effective_salary_currency="SGD",
                    currency_inferred=False,
                    normalized_monthly_salary_min=6000,
                    normalized_monthly_salary_max=8000,
                ),
                Job(
                    job_id="sql-hk-1",
                    source_site="jobsdb",
                    source_job_id="sql-hk-1",
                    country_code="HK",
                    company_id=co_hk.id,
                    title="HK Role",
                    location="Wan Chai District",
                    salary_range="HK$40,000 - HK$50,000 per month",
                    salary_min=40000,
                    salary_max=50000,
                    salary_currency="HKD",
                    salary_period="monthly",
                    effective_salary_currency="HKD",
                    currency_inferred=False,
                    normalized_monthly_salary_min=40000,
                    normalized_monthly_salary_max=50000,
                ),
            ]
        )
        db.commit()

        def _sql_ids(**filter_kwargs) -> set[str]:
            scope = JobSearchScopeSchema(
                layers=[
                    JobSearchLayerSchema(
                        client_id="sql",
                        structured_filters=JobSearchFiltersSchema(**filter_kwargs),
                    )
                ]
            )
            return {job.job_id for job, _co in _build_query_from_scope(db, scope).all()}

        assert _sql_ids(country_code="SG", region="West") == {"jobstreet_sg:sql-1"}
        assert _sql_ids(effective_salary_currency="SGD", salary_min=6500) == {
            "jobstreet_sg:sql-1",
            "jobstreet_sg:sql-2",
        }
        assert _sql_ids(
            effective_salary_currency="SGD",
            salary_min=6500,
            direct_employers_only=True,
        ) == {"jobstreet_sg:sql-1"}
        assert _sql_ids(company_industry_code="technology_software") == {
            "jobstreet_sg:sql-1",
            "sql-hk-1",
        }
        assert _sql_ids(company_industry_code="recruitment_staffing") == set()
    finally:
        db.close()
        engine.dispose()
