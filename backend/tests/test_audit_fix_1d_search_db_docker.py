"""Targeted regression tests for Audit Fix 1D:
Search, Meilisearch, Salary/Location, Manual Job Intake, Companies API, Migrations & Docker.
"""

from __future__ import annotations

import io
import os
import uuid
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace

from alembic import command
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import (
    Boolean,
    Column,
    DateTime,
    Integer,
    MetaData,
    String,
    Table,
    Text,
    UUID,
    create_engine,
    event,
    inspect,
    text,
)
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.api import companies as companies_api
from app.api import jobs as jobs_api
from app.api.jobs_routes import search as search_routes
from app.data.company_industries import reconcile_company_industry_taxonomy
from app.database import Base, get_db
from app.job_intelligence.source_attributes import (
    EMPLOYMENT_TYPE_SEEDS,
    reconcile_employment_type_registry,
)
from app.models import (
    AppRuntimeSettings,
    CanonicalEmployer,
    Company,
    CompanyEnrichmentRun,
    CompanyEnrichmentRunItem,
    CompanyIndustry,
    Job,
)
from app.models.current_taxonomy import (
    CurrentJobSkillAssignment,
    CurrentJobSkillMention,
    CurrentSkillCandidate,
    CurrentTaxonomyAliasRecord,
    CurrentTaxonomyNodeRecord,
)
from app.models.manual_job import ManualJobEvidence, ManualJobMutationReceipt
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
    JobSourceEmploymentLabel,
)
from app.repositories.job_repository import JobRepository
from app.schemas.job import ManualJobCreateSchema
from app.schemas.job_search import (
    JobSearchFiltersSchema,
    JobSearchLayerSchema,
    JobSearchRequestSchema,
    JobSearchScopeSchema,
)
from app.search.meilisearch_service import (
    MEILISEARCH_MAX_TOTAL_HITS,
    MeilisearchSyncService,
    build_gemini_rest_embedder_config,
    build_index_settings,
    build_meilisearch_filter,
    resolve_scope_effective_salary_currency,
)
from app.services.canonical_employer_service import (
    _normalize_job_title,
    fold_suspected_cross_source_duplicates,
    resolve_or_create_canonical_employer,
)
from app.services.job_detail_read_service import compose_current_job_detail
from app.services.job_search_facets import JobSearchFacets
from app.services.manual_job_intake import ManualJobIntake
from app.services.retrieval_service import RetrievalService
from app.utils.data_mapper import map_scraped_company_to_db, parse_listing_date
from app.utils.location_normalizer import (
    REGION_HONG_KONG_ISLAND,
    REGION_OTHER,
    REGION_SG_ISLANDWIDE,
    REGION_SG_NORTH,
    normalize_location,
)
from app.utils.salary_currency import (
    SOURCE_DEFAULT_COUNTRY,
    salary_currency_evidence,
)
from scripts import migrate_db, serve_prefect_flows

REPO_ROOT = Path(__file__).resolve().parents[2]


def _make_sqlite_db():
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )

    @event.listens_for(engine, "connect")
    def _register_sqlite_btrim(dbapi_connection, _connection_record):
        dbapi_connection.create_function(
            "btrim",
            2,
            lambda value, chars: value.strip(chars) if isinstance(value, str) else value,
        )

    Base.metadata.create_all(
        engine,
        tables=[
            CompanyIndustry.__table__,
            CanonicalEmployer.__table__,
            Company.__table__,
            Job.__table__,
            EmploymentType.__table__,
            JobEmploymentType.__table__,
            JobSourceAttributeProjection.__table__,
            JobSourceClassificationPath.__table__,
            JobSourceClassificationPathNode.__table__,
            JobSourceEmploymentLabel.__table__,
            ManualJobEvidence.__table__,
            ManualJobMutationReceipt.__table__,
            JobRelatedJobsSnapshot.__table__,
            JobRelatedJobsSnapshotItem.__table__,
            CurrentTaxonomyNodeRecord.__table__,
            CurrentTaxonomyAliasRecord.__table__,
            CurrentJobSkillAssignment.__table__,
            CurrentJobSkillMention.__table__,
            CurrentSkillCandidate.__table__,
            AppRuntimeSettings.__table__,
            CompanyEnrichmentRun.__table__,
            CompanyEnrichmentRunItem.__table__,
        ],
    )
    SessionLocal = sessionmaker(bind=engine, expire_on_commit=False)
    db = SessionLocal()
    reconcile_employment_type_registry(db, allow_unknown_codes=False)
    reconcile_company_industry_taxonomy(db)
    db.commit()
    return db, engine


def _scope_from_filters(*filter_dicts: dict, texts: list[str] | None = None):
    layers = []
    for idx, fdict in enumerate(filter_dicts):
        layers.append(
            JobSearchLayerSchema(
                client_id=f"layer-{idx}",
                text_expression=(texts[idx] if texts and idx < len(texts) else ""),
                structured_filters=JobSearchFiltersSchema.model_validate(fdict),
            )
        )
    return JobSearchScopeSchema(layers=layers)


# ---------------------------------------------------------------------------
# 1. Jobs Search Filters, Single-Sided Salary, Cross-Layer Currency & LIKE Escape
# ---------------------------------------------------------------------------


def test_job_search_filters_schema_new_fields_and_job_origin_fallback():
    cid = uuid.uuid4()
    ceid = uuid.uuid4()

    f1 = JobSearchFiltersSchema.model_validate(
        {
            "company_id": str(cid),
            "canonical_employer_id": str(ceid),
            "source_sites": ["jobsdb", "ctgoodjobs", "jobsdb"],
            "job_origin": "manual_entry",
        }
    )
    assert f1.company_id == cid
    assert f1.canonical_employer_id == ceid
    assert f1.source_sites == ["jobsdb", "ctgoodjobs"]
    assert f1.job_origin == "manual"
    assert f1.source_site == "manual"

    # Explicit source_site takes precedence over job_origin
    f2 = JobSearchFiltersSchema.model_validate(
        {"source_site": "offertoday", "job_origin": "jobsdb"}
    )
    assert f2.source_site == "offertoday"


def test_company_id_expansion_source_sites_single_sided_salary_and_cross_layer_currency():
    db, engine = _make_sqlite_db()
    try:
        ce = CanonicalEmployer(
            canonical_name="DBS Bank",
            normalized_key="dbs bank",
            employer_kind="direct",
            primary_industry_code="banking_retail_commercial",
        )
        other_ce = CanonicalEmployer(
            canonical_name="Other Corp",
            normalized_key="other corp",
            employer_kind="direct",
            primary_industry_code="tech_enterprise_saas",
        )
        db.add_all([ce, other_ce])
        db.flush()

        comp_hk = Company(
            company_id="dbs-hk",
            source_site="jobsdb",
            source_company_id="dbs-hk",
            name="DBS Bank (HK)",
            canonical_employer_id=ce.id,
        )
        comp_sg = Company(
            company_id="jobstreet_sg:dbs-sg",
            source_site="jobstreet_sg",
            source_company_id="dbs-sg",
            name="DBS Bank (SG)",
            canonical_employer_id=ce.id,
        )
        comp_other = Company(
            company_id="other-1",
            source_site="ctgoodjobs",
            source_company_id="other-1",
            name="Other Corp",
            canonical_employer_id=other_ce.id,
        )
        db.add_all([comp_hk, comp_sg, comp_other])
        db.flush()

        # Single-sided min-only SG job
        job_sg_min_only = Job(
            job_id="jobstreet_sg:101",
            source_site="jobstreet_sg",
            source_job_id="101",
            company_id=comp_sg.id,
            title="SG Min Only Engineer",
            country_code="SG",
            salary_min=6000,
            salary_max=None,
            salary_currency="SGD",
            salary_period="monthly",
            effective_salary_currency="SGD",
            normalized_monthly_salary_min=6000,
            normalized_monthly_salary_max=None,
            location="100% Marina Bay_Tower",
        )
        # Single-sided max-only SG job
        job_sg_max_only = Job(
            job_id="jobstreet_sg:102",
            source_site="jobstreet_sg",
            source_job_id="102",
            company_id=comp_sg.id,
            title="SG Max Only Engineer",
            country_code="SG",
            salary_min=None,
            salary_max=8000,
            salary_currency="SGD",
            salary_period="monthly",
            effective_salary_currency="SGD",
            normalized_monthly_salary_min=None,
            normalized_monthly_salary_max=8000,
            location="Raffles Place",
        )
        # HK job at sibling company
        job_hk = Job(
            job_id="201",
            source_site="jobsdb",
            source_job_id="201",
            company_id=comp_hk.id,
            title="HK Sibling Engineer",
            country_code="HK",
            salary_min=45000,
            salary_max=55000,
            salary_currency="HKD",
            salary_period="monthly",
            effective_salary_currency="HKD",
            normalized_monthly_salary_min=45000,
            normalized_monthly_salary_max=55000,
            location="Central and Western District, Hong Kong",
        )
        # Unrelated company job
        job_other = Job(
            job_id="ctgoodjobs:301",
            source_site="ctgoodjobs",
            source_job_id="301",
            company_id=comp_other.id,
            title="Other Corp Engineer",
            country_code="HK",
            salary_min=50000,
            salary_max=60000,
            salary_currency="HKD",
            salary_period="monthly",
            effective_salary_currency="HKD",
            normalized_monthly_salary_min=50000,
            normalized_monthly_salary_max=60000,
            location="100X Marina BayZTower",
        )
        db.add_all([job_sg_min_only, job_sg_max_only, job_hk, job_other])
        db.commit()

        # 1. company_id expands across sibling companies sharing canonical_employer_id
        company_scope = _scope_from_filters({"company_id": str(comp_hk.id)})
        sql_ids = {
            job.job_id
            for job, _c in search_routes._build_query_from_scope(db, company_scope).all()
        }
        assert sql_ids == {"201", "jobstreet_sg:101", "jobstreet_sg:102"}

        meili_filter, impossible = build_meilisearch_filter(company_scope, db=db)
        assert not impossible
        assert f'canonical_employer_id = "{ce.id}"' in (meili_filter or "")
        assert f'company_id = "{comp_hk.id}"' in (meili_filter or "")

        # 2. source_sites filter (SQL + Meilisearch)
        sites_scope = _scope_from_filters({"source_sites": ["jobsdb", "ctgoodjobs"]})
        sites_sql_ids = {
            job.job_id
            for job, _c in search_routes._build_query_from_scope(db, sites_scope).all()
        }
        assert sites_sql_ids == {"201", "ctgoodjobs:301"}
        sites_meili, _ = build_meilisearch_filter(sites_scope, db=db)
        assert 'source_site IN ["jobsdb", "ctgoodjobs"]' in (sites_meili or "")

        # 3. Cross-layer currency inference + single-sided salary ranges
        # Layer 1 sets country_code="SG", Layer 2 sets salary_min=5000 (no country_code on Layer 2!)
        cross_layer_scope = _scope_from_filters(
            {"country_code": "SG"},
            {"salary_min": 5000, "salary_max": 7500},
        )
        assert resolve_scope_effective_salary_currency(cross_layer_scope) == "SGD"
        cross_sql_ids = {
            job.job_id
            for job, _c in search_routes._build_query_from_scope(db, cross_layer_scope).all()
        }
        # Min-only (6000, None): coalesce(None, 6000)>=5000 AND coalesce(6000, None)<=7500 -> MATCHES!
        # Max-only (None, 8000): coalesce(8000, None)>=5000 AND coalesce(None, 8000)<=7500 -> False (8000 > 7500)
        assert cross_sql_ids == {"jobstreet_sg:101"}

        # Broaden max to 8500 -> both single-sided SG jobs match!
        cross_layer_both = _scope_from_filters(
            {"country_code": "SG"},
            {"salary_min": 5000, "salary_max": 8500},
        )
        cross_sql_both = {
            job.job_id
            for job, _c in search_routes._build_query_from_scope(db, cross_layer_both).all()
        }
        assert cross_sql_both == {"jobstreet_sg:101", "jobstreet_sg:102"}

        # Disjunctive facet stripping country_code STILL keeps SGD in Meilisearch filter!
        stripped_meili, _ = build_meilisearch_filter(
            cross_layer_both, db=db, exclude_fields=frozenset({"country_code"})
        )
        assert 'effective_salary_currency = "SGD"' in (stripped_meili or "")
        assert "normalized_monthly_salary_max IS NULL AND normalized_monthly_salary_min >= 5000" in (
            stripped_meili or ""
        )
        assert "normalized_monthly_salary_min IS NULL AND normalized_monthly_salary_max <= 8500" in (
            stripped_meili or ""
        )

        # 4. LIKE wildcard escaping on location filter ('100% Marina Bay_Tower' must NOT match '100X Marina BayZTower')
        wild_scope = _scope_from_filters({"location": "100% Marina Bay_Tower"})
        wild_sql_ids = {
            job.job_id
            for job, _c in search_routes._build_query_from_scope(db, wild_scope).all()
        }
        assert wild_sql_ids == {"jobstreet_sg:101"}
        wild_meili, impossible_wild = build_meilisearch_filter(wild_scope, db=db)
        assert not impossible_wild
        assert "location IN" in (wild_meili or "")
        assert job_sg_min_only.location in (wild_meili or "")
        assert job_other.location not in (wild_meili or "")
    finally:
        db.close()
        engine.dispose()


# ---------------------------------------------------------------------------
# 2. Meilisearch & SQL Facets Parity + Embedder / Export / SQLite / Vector Guard
# ---------------------------------------------------------------------------


def test_meilisearch_embedder_settings_and_gemini_header_security():
    none_cfg = build_index_settings(embedding_backend="none")
    assert none_cfg["embedders"] is None
    assert MEILISEARCH_MAX_TOTAL_HITS == 200_000
    assert none_cfg["pagination"]["maxTotalHits"] == MEILISEARCH_MAX_TOTAL_HITS

    rest_cfg = build_gemini_rest_embedder_config("AIzaSecretKey999")
    assert "?key=" not in rest_cfg["url"]
    assert "AIzaSecretKey999" not in rest_cfg["url"]
    assert rest_cfg["headers"] == {"x-goog-api-key": "AIzaSecretKey999"}
    assert "{{doc.governed_skills | join: ' '}}" in rest_cfg["documentTemplate"]


def test_meilisearch_facets_parity_sqlite_uuids_export_pagination_and_vector_guard():
    db, engine = _make_sqlite_db()
    try:
        ce_tech = CanonicalEmployer(
            canonical_name="Stripe",
            normalized_key="stripe",
            employer_kind="direct",
            primary_industry_code="tech_enterprise_saas",
        )
        ce_agency = CanonicalEmployer(
            canonical_name="Robert Half",
            normalized_key="robert half",
            employer_kind="agency",
            primary_industry_code="recruitment_staffing",
        )
        db.add_all([ce_tech, ce_agency])
        db.flush()

        c_tech = Company(
            company_id="stripe-sg",
            source_site="jobstreet_sg",
            source_company_id="stripe-sg",
            name="Stripe Singapore",
            canonical_employer_id=ce_tech.id,
        )
        c_agency = Company(
            company_id="rh-hk",
            source_site="jobsdb",
            source_company_id="rh-hk",
            name="Robert Half HK",
            canonical_employer_id=ce_agency.id,
        )
        db.add_all([c_tech, c_agency])
        db.flush()

        j_sg = Job(
            job_id="jobstreet_sg:sg-1",
            source_site="jobstreet_sg",
            source_job_id="sg-1",
            company_id=c_tech.id,
            title="Python Backend Engineer",
            country_code="SG",
            salary_min=7000,
            salary_max=9000,
            salary_currency="SGD",
            salary_period="monthly",
            effective_salary_currency="SGD",
            normalized_monthly_salary_min=7000,
            normalized_monthly_salary_max=9000,
        )
        j_hk_agency = Job(
            job_id="hk-1",
            source_site="jobsdb",
            source_job_id="hk-1",
            company_id=c_agency.id,
            title="Python Client Role",
            country_code="HK",
            salary_min=45000,
            salary_max=55000,
            salary_currency="HKD",
            salary_period="monthly",
            effective_salary_currency="HKD",
            normalized_monthly_salary_min=45000,
            normalized_monthly_salary_max=55000,
        )
        db.add_all([j_sg, j_hk_agency])
        db.flush()

        path = JobSourceClassificationPath(
            job_id=j_hk_agency.id,
            source_site="jobsdb",
            source_order=0,
            path_fingerprint="a" * 64,
            is_primary=True,
            primary_basis="source_declared",
            provenance={},
        )
        db.add(path)
        db.flush()
        db.add_all(
            [
                JobSourceClassificationPathNode(
                    path_id=path.id,
                    source_site="jobsdb",
                    source_position=0,
                    native_depth=1,
                    source_classification_id="jobsdb:6281",
                    native_id="6281",
                    label="Information & Communication Technology",
                ),
                JobSourceClassificationPathNode(
                    path_id=path.id,
                    source_site="jobsdb",
                    source_position=1,
                    native_depth=2,
                    source_classification_id="jobsdb:6287",
                    native_id="6287",
                    label="Developers/Programmers",
                ),
            ]
        )
        db.commit()

        # 1. SQLite UUID loading in _load_batch_employer_maps
        service = MeilisearchSyncService(embedding_backend="none")
        canonical_map, parent_map = service._load_batch_employer_maps(
            db, [(j_sg, c_tech), (j_hk_agency, c_agency)]
        )
        assert str(ce_tech.id) in canonical_map
        assert canonical_map[str(ce_tech.id)].primary_industry_code == "tech_enterprise_saas"
        assert parent_map.get("tech_enterprise_saas") == "technology_software"

        # 2. SQL JobSearchFacets: countries, company_industries (agency excluded, L2 rolled to L1), employer_kinds
        # Test BOTH standalone (no common predicates) and shared CTE path (with text predicate)
        for scope in (
            _scope_from_filters({}),
            _scope_from_filters({}, texts=["Python"]),
        ):
            facets = JobSearchFacets(db).build(scope)
            countries = {opt.id: opt.count for opt in facets.countries}
            assert countries == {"HK": 1, "SG": 1}
            kinds = {opt.id: opt.count for opt in facets.employer_kinds}
            assert kinds == {"direct": 1, "agency": 1}
            industries = {opt.id: opt.count for opt in facets.company_industries}
            assert industries["tech_enterprise_saas"] == 1
            assert industries["technology_software"] == 1  # rolled up from tech_enterprise_saas!
            assert industries.get("recruitment_staffing", 0) == 0  # agency excluded!

        # 3. Disjunctive SQL facets keep SGD currency when country_code='SG' is stripped
        sg_salary_scope = _scope_from_filters({"country_code": "SG", "salary_min": 6500})
        sg_facets = JobSearchFacets(db).build(sg_salary_scope)
        assert {opt.id: opt.count for opt in sg_facets.countries} == {"SG": 1}

        # 4. Meilisearch build_facets_for_scope uses company_industry_codes and sets parent_id/level
        recorded_multi_queries = []

        def fake_multi_search(queries):
            recorded_multi_queries.extend(queries)
            return {
                "results": [
                    {"facetDistribution": {attr: {} for attr in q["facets"]}}
                    for q in queries
                ]
            }

        service._client = SimpleNamespace(multi_search=fake_multi_search)
        ms_facets = service.build_facets_for_scope(db, _scope_from_filters({}))
        facet_attrs = [attr for q in recorded_multi_queries for attr in q["facets"]]
        assert "company_industry_codes" in facet_attrs
        assert "company_industry_code" not in facet_attrs

        cls_by_id = {opt.id: opt for opt in ms_facets.source_classifications}
        assert cls_by_id["jobsdb:6281"].parent_id is None
        assert cls_by_id["jobsdb:6281"].level == "1"
        assert cls_by_id["jobsdb:6287"].parent_id == "jobsdb:6281"
        assert cls_by_id["jobsdb:6287"].level == "2"

        # 5. collect_scope_hits uses page=1 & hits_per_page=fetch_cap (NOT offset/limit)
        recorded_search_calls = []

        def fake_search(query_text, params):
            recorded_search_calls.append((query_text, params))
            return {"hits": [], "totalHits": 0}

        service._client = SimpleNamespace(
            index=lambda _name: SimpleNamespace(search=fake_search),
            multi_search=fake_multi_search,
        )
        service.collect_scope_hits(db, _scope_from_filters({}), max_rows=50)
        assert recorded_search_calls[-1][1]["page"] == 1
        assert recorded_search_calls[-1][1]["hitsPerPage"] == 51
        assert "offset" not in recorded_search_calls[-1][1]

        # 6. Vector guard: embedding_backend='none' falls back to lexical (NOT ranked!)
        no_vec_result = service.search_scope(
            db,
            _scope_from_filters({}, texts=["distributed systems"]),
            retrieval_mode="semantic",
            include_facets=False,
        )
        assert no_vec_result.effective_mode == "lexical"
        assert no_vec_result.ranked_candidate_count is None

        # 7. Multi-layer semantic mode preserves prior-layer lexical text constraints via db_id IN [...]
        multi_calls = []

        def fake_multi_layer_search(query_text, params):
            multi_calls.append((query_text, params))
            if query_text == "Python":
                return {"hits": [{"db_id": str(j_sg.id), "job_id": j_sg.job_id}], "totalHits": 1}
            return {"hits": [{"db_id": str(j_sg.id), "job_id": j_sg.job_id}], "totalHits": 1}

        vec_service = MeilisearchSyncService(
            embedding_backend="gemini", gemini_api_key="AIzaLiveKeyForTest123"
        )
        vec_service._client = SimpleNamespace(
            index=lambda _name: SimpleNamespace(search=fake_multi_layer_search)
        )
        multi_scope = _scope_from_filters({}, {}, texts=["Python", "distributed systems"])
        multi_res = vec_service.search_scope(
            db, multi_scope, retrieval_mode="semantic", include_facets=False
        )
        assert multi_res.effective_mode == "semantic"
        assert len(multi_calls) == 2
        assert multi_calls[0][0] == "Python"
        assert f'db_id IN ["{j_sg.id}"]' in (multi_calls[1][1].get("filter") or "")

        # 8. RetrievalService forwards fold_duplicates=request.fold_duplicates
        captured_fold = []
        original_builder = jobs_api._build_search_response
        try:
            def spy_builder(*args, **kwargs):
                captured_fold.append(kwargs.get("fold_duplicates"))
                return original_builder(*args, **kwargs)

            jobs_api._build_search_response = spy_builder
            req = JobSearchRequestSchema(
                scope=_scope_from_filters({}),
                fold_duplicates=False,
                include_facets=False,
            )
            RetrievalService(db).search(req)
            assert captured_fold == [False]
        finally:
            jobs_api._build_search_response = original_builder
    finally:
        db.close()
        engine.dispose()


# ---------------------------------------------------------------------------
# 3. Cross-Source Folding & Job Detail
# ---------------------------------------------------------------------------


def test_title_normalization_guards_symbols_seniority_and_levels():
    assert _normalize_job_title("Senior C++ Developer") == "senior c++ developer"
    assert _normalize_job_title("Senior C# Developer") == "senior c# developer"
    assert _normalize_job_title("Node.js Engineer") == "node.js engineer"

    ce_id = str(uuid.uuid4())
    non_folding_pairs = [
        ("Senior C++ Software Engineer", "Senior C# Software Engineer"),
        ("Senior Backend Engineer", "Backend Engineer"),
        ("Staff Software Engineer", "Senior Software Engineer"),
        ("Lead Platform Engineer", "Principal Platform Engineer"),
        ("Software Engineer I", "Software Engineer II"),
        ("Software Engineer II", "Software Engineer III"),
        ("Software Engineer 1", "Software Engineer 2"),
    ]
    for left_title, right_title in non_folding_pairs:
        folded = fold_suspected_cross_source_duplicates(
            [
                {
                    "id": "1",
                    "job_id": "1001",
                    "source_site": "jobsdb",
                    "country_code": "HK",
                    "canonical_employer_id": ce_id,
                    "title": left_title,
                },
                {
                    "id": "2",
                    "job_id": "ctgoodjobs:2002",
                    "source_site": "ctgoodjobs",
                    "country_code": "HK",
                    "canonical_employer_id": ce_id,
                    "title": right_title,
                },
            ]
        )
        assert len(folded) == 2, f"Should NOT fold {left_title!r} with {right_title!r}"

    # Verify alternate_sources populates original_job_url & posted_date automatically
    posted = datetime(2026, 11, 20, 8, 0, tzinfo=UTC)
    folded_match = fold_suspected_cross_source_duplicates(
        [
            {
                "id": str(uuid.uuid4()),
                "job_id": "1001",
                "source_site": "jobsdb",
                "country_code": "HK",
                "canonical_employer_id": ce_id,
                "title": "Senior C++ Developer",
                "posted_date": posted,
            },
            {
                "id": str(uuid.uuid4()),
                "job_id": "ctgoodjobs:2002",
                "source_site": "ctgoodjobs",
                "country_code": "HK",
                "canonical_employer_id": ce_id,
                "title": "Senior C++ Developer (Urgent)",
                "posted_date": posted,
            },
        ]
    )
    assert len(folded_match) == 1
    alt = folded_match[0]["alternate_sources"][0]
    assert alt["original_job_url"] == "https://jobs.ctgoodjobs.hk/job/2002"
    assert alt["posted_date"] == posted.isoformat()


def test_job_detail_populates_alternate_sources_and_salary_fallback():
    db, engine = _make_sqlite_db()
    try:
        ce = CanonicalEmployer(
            canonical_name="HSBC",
            normalized_key="hsbc",
            employer_kind="direct",
            primary_industry_code="banking_retail_commercial",
        )
        db.add(ce)
        db.flush()

        c1 = Company(
            company_id="hsbc-1",
            source_site="jobsdb",
            source_company_id="hsbc-1",
            name="HSBC Hong Kong",
            canonical_employer_id=ce.id,
        )
        c2 = Company(
            company_id="ctgoodjobs:hsbc-2",
            source_site="ctgoodjobs",
            source_company_id="hsbc-2",
            name="HSBC Ltd",
            canonical_employer_id=ce.id,
        )
        db.add_all([c1, c2])
        db.flush()

        posted = datetime(2026, 11, 22, 9, 0, 0)
        # Job with NULL stored Stage 3 salary projections -> must fall back dynamically!
        j1 = Job(
            job_id="555001",
            source_site="jobsdb",
            source_job_id="555001",
            company_id=c1.id,
            title="Senior Quant Developer (C++)",
            country_code="HK",
            salary_range="HK$720,000 - HK$960,000 per annum",
            salary_min=720000,
            salary_max=960000,
            salary_currency="HKD",
            effective_salary_currency=None,
            normalized_monthly_salary_min=None,
            normalized_monthly_salary_max=None,
            posted_date=posted,
        )
        j2 = Job(
            job_id="ctgoodjobs:888002",
            source_site="ctgoodjobs",
            source_job_id="888002",
            company_id=c2.id,
            title="Senior Quant Developer (C++) [Urgent]",
            country_code="HK",
            posted_date=posted,
        )
        db.add_all([j1, j2])
        db.commit()

        detail = compose_current_job_detail(db, j1)
        assert detail.effective_salary_currency == "HKD"
        assert detail.salary_period == "annual"
        assert detail.normalized_monthly_salary_min == 60000
        assert detail.normalized_monthly_salary_max == 80000
        assert len(detail.alternate_sources) == 1
        assert detail.alternate_sources[0].job_id == "ctgoodjobs:888002"
        assert (
            detail.alternate_sources[0].original_job_url
            == "https://jobs.ctgoodjobs.hk/job/888002"
        )
        assert detail.alternate_sources[0].posted_date == posted.isoformat()
    finally:
        db.close()
        engine.dispose()


# ---------------------------------------------------------------------------
# 4. Stage 3 Persistence, Manual Intake, Data Mapper, Location & Salary
# ---------------------------------------------------------------------------


def test_job_repository_persists_all_six_stage3_fields():
    db, engine = _make_sqlite_db()
    try:
        comp = Company(
            company_id="jobstreet_sg:c1",
            source_site="jobstreet_sg",
            source_company_id="c1",
            name="SG Tech Pte Ltd",
        )
        db.add(comp)
        db.commit()

        job, action = JobRepository().upsert_source_job(
            db,
            {
                "job_id": "jobstreet_sg:9991",
                "source_site": "jobstreet_sg",
                "source_job_id": "9991",
                "company_id": comp.id,
                "title": "SG Data Engineer",
                "country_code": "SG",
                "salary_range": "S$96,000 - S$120,000 per annum",
                "salary_min": 96000,
                "salary_max": 120000,
                "salary_currency": "SGD",
                "salary_period": "annual",
                "effective_salary_currency": "SGD",
                "currency_inferred": False,
                "normalized_monthly_salary_min": 8000,
                "normalized_monthly_salary_max": 10000,
            },
        )
        assert action == "created"
        assert job.country_code == "SG"
        assert job.salary_period == "annual"
        assert job.effective_salary_currency == "SGD"
        assert job.currency_inferred is False
        assert job.normalized_monthly_salary_min == 8000
        assert job.normalized_monthly_salary_max == 10000
    finally:
        db.close()
        engine.dispose()


def test_manual_job_intake_stage3_salary_country_and_canonical_employer():
    db, engine = _make_sqlite_db()
    try:
        intake = ManualJobIntake(db)
        # Create with NO numeric salary bounds -> salary_currency stored as None; new company linked to CanonicalEmployer
        cmd_no_salary = ManualJobCreateSchema.model_validate(
            {
                "company": {"mode": "new", "name": "Acme Labs Pte Ltd"},
                "title": "Founding Engineer",
                "location": "Raffles Place",
            }
        )
        created = intake.create(cmd_no_salary, idempotency_key="manual-s3-1")
        db.commit()
        assert created.job.country_code == "SG"  # inferred from Raffles Place
        assert created.job.salary_currency is None
        assert created.job.effective_salary_currency is None
        assert created.company.canonical_employer_id is not None

        # Update with annual SGD salary -> projects monthly bounds
        cmd_annual = ManualJobCreateSchema.model_validate(
            {
                "company": {"mode": "existing", "company_id": str(created.company.id)},
                "title": "Founding Engineer",
                "location": "Marina Bay",
                "country_code": "SG",
                "salary_min": 120000,
                "salary_max": 144000,
                "salary_currency": "SGD",
                "salary_period": "annual",
            }
        )
        updated = intake.update(created.job.id, cmd_annual, idempotency_key="manual-s3-2")
        db.commit()
        assert updated.job.country_code == "SG"
        assert updated.job.salary_currency == "SGD"
        assert updated.job.salary_period == "annual"
        assert updated.job.effective_salary_currency == "SGD"
        assert updated.job.normalized_monthly_salary_min == 10000
        assert updated.job.normalized_monthly_salary_max == 12000
    finally:
        db.close()
        engine.dispose()


def test_data_mapper_location_normalizer_and_salary_currency_fixes():
    # ISO YYYY-MM-DD must NOT be mangled by MM-DD regex!
    parsed_iso = parse_listing_date("2024-03-15")
    assert parsed_iso == datetime(2024, 3, 15, 0, 0)

    # LinkedIn / SEEK English relative dates
    for relative_sample in (
        "just now",
        "24 minutes ago",
        "3 hours ago",
        "4 days ago",
        "2 weeks ago",
        "1 month ago",
        "8h ago",
        "18d ago•Viewed",
    ):
        assert parse_listing_date(relative_sample) is not None

    # Short MM-DD future day in current month rolls back to previous year
    now = datetime.now(UTC)
    if now.day < 28:
        future_short = f"發布於{now.month:02d}-{now.day + 1:02d}"
        parsed_future = parse_listing_date(future_short)
        assert parsed_future is not None
        assert parsed_future.year == now.year - 1

    # Guard non-dict advertiser in map_scraped_company_to_db
    mapped_none = map_scraped_company_to_db({"advertiser": None, "company_id": "123"})
    assert mapped_none["name"] == "Unknown Company"
    mapped_str = map_scraped_company_to_db({"advertiser": "Raw String", "company_id": "124"})
    assert mapped_str["name"] == "Unknown Company"

    # Location normalizer fixes
    assert normalize_location("Admiralty").country_code == "HK"
    assert normalize_location("City Hall").country_code == "HK"
    assert normalize_location("Admiralty", country_code="SG").region == REGION_SG_NORTH

    hk_multi = normalize_location("Central and Western District, Hong Kong", country_code="HK")
    assert hk_multi.region == REGION_HONG_KONG_ISLAND
    assert hk_multi.district == "Central and Western District"

    sg_others = normalize_location("Singapore, Others", country_code="SG")
    assert sg_others.region == REGION_SG_ISLANDWIDE
    assert sg_others.region != REGION_OTHER

    # Salary currency fixes
    assert SOURCE_DEFAULT_COUNTRY["linkedin"] == "HK"
    assert salary_currency_evidence("S $5,000 - S $7,000") == frozenset({"SGD"})
    assert salary_currency_evidence("A $80,000 - A $90,000") == frozenset({"AUD"})
    assert salary_currency_evidence("Earn a $5,000 bonus") == frozenset()


def test_sql_location_filters_country_scoped_case_insensitive_and_optional_comma_space():
    db, engine = _make_sqlite_db()
    try:
        comp = Company(
            company_id="loc-c1",
            source_site="jobsdb",
            source_company_id="loc-c1",
            name="Loc Corp",
        )
        db.add(comp)
        db.flush()

        hk_admiralty = Job(
            job_id="hk-adm",
            source_site="jobsdb",
            source_job_id="hk-adm",
            company_id=comp.id,
            title="HK Admiralty",
            country_code="HK",
            location="Admiralty",
        )
        sg_admiralty = Job(
            job_id="jobstreet_sg:sg-adm",
            source_site="jobstreet_sg",
            source_job_id="sg-adm",
            company_id=comp.id,
            title="SG Admiralty",
            country_code="SG",
            location="singapore,Admiralty",
        )
        hk_nospace = Job(
            job_id="hk-kwun",
            source_site="jobsdb",
            source_job_id="hk-kwun",
            company_id=comp.id,
            title="HK Kwun Tong",
            country_code="HK",
            location="kowloon,kwun tong district",
        )
        db.add_all([hk_admiralty, sg_admiralty, hk_nospace])
        db.commit()

        # SG North region matches ONLY SG Admiralty (case-insensitive, no space after comma), NOT HK Admiralty!
        sg_north_ids = {
            j.job_id
            for j, _ in search_routes._build_query_from_scope(
                db, _scope_from_filters({"region": REGION_SG_NORTH})
            ).all()
        }
        assert sg_north_ids == {"jobstreet_sg:sg-adm"}

        # HK district matches case-insensitively with no space after comma
        hk_kt_ids = {
            j.job_id
            for j, _ in search_routes._build_query_from_scope(
                db, _scope_from_filters({"district": "Kwun Tong District"})
            ).all()
        }
        assert hk_kt_ids == {"hk-kwun"}

        # HK Admiralty falls under REGION_OTHER (since Admiralty is not an HK 18-district name)
        other_ids = {
            j.job_id
            for j, _ in search_routes._build_query_from_scope(
                db, _scope_from_filters({"region": REGION_OTHER})
            ).all()
        }
        assert other_ids == {"hk-adm"}
    finally:
        db.close()
        engine.dispose()


# ---------------------------------------------------------------------------
# 5. Companies API Fixes
# ---------------------------------------------------------------------------


def test_companies_api_lookup_default_batch_guard_and_classification_safety(monkeypatch):
    db, engine = _make_sqlite_db()
    try:
        pending_c = Company(
            company_id="c-pend",
            source_site="jobsdb",
            source_company_id="c-pend",
            name="Pending Co",
            ai_description=None,
        )
        ready_c = Company(
            company_id="c-ready",
            source_site="jobsdb",
            source_company_id="c-ready",
            name="Ready Enriched Co",
            ai_description="Detailed description already generated.",
        )
        db.add_all([pending_c, ready_c])
        db.flush()
        resolve_or_create_canonical_employer(db, ready_c, auto_commit=False)

        orphan_ce = CanonicalEmployer(
            canonical_name="Orphan Employer",
            normalized_key="orphan employer",
            employer_kind="direct",
            primary_industry_code=None,
        )
        db.add(orphan_ce)
        db.commit()

        app = FastAPI()
        app.include_router(companies_api.router, prefix="/api")
        app.dependency_overrides[get_db] = lambda: db
        client = TestClient(app)

        # 1. projection=lookup without status returns ALL (both pending and ready!)
        lookup_resp = client.get("/api/companies", params={"projection": "lookup"})
        assert lookup_resp.status_code == 200
        lookup_names = {item["name"] for item in lookup_resp.json()["items"]}
        assert lookup_names == {"Pending Co", "Ready Enriched Co"}

        # Full projection without status still defaults to pending
        full_resp = client.get("/api/companies")
        assert full_resp.status_code == 200
        assert [item["name"] for item in full_resp.json()["items"]] == ["Pending Co"]

        # 2. POST /api/companies/enrichment-runs rejects batch on unsupported provider or web_search_enabled
        monkeypatch.setattr(
            companies_api,
            "ensure_profile_runtime_ready",
            lambda _scope: SimpleNamespace(llm_provider="custom"),
        )
        resp_bad_provider = client.post(
            "/api/companies/enrichment-runs",
            json={"requested_limit": 10, "execution_mode": "batch"},
        )
        assert resp_bad_provider.status_code == 409

        monkeypatch.setattr(
            companies_api,
            "ensure_profile_runtime_ready",
            lambda _scope: SimpleNamespace(llm_provider="gemini"),
        )
        monkeypatch.setattr(
            companies_api,
            "_ensure_company_web_search_available",
            lambda _db, _enabled: None,
        )
        resp_web_search = client.post(
            "/api/companies/enrichment-runs",
            json={
                "requested_limit": 10,
                "execution_mode": "batch",
                "web_search_enabled": True,
            },
        )
        assert resp_web_search.status_code == 409

        # 3. PATCH /api/companies/{orphan_ce_id}/classification returns 404 WITHOUT mutating/committing!
        resp_orphan = client.patch(
            f"/api/companies/{orphan_ce.id}/classification",
            json={"employer_kind": "agency"},
        )
        assert resp_orphan.status_code == 404
        db.expire_all()
        reloaded_orphan = db.get(CanonicalEmployer, orphan_ce.id)
        assert reloaded_orphan is not None
        assert reloaded_orphan.employer_kind == "direct"

        # Invalid industry code returns 422 and rolls back cleanly
        resp_invalid = client.patch(
            f"/api/companies/{ready_c.id}/classification",
            json={"primary_industry_code": "totally_invalid_code_xyz"},
        )
        assert resp_invalid.status_code == 422
    finally:
        db.close()
        engine.dispose()


# ---------------------------------------------------------------------------
# 6. Migrations, Prefect Serving & Docker
# ---------------------------------------------------------------------------


def test_migrations_offline_sql_and_0004_backfill_fixes():
    # 0001 offline upgrade emits employment_types seeds; downgrade drops retired tables
    up_buf = io.StringIO()
    up_cfg = migrate_db.build_alembic_config(
        database_url="postgresql://admin:dev_password@localhost:5432/jobsdb",
        output_buffer=up_buf,
    )
    command.upgrade(up_cfg, "0001_initial", sql=True)
    up_sql = up_buf.getvalue()
    assert "INSERT INTO employment_types" in up_sql
    for code, _label, _order in EMPLOYMENT_TYPE_SEEDS:
        assert f"'{code}'" in up_sql

    down_buf = io.StringIO()
    down_cfg = migrate_db.build_alembic_config(
        database_url="postgresql://admin:dev_password@localhost:5432/jobsdb",
        output_buffer=down_buf,
    )
    command.downgrade(down_cfg, "0001_initial:base", sql=True)
    down_sql = down_buf.getvalue()
    assert "DROP TABLE IF EXISTS event_outbox" in down_sql
    assert "DROP TABLE IF EXISTS job_embeddings" in down_sql

    # 0004 & 0006 offline DDL have no redundant inline UNIQUE + CREATE UNIQUE INDEX
    ddl_0004_buf = io.StringIO()
    cfg_0004 = migrate_db.build_alembic_config(
        database_url="postgresql://admin:dev_password@localhost:5432/jobsdb",
        output_buffer=ddl_0004_buf,
    )
    command.upgrade(cfg_0004, "0003_retire_job_embeddings:0004_multi_region_employer", sql=True)
    ddl_0004 = ddl_0004_buf.getvalue()
    assert "normalized_key VARCHAR(255) NOT NULL UNIQUE" not in ddl_0004
    assert "ix_canonical_employers_normalized_key" in ddl_0004

    ddl_0006_buf = io.StringIO()
    cfg_0006 = migrate_db.build_alembic_config(
        database_url="postgresql://admin:dev_password@localhost:5432/jobsdb",
        output_buffer=ddl_0006_buf,
    )
    command.upgrade(cfg_0006, "0005_ai_batch_and_prefect:0006_linkedin_social_leads", sql=True)
    ddl_0006 = ddl_0006_buf.getvalue()
    assert "activity_urn VARCHAR(128) NOT NULL UNIQUE" not in ddl_0006
    assert "promoted_job_id UUID UNIQUE" not in ddl_0006
    assert "lead_id UUID NOT NULL UNIQUE" not in ddl_0006
    assert "CREATE UNIQUE INDEX IF NOT EXISTS ix_social_hiring_leads_promoted_job_id" in ddl_0006

    # 0004 online backfill: skips deleted companies, orders deterministically, merges sibling metadata, backfills SG+salary
    engine = create_engine("sqlite:///:memory:")
    legacy_meta = MetaData()
    companies_t = Table(
        "companies",
        legacy_meta,
        Column("id", UUID(as_uuid=True), primary_key=True),
        Column("company_id", String(255), nullable=False),
        Column("source_site", String(32), nullable=False),
        Column("source_company_id", String(255), nullable=False),
        Column("name", String(255), nullable=False),
        Column("industry", String(255), nullable=True),
        Column("ai_description", Text, nullable=True),
        Column("ai_description_updated_at", DateTime, nullable=True),
        Column("is_deleted", Boolean, default=False),
        Column("created_at", DateTime, nullable=False),
    )
    jobs_t = Table(
        "jobs",
        legacy_meta,
        Column("id", UUID(as_uuid=True), primary_key=True),
        Column("job_id", String(255), nullable=False),
        Column("source_site", String(32), nullable=False),
        Column("source_job_id", String(255), nullable=False),
        Column("company_id", UUID(as_uuid=True), nullable=False),
        Column("title", String(255), nullable=False),
        Column("salary_range", String(255), nullable=True),
        Column("salary_min", Integer, nullable=True),
        Column("salary_max", Integer, nullable=True),
        Column("salary_currency", String(10), nullable=True),
        Column("is_deleted", Boolean, default=False),
    )
    legacy_meta.create_all(engine)

    c_first, c_sibling, c_deleted = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    j_sg_id = uuid.uuid4()
    with engine.begin() as conn:
        conn.execute(
            companies_t.insert(),
            [
                {
                    "id": c_first,
                    "company_id": "acme-1",
                    "source_site": "jobsdb",
                    "source_company_id": "acme-1",
                    "name": "Acme Corp (Hong Kong)",
                    "industry": None,
                    "ai_description": None,
                    "ai_description_updated_at": None,
                    "is_deleted": False,
                    "created_at": datetime(2026, 1, 1),
                },
                {
                    "id": c_sibling,
                    "company_id": "jobstreet_sg:acme-2",
                    "source_site": "jobstreet_sg",
                    "source_company_id": "acme-2",
                    "name": "Acme Corp (Singapore) Pte Ltd",
                    "industry": "Software",
                    "ai_description": "Merged sibling description",
                    "ai_description_updated_at": datetime(2026, 2, 1),
                    "is_deleted": False,
                    "created_at": datetime(2026, 1, 2),
                },
                {
                    "id": c_deleted,
                    "company_id": "del-1",
                    "source_site": "jobsdb",
                    "source_company_id": "del-1",
                    "name": "Deleted Ghost Co",
                    "industry": None,
                    "ai_description": None,
                    "ai_description_updated_at": None,
                    "is_deleted": True,
                    "created_at": datetime(2026, 1, 3),
                },
            ],
        )
        conn.execute(
            jobs_t.insert(),
            {
                "id": j_sg_id,
                "job_id": "jobstreet_sg:500",
                "source_site": "jobstreet_sg",
                "source_job_id": "500",
                "company_id": c_sibling,
                "title": "SG Engineer",
                "salary_range": "S$96,000 - S$120,000 per annum",
                "salary_min": 96000,
                "salary_max": 120000,
                "salary_currency": "SGD",
                "is_deleted": False,
            },
        )

    with engine.begin() as conn:
        cfg = migrate_db.build_alembic_config(connection=conn)
        command.stamp(cfg, "0003_retire_job_embeddings")
        command.upgrade(cfg, "0004_multi_region_employer")

    with engine.connect() as conn:
        ce_rows = conn.execute(
            text(
                "SELECT canonical_name, normalized_key, primary_industry_code, ai_description "
                "FROM canonical_employers"
            )
        ).all()
        # Deleted company skipped; 2 active siblings grouped into 1 CanonicalEmployer with merged metadata!
        assert len(ce_rows) == 1
        assert ce_rows[0][0] == "Acme Corp (Hong Kong)"
        assert ce_rows[0][2] == "tech_enterprise_saas"
        assert ce_rows[0][3] == "Merged sibling description"

        job_row = conn.execute(
            text(
                "SELECT country_code, effective_salary_currency, salary_period, "
                "normalized_monthly_salary_min, normalized_monthly_salary_max FROM jobs"
            )
        ).one()
        assert job_row == ("SG", "SGD", "annual", 8000, 10000)

    # migrate_db frozen baseline table set & ensure_prefect_database no-op on SQLite
    assert len(migrate_db.INITIAL_BASELINE_TABLES) == 44
    assert "job_embeddings" in migrate_db.INITIAL_BASELINE_TABLES
    assert "event_outbox" in migrate_db.INITIAL_BASELINE_TABLES
    assert "canonical_employers" not in migrate_db.INITIAL_BASELINE_TABLES
    assert migrate_db.ensure_prefect_database(engine) is False
    assert inspect(engine).has_table("canonical_employers")
    engine.dispose()


def test_migrate_db_sets_and_resets_pg_lock_timeout_and_times_out_advisory_lock(
    monkeypatch, capsys
):
    import pytest
    from types import SimpleNamespace
    from scripts import migrate_db

    executed: list[str] = []

    class _FakeScalar:
        def __init__(self, val):
            self._val = val

        def scalar(self):
            return self._val

        def all(self):
            return self._val

    class _FakePgConn:
        dialect = SimpleNamespace(name="postgresql")

        def __init__(self, *, lock_acquired: bool = True):
            self._lock_acquired = lock_acquired
            self._in_tx = False

        def execute(self, stmt, params=None):
            sql = str(stmt)
            executed.append(sql)
            if "pg_try_advisory_lock" in sql:
                return _FakeScalar(self._lock_acquired)
            if "pg_stat_activity" in sql:
                return _FakeScalar([(4242, "active", "ALTER TABLE jobs ...")])
            return _FakeScalar(None)

        def commit(self):
            self._in_tx = False

        def rollback(self):
            self._in_tx = False

        def in_transaction(self):
            return self._in_tx

    conn = _FakePgConn(lock_acquired=True)
    migrate_db._acquire_advisory_lock(conn, timeout_seconds=0.1)
    migrate_db._configure_lock_timeout(conn, 25000)
    migrate_db._reset_lock_timeout(conn)
    migrate_db._release_advisory_lock(conn)

    assert any("pg_try_advisory_lock" in sql for sql in executed)
    assert "SET lock_timeout = '25000'" in executed
    assert "RESET lock_timeout" in executed
    assert any("pg_advisory_unlock" in sql for sql in executed)

    blocked_conn = _FakePgConn(lock_acquired=False)
    with pytest.raises(migrate_db.DatabaseMigrationError, match="pid=4242"):
        migrate_db._acquire_advisory_lock(blocked_conn, timeout_seconds=0.0)

    monkeypatch.setattr(
        migrate_db,
        "migrate_database",
        lambda **kwargs: (_ for _ in ()).throw(migrate_db.DatabaseMigrationError("lock busy")),
    )
    assert migrate_db.main([]) == 1
    assert "ERROR: Database migration failed: lock busy" in capsys.readouterr().err


def test_serve_prefect_flows_registers_all_seven_and_translates_docker_hosts(monkeypatch):
    monkeypatch.setenv("DATABASE_URL", "postgresql://admin:pw@postgres-db:5432/jobsdb")
    monkeypatch.setenv("MEILISEARCH_URL", "http://meilisearch:7700")
    monkeypatch.setenv("PREFECT_API_URL", "http://prefect-server:4200/api")
    monkeypatch.delenv("PYTHONPATH", raising=False)

    resolved_api = serve_prefect_flows._configure_host_environment()
    assert resolved_api == "http://127.0.0.1:4200/api"
    assert os.environ["PREFECT_API_URL"] == "http://127.0.0.1:4200/api"
    assert os.environ["MEILISEARCH_URL"] == "http://127.0.0.1:7700"
    assert "127.0.0.1:5433" in os.environ["DATABASE_URL"]
    assert str(serve_prefect_flows.BACKEND_DIR) in os.environ["PYTHONPATH"]

    deployments = serve_prefect_flows.build_deployments()
    names = {f"{dep.flow_name}/{dep.name}" for dep in deployments}
    assert names == {
        "crawl-dispatch-flow/crawl-dispatch",
        "scheduled-automation-dispatch-flow/scheduled-automation-dispatch",
        "nas-control-flow/nas-control",
        "job-enrichment-run-flow/job-enrichment",
        "canonical-employer-enrichment-flow/canonical-employer-enrichment",
        "poll-batch-enrichment-runs-flow/poll-batch-enrichment-runs",
        "linkedin-jobs-crawl-flow/linkedin-jobs-crawl",
        "linkedin-hiring-posts-triage-flow/linkedin-posts-triage",
        "linkedin-social-capture-flow/linkedin-social-capture",
    }

    pool_deployments = serve_prefect_flows.build_deployments(work_pools=True)
    pools_by_name = {
        f"{dep.flow_name}/{dep.name}": dep.work_pool_name for dep in pool_deployments
    }
    assert pools_by_name["crawl-dispatch-flow/crawl-dispatch"] == "crawler"
    assert pools_by_name["linkedin-jobs-crawl-flow/linkedin-jobs-crawl"] == "crawler"
    assert pools_by_name["linkedin-social-capture-flow/linkedin-social-capture"] == "crawler"
    assert pools_by_name["job-enrichment-run-flow/job-enrichment"] == "default"
    assert pools_by_name["poll-batch-enrichment-runs-flow/poll-batch-enrichment-runs"] == "default"


def test_ensure_work_pools_ignores_ambient_socks_proxy_env(monkeypatch):
    import json
    import httpx

    monkeypatch.setenv("ALL_PROXY", "socks5h://127.0.0.1:7890")
    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:7890")
    monkeypatch.setenv("HTTPS_PROXY", "http://127.0.0.1:7890")

    recorded: list[tuple[str, dict[str, object]]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET":
            return httpx.Response(404)
        recorded.append((str(request.url), json.loads(request.content.decode("utf-8"))))
        return httpx.Response(201, json={"name": "ok"})

    real_client = httpx.Client
    transport = httpx.MockTransport(handler)

    def _client_factory(*args, **kwargs):
        kwargs["transport"] = transport
        return real_client(*args, **kwargs)

    monkeypatch.setattr(httpx, "Client", _client_factory)
    serve_prefect_flows.ensure_work_pools("http://127.0.0.1:4200/api/")

    assert recorded == [
        ("http://127.0.0.1:4200/api/work_pools/", {"name": "default", "type": "process"}),
        ("http://127.0.0.1:4200/api/work_pools/", {"name": "crawler", "type": "process"}),
    ]


def test_docker_and_env_example_contracts():
    compose_text = (REPO_ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    compose_dev_text = (REPO_ROOT / "docker-compose.dev.yml").read_text(encoding="utf-8")
    dockerfile_dev = (REPO_ROOT / "frontend" / "Dockerfile.dev").read_text(encoding="utf-8")
    env_example = (REPO_ROOT / ".env.example").read_text(encoding="utf-8")

    # Hardcoded container-internal URLs (never ${VAR:-...})
    assert "MEILISEARCH_URL: http://meilisearch:7700" in compose_text
    assert "${MEILISEARCH_URL" not in compose_text
    assert "PREFECT_API_URL: http://prefect-server:4200/api" in compose_text
    assert "${PREFECT_API_URL" not in compose_text
    assert "prefect-deploy:" in compose_text
    assert "prefect work-pool create" not in compose_text
    for name in ("default", "crawler"):
        worker = compose_text.split(f"  prefect-worker-{name}:", 1)[1].split("    networks:", 1)[0]
        assert f"exec prefect worker start --with-healthcheck --pool {name}" in worker
        assert "prefect-deploy:\n        condition: service_completed_successfully" in worker
    assert "PROXY_RESIDENTIAL_GATEWAY_URL" in compose_text
    assert "MEILISEARCH_EMBEDDING_BACKEND" in compose_text
    assert "SERPER_API_KEY" in compose_text

    # No duplicate anonymous /app/node_modules mount in compose dev override
    assert "- /app/node_modules" not in compose_dev_text

    # Frontend Dockerfile.dev uses node:22-alpine and npm ci without arm64-only rollup hack
    assert "FROM node:22-alpine" in dockerfile_dev
    assert "RUN npm ci" in dockerfile_dev
    assert "rollup-linux-arm64-musl" not in dockerfile_dev

    # .env.example cleaned up
    assert "REDIS_URL" not in env_example
    assert "http://localhost:5174,http://127.0.0.1:5174" in env_example


def test_source_classification_raw_codes_resolve_from_registry_and_efc_repair_is_idempotent():
    from app.api.jobs_routes.search import get_filter_options
    from app.models.crawl_job_listing import CrawlJobListing
    from app.models.source_classification import SourceClassification
    from scripts.repair_efc_titles_and_reindex import repair_corrupted_efc_titles

    db, engine = _make_sqlite_db()
    try:
        Base.metadata.create_all(
            engine,
            tables=[CrawlJobListing.__table__, SourceClassification.__table__],
        )
        company = Company(
            company_id="efc-co",
            source_site="efinancialcareers",
            source_company_id="efc-co",
            name="EFC Bank",
        )
        db.add(company)
        db.flush()

        corrupted_job = Job(
            job_id="efinancialcareers:24976308",
            source_site="efinancialcareers",
            source_job_id="24976308",
            company_id=company.id,
            title="Scheduled Maintenance",
            raw_data={"title": "Scheduled Maintenance"},
        )
        raw_cls_job = Job(
            job_id="recruit_hk:999",
            source_site="recruit_hk",
            source_job_id="999",
            company_id=company.id,
            title="IT Manager",
        )
        db.add_all([corrupted_job, raw_cls_job])
        db.flush()

        db.add(
            CrawlJobListing(
                crawl_job_id=uuid.uuid4(),
                source_site="efinancialcareers",
                source_job_id="24976308",
                source_url="https://www.efinancialcareers.hk/jobs-1",
                listing_payload={"title": "Scheduled Maintenance"},
                created_at=datetime(2026, 12, 5, 1, 0),
            )
        )
        db.add(
            CrawlJobListing(
                crawl_job_id=uuid.uuid4(),
                source_site="efinancialcareers",
                source_job_id="24976308",
                source_url="https://www.efinancialcareers.hk/jobs-1",
                listing_payload={"title": "VP, IT Infrastructure"},
                created_at=datetime(2026, 12, 6, 1, 0),
            )
        )

        db.add_all(
            [
                SourceClassification(
                    source_site="recruit_hk",
                    classification_id="recruit_hk:26000",
                    native_id="26000",
                    label="Information Technology (IT)",
                    depth=0,
                    is_top_level=True,
                    is_active=True,
                    query_metadata={},
                ),
                SourceClassification(
                    source_site="jobmarket_hk",
                    classification_id="jobmarket_hk:11",
                    native_id="11",
                    label="Information Technology",
                    depth=0,
                    is_top_level=True,
                    is_active=True,
                    query_metadata={},
                ),
            ]
        )

        path_1 = JobSourceClassificationPath(
            job_id=raw_cls_job.id,
            source_site="recruit_hk",
            source_order=0,
            path_fingerprint="b" * 64,
            is_primary=True,
            primary_basis="source_declared",
            provenance={},
        )
        path_2 = JobSourceClassificationPath(
            job_id=corrupted_job.id,
            source_site="jobmarket_hk",
            source_order=0,
            path_fingerprint="c" * 64,
            is_primary=True,
            primary_basis="source_declared",
            provenance={},
        )
        db.add_all([path_1, path_2])
        db.flush()
        db.add_all(
            [
                JobSourceClassificationPathNode(
                    path_id=path_1.id,
                    source_site="recruit_hk",
                    source_position=0,
                    native_depth=0,
                    source_classification_id="recruit_hk:26000",
                    native_id="26000",
                    label="26000",
                ),
                JobSourceClassificationPathNode(
                    path_id=path_2.id,
                    source_site="jobmarket_hk",
                    source_position=0,
                    native_depth=0,
                    source_classification_id="jobmarket_hk:11",
                    native_id="11",
                    label="11",
                ),
            ]
        )
        db.commit()

        # 1. Verify raw numeric codes resolve cleanly in SQL facets, Meilisearch facets, and /filters
        sql_facets = JobSearchFacets(db).build(_scope_from_filters({}))
        sql_labels = {opt.id: opt.label for opt in sql_facets.source_classifications}
        assert sql_labels["recruit_hk:26000"] == "Information Technology (IT)"
        assert sql_labels["jobmarket_hk:11"] == "Information Technology"

        ms_facets = MeilisearchSyncService(embedding_backend="none")._assemble_facet_schema(
            db, {"source_classifications": {"recruit_hk:26000": 1}}
        )
        ms_labels = {opt.id: opt.label for opt in ms_facets.source_classifications}
        assert ms_labels["recruit_hk:26000"] == "Information Technology (IT)"
        assert ms_labels["jobmarket_hk:11"] == "Information Technology"

        filter_opts = get_filter_options(db=db)
        filter_labels = {opt.id: opt.label for opt in filter_opts.source_classifications}
        assert filter_labels["recruit_hk:26000"] == "Information Technology (IT)"
        assert filter_labels["jobmarket_hk:11"] == "Information Technology"

        # 2. Verify EFC repair dry_run, apply, and idempotency
        dry_summary = repair_corrupted_efc_titles(db, dry_run=True)
        assert dry_summary == {"scanned": 1, "repaired": 1, "unrecoverable": 0}
        db.refresh(corrupted_job)
        assert corrupted_job.title == "Scheduled Maintenance"

        apply_summary = repair_corrupted_efc_titles(db, dry_run=False)
        assert apply_summary == {"scanned": 1, "repaired": 1, "unrecoverable": 0}
        db.refresh(corrupted_job)
        assert corrupted_job.title == "VP, IT Infrastructure"
        assert corrupted_job.raw_data["title"] == "VP, IT Infrastructure"

        second_summary = repair_corrupted_efc_titles(db, dry_run=False)
        assert second_summary == {"scanned": 0, "repaired": 0, "unrecoverable": 0}
    finally:
        db.close()
        engine.dispose()
