"""Live Meilisearch v1.13 integration & unit tests for ADR-0006 bilingual hybrid search."""

from __future__ import annotations

import csv
import hashlib
import os
import re
from datetime import UTC, datetime, timedelta
from io import StringIO
from types import SimpleNamespace
from typing import Any, cast
from uuid import uuid4

import pytest
from sqlalchemy import Column, Integer, MetaData, String, Table, create_engine, inspect
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from alembic import command
from app.database import Base
from app.job_intelligence.source_attributes import EMPLOYMENT_TYPE_SEEDS
from app.models.company import Company
from app.models.current_taxonomy import (
    CurrentJobSkillAssignment,
    CurrentJobSkillMention,
    CurrentTaxonomyNodeRecord,
)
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
    JobSearchFacetsRequestSchema,
    JobSearchFiltersSchema,
    JobSearchLayerSchema,
    JobSearchRequestSchema,
    JobSearchScopeSchema,
)
from app.search import meilisearch_service as meili_module
from app.search.embedding_contract import EMBEDDING_DIMENSIONS, GEMINI_EMBEDDING_MODEL
from app.search.meilisearch_service import (
    MEILISEARCH_NON_SEPARATOR_TOKENS,
    MEILISEARCH_SEARCHABLE_ATTRIBUTES,
    MEILISEARCH_SORTABLE_ATTRIBUTES,
    MEILISEARCH_TYPO_TOLERANCE,
    DeterministicHashVectorProvider,
    MeilisearchSyncService,
    build_index_settings,
    encode_meilisearch_doc_id,
)
from app.services.embedding_document_builder import EmbeddingDocumentBuilder
from app.services.job_description_projection import JobDescriptionProjection
from app.services.job_recommendation_service import JobRecommendationService
from app.services.related_jobs_service import RelatedJobsService
from app.services.retrieval_service import RetrievalService
from scripts.migrate_db import build_alembic_config
from scripts.reindex_meilisearch import run_reindex


@compiles(PG_UUID, "sqlite")
def _compile_uuid_for_sqlite(_type, _compiler, **_kwargs):
    return "CHAR(32)"


MEILI_URL = os.getenv("MEILISEARCH_URL", "http://127.0.0.1:7700")
MEILI_KEY = os.getenv("MEILISEARCH_MASTER_KEY", "dev_meili_master_key_change_me")


def _basis_vector(axis: int, secondary_axis: int | None = None, secondary_weight: float = 0.0) -> list[float]:
    vec = [0.0] * EMBEDDING_DIMENSIONS
    vec[axis] = 1.0
    if secondary_axis is not None and secondary_weight:
        vec[secondary_axis] = secondary_weight
        norm = sum(v * v for v in vec) ** 0.5
        vec = [v / norm for v in vec]
    return vec


class MappingVectorProvider:
    """Deterministic 384d vector provider keyed by substring hints for live Meilisearch tests."""

    dimensions = EMBEDDING_DIMENSIONS

    def __init__(self, fallback: DeterministicHashVectorProvider | None = None):
        self.fallback = fallback or DeterministicHashVectorProvider(
            dimensions=EMBEDDING_DIMENSIONS
        )

    def _encode(self, text: str) -> list[float]:
        lowered = text.lower()
        if "data analyst" in lowered or "數據分析" in lowered or "analytics" in lowered:
            return _basis_vector(1)
        if "frontend" in lowered or "前端" in lowered or "react" in lowered:
            return _basis_vector(0)
        if "c++" in lowered or "low latency" in lowered:
            return _basis_vector(2)
        if "rust" in lowered or "systems" in lowered:
            return _basis_vector(2, secondary_axis=3, secondary_weight=0.25)
        if "staff backend engineer" in lowered or "microservices" in lowered:
            return _basis_vector(4)
        return self.fallback.embed_query(text)

    def embed_texts(self, texts):
        return [self._encode(text) for text in texts]

    def embed_query(self, text: str):
        return self._encode(text)


@pytest.fixture()
def isolated_meili_service():
    index_name = f"jobs_test_{uuid4().hex[:12]}"
    service = MeilisearchSyncService(
        url=MEILI_URL,
        api_key=MEILI_KEY,
        index_name=index_name,
        vector_provider=MappingVectorProvider(),
    )
    if not service.is_available(force_check=True):
        pytest.skip(f"Live Meilisearch is not reachable at {MEILI_URL}")
    service.ensure_index_settings(wait=True)
    try:
        yield service
    finally:
        service.delete_index(wait=True)


@pytest.fixture()
def seeded_db():
    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    tables = [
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
        CurrentTaxonomyNodeRecord.__table__,
        CurrentJobSkillAssignment.__table__,
        CurrentJobSkillMention.__table__,
    ]
    Base.metadata.create_all(engine, tables=tables)
    db = sessionmaker(bind=engine, expire_on_commit=False)()
    try:
        db.add_all(
            [
                EmploymentType(code=code, label=label, sort_order=order)
                for code, label, order in EMPLOYMENT_TYPE_SEEDS
            ]
        )
        # Seed governed skill taxonomy nodes
        skill_nodes = [
            ("eng", None, "category", {"en": "Engineering"}, False, 1),
            ("lang", "eng", "technology", {"en": "Languages"}, False, 2),
            ("cpp", "lang", "skill", {"en": "C++"}, True, 3),
            ("csharp", "lang", "skill", {"en": "C#"}, True, 4),
            ("go", "lang", "skill", {"en": "Go"}, True, 5),
            ("react", "lang", "skill", {"en": "React", "zh": "前端框架"}, True, 6),
            ("python", "lang", "skill", {"en": "Python"}, True, 7),
        ]
        for code, parent, level, labels, assignable, order in skill_nodes:
            db.add(
                CurrentTaxonomyNodeRecord(
                    taxonomy="skill",
                    code=code,
                    parent_code=parent,
                    level=level,
                    labels=labels,
                    sort_order=order,
                    is_active=True,
                    is_assignable=assignable,
                )
            )
        db.flush()

        co_hk = Company(
            company_id="hk-tech-co",
            source_site="ctgoodjobs",
            source_company_id="hk-tech-co",
            name="香港創新科技有限公司",
        )
        co_fin = Company(
            company_id="fin-systems-co",
            source_site="jobsdb",
            source_company_id="fin-systems-co",
            name="Apex Quant Systems",
        )
        co_cloud = Company(
            company_id="cloud-manual-co",
            source_site="manual",
            source_company_id="cloud-manual-co",
            name="Nebula Cloud Labs",
        )
        db.add_all([co_hk, co_fin, co_cloud])
        db.flush()

        now = datetime.now(UTC).replace(tzinfo=None)
        jobs_spec = [
            # 1. Traditional Chinese title + description + company + colon job_id
            {
                "key": "tc_frontend",
                "job_id": "ctgoodjobs:9988",
                "source_site": "ctgoodjobs",
                "company": co_hk,
                "title": "資深前端開發工程師",
                "description": "<p>負責核心前端開發、React 介面設計與效能優化。</p>",
                "location": "Central, Hong Kong Island",
                "salary_min": 45000,
                "salary_max": 65000,
                "salary_currency": "HKD",
                "posted_date": now - timedelta(days=1),
                "skills": ["react"],
                "emp_types": ["full_time", "permanent"],
                "cls": [("ctgoodjobs:it", "Information Technology")],
            },
            # 2. Traditional Chinese data analytics + Simplified Chinese mention
            {
                "key": "tc_data",
                "job_id": "offertoday:hk/42",
                "source_site": "offertoday",
                "company": co_hk,
                "title": "商業數據分析師 (前端开发協作)",
                "description": "建立數據分析儀表板與商業智能報告，支援產品決策。",
                "location": "Quarry Bay, Hong Kong Island",
                "salary_min": 35000,
                "salary_max": 50000,
                "salary_currency": "HKD",
                "posted_date": now - timedelta(days=2),
                "skills": ["python"],
                "emp_types": ["full_time"],
                "cls": [("offertoday:data", "Data & Analytics")],
            },
            # 3. Technical symbols: C++ and .NET
            {
                "key": "cpp_dotnet",
                "job_id": "jobsdb:1001",
                "source_site": "jobsdb",
                "company": co_fin,
                "title": "Low Latency C++ Engineer",
                "description": "Build ultra-low-latency C++ trading engines and .NET bridges.",
                "location": "Central, Hong Kong Island",
                "salary_min": 70000,
                "salary_max": 95000,
                "salary_currency": "HKD",
                "posted_date": now - timedelta(days=3),
                "skills": ["cpp"],
                "emp_types": ["full_time"],
                "cls": [("jobsdb:6281", "Information & Communication Technology")],
            },
            # 4. Bare C developer (must NOT match C++ or C#!)
            {
                "key": "bare_c",
                "job_id": "jobsdb:1002",
                "source_site": "jobsdb",
                "company": co_fin,
                "title": "Embedded C Firmware Engineer",
                "description": "Write pure C drivers for bare-metal microcontrollers.",
                "location": "Sha Tin, New Territories",
                "salary_min": 38000,
                "salary_max": 52000,
                "salary_currency": "HKD",
                "posted_date": now - timedelta(days=5),
                "skills": [],
                "emp_types": ["full_time"],
                "cls": [("jobsdb:6281", "Information & Communication Technology")],
            },
            # 5. Technical symbols: C# and Node.js + AI + QA
            {
                "key": "csharp_node",
                "job_id": "jobsdb:1003",
                "source_site": "jobsdb",
                "company": co_fin,
                "title": "Full Stack C# and Node.js Developer",
                "description": "Maintain C# services, Node.js APIs, AI assistants, and QA automation.",
                "location": "Tsim Sha Tsui, Kowloon",
                "salary_min": 42000,
                "salary_max": 60000,
                "salary_currency": "HKD",
                "posted_date": now - timedelta(days=4),
                "skills": ["csharp"],
                "emp_types": ["contract"],
                "cls": [("jobsdb:6281", "Information & Communication Technology")],
            },
            # 6. Short token Go + exact phrase "Staff Backend Engineer" + manual colon ID
            {
                "key": "go_staff",
                "job_id": "manual:abc",
                "source_site": "manual",
                "company": co_cloud,
                "title": "Staff Backend Engineer",
                "description": "Architect Go microservices and high-throughput API gateways.",
                "location": "Wan Chai, Hong Kong Island",
                "salary_min": 80000,
                "salary_max": 110000,
                "salary_currency": "HKD",
                "posted_date": now - timedelta(days=1),
                "skills": ["go"],
                "emp_types": ["permanent"],
                "cls": [],
            },
            # 7. Inverted phrase decoy + short-token fuzzy decoy ("to", "no", "at", "in", "pa")
            {
                "key": "decoy_fuzzy",
                "job_id": "jobsdb:1004",
                "source_site": "jobsdb",
                "company": co_cloud,
                "title": "Backend Staff Engineer",
                "description": "We want to say no to delays at work in our pa office.",
                "location": "Kwun Tong, Kowloon",
                "salary_min": 30000,
                "salary_max": 40000,
                "salary_currency": "HKD",
                "posted_date": now - timedelta(days=6),
                "skills": [],
                "emp_types": ["part_time"],
                "cls": [],
            },
            # 8. Similar systems job for Related Jobs vector similarity test
            {
                "key": "rust_systems",
                "job_id": "jobsdb:1005",
                "source_site": "jobsdb",
                "company": co_fin,
                "title": "Rust Core Systems Engineer",
                "description": "Build high-frequency systems infrastructure and memory-safe engines.",
                "location": "Central, Hong Kong Island",
                "salary_min": 68000,
                "salary_max": 92000,
                "salary_currency": "HKD",
                "posted_date": now - timedelta(days=2),
                "skills": ["cpp"],
                "emp_types": ["full_time"],
                "cls": [("jobsdb:6281", "Information & Communication Technology")],
            },
            # 9. Soft-deleted job (must NEVER be indexed or returned)
            {
                "key": "deleted_job",
                "job_id": "ctgoodjobs:deleted-99",
                "source_site": "ctgoodjobs",
                "company": co_hk,
                "title": "Deleted C++ 前端開發 Role",
                "description": "C++ 前端開發 Staff Backend Engineer Go",
                "location": "Central, Hong Kong Island",
                "is_deleted": True,
                "skills": ["cpp"],
                "emp_types": ["full_time"],
                "cls": [],
            },
        ]

        created: dict[str, Job] = {}
        for spec in jobs_spec:
            job = Job(
                id=uuid4(),
                job_id=spec["job_id"],
                source_site=spec["source_site"],
                source_job_id=spec["job_id"].split(":", 1)[-1],
                company_id=spec["company"].id,
                title=spec["title"],
                description=spec["description"],
                location=spec["location"],
                salary_min=spec.get("salary_min"),
                salary_max=spec.get("salary_max"),
                salary_currency=spec.get("salary_currency"),
                posted_date=spec.get("posted_date"),
                is_deleted=spec.get("is_deleted", False),
            )
            db.add(job)
            db.flush()
            created[spec["key"]] = job

            if spec["source_site"] == "manual":
                db.add(ManualJobEvidence(job_id=job.id, evidence_hash="a" * 64))
            else:
                db.add(
                    JobSourceAttributeProjection(
                        job_id=job.id,
                        source_site=spec["source_site"],
                        evidence_hash="b" * 64,
                    )
                )

            for code in spec["skills"]:
                db.add(
                    CurrentJobSkillAssignment(
                        job_id=job.id,
                        skill_code=code,
                        source="ai_enrichment",
                        provenance={},
                    )
                )
            for emp_code in spec["emp_types"]:
                db.add(
                    JobEmploymentType(
                        job_id=job.id,
                        employment_type_code=emp_code,
                        provenance={},
                    )
                )
            for order, (cls_id, label) in enumerate(spec["cls"]):
                path = JobSourceClassificationPath(
                    job_id=job.id,
                    source_site=spec["source_site"],
                    source_order=order,
                    path_fingerprint=hashlib.sha256(
                        f"{cls_id}:{order}".encode()
                    ).hexdigest(),
                    is_primary=True,
                    primary_basis="source_declared",
                    provenance={},
                )
                db.add(path)
                db.flush()
                db.add(
                    JobSourceClassificationPathNode(
                        path_id=path.id,
                        source_site=spec["source_site"],
                        source_position=0,
                        native_depth=0,
                        source_classification_id=cls_id,
                        native_id=cls_id.split(":", 1)[-1],
                        label=label,
                    )
                )
        db.commit()
        yield db, created, {"hk": co_hk, "fin": co_fin, "cloud": co_cloud}
    finally:
        db.close()
        engine.dispose()


def test_encode_meilisearch_doc_id_handles_colons_slashes_and_collisions() -> None:
    safe_pattern = re.compile(r"^[A-Za-z0-9_-]+$")
    for raw in ("ctgoodjobs:9988", "manual:abc", "offertoday:hk/42", "82934723"):
        encoded = encode_meilisearch_doc_id(raw)
        assert safe_pattern.match(encoded)
        assert len(encoded) <= 220
    # Deterministic & collision-free across distinct separators
    assert encode_meilisearch_doc_id("a:b") == encode_meilisearch_doc_id("a:b")
    assert encode_meilisearch_doc_id("a:b") != encode_meilisearch_doc_id("a/b")
    assert encode_meilisearch_doc_id("82934723") == "82934723"


def test_build_index_settings_profiles_and_placeholder_gemini_guard() -> None:
    # Placeholder key must explicitly clear embedders (None) rather than creating a broken REST embedder
    placeholder_cfg = build_index_settings(
        embedding_backend="gemini",
        gemini_api_key="your_gemini_key_here",
    )
    assert placeholder_cfg["embedders"] is None
    assert placeholder_cfg["nonSeparatorTokens"] == ["+", "#", "."]
    assert placeholder_cfg["typoTolerance"] == {
        "enabled": True,
        "minWordSizeForTypos": {"oneTypo": 5, "twoTypos": 9},
        "disableOnAttributes": ["description"],
    }

    # Real Gemini key builds REST embedder targeting gemini-embedding-001
    gemini_cfg = build_index_settings(
        embedding_backend="gemini",
        gemini_api_key="AIzaSyTestLiveKey12345",
    )
    rest = gemini_cfg["embedders"]["default"]
    assert rest["source"] == "rest"
    assert GEMINI_EMBEDDING_MODEL in rest["url"]
    assert rest["request"]["model"] == f"models/{GEMINI_EMBEDDING_MODEL}"

    # ONNX profile builds userProvided 384d embedder without importing torch/onnx
    onnx_cfg = build_index_settings(embedding_backend="onnx")
    assert onnx_cfg["embedders"]["default"] == {
        "source": "userProvided",
        "dimensions": EMBEDDING_DIMENSIONS,
    }


@pytest.mark.integration
def test_live_meilisearch_index_settings_bilingual_symbols_phrases_and_facets(
    isolated_meili_service: MeilisearchSyncService,
    seeded_db,
) -> None:
    db, jobs, companies = seeded_db
    service = isolated_meili_service

    # 1. Verify live Meilisearch persisted index settings
    remote_settings = service.index.get_settings()
    assert remote_settings["searchableAttributes"] == MEILISEARCH_SEARCHABLE_ATTRIBUTES
    assert set(remote_settings["nonSeparatorTokens"]) == set(
        MEILISEARCH_NON_SEPARATOR_TOKENS
    )
    assert set(remote_settings["sortableAttributes"]) == set(
        MEILISEARCH_SORTABLE_ATTRIBUTES
    )
    assert (
        remote_settings["typoTolerance"]["minWordSizeForTypos"]
        == MEILISEARCH_TYPO_TOLERANCE["minWordSizeForTypos"]
    )
    required_filterables = {
        "source_site",
        "country_code",
        "company_id",
        "governed_skill_codes",
        "source_classification_ids",
        "employment_type_codes",
        "salary_currency",
        "salary_min",
        "salary_max",
        "experience_min_years",
        "posted_date_ts",
        "is_ai_enriched",
        "job_origin",
    }
    assert required_filterables.issubset(set(remote_settings["filterableAttributes"]))

    # 2. Batch reindex via scripts.reindex_meilisearch.run_reindex (batch_size=2)
    summary = run_reindex(db=db, service=service, batch_size=2, reset_index=False)
    assert summary["indexed"] == 8  # 8 active jobs, excluding 1 soft-deleted job
    assert summary["total_in_index"] == 8
    assert summary["batches"] == 4

    # Idempotent second reindex produces identical total
    second_summary = run_reindex(db=db, service=service, batch_size=3, reset_index=False)
    assert second_summary["indexed"] == 8
    assert second_summary["total_in_index"] == 8

    retrieval = RetrievalService(db, meilisearch_service=service)

    def _search_job_ids(expression: str, *, mode: str = "lexical", filters=None) -> list[str]:
        req = JobSearchRequestSchema(
            scope=JobSearchScopeSchema(
                layers=[
                    JobSearchLayerSchema(
                        client_id="root",
                        text_expression=expression,
                        structured_filters=JobSearchFiltersSchema(**(filters or {})),
                    )
                ]
            ),
            retrieval_mode=mode,
            page=1,
            page_size=20,
            include_facets=True,
        )
        res = retrieval.search(req)
        return [item.job_id for item in res.jobs]

    # 3. Traditional Chinese & Simplified Chinese & company name & English search
    assert _search_job_ids("前端開發")[0] == "ctgoodjobs:9988"
    assert _search_job_ids("數據分析") == ["offertoday:hk/42"]
    sc_hits = _search_job_ids("前端开发")
    assert sc_hits[0] == "offertoday:hk/42"
    assert "ctgoodjobs:9988" in sc_hits  # Charabia TC<->SC cross-script normalization!
    assert set(_search_job_ids("香港創新科技有限公司")) == {
        "ctgoodjobs:9988",
        "offertoday:hk/42",
    }
    assert set(_search_job_ids("Apex Quant")) == {
        "jobsdb:1001",
        "jobsdb:1002",
        "jobsdb:1003",
        "jobsdb:1005",
    }

    # 4. Technical symbol preservation: C++, C#, .NET, Node.js (must NOT match bare C!)
    cpp_hits = _search_job_ids("C++")
    assert "jobsdb:1001" in cpp_hits
    assert "jobsdb:1002" not in cpp_hits  # bare C must NOT match C++!

    csharp_hits = _search_job_ids("C#")
    assert csharp_hits == ["jobsdb:1003"]
    assert "jobsdb:1002" not in csharp_hits

    assert _search_job_ids(".NET") == ["jobsdb:1001"]
    assert _search_job_ids("Node.js") == ["jobsdb:1003"]

    # 5. Short-token typo guard: Go, AI, QA (<= 3 chars must NOT fuzzy-match to/no/at/in/pa!)
    assert _search_job_ids("Go") == ["manual:abc"]
    assert "jobsdb:1004" not in _search_job_ids("Go")
    assert _search_job_ids("AI") == ["jobsdb:1003"]
    assert _search_job_ids("QA") == ["jobsdb:1003"]

    # 6. Quoted exact phrase order: "Staff Backend Engineer" != "Backend Staff Engineer"
    assert _search_job_ids('"Staff Backend Engineer"') == ["manual:abc"]
    assert _search_job_ids('"Backend Staff Engineer"') == ["jobsdb:1004"]

    # 7. Colons & slashes in job_id round-trip 100% losslessly via PG hydration & CSV export
    req_colon = JobSearchRequestSchema(
        scope=JobSearchScopeSchema(
            layers=[JobSearchLayerSchema(client_id="root", text_expression="前端開發")]
        ),
        retrieval_mode="lexical",
        page=1,
        page_size=20,
        include_facets=True,
    )
    export = retrieval.export_csv(req_colon)
    assert isinstance(export.content, str)
    rows = list(csv.DictReader(StringIO(export.content)))
    assert [row["job_id"] for row in rows] == ["ctgoodjobs:9988"]
    assert export.row_count == 1

    # 8. Raw Meilisearch facets across all 5 required facet attributes
    facet_res = service.search_documents(
        "",
        facets=[
            "source_site",
            "governed_skill_codes",
            "company_id",
            "employment_type_codes",
            "source_classification_ids",
        ],
        limit=0,
    )
    dist = facet_res["facetDistribution"]
    assert dist["source_site"] == {
        "ctgoodjobs": 1,
        "jobsdb": 5,
        "manual": 1,
        "offertoday": 1,
    }
    assert dist["governed_skill_codes"]["cpp"] == 2
    assert dist["governed_skill_codes"]["react"] == 1
    assert dist["company_id"][str(companies["hk"].id)] == 2
    assert dist["employment_type_codes"]["full_time"] == 5
    assert dist["source_classification_ids"]["jobsdb:6281"] == 4

    # 9. Disjunctive facets via RetrievalService.facets (filtering source_site=jobsdb keeps sibling source counts)
    facet_req = JobSearchFacetsRequestSchema(
        scope=JobSearchScopeSchema(
            layers=[
                JobSearchLayerSchema(
                    client_id="root",
                    text_expression="",
                    structured_filters=JobSearchFiltersSchema(source_site="jobsdb"),
                )
            ]
        ),
        retrieval_mode="lexical",
    )
    facets = retrieval.facets(facet_req)
    source_counts = {opt.id: opt.count for opt in facets.sources}
    assert source_counts == {
        "jobsdb": 5,
        "ctgoodjobs": 1,
        "offertoday": 1,
        "manual": 1,
    }
    emp_counts = {opt.id: opt.count for opt in facets.employment_types}
    assert emp_counts["full_time"] == 3  # Only jobsdb jobs have 3 full_time

    # 10. Hybrid & Semantic cross-lingual search via userProvided vectors
    # Search English "frontend" -> vector matches Traditional Chinese "資深前端開發工程師" at rank #1!
    hybrid_res = retrieval.search(
        JobSearchRequestSchema(
            scope=JobSearchScopeSchema(
                layers=[JobSearchLayerSchema(client_id="root", text_expression="frontend")]
            ),
            retrieval_mode="hybrid",
            page=1,
            page_size=5,
            include_facets=False,
        )
    )
    assert hybrid_res.result_kind == "ranked"
    assert hybrid_res.jobs[0].job_id == "ctgoodjobs:9988"

    semantic_res = retrieval.search(
        JobSearchRequestSchema(
            scope=JobSearchScopeSchema(
                layers=[
                    JobSearchLayerSchema(client_id="root", text_expression="data analyst")
                ]
            ),
            retrieval_mode="semantic",
            page=1,
            page_size=5,
            include_facets=False,
        )
    )
    assert semantic_res.result_kind == "ranked"
    assert semantic_res.jobs[0].job_id == "offertoday:hk/42"

    # 11. Related Jobs vector similarity via live Meilisearch `similar` endpoint
    cpp_job = jobs["cpp_dotnet"]
    rust_job = jobs["rust_systems"]
    rec_service = JobRecommendationService(db, meilisearch_service=service)
    recs = rec_service.recommend_for_job(cpp_job.id, limit=3)
    assert recs, "Expected Meilisearch vector similarity recommendations"
    assert recs[0]["job_id"] == rust_job.job_id
    assert recs[0]["semantic_score"] > 0.9
    assert recs[0]["skill_overlap_score"] == 1.0  # Both have governed skill 'cpp'
    assert all(item["job_id"] != cpp_job.job_id for item in recs)

    # RelatedJobsService falls back to Meilisearch similarity when no AI snapshot exists,
    # and returns fresh ai_ranked snapshot when persisted.
    related_service = RelatedJobsService(db, meilisearch_service=service)
    sim_payload = related_service.recommend_for_job(cpp_job.id, limit=3)
    assert sim_payload["result_source"] == "similarity"
    assert sim_payload["recommendations"][0]["job_id"] == rust_job.job_id

    go_job = jobs["go_staff"]
    manual_hit, = [
        row for row in rec_service.recommend_for_job(jobs["decoy_fuzzy"].id, limit=8)
        if row["id"] == go_job.id
    ]
    assert manual_hit["origin"] == "manual_entry"
    assert [item["code"] for item in manual_hit["employment_types"]] == ["permanent"]
    related_service.replace_snapshot(
        source_job_id=go_job.id,
        source_evidence_hash="a" * 64,
        model_provenance={"provider": "test", "name": "mock"},
        selections=[{"job_id": str(cpp_job.id), "reason": "Shared distributed backend scale."}],
    )
    db.commit()
    ai_payload = related_service.recommend_for_job(go_job.id, limit=3)
    assert ai_payload["result_source"] == "ai_ranked"
    assert [item["job_id"] for item in ai_payload["recommendations"]] == ["jobsdb:1001"]

    # 12. Soft-delete sync removes document from Meilisearch immediately
    jobs["csharp_node"].is_deleted = True
    db.commit()
    assert service.sync_job_id(db, jobs["csharp_node"].id, wait=True) is False
    assert _search_job_ids("C#") == []

    # 13. Company name update re-syncs all active jobs for that company
    companies["hk"].name = "香港新紀元科技集團"
    db.commit()
    company_sync = service.sync_company_jobs(db, companies["hk"].id, wait=True)
    assert company_sync["indexed"] == 2
    assert set(_search_job_ids("香港新紀元科技集團")) == {
        "ctgoodjobs:9988",
        "offertoday:hk/42",
    }

    # 14. delete_by_db_id removes a document cleanly via filter without deprecation warnings
    service.delete_by_db_id(jobs["bare_c"].id, wait=True)
    assert _search_job_ids("Firmware") == []


def test_alembic_0003_retire_job_embeddings_drops_table_cleanly() -> None:
    engine = create_engine("sqlite:///:memory:")
    metadata = MetaData()
    Table("jobs", metadata, Column("id", Integer, primary_key=True))
    Table(
        "job_embeddings",
        metadata,
        Column("job_id", Integer, primary_key=True),
        Column("document_hash", String(64), nullable=False),
    )
    metadata.create_all(engine)
    assert inspect(engine).has_table("job_embeddings")

    with engine.connect() as connection:
        cfg = build_alembic_config(connection=connection, metadata=metadata)
        command.stamp(cfg, "0002_encrypt_runtime_api_keys")
        command.upgrade(cfg, "0003_retire_job_embeddings")
        connection.commit()

    assert not inspect(engine).has_table("job_embeddings")
    assert inspect(engine).has_table("jobs")

    # Running upgrade again when job_embeddings is already absent is a clean no-op
    with engine.connect() as connection:
        cfg = build_alembic_config(connection=connection, metadata=metadata)
        command.stamp(cfg, "0002_encrypt_runtime_api_keys")
        command.upgrade(cfg, "0003_retire_job_embeddings")
        connection.commit()

    assert not inspect(engine).has_table("job_embeddings")
    engine.dispose()


def test_post_commit_sync_hooks_and_description_projection(monkeypatch) -> None:
    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    tables = [Company.__table__, Job.__table__]
    Base.metadata.create_all(engine, tables=tables)
    db = sessionmaker(bind=engine, expire_on_commit=False)()

    synced_batches: list[list] = []
    synced_companies: list = []

    def _sync_job_ids(_db: Any, ids: Any, wait: bool = False) -> dict[str, int]:
        synced_batches.append(list(ids))
        return {"indexed": len(ids), "deleted": 0}

    def _sync_company_jobs(_db: Any, cid: Any, wait: bool = False) -> dict[str, int]:
        synced_companies.append(cid)
        return {"indexed": 1, "deleted": 0}

    fake_service = SimpleNamespace(
        is_available=lambda: True,
        sync_job_ids=_sync_job_ids,
        sync_company_jobs=_sync_company_jobs,
    )
    monkeypatch.setattr(meili_module, "_is_sqlite_session", lambda _db: False)
    monkeypatch.setattr(meili_module, "get_meilisearch_service", lambda: fake_service)

    try:
        company = Company(
            company_id="sync-hook-co",
            source_site="jobsdb",
            source_company_id="sync-hook-co",
            name="Sync Hook Co",
        )
        db.add(company)
        db.flush()
        job = Job(
            id=cast(Any, uuid4()),
            job_id="jobsdb:sync-hook-1",
            source_site="jobsdb",
            source_job_id="sync-hook-1",
            company_id=company.id,
            title="Platform Engineer",
            description="Build Python platforms",
        )
        db.add(job)
        db.flush()

        # Rolled-back changes must never publish to Meilisearch
        meili_module.schedule_post_commit_job_sync(db, cast(Any, job.id))
        meili_module.schedule_post_commit_company_sync(db, cast(Any, company.id))
        db.rollback()
        assert synced_batches == []
        assert synced_companies == []

        # Committed description change enqueues lifecycle event and flushes Meilisearch sync
        db.add(company)
        db.flush()
        db.add(job)
        db.flush()
        doc = EmbeddingDocumentBuilder().build_for_job(job)
        JobDescriptionProjection(db).sync(job, previous_hash=doc.document_hash)
        db.commit()
        assert synced_batches == []

        JobDescriptionProjection(db).sync(job, previous_hash="0" * 64)
        meili_module.schedule_post_commit_company_sync(db, cast(Any, company.id))
        db.commit()

        assert synced_batches == [[job.id]]
        assert synced_companies == [company.id]
    finally:
        db.close()
        engine.dispose()


@pytest.mark.integration
def test_live_search_bounded_scopes_preserve_ranking_and_export(
    isolated_meili_service, seeded_db, monkeypatch,
):
    db, _, _ = seeded_db
    service = isolated_meili_service
    run_reindex(db=db, service=service, batch_size=8, reset_index=False)
    location = JobSearchScopeSchema(layers=[JobSearchLayerSchema(
        client_id="location", structured_filters=JobSearchFiltersSchema(location="CENTRAL, Hong"),
    )])
    result = service.search_scope(db, location, include_facets=True)
    assert result.total == 3
    assert result.facets is not None

    scope = JobSearchScopeSchema(layers=[
        JobSearchLayerSchema(client_id="lexical", text_expression="Engineer"),
        JobSearchLayerSchema(client_id="ranked", text_expression="systems"),
    ])
    baseline, total = service.collect_scope_hits(db, scope, retrieval_mode="semantic")
    assert total > 2
    monkeypatch.setattr(meili_module, "_SCOPE_BATCH_SIZE", 2)
    hits, count = service.collect_scope_hits(db, scope, retrieval_mode="semantic")
    assert count == total
    assert {hit["db_id"] for hit in hits} == {hit["db_id"] for hit in baseline}
    assert hits[0]["db_id"] == baseline[0]["db_id"]
    pages = [
        service.search_scope(
            db, scope, retrieval_mode="semantic", page=page, page_size=2, include_facets=False
        )
        for page in range(1, (total + 1) // 2 + 1)
    ]
    assert all(page.total == total for page in pages)
    assert [hit["db_id"] for page in pages for hit in page.hits] == [
        hit["db_id"] for hit in hits
    ]

    # More distinct locations than the index budget must use the complete SQL
    # scope rather than returning a partial page or losing a location.
    broad = JobSearchScopeSchema(layers=[JobSearchLayerSchema(
        client_id="broad", structured_filters=JobSearchFiltersSchema(location="Hong Kong"),
    )])
    retrieval = RetrievalService(db, meilisearch_service=service)
    request = JobSearchRequestSchema(scope=broad, include_facets=False, fold_duplicates=False)
    assert retrieval.search(request).total == 5
    assert retrieval.export_csv(request).row_count == 5


@pytest.mark.integration
def test_live_folded_cards_never_reappear_after_the_first_page(isolated_meili_service, seeded_db):
    db, _, _ = seeded_db
    employers = [
        Company(
            company_id=f"{site}:fold", source_site=site, source_company_id="fold",
            name="Cross site sample Ltd",
        ) for site in ("jobsdb", "ctgoodjobs")
    ]
    db.add_all(employers)
    db.flush()
    all_rows = []
    for index in range(11):
        owner = employers[int(index == 1)]
        job = Job(
            job_id=f"{owner.source_site}:fold-{index}", source_site=owner.source_site,
            source_job_id=f"fold-{index}", company_id=owner.id,
            country_code="HK", title="Network Engineer" if index < 2 else f"Account Manager {index}",
            description="Windowcheckexample", posted_date=datetime(2026, 1, 20) - timedelta(days=index),
        )
        all_rows.append(job)
    db.add_all(all_rows)
    db.commit()
    run_reindex(db=db, service=isolated_meili_service, batch_size=8, reset_index=False)
    retrieval = RetrievalService(db, meilisearch_service=isolated_meili_service)
    request = JobSearchRequestSchema(
        scope=JobSearchScopeSchema(layers=[
            JobSearchLayerSchema(client_id="fold", text_expression="Windowcheckexample")
        ]),
        page_size=3, sort_by="posted_date_desc", include_facets=False,
    )
    pages = [retrieval.search(request.model_copy(update={"page": page})) for page in range(1, 5)]
    assert all(page.total == 11 for page in pages)
    primary = [job.job_id for page in pages for job in page.jobs]
    assert primary == [row.job_id for i, row in enumerate(all_rows) if i != 1]
    assert pages[0].jobs[0].alternate_sources[0].job_id == all_rows[1].job_id
    assert [job.job_id for job in retrieval.search(request.model_copy(update={
        "fold_duplicates": False,
    })).jobs] == [job.job_id for job in all_rows[:3]]


@pytest.mark.integration
def test_live_batch_removal_is_bounded_and_keeps_unrelated_documents(
    isolated_meili_service, seeded_db
):
    db, jobs, _ = seeded_db
    service = isolated_meili_service
    run_reindex(db=db, service=service, batch_size=3, reset_index=False)
    before = {hit["db_id"] for hit in service.index.search("")["hits"]}
    target = jobs["csharp_node"].id
    assert str(target) in before
    # More than two full batches. Only the last entry belongs to a live document.
    service._delete_db_ids([uuid4() for _ in range(1024)] + [target], wait=True)
    after = {hit["db_id"] for hit in service.index.search("")["hits"]}
    assert after == before - {str(target)}


@pytest.mark.integration
def test_real_search_index_reuses_only_exact_vectors_and_still_publishes_changes(
    isolated_meili_service, seeded_db, monkeypatch,
):
    from app.utils.run_metrics import capture_totals

    db, jobs, _ = seeded_db
    service = isolated_meili_service
    job = jobs["csharp_node"]
    identity = job.id
    onnx = meili_module.OnnxEmbeddingProvider()
    monkeypatch.setattr(meili_module.settings, "onnx_reuse_indexed_vectors", True)
    monkeypatch.setattr(onnx, "index_profile", lambda: b"offline-onnx-1")
    monkeypatch.setattr(onnx, "embed_texts", MappingVectorProvider().embed_texts)
    service._vector_provider = onnx
    with capture_totals() as first:
        assert service.sync_job_id(db, identity, wait=True)
    assert first.snapshot()["vectors_computed"] == 1
    job.location = "New office"
    db.flush()
    with capture_totals() as unchanged:
        assert service.sync_job_ids(db, [identity], wait=True) == {"indexed": 1, "deleted": 0}
    assert unchanged.snapshot()["vectors_reused"] == 1
    assert "embedding_calls" not in unchanged.snapshot()
    doc = service.index.get_documents({"limit": 1}).results[0]
    assert doc.location == "New office"
    job.description = "New evidence for this position"
    db.flush()
    with capture_totals() as changed:
        assert service.sync_job_id(db, identity, wait=True)
    assert changed.snapshot()["vectors_computed"] == 1
    service.delete_by_db_id(identity, wait=True)
    with capture_totals() as missing:
        assert service.sync_job_id(db, identity, wait=True)
    assert missing.snapshot()["vectors_computed"] == 1
    assert service.index.get_documents({"limit": 1}).total == 1
