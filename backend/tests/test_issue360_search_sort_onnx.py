"""Unit & contract tests for GitHub Issue #360 Slice 2:
- Lean zero-PyTorch ONNX embeddings (onnxruntime + tokenizers + huggingface-hub)
- Classification catalog TTL cache, registry labels cache, and table-names cache
- Deduplicated Meilisearch facet queries & lexical search facet piggybacking
- Search relevance settings (rankingRules, typoTolerance, synonyms, short-token guard)
- End-to-end sort_by (schema, SQL NULLS LAST, Meilisearch, GET/POST search, CSV export)
- Duplicate folding page-fill oversampling
- Packaging & Docker/Compose contracts
"""

from __future__ import annotations

import csv
import sys
import tomllib
from datetime import datetime
from io import StringIO
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any, cast
from uuid import uuid4

import numpy as np
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from pydantic import ValidationError
from sqlalchemy import create_engine, event
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.api import jobs as jobs_api
from app.database import Base, get_db
from app.models.company import Company
from app.models.current_taxonomy import CURRENT_TAXONOMY_TABLES
from app.models.job import Job
from app.models.manual_job import ManualJobEvidence
from app.models.related_jobs_snapshot import (
    JobRelatedJobsSnapshot,
    JobRelatedJobsSnapshotItem,
)
from app.models.source_classification import SourceClassification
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
from app.search import classification_catalog as catalog_module
from app.search import meilisearch_service as meili_module
from app.search.deterministic_order import apply_deterministic_lexical_order
from app.search.embedding_contract import EMBEDDING_DIMENSIONS
from app.search.meilisearch_service import (
    MEILISEARCH_SORTABLE_ATTRIBUTES,
    MEILISEARCH_TYPO_TOLERANCE,
    MeilisearchSyncService,
    OnnxEmbeddingProvider,
    build_index_settings,
)
from app.services.retrieval_service import RetrievalService

REPO_ROOT = Path(__file__).resolve().parents[2]
BACKEND_ROOT = REPO_ROOT / "backend"


@compiles(PG_UUID, "sqlite")
def _compile_uuid_for_sqlite(_type, _compiler, **_kwargs):
    return "CHAR(32)"


def _make_sqlite_session():
    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(
        engine,
        tables=[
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
            SourceClassification.__table__,
            *CURRENT_TAXONOMY_TABLES,
        ],
    )
    session = sessionmaker(bind=engine, expire_on_commit=False)()
    return session, engine


def _scope(text: str = "", **filters) -> JobSearchScopeSchema:
    return JobSearchScopeSchema(
        layers=[
            JobSearchLayerSchema(
                client_id="root",
                text_expression=text,
                structured_filters=JobSearchFiltersSchema(**filters),
            )
        ]
    )


# ---------------------------------------------------------------------------
# 1. Lean Zero-PyTorch OnnxEmbeddingProvider
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("host_cpus,worker_cap,expected", [(8, 4, 4), (4, 2, 2), (1, 2, 1)])
def test_onnx_embedding_provider_pure_ort_pooling_batching_and_fallback(
    monkeypatch, tmp_path, host_cpus, worker_cap, expected,
) -> None:
    """Pure onnxruntime + tokenizers mean-pooling, L2 normalization, batching, and model fallback."""
    from app.config import settings

    monkeypatch.setattr(settings, "onnx_intra_op_threads", worker_cap)
    monkeypatch.setattr("os.cpu_count", lambda: host_cpus)
    dim = EMBEDDING_DIMENSIONS
    model_file = tmp_path / "model.onnx"
    tokenizer_file = tmp_path / "tokenizer.json"
    model_file.write_bytes(b"fake-onnx")
    tokenizer_file.write_text("{}", encoding="utf-8")

    download_attempts: list[tuple[str, str]] = []

    def fake_hf_hub_download(*, repo_id: str, filename: str, **_kwargs) -> str:
        download_attempts.append((repo_id, filename))
        if filename == "tokenizer.json":
            return str(tokenizer_file)
        if filename == "onnx/model.onnx":
            raise FileNotFoundError("not at onnx/model.onnx")
        if filename == "model.onnx":
            return str(model_file)
        raise FileNotFoundError(filename)

    class FakeEncoding:
        def __init__(self, ids: list[int], attention_mask: list[int]) -> None:
            self.ids = ids
            self.attention_mask = attention_mask

    class FakeTokenizer:
        def __init__(self) -> None:
            self.truncation_max_length: int | None = None
            self.padding_enabled = False

        @classmethod
        def from_file(cls, path: str) -> "FakeTokenizer":
            assert path == str(tokenizer_file)
            return cls()

        def token_to_id(self, token: str) -> int | None:
            return 1 if token == "<pad>" else None

        def enable_truncation(self, *, max_length: int) -> None:
            self.truncation_max_length = max_length

        def enable_padding(self, **_kwargs) -> None:
            self.padding_enabled = True

        def encode_batch(self, texts: list[str]) -> list[FakeEncoding]:
            # Sequence length 3: real tokens + padded trailing token (mask=0)
            out: list[FakeEncoding] = []
            for text in texts:
                if not text.strip():
                    out.append(FakeEncoding([0, 2, 1], [1, 1, 0]))
                elif "alpha" in text:
                    out.append(FakeEncoding([10, 20, 1], [1, 1, 0]))
                else:
                    out.append(FakeEncoding([30, 1, 1], [1, 0, 0]))
            return out

    recorded_batches: list[tuple[int, set[str]]] = []

    class FakeSession:
        def __init__(self, path: str, providers: list[str], sess_options) -> None:
            assert path == str(model_file)
            assert providers == ["CPUExecutionProvider"]
            assert sess_options.intra_op_num_threads == expected

        def get_inputs(self):
            return [
                SimpleNamespace(name="input_ids"),
                SimpleNamespace(name="attention_mask"),
                SimpleNamespace(name="token_type_ids"),
            ]

        def run(self, _output_names, feeds: dict[str, np.ndarray]):
            batch = feeds["input_ids"].shape[0]
            seq_len = feeds["input_ids"].shape[1]
            assert feeds["token_type_ids"].shape == (batch, seq_len)
            assert np.all(feeds["token_type_ids"] == 0)
            recorded_batches.append((batch, set(feeds.keys())))

            # Construct deterministic token embeddings where masked PAD positions have huge noise
            # to prove attention-masked mean pooling completely ignores mask=0 positions!
            hidden = np.zeros((batch, seq_len, dim), dtype=np.float32)
            for i in range(batch):
                if feeds["input_ids"][i, 0] == 10:
                    hidden[i, 0, 0] = 3.0
                    hidden[i, 1, 1] = 4.0
                    hidden[i, 2, :] = 9999.0  # masked out (mask=0)
                else:
                    hidden[i, 0, 2] = 5.0
                    hidden[i, 1, :] = 9999.0  # masked out (mask=0)
                    hidden[i, 2, :] = 9999.0  # masked out (mask=0)
            return [hidden]

    fake_ort = ModuleType("onnxruntime")
    fake_ort.SessionOptions = SimpleNamespace  # type: ignore[attr-defined]
    fake_ort.InferenceSession = FakeSession  # type: ignore[attr-defined]
    fake_tokenizers = ModuleType("tokenizers")
    fake_tokenizers.Tokenizer = FakeTokenizer  # type: ignore[attr-defined]
    fake_hf = ModuleType("huggingface_hub")
    fake_hf.hf_hub_download = fake_hf_hub_download  # type: ignore[attr-defined]

    # Ensure sentence_transformers is NEVER imported
    monkeypatch.setitem(sys.modules, "sentence_transformers", None)
    monkeypatch.setitem(sys.modules, "onnxruntime", fake_ort)
    monkeypatch.setitem(sys.modules, "tokenizers", fake_tokenizers)
    monkeypatch.setitem(sys.modules, "huggingface_hub", fake_hf)

    provider = OnnxEmbeddingProvider(model_name="org/test-onnx-model", batch_size=32)

    assert provider.embed_texts([]) == []

    # 70 texts -> micro-batched into 32 + 32 + 6
    texts = ["alpha role" if idx % 2 == 0 else "beta role" for idx in range(70)]
    vectors = provider.embed_texts(texts)
    assert len(vectors) == 70
    assert [size for size, _ in recorded_batches] == [32, 32, 6]
    assert all(
        keys == {"input_ids", "attention_mask", "token_type_ids"}
        for _, keys in recorded_batches
    )
    # Fallback tried onnx/model.onnx then succeeded on model.onnx
    assert ("org/test-onnx-model", "onnx/model.onnx") in download_attempts
    assert ("org/test-onnx-model", "model.onnx") in download_attempts

    # Verify masked mean pooling + exact L2 unit normalization (pad noise 9999 was ignored!)
    v_alpha = np.asarray(vectors[0], dtype=np.float64)
    assert v_alpha.shape == (dim,)
    assert np.isclose(np.linalg.norm(v_alpha), 1.0, atol=1e-5)
    # mean([3,0,...], [0,4,...]) = [1.5, 2.0, 0...] -> L2 normalized = [0.6, 0.8, 0...]
    assert np.isclose(v_alpha[0], 0.6, atol=1e-5)
    assert np.isclose(v_alpha[1], 0.8, atol=1e-5)
    assert np.isclose(v_alpha[2], 0.0, atol=1e-5)

    v_beta = np.asarray(vectors[1], dtype=np.float64)
    assert np.isclose(np.linalg.norm(v_beta), 1.0, atol=1e-5)
    assert np.isclose(v_beta[2], 1.0, atol=1e-5)

    # Empty string and embed_query safety
    v_empty = provider.embed_query("")
    assert len(v_empty) == dim
    assert all(np.isfinite(val) for val in v_empty)


def test_onnx_embedding_provider_omits_token_type_ids_when_not_in_graph(
    monkeypatch, tmp_path
) -> None:
    model_file = tmp_path / "onnx_model.onnx"
    tokenizer_file = tmp_path / "tokenizer.json"
    model_file.write_bytes(b"fake")
    tokenizer_file.write_text("{}", encoding="utf-8")

    seen_feeds: list[set[str]] = []

    class FakeTokenizer:
        @classmethod
        def from_file(cls, _path: str):
            return cls()

        def token_to_id(self, _tok: str):
            return 0

        def enable_truncation(self, **_kwargs):
            pass

        def enable_padding(self, **_kwargs):
            pass

        def encode_batch(self, texts: list[str]):
            return [SimpleNamespace(ids=[5, 6], attention_mask=[1, 1]) for _ in texts]

    class FakeSessionNoTokenType:
        def __init__(self, _path: str, providers: list[str]) -> None:
            assert providers == ["CPUExecutionProvider"]

        def get_inputs(self):
            return [
                SimpleNamespace(name="input_ids"),
                SimpleNamespace(name="attention_mask"),
            ]

        def run(self, _output_names, feeds):
            seen_feeds.append(set(feeds.keys()))
            batch = feeds["input_ids"].shape[0]
            out = np.ones((batch, 2, EMBEDDING_DIMENSIONS), dtype=np.float32)
            return [out]

    fake_ort = ModuleType("onnxruntime")
    fake_ort.InferenceSession = FakeSessionNoTokenType  # type: ignore[attr-defined]
    fake_tok = ModuleType("tokenizers")
    fake_tok.Tokenizer = FakeTokenizer  # type: ignore[attr-defined]
    fake_hf = ModuleType("huggingface_hub")
    fake_hf.hf_hub_download = (  # type: ignore[attr-defined]
        lambda *, repo_id, filename, **_k: str(
            tokenizer_file if filename == "tokenizer.json" else model_file
        )
    )

    monkeypatch.setitem(sys.modules, "onnxruntime", fake_ort)
    monkeypatch.setitem(sys.modules, "tokenizers", fake_tok)
    monkeypatch.setitem(sys.modules, "huggingface_hub", fake_hf)

    vec = OnnxEmbeddingProvider(model_name="org/xlmr").embed_query("hello")
    assert len(vec) == EMBEDDING_DIMENSIONS
    assert seen_feeds == [{"input_ids", "attention_mask"}]


# ---------------------------------------------------------------------------
# 2. Classification Catalog Cache, Registry Labels Cache & Table Names Cache
# ---------------------------------------------------------------------------


def test_classification_catalog_and_registry_caches_eliminate_repeat_sql_and_isolate_engines() -> (
    None
):
    db1, engine1 = _make_sqlite_session()
    db2, engine2 = _make_sqlite_session()
    try:
        catalog_module.invalidate_classification_catalog_cache()
        meili_module.invalidate_table_names_cache()

        co1 = Company(
            company_id="co1", source_site="jobsdb", source_company_id="co1", name="Alpha"
        )
        db1.add(co1)
        db1.flush()
        job1 = Job(
            job_id="jobsdb:1",
            source_site="jobsdb",
            source_job_id="1",
            company_id=co1.id,
            title="Engineer",
        )
        db1.add(job1)
        db1.flush()
        path1 = JobSourceClassificationPath(
            job_id=job1.id,
            source_site="jobsdb",
            source_order=0,
            path_fingerprint="1" * 64,
            is_primary=True,
            primary_basis="source_declared",
            provenance={},
        )
        db1.add(path1)
        db1.flush()
        db1.add(
            JobSourceClassificationPathNode(
                path_id=path1.id,
                source_site="jobsdb",
                source_position=0,
                native_depth=1,
                source_classification_id="jobsdb:6281",
                native_id="6281",
                label="6281",
            )
        )
        db1.add(
            SourceClassification(
                source_site="jobsdb",
                classification_id="jobsdb:6281",
                native_id="6281",
                label="Information & Communication Technology",
                depth=0,
                is_top_level=True,
                is_active=True,
                query_metadata={},
            )
        )
        db1.commit()

        # Engine 2 has NO classifications (must stay completely isolated from engine 1)
        db2.commit()

        statements: list[str] = []

        def record(_conn, _cursor, statement, _parameters, _context, _many):
            statements.append(statement)

        event.listen(engine1, "before_cursor_execute", record)
        try:
            # First call: cold cache -> queries DB
            entries_1 = meili_module.build_source_classification_facet_entries(
                db1, counts={"jobsdb:6281": 5}
            )
            assert len(entries_1) == 1
            assert entries_1[0]["label"] == "Information & Communication Technology"
            assert entries_1[0]["count"] == 5
            first_sql_count = len(statements)
            assert first_sql_count <= 2
            assert sum("JOIN source_classifications" in sql for sql in statements) == 1

            # Second call: warm cache -> ZERO SQL statements executed!
            statements.clear()
            entries_2 = meili_module.build_source_classification_facet_entries(
                db1, counts={"jobsdb:6281": 9}
            )
            assert len(statements) == 0
            assert entries_2[0]["label"] == "Information & Communication Technology"
            assert entries_2[0]["count"] == 9

            # Engine 2 is isolated -> returns empty list, does NOT leak engine 1 rows
            entries_other = meili_module.build_source_classification_facet_entries(db2)
            assert entries_other == []

            # Invalidation forces fresh query
            catalog_module.invalidate_classification_catalog_cache()
            statements.clear()
            entries_3 = meili_module.build_source_classification_facet_entries(
                db1, counts={"jobsdb:6281": 3}
            )
            assert len(statements) == 1
            assert "JOIN source_classifications" in statements[0]
            assert entries_3[0]["count"] == 3

            # Uncommitted flush mutation bypasses cache immediately (test_classification_facet_catalog parity)
            node = (
                db1.query(JobSourceClassificationPathNode)
                .filter_by(source_classification_id="jobsdb:6281")
                .one()
            )
            node.label = "Updated Label"
            db1.flush()
            entries_dirty = meili_module.build_source_classification_facet_entries(db1)
            assert entries_dirty[0]["label"] == "Updated Label"
            db1.rollback()
        finally:
            event.remove(engine1, "before_cursor_execute", record)
    finally:
        db1.close()
        db2.close()
        engine1.dispose()
        engine2.dispose()


def test_table_names_cache_avoids_repeat_schema_inspection(monkeypatch) -> None:
    db, engine = _make_sqlite_session()
    try:
        meili_module.invalidate_table_names_cache()
        inspect_calls = 0
        real_inspect = meili_module.inspect

        def counting_inspect(subject):
            nonlocal inspect_calls
            inspect_calls += 1
            return real_inspect(subject)

        monkeypatch.setattr(meili_module, "inspect", counting_inspect)

        names_1 = meili_module._get_cached_table_names(db)
        names_2 = meili_module._get_cached_table_names(db)
        assert "jobs" in names_1
        assert names_1 == names_2
        assert inspect_calls == 1
    finally:
        db.close()
        engine.dispose()


# ---------------------------------------------------------------------------
# 3. Facet Query Deduplication & Search Scope Facet Piggybacking
# ---------------------------------------------------------------------------


def test_build_facets_for_scope_groups_identical_filters_and_search_scope_piggybacks() -> None:
    db, engine = _make_sqlite_session()
    try:
        service = MeilisearchSyncService(embedding_backend="none")
        multi_calls: list[list[dict]] = []
        search_calls: list[tuple[str, dict]] = []

        def fake_multi_search(queries):
            multi_calls.append(list(queries))
            return {
                "results": [
                    {
                        "facetDistribution": {
                            attr: {} for attr in q.get("facets") or ()
                        }
                    }
                    for q in queries
                ]
            }

        def fake_search(q, params):
            search_calls.append((q, dict(params)))
            dist = {attr: {} for attr in params.get("facets") or ()}
            resp = {"hits": [], "totalHits": 0}
            if params.get("facets"):
                resp["facetDistribution"] = dist
            return resp

        service._client = cast(
            Any,
            SimpleNamespace(
                multi_search=fake_multi_search,
                index=lambda _name: SimpleNamespace(search=fake_search),
            ),
        )

        # Case 1: Unfiltered build_facets_for_scope -> 1 single query with all 6 facets!
        service.build_facets_for_scope(db, _scope())
        assert len(multi_calls) == 1
        assert len(multi_calls[0]) == 1
        assert set(multi_calls[0][0]["facets"]) == {
            "source_site",
            "employment_type_codes",
            "source_classification_ids",
            "country_code",
            "company_industry_codes",
            "employer_kind",
        }

        # Case 2: 1 dimension filtered (source_site="jobsdb") -> 2 queries (1 for source_site, 1 for other 5)
        multi_calls.clear()
        service.build_facets_for_scope(db, _scope(source_site="jobsdb"))
        assert len(multi_calls) == 1
        assert len(multi_calls[0]) == 2
        facet_sets = [set(q["facets"]) for q in multi_calls[0]]
        assert {"source_site"} in facet_sets
        assert {
            "employment_type_codes",
            "source_classification_ids",
            "country_code",
            "company_industry_codes",
            "employer_kind",
        } in facet_sets

        # Case 3: search_scope(include_facets=True) unfiltered lexical -> piggybacks all 6 facets (0 multi_search calls!)
        multi_calls.clear()
        search_calls.clear()
        res_unfiltered = service.search_scope(
            db, _scope("React"), retrieval_mode="lexical", include_facets=True
        )
        assert res_unfiltered.facets is not None
        assert len(search_calls) == 1
        assert set(search_calls[0][1].get("facets") or ()) == {
            "source_site",
            "employment_type_codes",
            "source_classification_ids",
            "country_code",
            "company_industry_codes",
            "employer_kind",
        }
        assert len(multi_calls) == 0

        # Case 4: search_scope(include_facets=True) with source_site="jobsdb" ->
        # piggybacks the 5 matching facets on main search + only 1 disjunctive query in multi_search!
        multi_calls.clear()
        search_calls.clear()
        res_filtered = service.search_scope(
            db,
            _scope("React", source_site="jobsdb"),
            retrieval_mode="lexical",
            include_facets=True,
        )
        assert res_filtered.facets is not None
        assert len(search_calls) == 1
        assert "source_site" not in (search_calls[0][1].get("facets") or ())
        assert len(multi_calls) == 1
        assert len(multi_calls[0]) == 1
        assert multi_calls[0][0]["facets"] == ["source_site"]
    finally:
        db.close()
        engine.dispose()


# ---------------------------------------------------------------------------
# 4. Search Relevance Settings & Short-Token Precision Guard
# ---------------------------------------------------------------------------


def test_meilisearch_relevance_settings_ranking_typo_sortable_and_synonyms() -> None:
    cfg = build_index_settings(embedding_backend="none")

    assert "experience_min_years" in MEILISEARCH_SORTABLE_ATTRIBUTES
    assert "experience_min_years" in cfg["sortableAttributes"]

    assert meili_module.MEILISEARCH_RANKING_RULES == [
        "sort",
        "words",
        "typo",
        "attribute",
        "proximity",
        "exactness",
    ]
    assert cfg["rankingRules"] == meili_module.MEILISEARCH_RANKING_RULES

    assert MEILISEARCH_TYPO_TOLERANCE == {
        "enabled": True,
        "minWordSizeForTypos": {"oneTypo": 5, "twoTypos": 9},
        "disableOnAttributes": ["description"],
    }
    assert cfg["typoTolerance"] == MEILISEARCH_TYPO_TOLERANCE

    synonyms = cfg["synonyms"]
    assert isinstance(synonyms, dict)
    assert "kubernetes" in synonyms["k8s"]
    assert "k8s" in synonyms["kubernetes"]
    assert "golang" in synonyms["go"]
    assert "go" in synonyms["golang"]
    assert "javascript" in synonyms["js"]
    assert "typescript" in synonyms["ts"]
    assert "postgresql" in synonyms["postgres"]
    assert "machine learning" in synonyms["ml"]
    assert "large language model" in synonyms["llm"]
    assert "generative ai" in synonyms["genai"]
    assert "數據分析" in synonyms["数据分析"]
    assert "数据分析" in synonyms["數據分析"]
    assert "軟件工程師" in synonyms["软件工程师"]
    assert "frontend" in synonyms["前端"]
    assert "backend" in synonyms["后端"]
    assert "後端" in synonyms["后端"]
    # Meilisearch caps synonym phrases at 3 words
    for key, vals in synonyms.items():
        assert len(key.split()) <= 3
        for val in vals:
            assert len(val.split()) <= 3


def test_prepare_meilisearch_query_text_short_token_precision_guard() -> None:
    prep = meili_module._prepare_meilisearch_query_text

    # Bare 2-char ASCII acronyms are wrapped in quotes to stop prefix explosion
    for token in ("go", "Go", "ai", "AI", "ba", "pm", "qa", "ui", "ux", "ml", "bi"):
        assert prep(token) == f'"{token}"'

    # Already-quoted, multi-word, boolean, symbols, 3+ chars, CJK stay untouched
    assert prep('"go"') == '"go"'
    assert prep("go engineer") == "go engineer"
    assert prep("go OR rust") == "go OR rust"
    assert prep("React") == "React"
    assert prep("C#") == "C#"
    assert prep("C++") == "C++"
    assert prep("前端") == "前端"
    assert prep("數據分析") == "數據分析"
    assert prep("") == ""
    assert prep("   ") == ""


# ---------------------------------------------------------------------------
# 5. End-to-End sort_by (Schema, SQL NULLS LAST, Meilisearch, HTTP API, Export)
# ---------------------------------------------------------------------------


def test_sort_by_schema_validation_and_blank_normalization() -> None:
    req_default = JobSearchRequestSchema(scope=_scope())
    assert req_default.sort_by == "relevance"

    req_blank = JobSearchRequestSchema(scope=_scope(), sort_by="")
    assert req_blank.sort_by == "relevance"

    req_upper = JobSearchRequestSchema(scope=_scope(), sort_by="SALARY_DESC")
    assert req_upper.sort_by == "salary_desc"

    for allowed in (
        "relevance",
        "posted_date_desc",
        "posted_date_asc",
        "salary_desc",
        "salary_asc",
        "created_at_desc",
        "experience_asc",
        "experience_desc",
    ):
        assert JobSearchRequestSchema(scope=_scope(), sort_by=allowed).sort_by == allowed

    with pytest.raises(ValidationError):
        JobSearchRequestSchema(scope=_scope(), sort_by="random_order")


def test_resolve_meilisearch_sort_and_forwarding_in_search_and_collect() -> None:
    resolve = meili_module._resolve_meilisearch_sort

    # relevance + keyword -> None (pure relevance ranking)
    assert resolve("relevance", effective_mode="lexical", query_text="Python") is None
    assert resolve("relevance", effective_mode="hybrid", query_text="Python") is None
    # relevance + empty lexical query -> newest first
    assert resolve("relevance", effective_mode="lexical", query_text="") == [
        "posted_date_ts:desc",
        "created_at_ts:desc",
    ]
    # explicit sorts always produce Meilisearch sort arrays (even with keyword or hybrid)
    assert resolve("posted_date_desc", effective_mode="lexical", query_text="Python") == [
        "posted_date_ts:desc",
        "created_at_ts:desc",
    ]
    assert resolve("posted_date_asc", effective_mode="lexical", query_text="Python") == [
        "posted_date_ts:asc",
        "created_at_ts:asc",
    ]
    salary_desc_sort = resolve("salary_desc", effective_mode="hybrid", query_text="Python")
    assert salary_desc_sort is not None
    assert salary_desc_sort[0] == "normalized_monthly_salary_max:desc"
    salary_asc_sort = resolve("salary_asc", effective_mode="lexical", query_text="Python")
    assert salary_asc_sort is not None
    assert salary_asc_sort[0] == "normalized_monthly_salary_min:asc"
    created_desc_sort = resolve("created_at_desc", effective_mode="lexical", query_text="Python")
    assert created_desc_sort is not None
    assert created_desc_sort[0] == "created_at_ts:desc"
    assert resolve("experience_asc", effective_mode="lexical", query_text="Python") == [
        "experience_min_years:asc",
        "posted_date_ts:desc",
    ]
    assert resolve("experience_desc", effective_mode="lexical", query_text="Python") == [
        "experience_min_years:desc",
        "posted_date_ts:desc",
    ]

    # Verify search_scope (lexical + ranked) and collect_scope_hits pass sort through
    db, engine = _make_sqlite_session()
    try:
        recorded_params: list[dict] = []

        def fake_search(_q, params):
            recorded_params.append(dict(params))
            return {
                "hits": [{"id": "j1", "db_id": "1", "job_id": "jobsdb:1"}],
                "totalHits": 1,
            }

        service = MeilisearchSyncService(
            embedding_backend="gemini", gemini_api_key="AIzaLiveKeyForTest123"
        )
        service._client = cast(
            Any,
            SimpleNamespace(
                index=lambda _name: SimpleNamespace(search=fake_search)
            ),
        )

        service.search_scope(
            db,
            _scope("Python"),
            retrieval_mode="lexical",
            include_facets=False,
            sort_by="salary_desc",
        )
        assert recorded_params[-1]["sort"][0] == "normalized_monthly_salary_max:desc"

        service.search_scope(
            db,
            _scope("Python"),
            retrieval_mode="hybrid",
            include_facets=False,
            sort_by="experience_asc",
        )
        assert recorded_params[-1]["sort"] == [
            "experience_min_years:asc",
            "posted_date_ts:desc",
        ]

        service.collect_scope_hits(
            db,
            _scope("Python"),
            retrieval_mode="lexical",
            max_rows=50,
            sort_by="posted_date_asc",
        )
        assert recorded_params[-1]["sort"] == ["posted_date_ts:asc", "created_at_ts:asc"]
    finally:
        db.close()
        engine.dispose()


def test_sql_deterministic_order_and_http_endpoints_support_all_sort_by_with_nulls_last() -> (
    None
):
    db, engine = _make_sqlite_session()
    try:
        company = Company(
            company_id="sort-co",
            source_site="jobsdb",
            source_company_id="sort-co",
            name="Sort Corp",
        )
        db.add(company)
        db.flush()

        jobs_data = [
            # High salary, oldest posted, mid created, 5 yrs exp
            Job(
                job_id="jobsdb:high",
                source_site="jobsdb",
                source_job_id="high",
                company_id=company.id,
                title="Staff Engineer",
                salary_min=80000,
                salary_max=100000,
                normalized_monthly_salary_min=80000,
                normalized_monthly_salary_max=100000,
                effective_salary_currency="HKD",
                posted_date=datetime(2026, 10, 1),
                created_at=datetime(2026, 11, 2),
                experience_min_years=5,
            ),
            # Low salary, newest posted, oldest created, 1 yr exp
            Job(
                job_id="jobsdb:low",
                source_site="jobsdb",
                source_job_id="low",
                company_id=company.id,
                title="Junior Engineer",
                salary_min=20000,
                salary_max=30000,
                normalized_monthly_salary_min=20000,
                normalized_monthly_salary_max=30000,
                effective_salary_currency="HKD",
                posted_date=datetime(2026, 12, 1),
                created_at=datetime(2026, 11, 1),
                experience_min_years=1,
            ),
            # NULL salary, NULL posted_date, newest created, NULL experience
            Job(
                job_id="jobsdb:nulls",
                source_site="jobsdb",
                source_job_id="nulls",
                company_id=company.id,
                title="Mystery Engineer",
                salary_min=None,
                salary_max=None,
                normalized_monthly_salary_min=None,
                normalized_monthly_salary_max=None,
                posted_date=None,
                created_at=datetime(2026, 12, 5),
                experience_min_years=None,
            ),
        ]
        db.add_all(jobs_data)
        db.commit()

        def _order(sort_by: str) -> list[str]:
            q = db.query(Job).filter(Job.is_deleted.is_(False))
            return [j.job_id for j in apply_deterministic_lexical_order(q, sort_by=sort_by).all()]

        # NULLS LAST across BOTH desc and asc for salary, posted_date, experience!
        assert _order("salary_desc") == ["jobsdb:high", "jobsdb:low", "jobsdb:nulls"]
        assert _order("salary_asc") == ["jobsdb:low", "jobsdb:high", "jobsdb:nulls"]
        assert _order("posted_date_desc") == ["jobsdb:low", "jobsdb:high", "jobsdb:nulls"]
        assert _order("posted_date_asc") == ["jobsdb:high", "jobsdb:low", "jobsdb:nulls"]
        assert _order("created_at_desc") == ["jobsdb:nulls", "jobsdb:high", "jobsdb:low"]
        assert _order("experience_asc") == ["jobsdb:low", "jobsdb:high", "jobsdb:nulls"]
        assert _order("experience_desc") == ["jobsdb:high", "jobsdb:low", "jobsdb:nulls"]

        # Verify GET /api/jobs/search, POST /api/jobs/search, and POST /api/jobs/search/export
        app = FastAPI()
        app.include_router(jobs_api.router, prefix="/api")
        app.dependency_overrides[get_db] = lambda: db
        with TestClient(app) as client:
            r_get = client.get("/api/jobs/search", params={"sort_by": "salary_desc"})
            assert r_get.status_code == 200, r_get.text
            assert [j["job_id"] for j in r_get.json()["jobs"]] == [
                "jobsdb:high",
                "jobsdb:low",
                "jobsdb:nulls",
            ]

            r_post = client.post(
                "/api/jobs/search",
                json={
                    "scope": {"layers": [{"client_id": "root", "text_expression": ""}]},
                    "sort_by": "experience_asc",
                    "include_facets": False,
                },
            )
            assert r_post.status_code == 200, r_post.text
            assert [j["job_id"] for j in r_post.json()["jobs"]] == [
                "jobsdb:low",
                "jobsdb:high",
                "jobsdb:nulls",
            ]

            r_export = client.post(
                "/api/jobs/search/export",
                json={
                    "scope": {"layers": [{"client_id": "root", "text_expression": ""}]},
                    "sort_by": "salary_asc",
                },
            )
            assert r_export.status_code == 200, r_export.text
            rows = list(csv.DictReader(StringIO(r_export.text)))
            assert [row["job_id"] for row in rows] == [
                "jobsdb:low",
                "jobsdb:high",
                "jobsdb:nulls",
            ]
    finally:
        db.close()
        engine.dispose()


# ---------------------------------------------------------------------------
# 6. Duplicate Folding Page-Fill Buffer
# ---------------------------------------------------------------------------


def test_duplicate_folding_page_fill_buffer_returns_full_page_after_folding(
    monkeypatch,
) -> None:
    db, engine = _make_sqlite_session()
    try:
        comp_a = Company(
            company_id="dup-a", source_site="jobsdb", source_company_id="dup-a", name="Acme"
        )
        comp_b = Company(
            company_id="dup-b",
            source_site="ctgoodjobs",
            source_company_id="dup-b",
            name="Acme",
        )
        db.add_all([comp_a, comp_b])
        db.flush()

        # 4 jobs: job_1 & job_2 are cross-source duplicates; job_3 & job_4 are distinct
        jobs = [
            Job(
                id=cast(Any, uuid4()),
                job_id="jobsdb:1",
                source_site="jobsdb",
                source_job_id="1",
                company_id=comp_a.id,
                title="Senior Python Engineer",
            ),
            Job(
                id=cast(Any, uuid4()),
                job_id="ctgoodjobs:1",
                source_site="ctgoodjobs",
                source_job_id="1",
                company_id=comp_b.id,
                title="Senior Python Engineer",
            ),
            Job(
                id=cast(Any, uuid4()),
                job_id="jobsdb:2",
                source_site="jobsdb",
                source_job_id="2",
                company_id=comp_a.id,
                title="Data Platform Architect",
            ),
            Job(
                id=cast(Any, uuid4()),
                job_id="jobsdb:3",
                source_site="jobsdb",
                source_job_id="3",
                company_id=comp_a.id,
                title="Site Reliability Engineer",
            ),
        ]
        db.add_all(jobs)
        db.commit()

        all_hits = [
            {
                "id": (j.job_id or "").replace(":", "__"),
                "db_id": str(j.id),
                "job_id": j.job_id,
            }
            for j in jobs
        ]
        recorded_hits_per_page: list[int] = []

        service = MeilisearchSyncService(embedding_backend="none")

        def fake_search(_q, params):
            hpp = int(params.get("hitsPerPage", 20))
            recorded_hits_per_page.append(hpp)
            offset = (int(params.get("page", 1)) - 1) * hpp
            return {"hits": all_hits[offset:offset + hpp], "totalHits": len(all_hits)}

        service._client = cast(
            Any,
            SimpleNamespace(
                index=lambda _name: SimpleNamespace(search=fake_search)
            ),
        )

        # Force deterministic folding of jobsdb:1 + ctgoodjobs:1
        from app.services import canonical_employer_service

        def fake_fold(candidates):
            out = []
            primary = None
            for item in candidates:
                if item["job_id"] == "jobsdb:1":
                    primary = dict(item, alternate_sources=[])
                    out.append(primary)
                elif item["job_id"] == "ctgoodjobs:1" and primary is not None:
                    primary["alternate_sources"].append(
                        {
                            "job_id": item["job_id"],
                            "source_site": item["source_site"],
                            "original_job_url": item["original_job_url"],
                        }
                    )
                else:
                    out.append(dict(item, alternate_sources=[]))
            return out

        monkeypatch.setattr(
            canonical_employer_service,
            "fold_suspected_cross_source_duplicates",
            fake_fold,
        )

        req = JobSearchRequestSchema(
            scope=_scope(),
            page=1,
            page_size=3,
            include_facets=False,
            fold_duplicates=True,
        )
        res = RetrievalService(db, meilisearch_service=service).search(req)

        # Oversampled beyond page_size=3 so page 1 fills all 3 deduplicated cards!
        assert recorded_hits_per_page[0] > 3
        assert len(res.jobs) == 3
        assert [j.job_id for j in res.jobs] == ["jobsdb:1", "jobsdb:2", "jobsdb:3"]
        assert len(res.jobs[0].alternate_sources) == 1
        assert res.total == 4
        # The last raw hit already filled page 1. A direct page 2 request
        # cannot show it a second time.
        next_page = RetrievalService(db, meilisearch_service=service).search(
            req.model_copy(update={"page": 2})
        )
        assert next_page.jobs == []

        extra = [
            Job(
                id=cast(Any, uuid4()), job_id=f"jobsdb:{i}", source_site="jobsdb",
                source_job_id=str(i), company_id=comp_a.id, title=f"Distinct role {i}",
            )
            for i in range(4, 11)
        ]
        db.add_all(extra)
        db.commit()
        all_hits.extend({"db_id": str(job.id), "job_id": job.job_id} for job in extra)
        pages = [
            RetrievalService(db, meilisearch_service=service).search(
                req.model_copy(update={"page": number})
            )
            for number in range(1, 5)
        ]
        assert [len(page.jobs) for page in pages] == [3, 2, 3, 2]
        assert [j.job_id for page in pages for j in page.jobs] == [f"jobsdb:{i}" for i in range(1, 11)]
        assert all(page.total == 11 and page.total_pages == 4 for page in pages)
        assert max(recorded_hits_per_page) <= 2 * req.page_size
    finally:
        db.close()
        engine.dispose()


# ---------------------------------------------------------------------------
# 7. Lean ONNX Packaging & Docker / Compose / .env.example Contracts
# ---------------------------------------------------------------------------


def test_lean_onnx_packaging_and_docker_compose_contracts() -> None:
    pyproject = tomllib.loads((BACKEND_ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    onnx_deps = pyproject["dependency-groups"]["onnx"]
    onnx_names = {dep.split(">=")[0].split("==")[0].split("<")[0].strip().lower() for dep in onnx_deps}
    assert {"onnxruntime", "tokenizers", "huggingface-hub", "numpy"}.issubset(onnx_names)
    assert "sentence-transformers" not in onnx_names
    assert "torch" not in onnx_names

    for name in ("Dockerfile.dev", "Dockerfile.worker", "Dockerfile.crawler"):
        df_text = (BACKEND_ROOT / name).read_text(encoding="utf-8")
        assert "--group onnx" in df_text, f"{name} must install --group onnx"

    compose_text = (REPO_ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    compose_dev_text = (REPO_ROOT / "docker-compose.dev.yml").read_text(encoding="utf-8")
    env_example = (REPO_ROOT / ".env.example").read_text(encoding="utf-8")

    assert "HF_HOME: /cache/huggingface" in compose_text
    assert "EMBEDDING_BACKEND: ${EMBEDDING_BACKEND:-onnx}" in compose_text
    assert "MEILISEARCH_EMBEDDING_BACKEND" in compose_text
    assert "UVICORN_WORKERS: ${UVICORN_WORKERS:-2}" in compose_text
    assert "hf_cache:" in compose_text
    assert compose_text.count("hf_cache:/cache/huggingface") >= 3

    assert "UVICORN_WORKERS" in compose_dev_text
    assert "EMBEDDING_BACKEND=onnx" in env_example


# ---------------------------------------------------------------------------
# 8. Live Meilisearch v1.13 End-to-End Relevance, Synonyms, Short-Token & Sort
# ---------------------------------------------------------------------------


@pytest.mark.integration
def test_live_meilisearch_relevance_typo_guard_synonyms_short_tokens_and_sorting() -> None:
    import os

    meili_url = os.getenv("MEILISEARCH_URL", "http://127.0.0.1:7700")
    meili_key = os.getenv("MEILISEARCH_MASTER_KEY", "dev_meili_master_key_change_me")
    index_name = f"jobs_issue360_{uuid4().hex[:10]}"
    service = MeilisearchSyncService(
        url=meili_url,
        api_key=meili_key,
        index_name=index_name,
        embedding_backend="none",
    )
    if not service.is_available(force_check=True):
        pytest.skip(f"Live Meilisearch is not reachable at {meili_url}")

    db, engine = _make_sqlite_session()
    try:
        service.ensure_index_settings(wait=True)
        remote = service.index.get_settings()
        assert remote["rankingRules"] == meili_module.MEILISEARCH_RANKING_RULES
        assert remote["typoTolerance"]["disableOnAttributes"] == ["description"]
        assert "experience_min_years" in remote["sortableAttributes"]

        co = Company(
            company_id="live-co",
            source_site="jobsdb",
            source_company_id="live-co",
            name="Harbour FinTech",
        )
        db.add(co)
        db.flush()

        jobs_list = [
            # Exact React title + highest salary + 5 yrs exp
            Job(
                job_id="jobsdb:react-title",
                source_site="jobsdb",
                source_job_id="react-title",
                company_id=co.id,
                title="Senior React Engineer",
                description="Build modern web applications.",
                salary_min=70000,
                salary_max=90000,
                normalized_monthly_salary_min=70000,
                normalized_monthly_salary_max=90000,
                effective_salary_currency="HKD",
                posted_date=datetime(2026, 11, 1),
                experience_min_years=5,
            ),
            # Description decoy with "reach", "ready", "exact" (must NOT match "React"!)
            Job(
                job_id="jobsdb:reach-decoy",
                source_site="jobsdb",
                source_job_id="reach-decoy",
                company_id=co.id,
                title="Operations Coordinator",
                description="Help clients reach goals with ready exact reports and good governance in banking.",
                salary_min=25000,
                salary_max=30000,
                normalized_monthly_salary_min=25000,
                normalized_monthly_salary_max=30000,
                effective_salary_currency="HKD",
                posted_date=datetime(2026, 12, 5),
                experience_min_years=1,
            ),
            # Title vs description attribute priority + Kubernetes synonym + 2 yrs exp
            Job(
                job_id="jobsdb:k8s-title",
                source_site="jobsdb",
                source_job_id="k8s-title",
                company_id=co.id,
                title="Kubernetes Platform Engineer",
                description="Operate cloud clusters and React dashboards.",
                salary_min=50000,
                salary_max=60000,
                normalized_monthly_salary_min=50000,
                normalized_monthly_salary_max=60000,
                effective_salary_currency="HKD",
                posted_date=datetime(2026, 12, 1),
                experience_min_years=2,
            ),
            # True Go + BA job + NULL salary + NULL experience
            Job(
                job_id="jobsdb:go-ba",
                source_site="jobsdb",
                source_job_id="go-ba",
                company_id=co.id,
                title="Go Backend & BA Specialist",
                description="Write Go services and data analyst dashboards.",
                salary_min=None,
                salary_max=None,
                normalized_monthly_salary_min=None,
                normalized_monthly_salary_max=None,
                posted_date=datetime(2026, 11, 15),
                experience_min_years=None,
            ),
        ]
        db.add_all(jobs_list)
        db.commit()

        service.reindex_all(db, batch_size=10, reset_index=True, wait=True)
        retrieval = RetrievalService(db, meilisearch_service=service)

        def _ids(q: str, *, sort_by: str = "relevance") -> list[str]:
            res = retrieval.search(
                JobSearchRequestSchema(
                    scope=_scope(q),
                    sort_by=sort_by,
                    include_facets=True,
                    fold_duplicates=False,
                )
            )
            return [j.job_id for j in res.jobs]

        # 1. Typo disabled on description: "React" does NOT match "reach/ready/exact"!
        #    AND attribute-before-proximity puts title match ABOVE description match!
        react_ids = _ids("React")
        assert react_ids == ["jobsdb:react-title", "jobsdb:k8s-title"]
        assert "jobsdb:reach-decoy" not in react_ids

        # 2. Synonym expansion: k8s -> Kubernetes, 数据分析 -> data analyst
        assert _ids("k8s") == ["jobsdb:k8s-title"]
        assert _ids("数据分析") == ["jobsdb:go-ba"]

        # 3. Short-token precision guard: "go" does NOT match "good/governance", "ba" does NOT match "banking"!
        assert _ids("go") == ["jobsdb:go-ba"]
        assert _ids("ba") == ["jobsdb:go-ba"]

        # 4. Explicit sort_by WITH keyword query (sort rule at pos 1 strictly sorts!) + NULLs last!
        assert _ids("React", sort_by="salary_asc") == [
            "jobsdb:k8s-title",
            "jobsdb:react-title",
        ]
        assert _ids("React", sort_by="salary_desc") == [
            "jobsdb:react-title",
            "jobsdb:k8s-title",
        ]
        assert _ids("", sort_by="experience_asc") == [
            "jobsdb:reach-decoy",
            "jobsdb:k8s-title",
            "jobsdb:react-title",
            "jobsdb:go-ba",
        ]
        assert _ids("", sort_by="experience_desc") == [
            "jobsdb:react-title",
            "jobsdb:k8s-title",
            "jobsdb:reach-decoy",
            "jobsdb:go-ba",
        ]
    finally:
        service.delete_index(wait=True)
        db.close()
        engine.dispose()


def test_reindex_all_reset_clears_docs_before_enabling_embedders_and_defers_on_upgrade() -> (
    None
):
    db, engine = _make_sqlite_session()
    try:
        events: list[str] = []
        fail_first_embedder_update = {"active": False}

        class _FakeIndex:
            def delete_all_documents(self):
                events.append("delete_all_documents")
                return {"taskUid": 1}

            def update_settings(self, settings_payload):
                has_embedders = "embedders" in settings_payload
                events.append(f"update_settings:embedders={has_embedders}")
                if fail_first_embedder_update["active"] and has_embedders:
                    fail_first_embedder_update["active"] = False
                    return {"taskUid": 99}
                return {"taskUid": 2}

            def add_documents(self, docs, primary_key="id"):
                events.append(f"add_documents:{len(docs)}")
                return {"taskUid": 3}

            def get_stats(self):
                return {"numberOfDocuments": 0}

        class _FakeClient:
            def get_index(self, name):
                events.append(f"get_index:{name}")
                return {"uid": name}

            def index(self, name):
                return _FakeIndex()

            def wait_for_task(self, task_uid, timeout_in_ms=30000):
                if task_uid == 99:
                    return SimpleNamespace(
                        status="failed",
                        error={"code": "vector_embedding_error", "message": "missing vectors"},
                    )
                return SimpleNamespace(status="succeeded", error=None)

        service = MeilisearchSyncService(
            url="http://127.0.0.1:7700",
            api_key="test-key",
            index_name="jobs_test",
            embedding_backend="none",
        )
        service._client = cast(Any, _FakeClient())
        cast(Any, service)._index = _FakeIndex()

        # 1. reset_index=True MUST clear documents BEFORE calling update_settings
        service.reindex_all(db, batch_size=10, reset_index=True, wait=True)
        assert events.index("delete_all_documents") < events.index(
            "update_settings:embedders=True"
        )

        # 2. reset_index=False with vector_embedding_error defers embedders until after indexing
        events.clear()
        fail_first_embedder_update["active"] = True
        service.reindex_all(db, batch_size=10, reset_index=False, wait=True)
        assert events == [
            "get_index:jobs_test",
            "update_settings:embedders=True",
            "get_index:jobs_test",
            "update_settings:embedders=False",
            "get_index:jobs_test",
            "update_settings:embedders=True",
        ]
    finally:
        db.close()
        engine.dispose()


def test_sorted_hybrid_uses_threshold_and_sorted_semantic_sorts_topk_pool_nulls_last() -> (
    None
):
    db, engine = _make_sqlite_session()
    try:
        calls: list[dict] = []
        service = MeilisearchSyncService(
            url="http://127.0.0.1:7700",
            api_key="test-key",
            index_name="jobs_test",
            embedding_backend="none",
        )

        def fake_search_documents(query, **kwargs):
            calls.append({"query": query, **kwargs})
            mode = kwargs.get("retrieval_mode")
            if mode == "hybrid":
                return {
                    "hits": [{"id": "h1", "db_id": "1", "job_id": "jobsdb:1"}],
                    "totalHits": 1,
                }
            return {
                "hits": [
                    {"id": "s-null", "db_id": "1", "job_id": "j:1", "experience_min_years": None},
                    {"id": "s-5", "db_id": "2", "job_id": "j:2", "experience_min_years": 5},
                    {"id": "s-1", "db_id": "3", "job_id": "j:3", "experience_min_years": 1},
                ],
                "estimatedTotalHits": 3,
            }

        cast(Any, service).search_documents = fake_search_documents

        # 1. Sorted hybrid passes semantic_ratio=0.35 + ranking_score_threshold=0.72
        res_hybrid = service.search_scope(
            db,
            _scope("Engineer"),
            retrieval_mode="hybrid",
            sort_by="posted_date_desc",
            include_facets=False,
            query_vector=[0.1] * EMBEDDING_DIMENSIONS,
        )
        assert [h["id"] for h in res_hybrid.hits] == ["h1"]
        assert calls[0]["retrieval_mode"] == "hybrid"
        assert calls[0]["semantic_ratio"] == meili_module._SORTED_HYBRID_SEMANTIC_RATIO
        assert (
            calls[0]["ranking_score_threshold"]
            == meili_module._SORTED_HYBRID_SCORE_THRESHOLD
        )

        # 2. Sorted semantic fetches unsorted top-K pool and sorts NULLS LAST in Python
        calls.clear()
        res_sem = service.search_scope(
            db,
            _scope("后端架构"),
            retrieval_mode="semantic",
            sort_by="experience_asc",
            include_facets=False,
            query_vector=[0.1] * EMBEDDING_DIMENSIONS,
        )
        assert calls[0]["retrieval_mode"] == "semantic"
        assert calls[0]["sort"] is None
        assert "experience_min_years" in calls[0]["attributes_to_retrieve"]
        assert [h["id"] for h in res_sem.hits] == ["s-1", "s-5", "s-null"]
    finally:
        db.close()
        engine.dispose()


def test_onnx_embedding_provider_prefers_local_cache_before_network(
    monkeypatch, tmp_path
) -> None:
    model_file = tmp_path / "model_cached.onnx"
    tokenizer_file = tmp_path / "tokenizer.json"
    model_file.write_bytes(b"fake")
    tokenizer_file.write_text("{}", encoding="utf-8")

    attempts: list[tuple[str, bool]] = []

    def fake_hf_hub_download(*, repo_id: str, filename: str, local_files_only: bool = False):
        del repo_id
        attempts.append((filename, local_files_only))
        if not local_files_only:
            raise AssertionError("Should not touch network when assets are cached locally")
        if filename == "tokenizer.json":
            return str(tokenizer_file)
        if filename == "onnx/model.onnx":
            return str(model_file)
        raise FileNotFoundError(filename)

    class FakeTokenizer:
        @classmethod
        def from_file(cls, _path: str):
            return cls()

        def token_to_id(self, _tok: str):
            return 0

        def enable_truncation(self, **_kwargs):
            pass

        def enable_padding(self, **_kwargs):
            pass

        def encode_batch(self, texts: list[str]):
            return [SimpleNamespace(ids=[1, 2], attention_mask=[1, 1]) for _ in texts]

    class FakeSession:
        def __init__(self, _path: str, providers: list[str]) -> None:
            assert providers == ["CPUExecutionProvider"]

        def get_inputs(self):
            return [SimpleNamespace(name="input_ids"), SimpleNamespace(name="attention_mask")]

        def run(self, _output_names, feeds):
            batch = feeds["input_ids"].shape[0]
            return [np.ones((batch, 2, EMBEDDING_DIMENSIONS), dtype=np.float32)]

    fake_ort = ModuleType("onnxruntime")
    fake_ort.InferenceSession = FakeSession  # type: ignore[attr-defined]
    fake_tok = ModuleType("tokenizers")
    fake_tok.Tokenizer = FakeTokenizer  # type: ignore[attr-defined]
    fake_hf = ModuleType("huggingface_hub")
    fake_hf.hf_hub_download = fake_hf_hub_download  # type: ignore[attr-defined]

    monkeypatch.setitem(sys.modules, "onnxruntime", fake_ort)
    monkeypatch.setitem(sys.modules, "tokenizers", fake_tok)
    monkeypatch.setitem(sys.modules, "huggingface_hub", fake_hf)

    provider = OnnxEmbeddingProvider(model_name="org/cached-model")
    provider.warm_up()
    vec = provider.embed_query("python")

    assert len(vec) == EMBEDDING_DIMENSIONS
    assert attempts
    assert all(local_only is True for _name, local_only in attempts)


def test_onnx_embedding_provider_falls_back_to_network_when_not_cached(
    monkeypatch, tmp_path
) -> None:
    model_file = tmp_path / "model_remote.onnx"
    tokenizer_file = tmp_path / "tokenizer.json"
    model_file.write_bytes(b"fake")
    tokenizer_file.write_text("{}", encoding="utf-8")

    attempts: list[tuple[str, bool]] = []

    def fake_hf_hub_download(*, repo_id: str, filename: str, local_files_only: bool = False):
        del repo_id
        attempts.append((filename, local_files_only))
        if local_files_only:
            raise FileNotFoundError("not cached")
        if filename == "tokenizer.json":
            return str(tokenizer_file)
        if filename == "onnx/model.onnx":
            return str(model_file)
        raise FileNotFoundError(filename)

    class FakeTokenizer:
        @classmethod
        def from_file(cls, _path: str):
            return cls()

        def token_to_id(self, _tok: str):
            return 0

        def enable_truncation(self, **_kwargs):
            pass

        def enable_padding(self, **_kwargs):
            pass

        def encode_batch(self, texts: list[str]):
            return [SimpleNamespace(ids=[1, 2], attention_mask=[1, 1]) for _ in texts]

    class FakeSession:
        def __init__(self, _path: str, **_kwargs) -> None:
            pass

        def get_inputs(self):
            return [SimpleNamespace(name="input_ids"), SimpleNamespace(name="attention_mask")]

        def run(self, _output_names, feeds):
            batch = feeds["input_ids"].shape[0]
            return [np.ones((batch, 2, EMBEDDING_DIMENSIONS), dtype=np.float32)]

    fake_ort = ModuleType("onnxruntime")
    fake_ort.InferenceSession = FakeSession  # type: ignore[attr-defined]
    fake_tok = ModuleType("tokenizers")
    fake_tok.Tokenizer = FakeTokenizer  # type: ignore[attr-defined]
    fake_hf = ModuleType("huggingface_hub")
    fake_hf.hf_hub_download = fake_hf_hub_download  # type: ignore[attr-defined]

    monkeypatch.setitem(sys.modules, "onnxruntime", fake_ort)
    monkeypatch.setitem(sys.modules, "tokenizers", fake_tok)
    monkeypatch.setitem(sys.modules, "huggingface_hub", fake_hf)
    monkeypatch.delenv("HF_HUB_OFFLINE", raising=False)

    provider = OnnxEmbeddingProvider(model_name="org/uncached-model")
    vec = provider.embed_query("python")

    assert len(vec) == EMBEDDING_DIMENSIONS
    assert ("tokenizer.json", True) in attempts
    assert ("tokenizer.json", False) in attempts
    assert ("onnx/model.onnx", True) in attempts
    assert ("onnx/model.onnx", False) in attempts


def test_startup_onnx_preload_and_runtime_embedding_failure_fallback(monkeypatch) -> None:
    from app import main as app_main

    preloaded: list[bool] = []

    class FakeService:
        def preload_vector_provider(self) -> bool:
            preloaded.append(True)
            return True

    monkeypatch.setattr(app_main.settings, "embedding_backend", "onnx")
    monkeypatch.setattr(app_main, "get_meilisearch_service", lambda: FakeService())
    assert app_main.preload_onnx_embeddings_on_startup() is True
    assert preloaded == [True]

    monkeypatch.setattr(app_main.settings, "embedding_backend", "gemini")
    assert app_main.preload_onnx_embeddings_on_startup() is False

    # Graceful degradation when ONNX embedder fails at query time
    db, engine = _make_sqlite_session()
    try:
        service = MeilisearchSyncService(
            url="http://127.0.0.1:7700",
            api_key="test-key",
            index_name="jobs_test",
            embedding_backend="onnx",
        )

        class FailingProvider:
            dimensions = EMBEDDING_DIMENSIONS

            def embed_query(self, _text: str):
                raise RuntimeError("offline cache miss")

        monkeypatch.setattr(service, "get_vector_provider", lambda: FailingProvider())
        monkeypatch.setattr(
            service,
            "search_documents",
            lambda _q, **_kw: {"hits": [], "totalHits": 0},
        )
        res = service.search_scope(
            db,
            _scope("python"),
            retrieval_mode="hybrid",
            include_facets=False,
        )
        assert res.effective_mode == "lexical"
        assert res.ranked_candidate_count is None
    finally:
        db.close()
        engine.dispose()

