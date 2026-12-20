"""Meilisearch bilingual hybrid search, sync, facets, and vector Related Jobs (ADR-0006)."""

from __future__ import annotations

import hashlib
import html
import logging
import math
import os
import platform
import re
import time as time_module
import weakref
from collections import defaultdict
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass
from itertools import batched
from datetime import date, datetime, time, timedelta
from threading import Lock
from typing import TYPE_CHECKING, Any, NotRequired, Protocol, TypedDict, TypeVar, cast
from uuid import UUID

import meilisearch
import requests
from meilisearch.errors import (
    MeilisearchApiError, MeilisearchCommunicationError, MeilisearchError, MeilisearchTimeoutError,
)
from sqlalchemy import UUID as SA_UUID, and_, case, column, event, func, inspect, or_, select, table, tuple_
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session, SessionTransaction, load_only

from app.utils.run_metrics import increment, timed
from app.search import indexed_vectors
from app.config import settings
from app.database import runtime_table_names
from app.job_intelligence.current_taxonomies.read_model import CurrentTaxonomyReader
from app.models.company import Company
from app.models.current_taxonomy import (
    CurrentJobSkillAssignment,
    CurrentTaxonomyNodeRecord,
)
from app.models.job import Job
from app.models.source_job_attributes import (
    EmploymentType,
    JobEmploymentType,
    JobSourceClassificationPath,
    JobSourceClassificationPathNode,
)
from app.search.classification_catalog import (
    get_cached_source_classification_catalog_rows,
    resolve_engine_cache_key,
)
from app.search.experience_bounds import experience_levels_matching_window
from app.search.source_classification_labels import (
    resolve_source_classification_label,
)

if TYPE_CHECKING:
    from app.schemas.job_search import (
        JobSearchFacetsSchema,
        JobSearchFiltersSchema,
        JobSearchScopeSchema,
    )
from app.search.csv_export import JOB_SEARCH_EXPORT_MAX_ROWS
from app.search.embedding_contract import (
    EMBEDDING_DIMENSIONS,
    EMBEDDING_MODEL_NAME,
    GEMINI_EMBEDDING_DIMENSIONS,
    GEMINI_EMBEDDING_MODEL,
    MEILISEARCH_EMBEDDER_NAME,
    RANKED_RESULT_LIMIT,
)
from app.search.semantic_query import (
    build_semantic_candidate_scope,
    extract_meilisearch_query_text,
    extract_semantic_query_text,
)
from app.utils.location_normalizer import normalize_location
from app.utils.salary_currency import (
    COUNTRY_DEFAULT_CURRENCY,
    SOURCE_DEFAULT_COUNTRY,
    resolve_effective_salary_and_monthly,
)
from app.utils.sql_patterns import escape_like_literal
from app.utils.time import as_utc

logger = logging.getLogger(__name__)

_SAFE_DOC_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,200}$")
_UNSAFE_DOC_ID_CHARS_RE = re.compile(r"[^A-Za-z0-9_-]+")
_HTML_TAG_RE = re.compile(r"<[^>]+>")
_TOKEN_RE = re.compile(r"[a-zA-Z0-9+#.]+|[\u4e00-\u9fff\u3400-\u4dbf]")
_SHORT_ASCII_TOKEN_RE = re.compile(r"^[A-Za-z]{2}$")

MEILISEARCH_SEARCHABLE_ATTRIBUTES: list[str] = [
    "title",
    "company_name",
    "governed_skills",
    "description",
]

MEILISEARCH_FILTERABLE_ATTRIBUTES: list[str] = [
    "source_site",
    "country_code",
    "company_id",
    "canonical_employer_id",
    "employer_kind",
    "company_industry_code",
    "company_industry_codes",
    "governed_skill_codes",
    "source_classification_ids",
    "employment_type_codes",
    "salary_currency",
    "salary_period",
    "effective_salary_currency",
    "currency_inferred",
    "salary_min",
    "salary_max",
    "normalized_monthly_salary_min",
    "normalized_monthly_salary_max",
    "experience_min_years",
    "experience_max_years",
    "experience_level",
    "posted_date_ts",
    "is_ai_enriched",
    "job_origin",
    "region",
    "district",
    "location",
    "db_id",
    "job_id",
]

MEILISEARCH_SORTABLE_ATTRIBUTES: list[str] = [
    "posted_date_ts",
    "salary_max",
    "salary_min",
    "normalized_monthly_salary_max",
    "normalized_monthly_salary_min",
    "created_at_ts",
    "experience_min_years",
]

MEILISEARCH_RANKING_RULES: list[str] = [
    "sort",
    "words",
    "typo",
    "attribute",
    "proximity",
    "exactness",
]

MEILISEARCH_NON_SEPARATOR_TOKENS: list[str] = ["+", "#", "."]

MEILISEARCH_TYPO_TOLERANCE: dict[str, Any] = {
    "enabled": True,
    "minWordSizeForTypos": {
        "oneTypo": 5,
        "twoTypos": 9,
    },
    "disableOnAttributes": ["description"],
}

MEILISEARCH_SYNONYMS: dict[str, list[str]] = {
    # Tech abbreviations
    "k8s": ["kubernetes"],
    "kubernetes": ["k8s"],
    "golang": ["go"],
    "go": ["golang"],
    "js": ["javascript"],
    "javascript": ["js"],
    "ts": ["typescript"],
    "typescript": ["ts"],
    "postgres": ["postgresql"],
    "postgresql": ["postgres"],
    "ml": ["machine learning"],
    "machine learning": ["ml"],
    "llm": ["large language model"],
    "large language model": ["llm"],
    "genai": ["generative ai"],
    "generative ai": ["genai"],
    "sre": ["site reliability engineer"],
    "site reliability engineer": ["sre"],
    "pm": ["product manager", "project manager"],
    "ba": ["business analyst"],
    "business analyst": ["ba"],
    "qa": ["quality assurance", "测试", "測試"],
    "quality assurance": ["qa", "测试", "測試"],
    "devops": ["dev ops", "运维", "運維"],
    "dev ops": ["devops", "运维", "運維"],
    "fullstack": ["full stack"],
    "full stack": ["fullstack"],
    "frontend": ["front end", "前端"],
    "front end": ["frontend", "前端"],
    "backend": ["back end", "后端", "後端"],
    "back end": ["backend", "后端", "後端"],
    "aws": ["amazon web services"],
    "amazon web services": ["aws"],
    "gcp": ["google cloud"],
    "google cloud": ["gcp"],
    # HK/SG Simplified <-> Traditional Chinese & EN-ZH recruitment pairs
    "数据分析": ["數據分析", "data analyst", "data analytics"],
    "數據分析": ["数据分析", "data analyst", "data analytics"],
    "data analyst": ["data analytics", "数据分析", "數據分析"],
    "data analytics": ["data analyst", "数据分析", "數據分析"],
    "软件工程师": ["軟件工程師", "software engineer"],
    "軟件工程師": ["软件工程师", "software engineer"],
    "software engineer": ["软件工程师", "軟件工程師"],
    "前端": ["frontend", "front end"],
    "后端": ["後端", "backend", "back end"],
    "後端": ["后端", "backend", "back end"],
    "算法": ["algorithm"],
    "algorithm": ["算法"],
    "人工智能": ["ai"],
    "ai": ["人工智能"],
    "运维": ["運維", "devops"],
    "運維": ["运维", "devops"],
    "架构师": ["架構師", "architect"],
    "架構師": ["架构师", "architect"],
    "architect": ["架构师", "架構師"],
    "项目经理": ["項目經理", "project manager"],
    "項目經理": ["项目经理", "project manager"],
    "project manager": ["项目经理", "項目經理", "pm"],
    "产品经理": ["產品經理", "product manager"],
    "產品經理": ["产品经理", "product manager"],
    "product manager": ["产品经理", "產品經理", "pm"],
    "测试": ["測試", "qa"],
    "測試": ["测试", "qa"],
    "数据库": ["數據庫", "database"],
    "數據庫": ["数据库", "database"],
    "database": ["数据库", "數據庫"],
    "开发": ["開發"],
    "開發": ["开发"],
    "工程师": ["工程師"],
    "工程師": ["工程师"],
}

_TABLE_NAMES_CACHE_TTL_SECONDS = 120.0
_TABLE_NAMES_CACHE_LOCK = Lock()
_TABLE_NAMES_CACHE: dict[tuple[int, str], tuple[float, frozenset[str]]] = {}
_TABLE_NAMES_FINALIZERS: set[tuple[int, str]] = set()



def _evict_table_names_key(cache_key: tuple[int, str]) -> None:
    with _TABLE_NAMES_CACHE_LOCK:
        _TABLE_NAMES_CACHE.pop(cache_key, None)
        _TABLE_NAMES_FINALIZERS.discard(cache_key)


def invalidate_table_names_cache(db_or_engine: Any = None) -> None:
    """Clear cached SQLAlchemy table names globally or for one DB engine."""
    if db_or_engine is None:
        with _TABLE_NAMES_CACHE_LOCK:
            _TABLE_NAMES_CACHE.clear()
        return
    resolved = resolve_engine_cache_key(db_or_engine)
    if resolved is None:
        return
    with _TABLE_NAMES_CACHE_LOCK:
        _TABLE_NAMES_CACHE.pop(resolved[1], None)


def _get_cached_table_names(
    db: Session | None,
    *,
    ttl_seconds: float = _TABLE_NAMES_CACHE_TTL_SECONDS,
) -> frozenset[str]:
    """Return cached table names for `db`'s SQLAlchemy engine without repeat pg_class lookups."""
    if db is None:
        return frozenset()
    resolved = resolve_engine_cache_key(db)
    if resolved is None:
        return frozenset()
    engine, cache_key = resolved
    if engine.dialect.name == "postgresql":
        return runtime_table_names(db)
    now = time_module.monotonic()
    with _TABLE_NAMES_CACHE_LOCK:
        cached = _TABLE_NAMES_CACHE.get(cache_key)
        if cached is not None and cached[0] > now:
            return cached[1]
    try:
        names = frozenset(inspect(db.connection()).get_table_names())
    except SQLAlchemyError:
        return frozenset()
    expires_at = time_module.monotonic() + float(ttl_seconds)
    with _TABLE_NAMES_CACHE_LOCK:
        _TABLE_NAMES_CACHE[cache_key] = (expires_at, names)
        if cache_key not in _TABLE_NAMES_FINALIZERS:
            _TABLE_NAMES_FINALIZERS.add(cache_key)
            try:
                weakref.finalize(engine, _evict_table_names_key, cache_key)
            except TypeError:
                _TABLE_NAMES_FINALIZERS.discard(cache_key)
    return names


def _prepare_meilisearch_query_text(query_text: str) -> str:
    """Wrap bare 2-character ASCII acronyms in double quotes to prevent prefix explosion."""
    cleaned = str(query_text or "").strip()
    if not cleaned or '"' in cleaned:
        return cleaned
    if _SHORT_ASCII_TOKEN_RE.fullmatch(cleaned):
        return f'"{cleaned}"'
    return cleaned


def _resolve_meilisearch_sort(
    sort_by: str | None,
    *,
    effective_mode: str,
    query_text: str,
) -> list[str] | None:
    """Translate JobSearchSortBy into Meilisearch sort directives."""
    normalized = str(sort_by or "relevance").strip().lower() or "relevance"
    if normalized == "relevance":
        if effective_mode == "lexical" and not str(query_text or "").strip():
            return ["posted_date_ts:desc", "created_at_ts:desc"]
        return None
    sort_map: dict[str, list[str]] = {
        "posted_date_desc": ["posted_date_ts:desc", "created_at_ts:desc"],
        "posted_date_asc": ["posted_date_ts:asc", "created_at_ts:asc"],
        "salary_desc": [
            "normalized_monthly_salary_max:desc",
            "normalized_monthly_salary_min:desc",
            "salary_max:desc",
            "posted_date_ts:desc",
        ],
        "salary_asc": [
            "normalized_monthly_salary_min:asc",
            "normalized_monthly_salary_max:asc",
            "salary_min:asc",
            "posted_date_ts:desc",
        ],
        "created_at_desc": ["created_at_ts:desc", "posted_date_ts:desc"],
        "experience_asc": ["experience_min_years:asc", "posted_date_ts:desc"],
        "experience_desc": ["experience_min_years:desc", "posted_date_ts:desc"],
    }
    return sort_map.get(normalized)


_SORTED_HYBRID_SEMANTIC_RATIO = 0.35
_SORTED_HYBRID_SCORE_THRESHOLD = 0.72
_SORTED_SEMANTIC_POOL_SIZE = 200


def _extract_sort_attributes(sort_directives: Sequence[str] | None) -> list[str]:
    attrs: list[str] = []
    for directive in sort_directives or ():
        attr = str(directive).partition(":")[0].strip()
        if attr and attr not in attrs:
            attrs.append(attr)
    return attrs


def _sort_ranked_hits(
    hits: Sequence[dict[str, Any]],
    sort_directives: Sequence[str],
) -> list[dict[str, Any]]:
    """Sort top-K ranked hits by Meilisearch sort directives with NULLS LAST."""
    parsed: list[tuple[str, bool]] = []
    for directive in sort_directives:
        attr, _, direction = str(directive).partition(":")
        attr = attr.strip()
        if attr:
            parsed.append((attr, direction.strip().lower() == "desc"))
    if not parsed:
        return list(hits)

    def _sort_key(item: tuple[int, dict[str, Any]]) -> tuple[Any, ...]:
        original_idx, hit = item
        key_parts: list[Any] = []
        for attr, is_desc in parsed:
            raw = hit.get(attr)
            if raw is None or isinstance(raw, bool):
                key_parts.append((1, 0.0))
            else:
                try:
                    num = float(raw)
                except (TypeError, ValueError):
                    key_parts.append((1, 0.0))
                else:
                    if not math.isfinite(num):
                        key_parts.append((1, 0.0))
                    else:
                        key_parts.append((0, -num if is_desc else num))
        key_parts.append(original_idx)
        return tuple(key_parts)

    return [hit for _idx, hit in sorted(enumerate(hits), key=_sort_key)]

MEILISEARCH_MAX_TOTAL_HITS = 200_000

# Keep scope membership predicates bounded independently of the CSV export limit.
_SCOPE_BATCH_SIZE = 512
_MAX_SCOPE_FILTER_BYTES = 32 * 1024


class SearchFilterTooBroad(MeilisearchError):
    """The exact SQL filter cannot fit in a bounded index query."""


@dataclass(frozen=True)
class _RankedIntersection:
    structured_filter: str | None
    prior_query: str
    prior_total: int


_SOURCE_FACET_FIELDS = frozenset({"source_site", "source_sites", "job_origin"})
_EMPLOYMENT_TYPE_FACET_FIELDS = frozenset({"employment_type", "employment_type_codes"})
_CLASSIFICATION_FACET_FIELDS = frozenset({"source_classification_ids"})
_COUNTRY_FACET_FIELDS = frozenset({"country_code"})
_COMPANY_INDUSTRY_FACET_FIELDS = frozenset(
    {"company_industry_code", "company_industry_codes"}
)
_EMPLOYER_KIND_FACET_FIELDS = frozenset({"employer_kind", "direct_employers_only"})

_HEALTHY_PROBE_TTL_SECONDS = 1.0
_UNAVAILABLE_RETRY_SECONDS = 15.0
_POST_COMMIT_READY_KEY = "_meilisearch_committed_transaction"
_POST_COMMIT_HOOK_INSTALLED_KEY = "_meilisearch_post_commit_hook_installed"
_POST_COMMIT_JOB_IDS_KEY = "_meilisearch_pending_job_ids"
_POST_COMMIT_COMPANY_IDS_KEY = "_meilisearch_pending_company_ids"


class MeilisearchSyncError(RuntimeError):
    """Raised when a Meilisearch indexing or configuration task fails."""


class VectorProvider(Protocol):
    """Pluggable multilingual vector encoder for userProvided Meilisearch embedders."""

    dimensions: int

    def embed_texts(self, texts: Sequence[str]) -> list[list[float]]: ...

    def embed_query(self, text: str) -> list[float]: ...


def encode_meilisearch_doc_id(job_id: str) -> str:
    """Deterministically encode any Job.job_id into a valid Meilisearch primary key.

    Meilisearch primary keys strictly accept `[a-zA-Z0-9_-]` (<= 511 bytes),
    whereas external IDs such as `ctgoodjobs:9988` or `manual:abc` contain colons
    or slashes. Safe IDs pass through untouched; unsafe IDs get a sanitized
    human-readable prefix plus a 12-hex SHA-256 suffix so collisions never occur.
    """
    raw = str(job_id).strip()
    if not raw:
        raise ValueError("job_id cannot be empty for Meilisearch primary key encoding")
    if _SAFE_DOC_ID_RE.match(raw):
        return raw
    sanitized = _UNSAFE_DOC_ID_CHARS_RE.sub("__", raw).strip("_")[:180] or "job"
    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:12]
    return f"{sanitized}__{digest}"


def _is_configured_secret(value: str | None) -> bool:
    cleaned = str(value or "").strip()
    if not cleaned:
        return False
    lowered = cleaned.lower()
    return not (lowered.startswith("your_") or lowered.endswith("_here"))


def _clean_description_html(value: str | None) -> str:
    if not value:
        return ""
    without_tags = _HTML_TAG_RE.sub(" ", value)
    return " ".join(html.unescape(without_tags).split()).strip()


def _safe_orm_attr(obj: Any, name: str, default: Any = None) -> Any:
    if obj is None:
        return default
    state = getattr(obj, "_sa_instance_state", None)
    if state is not None and name in getattr(state, "unloaded", ()):
        return default
    try:
        return getattr(obj, name, default)
    except Exception:
        return default


def _extract_country_code(job: Job, country_hint: dict | None = None) -> str:
    source_site = str(_safe_orm_attr(job, "source_site", None) or "jobsdb").strip().lower()
    source_default = SOURCE_DEFAULT_COUNTRY.get(source_site)
    explicit = _safe_orm_attr(job, "country_code", None)
    raw_data = country_hint if country_hint is not None else _safe_orm_attr(job, "raw_data", None)
    raw_country = None
    if isinstance(raw_data, dict):
        candidate = raw_data.get("country_code") or raw_data.get("country")
        if isinstance(candidate, str) and len(candidate.strip()) == 2:
            raw_country = candidate.strip().upper()
    if isinstance(explicit, str) and len(explicit.strip()) == 2:
        normalized_explicit = explicit.strip().upper()
        # Guard against legacy column default 'HK' overriding an SG source/payload.
        if normalized_explicit == "HK" and source_default and source_default != "HK":
            return raw_country or source_default
        return normalized_explicit
    if raw_country:
        return raw_country
    return source_default or "HK"


def resolve_effective_salary_currency_filter(
    filters: JobSearchFiltersSchema,
) -> str | None:
    """Resolve the explicit or default same-currency scope for numeric salary filters.

    Zero FX conversion is ever performed.
    """
    explicit = getattr(filters, "effective_salary_currency", None)
    if explicit:
        return str(explicit).strip().upper()
    if filters.salary_min is not None or filters.salary_max is not None:
        country = getattr(filters, "country_code", None)
        if country and str(country).strip().upper() in COUNTRY_DEFAULT_CURRENCY:
            return COUNTRY_DEFAULT_CURRENCY[str(country).strip().upper()]
        sources: list[str] = []
        if filters.source_site:
            sources.append(str(filters.source_site).strip().lower())
        for site in getattr(filters, "source_sites", None) or ():
            cleaned = str(site or "").strip().lower()
            if cleaned and cleaned not in sources:
                sources.append(cleaned)
        if sources:
            inferred_currencies = {
                COUNTRY_DEFAULT_CURRENCY[SOURCE_DEFAULT_COUNTRY[src]]
                for src in sources
                if src in SOURCE_DEFAULT_COUNTRY
                and SOURCE_DEFAULT_COUNTRY[src] in COUNTRY_DEFAULT_CURRENCY
            }
            if len(inferred_currencies) == 1:
                return next(iter(inferred_currencies))
        return "HKD"
    return None


def resolve_scope_effective_salary_currency(
    scope: JobSearchScopeSchema,
) -> str | None:
    """Resolve effective salary currency ONCE across the full un-stripped scope.

    Inspects every layer before any disjunctive facet stripping so cross-layer
    refinements (e.g. Layer 1 country_code='SG', Layer 2 salary_min=5000) and
    disjunctive facets (stripping country_code or source_site) keep the exact
    intended currency without ever performing FX conversion.
    """
    explicit_currency: str | None = None
    has_salary_bounds = False
    inferred_country: str | None = None
    specified_sources: list[str] = []

    for layer in scope.layers:
        filters = layer.structured_filters
        if filters.effective_salary_currency:
            explicit_currency = str(filters.effective_salary_currency).strip().upper()
        if filters.salary_min is not None or filters.salary_max is not None:
            has_salary_bounds = True
        if filters.country_code:
            inferred_country = str(filters.country_code).strip().upper()
        if filters.source_site:
            src = str(filters.source_site).strip().lower()
            if src and src not in specified_sources:
                specified_sources.append(src)
        for site in getattr(filters, "source_sites", None) or ():
            src = str(site or "").strip().lower()
            if src and src not in specified_sources:
                specified_sources.append(src)

    if explicit_currency is not None:
        return explicit_currency
    if not has_salary_bounds:
        return None
    if inferred_country and inferred_country in COUNTRY_DEFAULT_CURRENCY:
        return COUNTRY_DEFAULT_CURRENCY[inferred_country]
    if specified_sources:
        source_currencies = {
            COUNTRY_DEFAULT_CURRENCY[SOURCE_DEFAULT_COUNTRY[src]]
            for src in specified_sources
            if src in SOURCE_DEFAULT_COUNTRY
            and SOURCE_DEFAULT_COUNTRY[src] in COUNTRY_DEFAULT_CURRENCY
        }
        if len(source_currencies) == 1:
            return next(iter(source_currencies))
    return "HKD"


def _lookup_company_canonical_employer_id(
    db: Session | None,
    company_id: UUID,
) -> UUID | None:
    """Look up Company.canonical_employer_id when db and column are available."""
    if db is None:
        return None
    canonical_col = getattr(Company, "canonical_employer_id", None)
    if canonical_col is None:
        return None
    try:
        return db.scalar(select(canonical_col).where(Company.id == company_id))
    except SQLAlchemyError:
        return None


def expand_company_industry_codes(
    db: Session | None,
    codes: Sequence[str] | None,
) -> tuple[str, ...]:
    """Expand L1 Company Industry codes to include themselves and their L2 children."""
    normalized = _normalize_code_list(codes)
    if not normalized:
        return ()
    expanded = list(normalized)

    try:
        from app.data.company_industries import get_industry_code_with_descendants

        for code in normalized:
            for member in get_industry_code_with_descendants(code):
                if member and member not in expanded:
                    expanded.append(member)
    except ImportError:
        pass

    if db is not None:
        try:
            table_names = _get_cached_table_names(db)
            if "company_industries" in table_names:
                industries_tbl = table(
                    "company_industries",
                    column("code"),
                    column("parent_code"),
                )
                child_codes = db.scalars(
                    select(industries_tbl.c.code).where(
                        industries_tbl.c.parent_code.in_(normalized)
                    )
                ).all()
                for child in child_codes:
                    child_str = str(child or "").strip()
                    if child_str and child_str not in expanded:
                        expanded.append(child_str)
        except SQLAlchemyError:
            pass

    return tuple(expanded)


def _datetime_to_unix_ts(value: datetime | None) -> int | None:
    if value is None:
        return None
    return int(as_utc(value).timestamp())


def _is_sqlite_session(db: Session | None) -> bool:
    if db is None:
        return False
    bind = getattr(db, "bind", None)
    if bind is None:
        try:
            bind = db.get_bind()
        except (AttributeError, RuntimeError, SQLAlchemyError):
            return False
    dialect = getattr(bind, "dialect", None)
    return getattr(dialect, "name", None) == "sqlite"


_FILTER_CONTROL_CHARS_RE = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]")
_FILTER_FIELD_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_.]*$")


def _optional_non_bool_int(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, float) and not math.isfinite(value):
        return None
    return int(value)


def _escape_filter_string(value: Any) -> str:
    cleaned = _FILTER_CONTROL_CHARS_RE.sub("", str(value))
    escaped = (
        cleaned.replace("\\", "\\\\")
        .replace('"', '\\"')
        .replace("\n", "\\n")
        .replace("\r", "\\r")
        .replace("\t", "\\t")
    )
    return f'"{escaped}"'


def sanitize_finite_vector(vector: Sequence[Any] | None) -> list[float] | None:
    """Return a clean list of finite floats or None if missing/empty/non-finite."""
    if not isinstance(vector, Sequence) or isinstance(vector, (str, bytes, bytearray)):
        return None
    values: list[float] = []
    for item in vector:
        if isinstance(item, bool):
            return None
        try:
            num = float(item)
        except (TypeError, ValueError):
            return None
        if not math.isfinite(num):
            return None
        values.append(num)
    return values or None


def _build_in_filter(field: str, values: Sequence[str]) -> str:
    clean_field = str(field).strip()
    if not _FILTER_FIELD_RE.fullmatch(clean_field):
        raise ValueError(f"Invalid Meilisearch filter field name: {field!r}")
    quoted = ", ".join(_escape_filter_string(v) for v in values)
    return f"{clean_field} IN [{quoted}]"


def _membership_filter(hits: Sequence[Mapping[str, Any]]) -> str | None:
    """Prefer database identity, retaining legacy documents missing that field."""
    by_field: dict[str, list[str]] = defaultdict(list)
    for hit in hits:
        field = "db_id" if hit.get("db_id") else "job_id"
        if hit.get(field):
            by_field[field].append(str(hit[field]))
    predicates = [
        _build_in_filter(field, list(dict.fromkeys(values)))
        for field, values in by_field.items()
    ]
    if not predicates:
        return None
    expression = " OR ".join(predicates)
    if len(hits) > _SCOPE_BATCH_SIZE or len(expression.encode()) > _MAX_SCOPE_FILTER_BYTES:
        raise SearchFilterTooBroad("Membership filter exceeds the bounded query size")
    return f"({expression})" if len(predicates) > 1 else expression


def _extract_total_hits(raw_response: Mapping[str, Any], default: int = 0) -> int:
    total_hits = raw_response.get("totalHits")
    if total_hits is not None:
        return int(total_hits)
    estimated = raw_response.get("estimatedTotalHits")
    return int(estimated) if estimated is not None else default


def _location_filter(db: Session, location: str) -> str | None:
    # Many thousands of jobs can share a location. Match the original substring
    # in SQL and send distinct, already indexed labels, preserving literal % and _.
    labels = [
        label
        for label in db.scalars(
            select(Job.location)
            .where(
                Job.is_deleted.is_(False),
                Job.location.ilike(f"%{escape_like_literal(location)}%", escape="\\"),
            )
            .distinct()
            .limit(_SCOPE_BATCH_SIZE + 1)
        ).all()
        if label is not None
    ]
    if not labels:
        return None
    if len(labels) > _SCOPE_BATCH_SIZE or any(len(label.encode()) > 400 for label in labels):
        raise SearchFilterTooBroad("Too many or overly long location labels")
    expression = _build_in_filter("location", sorted(labels))
    if len(expression.encode()) > _MAX_SCOPE_FILTER_BYTES:
        raise SearchFilterTooBroad("Location filter exceeds the bounded query size")
    return expression


def _scope_without_fields(
    scope: JobSearchScopeSchema,
    field_names: frozenset[str],
) -> JobSearchScopeSchema:
    layers = []
    for layer in scope.layers:
        filters = layer.structured_filters.model_copy(
            update={field_name: None for field_name in field_names}
        )
        layers.append(layer.model_copy(update={"structured_filters": filters}))
    return scope.model_copy(update={"layers": layers})


def build_gemini_rest_embedder_config(
    api_key: str,
    *,
    model: str = GEMINI_EMBEDDING_MODEL,
    dimensions: int = GEMINI_EMBEDDING_DIMENSIONS,
) -> dict[str, Any]:
    """Build a Meilisearch v1.13 REST embedder config targeting Google Gemini."""
    return {
        "source": "rest",
        "url": (
            f"https://generativelanguage.googleapis.com/v1beta/models/"
            f"{model}:embedContent"
        ),
        "headers": {
            "x-goog-api-key": api_key,
        },
        "request": {
            "model": f"models/{model}",
            "content": {"parts": [{"text": "{{text}}"}]},
            "outputDimensionality": dimensions,
        },
        "response": {
            "embedding": {"values": "{{embedding}}"},
        },
        "documentTemplate": (
            "{{doc.title}} {{doc.company_name}} "
            "{{doc.governed_skills | join: ' '}} {{doc.description}}"
        ),
        "documentTemplateMaxBytes": 4000,
    }


def build_user_provided_embedder_config(
    *,
    dimensions: int = EMBEDDING_DIMENSIONS,
) -> dict[str, Any]:
    """Build a Meilisearch userProvided embedder config for ONNX / custom vectors."""
    return {
        "source": "userProvided",
        "dimensions": int(dimensions),
    }


class OnnxEmbeddingProvider:
    """Lazy pure-ONNX multilingual embedder using onnxruntime + tokenizers (zero PyTorch)."""

    _BASE_MODEL_CANDIDATES: tuple[str, ...] = (
        "onnx/model.onnx",
        "model.onnx",
        "onnx/model_quantized.onnx",
    )

    @classmethod
    def _resolve_model_candidates(cls) -> tuple[str, ...]:
        machine = platform.machine().lower()
        if machine in {"arm64", "aarch64"}:
            return ("onnx/model_qint8_arm64.onnx", *cls._BASE_MODEL_CANDIDATES)
        if machine in {"x86_64", "amd64"}:
            return ("onnx/model_quint8_avx2.onnx", *cls._BASE_MODEL_CANDIDATES)
        return cls._BASE_MODEL_CANDIDATES

    def __init__(
        self,
        model_name: str | None = None,
        *,
        dimensions: int = EMBEDDING_DIMENSIONS,
        max_length: int = 128,
        batch_size: int = 32,
    ) -> None:
        self.model_name = model_name or settings.onnx_embedding_model or EMBEDDING_MODEL_NAME
        self.dimensions = int(dimensions)
        self.max_length = max(1, int(max_length))
        self.batch_size = max(1, int(batch_size))
        self._runtime: tuple[Any, Any, frozenset[str]] | None = None
        self._session: Any = None
        self._tokenizer: Any = None
        self._input_names: frozenset[str] = frozenset()
        self._lock = Lock()
        self._model_files: tuple[str, str] | None = None
        self._index_profile: bytes | None = None

    @staticmethod
    def _download_hub_file(
        hf_hub_download: Callable[..., str],
        *,
        repo_id: str,
        filename: str,
        local_files_only: bool,
    ) -> str:
        try:
            return hf_hub_download(
                repo_id=repo_id,
                filename=filename,
                local_files_only=local_files_only,
            )
        except TypeError:
            if not local_files_only:
                raise
            return hf_hub_download(repo_id=repo_id, filename=filename)

    @staticmethod
    def _is_hf_offline() -> bool:
        return os.environ.get("HF_HUB_OFFLINE", "").strip().lower() in {
            "1",
            "true",
            "yes",
        }

    def _resolve_hub_asset(
        self,
        hf_hub_download: Callable[..., str],
        filenames: Sequence[str],
    ) -> str:
        last_error: Exception | None = None
        for local_only in ((True,) if self._is_hf_offline() else (True, False)):
            for filename in filenames:
                try:
                    return self._download_hub_file(
                        hf_hub_download,
                        repo_id=self.model_name,
                        filename=filename,
                        local_files_only=local_only,
                    )
                except Exception as exc:  # noqa: BLE001
                    last_error = exc
        raise RuntimeError(
            f"Unable to download ONNX assets for '{self.model_name}' "
            f"from candidates {tuple(filenames)}"
        ) from last_error

    def _resolve_model_files(self, download: Callable[..., str]) -> tuple[str, str]:
        # Caller owns _lock. Pin both paths so the signature and inference
        # always use the same Hub snapshot files, even across parallel batches.
        if self._model_files is None:
            self._model_files = (
                self._resolve_hub_asset(download, ("tokenizer.json",)),
                self._resolve_hub_asset(download, self._resolve_model_candidates()),
            )
        return self._model_files

    def index_profile(self) -> bytes:
        """Fingerprint the artifacts once without loading the inference session."""
        with self._lock:
            if self._index_profile is None:
                from huggingface_hub import hf_hub_download
                self._index_profile = indexed_vectors.profile_key(
                    *self._resolve_model_files(hf_hub_download), name=self.model_name,
                    dimensions=self.dimensions, max_length=self.max_length, batch_size=self.batch_size,
                )
            return self._index_profile

    def warm_up(self) -> None:
        """Eagerly load tokenizer and ONNX Runtime session (used during API startup)."""
        self._ensure_loaded()

    def _ensure_loaded(self) -> tuple[Any, Any, frozenset[str]]:
        runtime = self._runtime
        if runtime is not None:
            return runtime
        with self._lock:
            runtime = self._runtime
            if runtime is None:
                try:
                    import onnxruntime as ort
                    from huggingface_hub import hf_hub_download
                    from tokenizers import Tokenizer
                except ImportError as exc:  # pragma: no cover - optional onnx extra
                    raise RuntimeError(
                        "ONNX embedding backend requires the optional 'onnx' dependency group "
                        "(onnxruntime, tokenizers, huggingface-hub, numpy)."
                    ) from exc

                tokenizer_path, model_path = self._resolve_model_files(hf_hub_download)
                tokenizer = Tokenizer.from_file(tokenizer_path)
                tokenizer.enable_truncation(max_length=self.max_length)
                pad_token = "<pad>"
                pad_id = tokenizer.token_to_id(pad_token)
                if pad_id is None:
                    pad_token = "[PAD]"
                    pad_id = tokenizer.token_to_id(pad_token)
                if pad_id is None:
                    pad_id = 0
                tokenizer.enable_padding(pad_id=pad_id, pad_token=pad_token)

                session_kwargs: dict[str, Any] = {
                    "providers": ["CPUExecutionProvider"],
                }
                if hasattr(ort, "SessionOptions"):
                    opts = ort.SessionOptions()
                    # os.cpu_count() can report the host count inside a quota-limited worker.
                    opts.intra_op_num_threads = min(
                        settings.onnx_intra_op_threads, max(1, os.cpu_count() or 4)
                    )
                    session_kwargs["sess_options"] = opts

                session = ort.InferenceSession(model_path, **session_kwargs)
                input_names = frozenset(inp.name for inp in session.get_inputs())
                self._input_names = input_names
                self._tokenizer = tokenizer
                self._session = session
                runtime = (session, tokenizer, input_names)
                self._runtime = runtime
        return runtime

    def embed_texts(self, texts: Sequence[str]) -> list[list[float]]:
        if not texts:
            return []
        import numpy as np

        session, tokenizer, input_names = self._ensure_loaded()
        cleaned = [str(text or "") for text in texts]
        results: list[list[float]] = []

        for start in range(0, len(cleaned), self.batch_size):
            chunk = cleaned[start : start + self.batch_size]
            encodings = tokenizer.encode_batch(chunk)
            input_ids = np.asarray([enc.ids for enc in encodings], dtype=np.int64)
            attention_mask = np.asarray(
                [enc.attention_mask for enc in encodings],
                dtype=np.int64,
            )
            feeds: dict[str, Any] = {}
            if "input_ids" in input_names:
                feeds["input_ids"] = input_ids
            if "attention_mask" in input_names:
                feeds["attention_mask"] = attention_mask
            if "token_type_ids" in input_names:
                feeds["token_type_ids"] = np.zeros_like(input_ids, dtype=np.int64)

            outputs = session.run(None, feeds)
            token_embeddings = np.asarray(outputs[0], dtype=np.float32)
            if token_embeddings.ndim == 2:
                pooled = token_embeddings
            else:
                mask_expanded = attention_mask[:, :, np.newaxis].astype(np.float32)
                sum_embeddings = np.sum(token_embeddings * mask_expanded, axis=1)
                sum_mask = np.clip(mask_expanded.sum(axis=1), a_min=1e-9, a_max=None)
                pooled = sum_embeddings / sum_mask
            norms = np.linalg.norm(pooled, axis=1, keepdims=True)
            normalized = pooled / np.clip(norms, a_min=1e-12, a_max=None)
            if not np.all(np.isfinite(normalized)):
                raise RuntimeError("ONNX embedding output contained non-finite values")
            results.extend(
                [[float(val) for val in row] for row in normalized.tolist()]
            )

        return results

    def embed_query(self, text: str) -> list[float]:
        return self.embed_texts([str(text or "")])[0]


class GeminiEmbeddingProvider:
    """Direct HTTP client for Gemini `gemini-embedding-001` when client-side vectors are needed."""

    def __init__(
        self,
        api_key: str,
        *,
        model: str = GEMINI_EMBEDDING_MODEL,
        dimensions: int = GEMINI_EMBEDDING_DIMENSIONS,
        timeout_seconds: float = 30.0,
    ) -> None:
        if not _is_configured_secret(api_key):
            raise ValueError("A valid GEMINI_API_KEY is required for GeminiEmbeddingProvider")
        self.api_key = api_key
        self.model = model
        self.dimensions = dimensions
        self.timeout_seconds = timeout_seconds

    def embed_texts(self, texts: Sequence[str]) -> list[list[float]]:
        if not texts:
            return []
        import httpx

        url = (
            f"https://generativelanguage.googleapis.com/v1beta/models/"
            f"{self.model}:embedContent"
        )
        results: list[list[float]] = []
        with httpx.Client(timeout=self.timeout_seconds) as client:
            for text in texts:
                response = client.post(
                    url,
                    headers={"x-goog-api-key": self.api_key},
                    json={
                        "model": f"models/{self.model}",
                        "content": {"parts": [{"text": str(text or "")[:8000]}]},
                        "outputDimensionality": self.dimensions,
                    },
                )
                response.raise_for_status()
                payload = response.json()
                values = payload["embedding"]["values"]
                sanitized = sanitize_finite_vector(values)
                if sanitized is None:
                    raise RuntimeError("Gemini embedding API returned an empty or non-finite vector")
                results.append(sanitized)
        return results

    def embed_query(self, text: str) -> list[float]:
        return self.embed_texts([text])[0]


class DeterministicHashVectorProvider:
    """Deterministic unit-normalized multilingual hash embedder for tests & offline verification."""

    def __init__(self, *, dimensions: int = EMBEDDING_DIMENSIONS) -> None:
        self.dimensions = int(dimensions)

    def _embed_one(self, text: str) -> list[float]:
        vector = [0.0] * self.dimensions
        normalized = str(text or "").lower()
        tokens = _TOKEN_RE.findall(normalized)
        # Add CJK bigrams alongside unigrams/tokens so bilingual phrases cluster well.
        features: list[str] = list(tokens)
        cjk_chars = [ch for ch in normalized if "\u4e00" <= ch <= "\u9fff"]
        for index in range(len(cjk_chars) - 1):
            features.append(cjk_chars[index] + cjk_chars[index + 1])
        if not features:
            vector[0] = 1.0
            return vector
        for feature in features:
            digest = hashlib.blake2b(feature.encode("utf-8"), digest_size=8).digest()
            bucket = int.from_bytes(digest[:4], "big") % self.dimensions
            sign = 1.0 if (digest[4] & 1) == 0 else -1.0
            vector[bucket] += sign
        magnitude = math.sqrt(sum(v * v for v in vector))
        if magnitude == 0.0:
            vector[0] = 1.0
            return vector
        return [v / magnitude for v in vector]

    def embed_texts(self, texts: Sequence[str]) -> list[list[float]]:
        return [self._embed_one(text) for text in texts]

    def embed_query(self, text: str) -> list[float]:
        return self._embed_one(text)


def build_index_settings(
    *,
    embedding_backend: str | None = None,
    gemini_api_key: str | None = None,
    vector_provider: VectorProvider | None = None,
    user_provided_dimensions: int | None = None,
) -> dict[str, Any]:
    """Build complete Meilisearch index settings per ADR-0006."""
    backend = (
        embedding_backend
        if embedding_backend is not None
        else settings.embedding_backend
    ).strip().lower()
    api_key = gemini_api_key if gemini_api_key is not None else settings.gemini_api_key

    index_settings: dict[str, Any] = {
        "searchableAttributes": list(MEILISEARCH_SEARCHABLE_ATTRIBUTES),
        "filterableAttributes": list(MEILISEARCH_FILTERABLE_ATTRIBUTES),
        "sortableAttributes": list(MEILISEARCH_SORTABLE_ATTRIBUTES),
        "rankingRules": list(MEILISEARCH_RANKING_RULES),
        "nonSeparatorTokens": list(MEILISEARCH_NON_SEPARATOR_TOKENS),
        "typoTolerance": {
            "enabled": bool(MEILISEARCH_TYPO_TOLERANCE["enabled"]),
            "minWordSizeForTypos": dict(
                MEILISEARCH_TYPO_TOLERANCE["minWordSizeForTypos"]
            ),
            "disableOnAttributes": list(
                MEILISEARCH_TYPO_TOLERANCE["disableOnAttributes"]
            ),
        },
        "synonyms": {key: list(values) for key, values in MEILISEARCH_SYNONYMS.items()},
        "pagination": {"maxTotalHits": MEILISEARCH_MAX_TOTAL_HITS},
        "faceting": {"maxValuesPerFacet": 500},
    }

    if vector_provider is not None:
        index_settings["embedders"] = {
            MEILISEARCH_EMBEDDER_NAME: build_user_provided_embedder_config(
                dimensions=vector_provider.dimensions
            )
        }
    elif user_provided_dimensions is not None:
        index_settings["embedders"] = {
            MEILISEARCH_EMBEDDER_NAME: build_user_provided_embedder_config(
                dimensions=user_provided_dimensions
            )
        }
    elif backend == "onnx":
        index_settings["embedders"] = {
            MEILISEARCH_EMBEDDER_NAME: build_user_provided_embedder_config(
                dimensions=EMBEDDING_DIMENSIONS
            )
        }
    elif backend == "gemini" and _is_configured_secret(api_key):
        index_settings["embedders"] = {
            MEILISEARCH_EMBEDDER_NAME: build_gemini_rest_embedder_config(str(api_key))
        }
    else:
        index_settings["embedders"] = None

    return index_settings


def build_job_document(
    job: Job,
    *,
    company: Company | None = None,
    canonical_employer: Any | None = None,
    company_industry_parent_code: str | None = None,
    governed_skills: Sequence[str] = (),
    governed_skill_codes: Sequence[str] = (),
    source_classification_ids: Sequence[str] = (),
    employment_type_codes: Sequence[str] = (),
    hiring_contact_evidence: dict[str, Any] | None = None,
    country_hint: dict | None = None,
    vector: Sequence[float] | None = None,
) -> dict[str, Any]:
    """Serialize one PostgreSQL Job row and its governed attributes into a Meilisearch doc."""
    source_site = str(_safe_orm_attr(job, "source_site", None) or "jobsdb").strip().lower()
    job_origin = (
        "manual_entry"
        if source_site == "manual"
        else ("social_post" if source_site == "social_post" else source_site)
    )
    country_code = _extract_country_code(job, country_hint)
    location_raw = _safe_orm_attr(job, "location", None) or ""
    normalized_loc = normalize_location(
        location_raw,
        country_code=country_code,
        source_site=source_site,
    )
    company_name = (
        company.name
        if company is not None
        else (_safe_orm_attr(job, "company_name", None) or "")
    )
    description_clean = _clean_description_html(_safe_orm_attr(job, "description", None))

    resolved_canonical = (
        canonical_employer
        if canonical_employer is not None
        else _safe_orm_attr(company, "canonical_employer", None)
    )
    raw_canonical_id = _safe_orm_attr(resolved_canonical, "id", None) or _safe_orm_attr(
        company, "canonical_employer_id", None
    )
    canonical_employer_id = str(raw_canonical_id) if raw_canonical_id is not None else None

    raw_employer_kind = (
        _safe_orm_attr(resolved_canonical, "employer_kind", None)
        or _safe_orm_attr(company, "employer_kind", None)
        or "direct"
    )
    employer_kind = (
        "agency"
        if str(raw_employer_kind).strip().lower() == "agency"
        else "direct"
    )

    # CRITICAL ADR-0012 RULE:
    # Recruitment agency staffing industry MUST NEVER propagate onto client-vacancy facets.
    if employer_kind == "agency":
        company_industry_code: str | None = None
        company_industry_codes: list[str] = []
    else:
        raw_industry_code = _safe_orm_attr(
            resolved_canonical, "primary_industry_code", None
        ) or _safe_orm_attr(company, "primary_industry_code", None)
        company_industry_code = (
            str(raw_industry_code).strip()
            if raw_industry_code is not None and str(raw_industry_code).strip()
            else None
        )
        codes_list: list[str] = []
        if company_industry_code:
            codes_list.append(company_industry_code)
            resolved_parent = company_industry_parent_code
            if not resolved_parent:
                try:
                    from app.data.company_industries import get_industry_seed

                    seed = get_industry_seed(company_industry_code)
                    if seed is not None and seed.parent_code:
                        resolved_parent = seed.parent_code
                except ImportError:
                    pass
            if resolved_parent:
                parent_clean = str(resolved_parent).strip()
                if parent_clean and parent_clean not in codes_list:
                    codes_list.append(parent_clean)
            elif "." in company_industry_code:
                parent_prefix = company_industry_code.split(".", 1)[0].strip()
                if parent_prefix and parent_prefix not in codes_list:
                    codes_list.append(parent_prefix)
            elif ":" in company_industry_code:
                parent_prefix = company_industry_code.split(":", 1)[0].strip()
                if parent_prefix and parent_prefix not in codes_list:
                    codes_list.append(parent_prefix)
        company_industry_codes = codes_list

    salary_range = _safe_orm_attr(job, "salary_range", None)
    salary_min = _safe_orm_attr(job, "salary_min", None)
    salary_max = _safe_orm_attr(job, "salary_max", None)
    salary_currency = _safe_orm_attr(job, "salary_currency", None)
    persisted_period = _safe_orm_attr(job, "salary_period", None)
    persisted_eff_currency = _safe_orm_attr(job, "effective_salary_currency", None)
    persisted_inferred = _safe_orm_attr(job, "currency_inferred", None)
    persisted_norm_min = _safe_orm_attr(job, "normalized_monthly_salary_min", None)
    persisted_norm_max = _safe_orm_attr(job, "normalized_monthly_salary_max", None)

    computed_projection = resolve_effective_salary_and_monthly(
        salary_label=salary_range if isinstance(salary_range, str) else None,
        salary_min=salary_min,
        salary_max=salary_max,
        salary_currency=salary_currency,
        salary_period=persisted_period,
        country_code=country_code,
        source_site=source_site,
    )

    salary_period = persisted_period or computed_projection.salary_period
    effective_salary_currency = (
        str(persisted_eff_currency).strip().upper()
        if isinstance(persisted_eff_currency, str) and persisted_eff_currency.strip()
        else computed_projection.effective_salary_currency
    )
    currency_inferred = (
        bool(persisted_inferred)
        if persisted_eff_currency is not None and persisted_inferred is not None
        else computed_projection.currency_inferred
    )
    if persisted_norm_min is not None or persisted_norm_max is not None:
        normalized_monthly_salary_min = persisted_norm_min
        normalized_monthly_salary_max = persisted_norm_max
    else:
        normalized_monthly_salary_min = computed_projection.normalized_monthly_salary_min
        normalized_monthly_salary_max = computed_projection.normalized_monthly_salary_max

    resolved_contact_evidence = hiring_contact_evidence
    if resolved_contact_evidence is None and source_site == "social_post":
        orm_evidence = _safe_orm_attr(job, "social_post_evidence", None)
        if orm_evidence is not None:
            resolved_contact_evidence = {
                "author_name": _safe_orm_attr(orm_evidence, "author_name", None),
                "author_headline": _safe_orm_attr(orm_evidence, "author_headline", None),
                "author_profile_url": _safe_orm_attr(
                    orm_evidence, "author_profile_url", None
                ),
                "post_url": _safe_orm_attr(orm_evidence, "post_url", None),
                "application_cta": _safe_orm_attr(orm_evidence, "application_cta", None),
            }

    job_id_str = job.job_id or ""
    doc: dict[str, Any] = {
        "id": encode_meilisearch_doc_id(job_id_str),
        "db_id": str(job.id),
        "job_id": job_id_str,
        "title": job.title or "",
        "company_id": str(job.company_id),
        "company_name": company_name,
        "canonical_employer_id": canonical_employer_id,
        "employer_kind": employer_kind,
        "company_industry_code": company_industry_code,
        "company_industry_codes": company_industry_codes,
        "description": description_clean,
        "location": location_raw,
        "region": normalized_loc.region,
        "district": normalized_loc.district,
        "country_code": country_code,
        "source_site": source_site,
        "job_origin": job_origin,
        "hiring_contact_evidence": resolved_contact_evidence,
        "governed_skills": list(dict.fromkeys(str(s) for s in governed_skills if s)),
        "governed_skill_codes": list(
            dict.fromkeys(str(c) for c in governed_skill_codes if c)
        ),
        "source_classification_ids": list(
            dict.fromkeys(str(c) for c in source_classification_ids if c)
        ),
        "employment_type_codes": list(
            dict.fromkeys(str(c) for c in employment_type_codes if c)
        ),
        "salary_currency": salary_currency,
        "salary_period": salary_period,
        "effective_salary_currency": effective_salary_currency,
        "currency_inferred": currency_inferred,
        "salary_min": salary_min,
        "salary_max": salary_max,
        "normalized_monthly_salary_min": normalized_monthly_salary_min,
        "normalized_monthly_salary_max": normalized_monthly_salary_max,
        "experience_min_years": job.experience_min_years,
        "experience_max_years": job.experience_max_years,
        "experience_level": job.experience_level,
        "posted_date_ts": _datetime_to_unix_ts(_safe_orm_attr(job, "posted_date", None)),
        "created_at_ts": _datetime_to_unix_ts(_safe_orm_attr(job, "created_at", None))
        or 0,
        "is_ai_enriched": bool(_safe_orm_attr(job, "ai_enriched_at", None) is not None),
    }
    if vector is not None:
        doc["_vectors"] = {
            MEILISEARCH_EMBEDDER_NAME: [float(value) for value in vector],
        }
    return doc


def _build_embedding_source_text(doc: dict[str, Any]) -> str:
    parts = [
        doc.get("title") or "",
        doc.get("company_name") or "",
        " ".join(doc.get("governed_skills") or ()),
        (doc.get("description") or "")[:2000],
    ]
    return " ".join(part.strip() for part in parts if part and part.strip()).strip()


def _experience_filter_expression(
    experience_years_from: int | None,
    experience_years_to: int | None,
) -> str:
    """Translate `_experience_windows_overlap_clause` semantics to Meilisearch filter syntax."""
    exp_from = _optional_non_bool_int(experience_years_from)
    exp_to = _optional_non_bool_int(experience_years_to)
    explicit_clauses = [
        "(experience_min_years IS NOT NULL OR experience_max_years IS NOT NULL)"
    ]
    if exp_from is not None:
        explicit_clauses.append(
            f"(experience_max_years IS NULL OR experience_max_years >= {exp_from})"
        )
    if exp_to is not None:
        explicit_clauses.append(
            f"(experience_min_years IS NULL OR experience_min_years <= {exp_to})"
        )
    explicit_branch = f"({' AND '.join(explicit_clauses)})"

    matching_levels = experience_levels_matching_window(exp_from, exp_to)
    if not matching_levels:
        return explicit_branch

    level_filter = _build_in_filter("experience_level", matching_levels)
    level_branch = (
        "(experience_min_years IS NULL AND experience_max_years IS NULL "
        f"AND {level_filter})"
    )
    return f"({explicit_branch} OR {level_branch})"


def _normalize_code_list(values: Sequence[str] | None) -> tuple[str, ...]:
    normalized: list[str] = []
    for raw in values or ():
        cleaned = str(raw or "").strip()
        if cleaned and cleaned not in normalized:
            normalized.append(cleaned)
    return tuple(normalized)


def _resolve_skill_codes_for_filter(
    db: Session | None,
    filters: JobSearchFiltersSchema,
) -> tuple[str, ...] | None:
    """Resolve skill/technology/category filter codes via CurrentTaxonomyReader."""
    skill_codes = _normalize_code_list(filters.skill_ids)
    technology_codes = _normalize_code_list(filters.technology_ids)
    skill_category_codes = _normalize_code_list(filters.skill_category_ids)
    selected_codes = skill_codes or technology_codes or skill_category_codes
    if not selected_codes and not filters.skills:
        return None
    if db is None:
        return selected_codes or _normalize_code_list(filters.skills)
    if not selected_codes and filters.skills:
        selected_codes = tuple(
            db.scalars(
                select(CurrentTaxonomyNodeRecord.code).where(
                    CurrentTaxonomyNodeRecord.taxonomy == "skill",
                    CurrentTaxonomyNodeRecord.level == "skill",
                    CurrentTaxonomyNodeRecord.is_active.is_(True),
                    CurrentTaxonomyNodeRecord.labels["en"]
                    .as_string()
                    .in_(filters.skills),
                )
            )
        )
    if not selected_codes:
        return ()
    return CurrentTaxonomyReader(db).resolve_assignable_codes("skill", selected_codes)


def build_meilisearch_filter(
    scope: JobSearchScopeSchema,
    *,
    db: Session | None = None,
    exclude_fields: frozenset[str] = frozenset(),
    resolved_salary_currency: str | None = None,
    _location_cache: dict[str, str | None] | None = None,
) -> tuple[str | None, bool]:
    """Compile all scope layers into a Meilisearch filter expression.

    Returns `(filter_expression, impossible_match)` where `impossible_match=True`
    signals an empty filter domain (e.g., an unrecognized skill label) so callers
    can short-circuit to 0 hits without issuing an invalid filter.
    """
    # Resolve salary currency ONCE across the full un-stripped scope BEFORE
    # removing any disjunctive facet fields.
    scope_currency = (
        resolved_salary_currency
        if resolved_salary_currency is not None
        else resolve_scope_effective_salary_currency(scope)
    )
    effective_scope = (
        _scope_without_fields(scope, exclude_fields) if exclude_fields else scope
    )
    clauses: list[str] = []
    emitted_inferred_currency = False
    locations = {} if _location_cache is None else _location_cache

    for layer in effective_scope.layers:
        filters = layer.structured_filters
        source_site = str(filters.source_site or "").strip()
        if source_site:
            clauses.append(f"source_site = {_escape_filter_string(source_site)}")
        source_sites = _normalize_code_list(filters.source_sites)
        if source_sites:
            clauses.append(_build_in_filter("source_site", source_sites))
        if filters.canonical_employer_id is not None:
            clauses.append(
                "canonical_employer_id = "
                f"{_escape_filter_string(str(filters.canonical_employer_id))}"
            )
        if filters.company_id is not None:
            linked_ce_id = _lookup_company_canonical_employer_id(db, filters.company_id)
            if linked_ce_id is not None:
                clauses.append(
                    f"(canonical_employer_id = {_escape_filter_string(str(linked_ce_id))} "
                    f"OR company_id = {_escape_filter_string(str(filters.company_id))})"
                )
            else:
                clauses.append(
                    f"company_id = {_escape_filter_string(str(filters.company_id))}"
                )
        country_code = str(filters.country_code or "").strip().upper()
        if country_code:
            clauses.append(f"country_code = {_escape_filter_string(country_code)}")
        employer_kind = str(filters.employer_kind or "").strip()
        if employer_kind:
            clauses.append(f"employer_kind = {_escape_filter_string(employer_kind)}")
        requested_industries = _normalize_code_list(
            ([filters.company_industry_code] if filters.company_industry_code else [])
            + list(filters.company_industry_codes or [])
        )
        if requested_industries:
            expanded_industries = expand_company_industry_codes(db, requested_industries)
            clauses.append(
                f"({_build_in_filter('company_industry_code', expanded_industries)} OR "
                f"{_build_in_filter('company_industry_codes', expanded_industries)})"
            )
            clauses.append('employer_kind != "agency"')
        classification_ids = _normalize_code_list(filters.source_classification_ids)
        if classification_ids:
            clauses.append(
                _build_in_filter("source_classification_ids", classification_ids)
            )
        employment_type_codes = _normalize_code_list(filters.employment_type_codes)
        if employment_type_codes:
            clauses.append(
                _build_in_filter("employment_type_codes", employment_type_codes)
            )
        if filters.posted_date_from is not None:
            from_ts = int(
                as_utc(datetime.combine(filters.posted_date_from, time.min)).timestamp()
            )
            clauses.append(f"posted_date_ts >= {from_ts}")
        if filters.posted_date_to is not None:
            if filters.posted_date_to == date.max:
                clauses.append("posted_date_ts IS NOT NULL")
            else:
                to_exclusive_ts = int(
                    as_utc(
                        datetime.combine(
                            filters.posted_date_to + timedelta(days=1),
                            time.min,
                        )
                    ).timestamp()
                )
                clauses.append(
                    f"(posted_date_ts IS NOT NULL AND posted_date_ts < {to_exclusive_ts})"
                )
        exp_from = _optional_non_bool_int(filters.experience_years_from)
        exp_to = _optional_non_bool_int(filters.experience_years_to)
        if exp_from is not None or exp_to is not None:
            clauses.append(_experience_filter_expression(exp_from, exp_to))

        resolved_skills = _resolve_skill_codes_for_filter(db, filters)
        if resolved_skills is not None:
            if not resolved_skills:
                return None, True
            clauses.append(_build_in_filter("governed_skill_codes", resolved_skills))

        district = str(filters.district or "").strip()
        if district:
            clauses.append(f"district = {_escape_filter_string(district)}")
        region = str(filters.region or "").strip()
        if region:
            clauses.append(f"region = {_escape_filter_string(region)}")
        location = str(filters.location or "").strip()
        if (
            location
            and not region
            and not district
            and db is not None
        ):
            if location not in locations:
                locations[location] = _location_filter(db, location)
            location_clause = locations[location]
            if not location_clause:
                return None, True
            clauses.append(location_clause)

        salary_min = _optional_non_bool_int(filters.salary_min)
        salary_max = _optional_non_bool_int(filters.salary_max)
        salary_currency = str(filters.effective_salary_currency or "").strip().upper()
        if salary_currency:
            clauses.append(
                "effective_salary_currency = "
                f"{_escape_filter_string(salary_currency)}"
            )
        elif (
            (salary_min is not None or salary_max is not None)
            and scope_currency is not None
            and not emitted_inferred_currency
        ):
            clauses.append(
                f"effective_salary_currency = {_escape_filter_string(scope_currency)}"
            )
            emitted_inferred_currency = True

        if salary_min is not None:
            clauses.append(
                f"(normalized_monthly_salary_max >= {salary_min} OR "
                f"(normalized_monthly_salary_max IS NULL AND "
                f"normalized_monthly_salary_min >= {salary_min}))"
            )
        if salary_max is not None:
            clauses.append(
                f"(normalized_monthly_salary_min <= {salary_max} OR "
                f"(normalized_monthly_salary_min IS NULL AND "
                f"normalized_monthly_salary_max <= {salary_max}))"
            )

    expression = " AND ".join(dict.fromkeys(clauses))
    if len(expression.encode()) > _MAX_SCOPE_FILTER_BYTES:
        raise SearchFilterTooBroad("Combined filters exceed the bounded query size")
    return expression or None, False


@dataclass(frozen=True)
class MeilisearchScopeSearchResult:
    hits: list[dict[str, Any]]
    total: int
    ranked_candidate_count: int | None
    facets: JobSearchFacetsSchema | None
    effective_mode: str | None = None


@dataclass(frozen=True)
class MeilisearchSimilarHit:
    doc_id: str
    db_id: str | None
    job_id: str
    title: str
    cosine_score: float
    ranking_score: float


class JobSyncResult(TypedDict):
    indexed: int
    deleted: int
    # Included for a partial batch so a missing row is not reported as synced.
    synced_ids: NotRequired[list[str]]


class MeilisearchSyncService:
    """Owns Meilisearch index configuration, document sync, search, facets, and Related Jobs."""

    def __init__(
        self,
        *,
        url: str | None = None,
        api_key: str | None = None,
        index_name: str | None = None,
        embedding_backend: str | None = None,
        gemini_api_key: str | None = None,
        onnx_model_name: str | None = None,
        vector_provider: VectorProvider | None = None,
        timeout: int = 10,
    ) -> None:
        self.url = (url or settings.meilisearch_url).rstrip("/")
        self.api_key = api_key if api_key is not None else settings.meilisearch_master_key
        self.index_name = index_name or settings.meilisearch_index_name
        self.embedding_backend = (
            embedding_backend
            if embedding_backend is not None
            else settings.embedding_backend
        ).strip().lower()
        self.gemini_api_key = (
            gemini_api_key if gemini_api_key is not None else settings.gemini_api_key
        )
        self.onnx_model_name = onnx_model_name or settings.onnx_embedding_model
        self._vector_provider = vector_provider
        self.timeout = timeout
        self._client = meilisearch.Client(self.url, self.api_key, timeout=timeout)
        self._vector_reader: Any = None
        self._vector_lookup_after = 0.0
        self._settings_applied = False
        self._lock = Lock()
        self._probe_lock = Lock()
        self._probe_until = 0.0
        self._probe_ok = False

    @property
    def client(self) -> meilisearch.Client:
        return self._client

    @property
    def index(self):
        return self._client.index(self.index_name)

    @property
    def uses_rest_embedder(self) -> bool:
        return (
            self._vector_provider is None
            and self.embedding_backend == "gemini"
            and _is_configured_secret(self.gemini_api_key)
        )

    @property
    def uses_user_provided_embedder(self) -> bool:
        return self._vector_provider is not None or self.embedding_backend == "onnx"

    @property
    def has_vector_support(self) -> bool:
        return self.uses_rest_embedder or self.uses_user_provided_embedder

    def get_vector_provider(self) -> VectorProvider | None:
        if self._vector_provider is not None:
            return self._vector_provider
        if self.embedding_backend == "onnx":
            with self._lock:
                if self._vector_provider is None:
                    self._vector_provider = OnnxEmbeddingProvider(
                        model_name=self.onnx_model_name
                    )
            return self._vector_provider
        return None

    def preload_vector_provider(self) -> bool:
        """Warm up local vector embedding runtime during startup when configured."""
        if not self.uses_user_provided_embedder:
            return False
        provider = self.get_vector_provider()
        if provider is None:
            return False
        warm_up = getattr(provider, "warm_up", None)
        if callable(warm_up):
            warm_up()
        elif hasattr(provider, "embed_query"):
            provider.embed_query("warmup")
        return True

    def is_available(self, *, force_check: bool = False) -> bool:
        """Share a short health sample across concurrent reads and crawl flushes."""
        with self._probe_lock:
            if not force_check and time_module.monotonic() < self._probe_until:
                return self._probe_ok
            try:
                probe = meilisearch.Client(self.url, self.api_key, timeout=2)
                health = probe.health()
                self._probe_ok = isinstance(health, dict) and health.get("status") == "available"
            except (MeilisearchError, requests.RequestException, OSError, ValueError) as exc:
                logger.debug("Meilisearch health check failed error_type=%s", type(exc).__name__)
                self._probe_ok = False
            lifetime = _HEALTHY_PROBE_TTL_SECONDS if self._probe_ok else _UNAVAILABLE_RETRY_SECONDS
            self._probe_until = time_module.monotonic() + lifetime
            return self._probe_ok

    def _invalidate_successful_probe(self) -> None:
        with self._probe_lock:
            if self._probe_ok:
                self._probe_until = 0.0

    def _wait_task(self, task_info: Any, *, timeout_ms: int = 30000) -> Any:
        task_uid = (
            task_info.task_uid
            if hasattr(task_info, "task_uid")
            else task_info["taskUid"]
        )
        result = self._client.wait_for_task(task_uid, timeout_in_ms=timeout_ms)
        status = getattr(result, "status", None)
        if status == "failed":
            error = getattr(result, "error", None)
            raise MeilisearchSyncError(
                f"Meilisearch task {task_uid} failed on index '{self.index_name}': {error}"
            )
        return result

    def ensure_index_settings(
        self,
        *,
        wait: bool = True,
        include_embedders: bool = True,
    ) -> dict[str, Any]:
        """Idempotently create the jobs index (primaryKey='id') and apply ADR-0006 settings."""
        desired = build_index_settings(
            embedding_backend=self.embedding_backend,
            gemini_api_key=self.gemini_api_key,
            vector_provider=self._vector_provider,
        )
        if not include_embedders and "embedders" in desired:
            desired = {k: v for k, v in desired.items() if k != "embedders"}
        try:
            self._client.get_index(self.index_name)
        except MeilisearchApiError as exc:
            if exc.code != "index_not_found":
                raise
            create_task = self._client.create_index(
                self.index_name,
                {"primaryKey": "id"},
            )
            if wait:
                self._wait_task(create_task)
        update_task = self.index.update_settings(desired)
        if wait:
            self._wait_task(update_task)
        if include_embedders:
            self._settings_applied = True
        return desired

    def delete_index(self, *, wait: bool = True) -> None:
        """Delete the managed index (primarily for test teardown)."""
        try:
            task = self._client.delete_index(self.index_name)
            if wait:
                self._wait_task(task)
        except MeilisearchApiError as exc:
            if exc.code != "index_not_found":
                raise
        finally:
            self._settings_applied = False

    def _ensure_settings_once(self) -> None:
        if not self._settings_applied:
            with self._lock:
                if not self._settings_applied:
                    try:
                        self.ensure_index_settings(wait=True)
                    except MeilisearchSyncError as exc:
                        if "vector_embedding_error" not in str(exc):
                            raise
                        logger.warning(
                            "Existing Meilisearch index '%s' has documents missing vectors; "
                            "applying non-embedder settings until `reindex_meilisearch --reset` runs.",
                            self.index_name,
                        )
                        self.ensure_index_settings(wait=True, include_embedders=False)
                        self._settings_applied = True

    def _load_batch_enrichment_maps(
        self,
        db: Session,
        job_ids: Sequence[UUID],
    ) -> tuple[
        dict[UUID, list[str]],
        dict[UUID, list[str]],
        dict[UUID, list[str]],
        dict[UUID, list[str]],
    ]:
        skill_names: dict[UUID, list[str]] = defaultdict(list)
        skill_codes: dict[UUID, list[str]] = defaultdict(list)
        classification_ids: dict[UUID, list[str]] = defaultdict(list)
        employment_codes: dict[UUID, list[str]] = defaultdict(list)

        if not job_ids:
            return skill_names, skill_codes, classification_ids, employment_codes

        table_names = _get_cached_table_names(db)

        if {
            "current_job_skill_assignments",
            "current_taxonomy_nodes",
        }.issubset(table_names):
            skill_rows = db.execute(
                select(
                    CurrentJobSkillAssignment.job_id,
                    CurrentTaxonomyNodeRecord.code,
                    CurrentTaxonomyNodeRecord.labels,
                )
                .join(
                    CurrentTaxonomyNodeRecord,
                    (
                        CurrentTaxonomyNodeRecord.taxonomy
                        == CurrentJobSkillAssignment.taxonomy
                    )
                    & (
                        CurrentTaxonomyNodeRecord.code
                        == CurrentJobSkillAssignment.skill_code
                    ),
                )
                .where(
                    CurrentJobSkillAssignment.job_id.in_(job_ids),
                    CurrentTaxonomyNodeRecord.is_active.is_(True),
                    CurrentTaxonomyNodeRecord.is_assignable.is_(True),
                )
                .order_by(
                    CurrentTaxonomyNodeRecord.sort_order,
                    CurrentTaxonomyNodeRecord.code,
                )
            ).all()
            for jid, code, labels in skill_rows:
                if code not in skill_codes[jid]:
                    skill_codes[jid].append(code)
                if isinstance(labels, dict):
                    for label in labels.values():
                        text = str(label or "").strip()
                        if text and text not in skill_names[jid]:
                            skill_names[jid].append(text)

        if {
            "job_source_classification_paths",
            "job_source_classification_path_nodes",
        }.issubset(table_names):
            cls_rows = db.execute(
                select(
                    JobSourceClassificationPath.job_id,
                    JobSourceClassificationPathNode.source_classification_id,
                )
                .join(
                    JobSourceClassificationPathNode,
                    JobSourceClassificationPathNode.path_id
                    == JobSourceClassificationPath.id,
                )
                .where(JobSourceClassificationPath.job_id.in_(job_ids))
            ).all()
            for jid, cls_id in cls_rows:
                if cls_id and cls_id not in classification_ids[jid]:
                    classification_ids[jid].append(cls_id)

        if "job_employment_types" in table_names:
            emp_rows = db.execute(
                select(
                    JobEmploymentType.job_id,
                    JobEmploymentType.employment_type_code,
                ).where(JobEmploymentType.job_id.in_(job_ids))
            ).all()
            for jid, emp_code in emp_rows:
                if emp_code and emp_code not in employment_codes[jid]:
                    employment_codes[jid].append(emp_code)

        return skill_names, skill_codes, classification_ids, employment_codes

    def _load_batch_employer_maps(
        self,
        db: Session,
        rows: Sequence[tuple[Job, Company | None]],
    ) -> tuple[dict[str, Any], dict[str, str]]:
        canonical_by_id: dict[str, Any] = {}
        industry_parent_by_code: dict[str, str] = {}
        table_names = _get_cached_table_names(db)

        canonical_ids = list(
            dict.fromkeys(
                cid
                for _job, company in rows
                if (cid := _safe_orm_attr(company, "canonical_employer_id", None))
                is not None
            )
        )
        industry_codes: set[str] = set()
        if canonical_ids and "canonical_employers" in table_names:
            ce_tbl = table(
                "canonical_employers",
                column("id", SA_UUID(as_uuid=True)),
                column("employer_kind"),
                column("primary_industry_code"),
            )
            for row in db.execute(
                select(
                    ce_tbl.c.id,
                    ce_tbl.c.employer_kind,
                    ce_tbl.c.primary_industry_code,
                ).where(ce_tbl.c.id.in_(canonical_ids))
            ).all():
                canonical_by_id[str(row[0])] = type(
                    "_CanonicalEmployerSnapshot",
                    (),
                    {
                        "id": row[0],
                        "employer_kind": row[1],
                        "primary_industry_code": row[2],
                    },
                )()
                if row[2]:
                    industry_codes.add(str(row[2]).strip())

        for _job, company in rows:
            inline_code = _safe_orm_attr(
                _safe_orm_attr(company, "canonical_employer", None),
                "primary_industry_code",
                None,
            ) or _safe_orm_attr(company, "primary_industry_code", None)
            if inline_code:
                industry_codes.add(str(inline_code).strip())

        if industry_codes and "company_industries" in table_names:
            ind_tbl = table(
                "company_industries",
                column("code"),
                column("parent_code"),
            )
            for code, parent_code in db.execute(
                select(ind_tbl.c.code, ind_tbl.c.parent_code).where(
                    ind_tbl.c.code.in_(sorted(industry_codes))
                )
            ).all():
                if code and parent_code:
                    industry_parent_by_code[str(code).strip()] = str(parent_code).strip()

        return canonical_by_id, industry_parent_by_code

    def _load_batch_social_contact_evidence_map(
        self,
        db: Session,
        job_ids: Sequence[UUID],
    ) -> dict[UUID, dict[str, Any]]:
        evidence_map: dict[UUID, dict[str, Any]] = {}
        if not job_ids:
            return evidence_map
        if "social_post_job_evidence" not in _get_cached_table_names(db):
            return evidence_map

        from app.models.social_hiring import SocialPostJobEvidence

        for row in db.execute(
            select(
                SocialPostJobEvidence.job_id,
                SocialPostJobEvidence.author_name,
                SocialPostJobEvidence.author_headline,
                SocialPostJobEvidence.author_profile_url,
                SocialPostJobEvidence.post_url,
                SocialPostJobEvidence.application_cta,
            ).where(SocialPostJobEvidence.job_id.in_(job_ids))
        ).all():
            evidence_map[row[0]] = {
                "author_name": row[1],
                "author_headline": row[2],
                "author_profile_url": row[3],
                "post_url": row[4],
                "application_cta": row[5],
            }
        return evidence_map

    def build_documents_for_rows(
        self,
        db: Session,
        rows: Sequence[tuple[Job, Company | None]],
        *,
        country_hints: Mapping[UUID, dict] | None = None,
        embed: bool = True,
        vectors: Sequence[Sequence[float] | None] | None = None,
    ) -> list[dict[str, Any]]:
        if not rows:
            return []
        job_ids = [job.id for job, _company in rows if isinstance(job.id, UUID)]
        (
            skill_names_map,
            skill_codes_map,
            cls_ids_map,
            emp_codes_map,
        ) = self._load_batch_enrichment_maps(db, job_ids)
        canonical_by_id, industry_parent_by_code = self._load_batch_employer_maps(
            db, rows
        )
        social_contact_map = self._load_batch_social_contact_evidence_map(db, job_ids)

        docs = []
        for idx, (job, company) in enumerate(rows):
            canonical_id = _safe_orm_attr(company, "canonical_employer_id", None)
            canonical_employer = (
                canonical_by_id.get(str(canonical_id))
                if canonical_id is not None
                else None
            ) or _safe_orm_attr(company, "canonical_employer", None)
            raw_ind_code = _safe_orm_attr(
                canonical_employer, "primary_industry_code", None
            ) or _safe_orm_attr(company, "primary_industry_code", None)
            parent_code = (
                industry_parent_by_code.get(str(raw_ind_code).strip())
                if raw_ind_code
                else None
            )
            job_id = job.id if isinstance(job.id, UUID) else None
            docs.append(
                build_job_document(
                    job,
                    company=company,
                    canonical_employer=canonical_employer,
                    company_industry_parent_code=parent_code,
                    governed_skills=skill_names_map.get(job_id, ()) if job_id is not None else (),
                    governed_skill_codes=skill_codes_map.get(job_id, ()) if job_id is not None else (),
                    source_classification_ids=cls_ids_map.get(job_id, ()) if job_id is not None else (),
                    employment_type_codes=emp_codes_map.get(job_id, ()) if job_id is not None else (),
                    hiring_contact_evidence=social_contact_map.get(job_id) if job_id is not None else None,
                    country_hint=country_hints.get(job_id) if (country_hints is not None and job_id is not None) else None,
                    vector=(vectors[idx] if vectors is not None else None),
                )
            )

        if embed and vectors is None:
            self._embed_documents(docs)
        return docs

    def _lookup_onnx_vectors(
        self, docs: list[dict[str, Any]], texts: list[str], *, profiles: list[bytes], dimensions: int,
        batch_size: int,
    ) -> dict[int, list[float]]:
        """Never carry forward other document fields. A miss is ordinary inference."""
        hits: dict[int, list[float]] = {}
        if self._vector_reader is None:
            self._vector_reader = meilisearch.Client(
                self.url, self.api_key, timeout=min(self.timeout, 2),
            ).index(self.index_name)
        deadline = time_module.monotonic() + 2
        for group in batched(range(len(docs)), 64):
            if time_module.monotonic() >= deadline:
                break
            positions = {docs[i]["db_id"]: i for i in group}
            result = self._vector_reader.get_documents({
                "filter": _build_in_filter("db_id", list(positions)),
                "limit": len(group),
                "fields": ["id", "db_id", indexed_vectors.SIGNATURE, "_vectors"],
                "retrieveVectors": True,
            })
            for row in result.results:
                position = positions.get(getattr(row, "db_id", None))
                if position is None:
                    continue
                vector = indexed_vectors.verified_vector(
                    row, doc=docs[position], text=texts[position], profile=profiles[position],
                    dimensions=dimensions,
                )
                if vector is not None:
                    hits[position] = vector
        # Never collapse a partial batch into a different quantization context.
        # A corrupt vector or missing document invalidates its entire ONNX call.
        for chunk in batched(range(len(docs)), batch_size):
            if any(i not in hits for i in chunk):
                for i in chunk:
                    hits.pop(i, None)
        return hits

    def _embed_documents(self, docs: list[dict[str, Any]], *, incremental: bool = False) -> None:
        if not docs or not self.uses_user_provided_embedder:
            return
        provider = self.get_vector_provider()
        if provider is None:
            return
        if (
            incremental and type(provider) is OnnxEmbeddingProvider
            and 1 < len(docs) <= provider.batch_size
        ):
            # SQL can return the very same IDs in another order after updates.
            # Canonicalize one encoder call before both signing and computing.
            # A private list preserves publication order and batch membership.
            docs = sorted(docs, key=lambda doc: str(doc.get("db_id", "")))
        texts = [_build_embedding_source_text(doc) for doc in docs]
        profiles: list[bytes] = []
        vectors: dict[int, list[float]] = {}
        if type(provider) is OnnxEmbeddingProvider and settings.onnx_reuse_indexed_vectors:
            try:
                with timed("vector_lookup"):
                    profiles = indexed_vectors.group_profiles(
                        provider.index_profile(), texts, provider.batch_size,
                    )
                    if incremental and time_module.monotonic() >= self._vector_lookup_after:
                        vectors = self._lookup_onnx_vectors(
                            docs, texts, profiles=profiles, dimensions=provider.dimensions,
                            batch_size=provider.batch_size,
                        )
            except Exception:
                # An older index, missing model metadata or a read denial must
                # never suppress a publication. Real inference/write errors propagate.
                self._vector_lookup_after = time_module.monotonic() + 60
                logger.debug("Indexed ONNX vectors unavailable, computing this batch")
        missing = [i for i in range(len(docs)) if i not in vectors]
        if missing:
            with timed("embedding"):
                computed = provider.embed_texts([texts[i] for i in missing])
            vectors.update(zip(missing, computed, strict=True))
        increment("vectors_reused", len(docs) - len(missing))
        increment("vectors_computed", len(missing))
        for i, doc in enumerate(docs):
            vector = vectors[i]
            sanitized = sanitize_finite_vector(vector)
            if sanitized is None:
                raise MeilisearchSyncError(
                    "Embedding provider returned an empty or non-finite vector"
                )
            doc["_vectors"] = {MEILISEARCH_EMBEDDER_NAME: sanitized}
            if profiles:
                doc[indexed_vectors.SIGNATURE] = indexed_vectors.signature(profiles[i], doc, texts[i], sanitized)

    @staticmethod
    def _document_query(db: Session):
        # Source payloads can be much larger than descriptions. Only two
        # legacy country hints from those payloads contribute to the index.
        foreign_defaults = tuple(site for site, code in SOURCE_DEFAULT_COUNTRY.items() if code != "HK")
        country = func.upper(func.trim(Job.country_code))
        needs_hint = or_(
            Job.country_code.is_(None),
            func.length(country) != 2,
            and_(country == "HK", Job.source_site.in_(foreign_defaults)),
        )
        return (
            db.query(
                Job, Company,
                case((needs_hint, Job.raw_data["country_code"])).label("raw_country_code"),
                case((needs_hint, Job.raw_data["country"])).label("raw_country"),
            )
            .outerjoin(Company, Company.id == Job.company_id)
            .options(
                load_only(
                    Job.id, Job.job_id, Job.is_deleted, Job.company_id, Job.source_site, Job.title,
                    Job.description, Job.location, Job.country_code, Job.salary_range, Job.salary_currency,
                    Job.effective_salary_currency, Job.currency_inferred, Job.salary_period, Job.salary_min,
                    Job.salary_max, Job.normalized_monthly_salary_min, Job.normalized_monthly_salary_max,
                    Job.experience_min_years, Job.experience_max_years, Job.experience_level,
                    Job.posted_date, Job.created_at, Job.ai_enriched_at,
                ),
                load_only(Company.id, Company.name, Company.canonical_employer_id),
            )
        )

    def _read_index_batch(self, db: Session, query, *, incremental: bool = False):
        # A caller with a transaction (e.g. an admin repair) retains control
        # of it. Otherwise release our read connection before ONNX or HTTP.
        with nullcontext() if db.in_transaction() else db.begin():
            rows = query.all()
            cursor = (rows[-1][0].created_at, rows[-1][0].id) if rows else None
            active = []
            deleted = []
            hints = {}
            for job, company, code, country in rows:
                if job.is_deleted:
                    deleted.append(str(job.id))
                    continue
                active.append((job, company))
                hints[job.id] = {"country_code": code, "country": country}
            docs = self.build_documents_for_rows(
                db, active, country_hints=hints, embed=False,
            )
        self._embed_documents(docs, incremental=incremental)
        return docs, deleted, cursor

    def _iter_index_batches(
        self, db: Session, *, batch_size: int, job_ids: Sequence[UUID] | None = None,
        company_id: UUID | None = None, incremental: bool = False,
    ):
        step = max(1, int(batch_size))
        query = self._document_query(db)
        if job_ids is not None:
            for chunk in batched(dict.fromkeys(job_ids), step):
                docs, deleted, _ = self._read_index_batch(
                    db, query.filter(Job.id.in_(chunk)), incremental=incremental,
                )
                yield docs, deleted
            return

        query = query.filter(Job.is_deleted.is_(False))
        if company_id is not None:
            query = query.filter(Job.company_id == company_id)
        # A disappearing earlier row must not shift the next page. Preserve
        # the historical creation order, with UUID as a stable tiebreaker.
        query = query.order_by(Job.created_at.asc().nulls_last(), Job.id)
        cursor = None
        while True:
            page = query
            if cursor is not None:
                stamp, last_id = cursor
                if stamp is None:
                    page = page.filter(Job.created_at.is_(None), Job.id > last_id)
                else:
                    page = page.filter(or_(
                        tuple_(Job.created_at, Job.id) > (stamp, last_id),
                        Job.created_at.is_(None),
                    ))
            docs, deleted, cursor = self._read_index_batch(db, page.limit(step), incremental=incremental)
            if not docs:
                return
            yield docs, deleted
            if len(docs) < step:
                return

    def iter_job_document_batches(
        self,
        db: Session,
        *,
        job_ids: Sequence[UUID] | None = None,
        batch_size: int = 500,
    ) -> Iterator[list[dict[str, Any]]]:
        """Yield bounded document batches for active PostgreSQL rows."""
        for docs, _ in self._iter_index_batches(db, job_ids=job_ids, batch_size=batch_size):
            if docs:
                yield docs


    def sync_documents(
        self,
        documents: Sequence[dict[str, Any]],
        *,
        wait: bool = False,
    ) -> int:
        """Directly upsert pre-built documents into Meilisearch."""
        if not documents:
            return 0
        self._ensure_settings_once()
        task = self.index.add_documents(list(documents), primary_key="id")
        if wait:
            self._wait_task(task)
        return len(documents)

    def sync_job_id(
        self,
        db: Session,
        job_id: UUID | str,
        *,
        wait: bool = False,
    ) -> bool:
        """Synchronize one job (by UUID or external job_id) to Meilisearch idempotently."""
        try:
            parsed_uuid = job_id if isinstance(job_id, UUID) else UUID(str(job_id))
        except ValueError:
            parsed_uuid = None

        predicate = Job.id == parsed_uuid if parsed_uuid is not None else Job.job_id == str(job_id)
        docs, deleted, _ = self._read_index_batch(
            db, self._document_query(db).filter(predicate), incremental=True,
        )
        if docs:
            self.sync_documents(docs, wait=wait)
            return True
        if deleted:
            self.delete_by_db_id(deleted[0], wait=wait)
        elif parsed_uuid is not None:
            self.delete_by_db_id(parsed_uuid, wait=wait)
        else:
            self.delete_job_id(str(job_id), wait=wait)
        return False

    def _delete_db_ids(self, ids: Sequence[UUID | str], *, wait: bool) -> None:
        # The SDK accepts filters for batch deletion. UUIDs avoid both external
        # key collisions and unbounded filters when a caller requests a huge batch.
        for chunk in batched(ids, _SCOPE_BATCH_SIZE):
            try:
                task = self.index.delete_documents(
                    filter=_build_in_filter("db_id", [str(uid) for uid in chunk]),
                )
            except MeilisearchApiError as exc:
                if exc.code == "index_not_found":
                    return
                raise
            if wait:
                self._wait_task(task)

    def sync_job_ids(
        self,
        db: Session,
        job_ids: Sequence[UUID],
        *,
        batch_size: int = 500,
        wait: bool = False,
    ) -> JobSyncResult:
        """Read active and soft-deleted keys together, never sending a run-sized filter."""
        unique_ids = list(dict.fromkeys(job_ids))
        if not unique_ids:
            return {"indexed": 0, "deleted": 0}
        self._ensure_settings_once()
        indexed = deleted = 0
        confirmed: set[str] = set()
        for docs, removed in self._iter_index_batches(
            db, job_ids=unique_ids, batch_size=batch_size, incremental=True,
        ):
            indexed += self.sync_documents(docs, wait=wait)
            self._delete_db_ids(removed, wait=wait)
            deleted += len(removed)
            confirmed.update(doc["db_id"] for doc in docs)
            confirmed.update(removed)
        result: JobSyncResult = {"indexed": indexed, "deleted": deleted}
        if len(confirmed) < len(unique_ids):
            result["synced_ids"] = [str(uid) for uid in unique_ids if str(uid) in confirmed]
        return result

    def sync_company_jobs(
        self,
        db: Session,
        company_id: UUID,
        *,
        batch_size: int = 500,
        wait: bool = False,
    ) -> dict[str, int]:
        """Stream active jobs of one company without collecting its full ID list."""
        indexed = 0
        for docs, _ in self._iter_index_batches(
            db, company_id=company_id, batch_size=batch_size, incremental=True,
        ):
            indexed += self.sync_documents(docs, wait=wait)
        return {"indexed": indexed, "deleted": 0}


    def delete_job_id(self, job_id: str, *, wait: bool = False) -> None:
        """Delete one job document by its raw external `job_id`."""
        try:
            task = self.index.delete_document(encode_meilisearch_doc_id(job_id))
            if wait:
                self._wait_task(task)
        except MeilisearchApiError as exc:
            if exc.code != "index_not_found":
                raise

    def delete_by_db_id(self, db_id: UUID | str, *, wait: bool = False) -> None:
        """Delete one job document by its PostgreSQL `db_id` UUID filter."""
        try:
            task = self.index.delete_documents(
                filter=f"db_id = {_escape_filter_string(str(db_id))}"
            )
            if wait:
                self._wait_task(task)
        except MeilisearchApiError as exc:
            if exc.code != "index_not_found":
                raise

    def reindex_all(
        self,
        db: Session,
        *,
        batch_size: int = 500,
        reset_index: bool = False,
        wait: bool = True,
    ) -> dict[str, int]:
        """Idempotently rebuild the Meilisearch index from all non-deleted PostgreSQL jobs."""
        deferred_embedders = False
        if reset_index:
            # Clear existing documents BEFORE enabling userProvided embedders,
            # otherwise Meilisearch rejects the settings update when legacy docs
            # lack `_vectors.default`.
            try:
                self._client.get_index(self.index_name)
            except MeilisearchApiError as exc:
                if exc.code != "index_not_found":
                    raise
            else:
                clear_task = self.index.delete_all_documents()
                if wait:
                    self._wait_task(clear_task)
            self.ensure_index_settings(wait=True)
        else:
            try:
                self.ensure_index_settings(wait=True)
            except MeilisearchSyncError as exc:
                if "vector_embedding_error" not in str(exc):
                    raise
                logger.info(
                    "Deferring embedder activation on '%s' until all documents have vectors backfilled.",
                    self.index_name,
                )
                self.ensure_index_settings(wait=True, include_embedders=False)
                deferred_embedders = True

        indexed = 0
        batches = 0
        started_at = time_module.monotonic()
        for batch_docs in self.iter_job_document_batches(db, batch_size=batch_size):
            task = self.index.add_documents(batch_docs, primary_key="id")
            if wait:
                self._wait_task(task, timeout_ms=120000)
            indexed += len(batch_docs)
            batches += 1
            if batches == 1 or batches % 10 == 0:
                elapsed = max(0.001, time_module.monotonic() - started_at)
                logger.info(
                    "Meilisearch reindex progress: batch=%d indexed=%d (%.1f docs/s)",
                    batches,
                    indexed,
                    indexed / elapsed,
                )

        deleted = 0
        if not reset_index:
            step = max(1, int(batch_size))
            last_key = None
            while True:
                query = select(Job.id).where(Job.is_deleted.is_(True))
                if last_key is not None:
                    query = query.where(Job.id > last_key)
                with nullcontext() if db.in_transaction() else db.begin():
                    chunk = [
                        uid
                        for uid in db.scalars(query.order_by(Job.id).limit(step)).all()
                        if uid is not None
                    ]
                self._delete_db_ids(chunk, wait=wait)
                deleted += len(chunk)
                if len(chunk) < step:
                    break
                last_key = chunk[-1]

        if deferred_embedders:
            self.ensure_index_settings(wait=True, include_embedders=True)

        stats = self.index.get_stats()
        total_in_index = (
            int(stats.number_of_documents)
            if hasattr(stats, "number_of_documents")
            else int(stats.get("numberOfDocuments", indexed))
        )
        return {
            "indexed": indexed,
            "deleted": deleted,
            "batches": batches,
            "total_in_index": total_in_index,
        }

    def _search_ranked_intersection(
        self,
        query_text: str,
        params: dict[str, Any],
        scope: _RankedIntersection,
    ) -> dict[str, Any]:
        """Validate bounded windows in rank order against a broad lexical layer.

        A prior layer can match more than the export limit. Probe only the IDs
        in each ranked window and stop once the public top-K is full.
        """
        options = dict(params)
        page = int(options.pop("page", 1))
        size = int(options.pop("hitsPerPage", options.pop("limit", RANKED_RESULT_LIMIT)))
        offset = int(options.pop("offset", (page - 1) * size))
        if scope.structured_filter:
            options["filter"] = scope.structured_filter
        attributes = options.get("attributesToRetrieve")
        if attributes is not None:
            options["attributesToRetrieve"] = list(dict.fromkeys([*attributes, "db_id", "job_id"]))
        matched: list[dict[str, Any]] = []
        target = min(scope.prior_total, RANKED_RESULT_LIMIT)
        index = self.index
        for start in range(0, MEILISEARCH_MAX_TOTAL_HITS, _SCOPE_BATCH_SIZE):
            window = index.search(
                query_text,
                {**options, "offset": start, "limit": _SCOPE_BATCH_SIZE},
            )
            hits = window.get("hits") or []
            membership = _membership_filter(hits)
            if membership:
                eligible = index.search(
                    scope.prior_query,
                    {
                        "matchingStrategy": "all",
                        "filter": membership,
                        "attributesToRetrieve": ["db_id", "job_id"],
                        "limit": len(hits),
                    },
                )
                accepted = {
                    hit.get("db_id") or hit.get("job_id")
                    for hit in eligible.get("hits") or []
                }
                matched.extend(
                    hit for hit in hits
                    if (hit.get("db_id") or hit.get("job_id")) in accepted
                )
            if len(matched) >= target or len(hits) < _SCOPE_BATCH_SIZE:
                break
        return {
            "hits": matched[:target][offset : offset + size],
            "totalHits": min(len(matched), target),
        }

    def search_documents(
        self,
        query: str = "",
        *,
        filter_expression: str | _RankedIntersection | None = None,
        sort: list[str] | None = None,
        facets: list[str] | None = None,
        page: int | None = None,
        hits_per_page: int | None = None,
        offset: int | None = None,
        limit: int | None = None,
        retrieval_mode: str = "lexical",
        semantic_ratio: float | None = None,
        query_vector: Sequence[float] | None = None,
        matching_strategy: str = "all",
        show_ranking_score: bool = False,
        ranking_score_threshold: float | None = None,
        attributes_to_retrieve: list[str] | None = None,
    ) -> dict[str, Any]:
        """Run a lexical, semantic, or hybrid search directly against Meilisearch."""
        params: dict[str, Any] = {}
        if isinstance(filter_expression, str) and filter_expression:
            params["filter"] = filter_expression
        if sort:
            params["sort"] = list(sort)
        if facets:
            params["facets"] = list(facets)
        if page is not None and hits_per_page is not None:
            params["page"] = int(page)
            params["hitsPerPage"] = int(hits_per_page)
        else:
            if offset is not None:
                params["offset"] = int(offset)
            if limit is not None:
                params["limit"] = int(limit)
        if matching_strategy:
            params["matchingStrategy"] = matching_strategy
        if show_ranking_score:
            params["showRankingScore"] = True
        if ranking_score_threshold is not None:
            params["rankingScoreThreshold"] = float(ranking_score_threshold)
        if attributes_to_retrieve is not None:
            params["attributesToRetrieve"] = list(attributes_to_retrieve)

        effective_query = query
        if retrieval_mode in {"semantic", "hybrid"}:
            ratio = (
                float(semantic_ratio)
                if semantic_ratio is not None
                else (1.0 if retrieval_mode == "semantic" else 0.5)
            )
            if query_vector is not None:
                params["vector"] = [float(v) for v in query_vector]
                params["hybrid"] = {
                    "embedder": MEILISEARCH_EMBEDDER_NAME,
                    "semanticRatio": ratio,
                }
                if retrieval_mode == "semantic":
                    effective_query = ""
            elif self.uses_user_provided_embedder and query.strip():
                provider = self.get_vector_provider()
                if provider is not None:
                    params["vector"] = provider.embed_query(query)
                    params["hybrid"] = {
                        "embedder": MEILISEARCH_EMBEDDER_NAME,
                        "semanticRatio": ratio,
                    }
                    if retrieval_mode == "semantic":
                        effective_query = ""
            elif self.uses_rest_embedder and query.strip():
                params["hybrid"] = {
                    "embedder": MEILISEARCH_EMBEDDER_NAME,
                    "semanticRatio": ratio,
                }

        if isinstance(filter_expression, _RankedIntersection):
            return self._search_ranked_intersection(effective_query, params, filter_expression)
        return cast(dict[str, Any], self.index.search(effective_query, params))

    def _compile_scope_search_params(
        self,
        db: Session,
        scope: JobSearchScopeSchema,
        *,
        retrieval_mode: str,
        query_vector: Sequence[float] | None = None,
    ) -> tuple[str, str | _RankedIntersection | None, bool, str, Sequence[float] | None]:
        """Return (query_text, filter_expression, impossible, effective_mode, vector)."""
        filter_expr: str | _RankedIntersection | None
        filter_expr, impossible = build_meilisearch_filter(scope, db=db)
        if impossible:
            return "", None, True, retrieval_mode, None

        if retrieval_mode == "lexical":
            query_text = _prepare_meilisearch_query_text(
                extract_meilisearch_query_text(scope)
            )
            return query_text, filter_expr, False, "lexical", None

        semantic_text = extract_semantic_query_text(scope)
        if not semantic_text:
            query_text = _prepare_meilisearch_query_text(
                extract_meilisearch_query_text(scope)
            )
            return query_text, filter_expr, False, "lexical", None

        # Guard semantic/hybrid ranked mode on actual vector support so we never
        # claim ranked vector retrieval while executing plain lexical search.
        vector_available = query_vector is not None or self.has_vector_support
        if not vector_available:
            query_text = _prepare_meilisearch_query_text(
                extract_meilisearch_query_text(scope)
            )
            return query_text, filter_expr, False, "lexical", None

        prior_query = _prepare_meilisearch_query_text(
            extract_meilisearch_query_text(scope, exclude_last_layer=True)
        )
        if prior_query:
            prior_response = self.search_documents(
                prior_query,
                filter_expression=filter_expr,
                page=1,
                hits_per_page=_SCOPE_BATCH_SIZE + 1,
                retrieval_mode="lexical",
                attributes_to_retrieve=["db_id", "job_id"],
            )
            prior_hits = prior_response.get("hits") or []
            prior_total = max(
                len(prior_hits), int(prior_response.get("totalHits") or 0)
            )
            if prior_total > _SCOPE_BATCH_SIZE or prior_total > len(prior_hits):
                filter_expr = _RankedIntersection(filter_expr, prior_query, prior_total)
            else:
                prior_filter = _membership_filter(prior_hits)
                if not prior_filter:
                    return "", None, True, retrieval_mode, None
                filter_expr = (
                    f"({filter_expr}) AND {prior_filter}"
                    if filter_expr
                    else prior_filter
                )

        vector = query_vector
        if vector is None and self.uses_user_provided_embedder:
            provider = self.get_vector_provider()
            if provider is not None:
                try:
                    vector = provider.embed_query(semantic_text)
                except (RuntimeError, OSError) as exc:
                    if self._vector_provider is not None and self.embedding_backend != "onnx":
                        raise
                    logger.warning(
                        "Local vector query embedding failed; degrading search to lexical mode: %s",
                        exc,
                    )
                    query_text = _prepare_meilisearch_query_text(
                        extract_meilisearch_query_text(scope)
                    )
                    return query_text, filter_expr, False, "lexical", None

        if self.uses_user_provided_embedder or query_vector is not None:
            sanitized_vector = sanitize_finite_vector(vector)
            if sanitized_vector is None:
                logger.warning(
                    "Empty or non-finite query embedding; falling back to lexical search"
                )
                query_text = _prepare_meilisearch_query_text(
                    extract_meilisearch_query_text(scope)
                )
                return query_text, filter_expr, False, "lexical", None
            vector = sanitized_vector

        lexical_query = (
            _prepare_meilisearch_query_text(semantic_text)
            if retrieval_mode == "hybrid"
            else semantic_text
        )
        return lexical_query, filter_expr, False, retrieval_mode, vector

    def search_scope(
        self,
        db: Session,
        scope: JobSearchScopeSchema,
        *,
        retrieval_mode: str = "lexical",
        page: int = 1,
        page_size: int = 20,
        include_facets: bool = True,
        query_vector: Sequence[float] | None = None,
        sort_by: str = "relevance",
    ) -> MeilisearchScopeSearchResult:
        """Execute a paginated multi-layer search scope on Meilisearch."""
        (
            query_text,
            filter_expr,
            impossible,
            effective_mode,
            resolved_vector,
        ) = self._compile_scope_search_params(
            db,
            scope,
            retrieval_mode=retrieval_mode,
            query_vector=query_vector,
        )
        if impossible:
            facets = (
                self.build_facets_for_scope(db, scope, retrieval_mode=effective_mode)
                if include_facets
                else None
            )
            return MeilisearchScopeSearchResult(
                hits=[],
                total=0,
                ranked_candidate_count=0 if effective_mode != "lexical" else None,
                facets=facets,
                effective_mode=effective_mode,
            )

        sort = _resolve_meilisearch_sort(
            sort_by,
            effective_mode=effective_mode,
            query_text=query_text,
        )
        is_ranked = effective_mode in {"semantic", "hybrid"}
        prefetched_facet_distribution: dict[str, dict[str, int]] | None = None
        prefetched_plan: tuple[dict[str | None, list[tuple[str, str]]], str] | None = None

        if is_ranked:
            offset = (page - 1) * page_size
            # Cap ranked retrieval cleanly at RANKED_RESULT_LIMIT (1000).
            if offset >= RANKED_RESULT_LIMIT:
                raw_response = self.search_documents(
                    query_text,
                    filter_expression=filter_expr,
                    sort=sort if effective_mode == "hybrid" else None,
                    offset=0,
                    limit=0,
                    retrieval_mode=effective_mode,
                    semantic_ratio=(
                        _SORTED_HYBRID_SEMANTIC_RATIO
                        if (sort and effective_mode == "hybrid")
                        else None
                    ),
                    ranking_score_threshold=(
                        _SORTED_HYBRID_SCORE_THRESHOLD
                        if (sort and effective_mode == "hybrid")
                        else None
                    ),
                    query_vector=resolved_vector,
                    attributes_to_retrieve=["id", "db_id", "job_id"],
                )
                estimated = _extract_total_hits(raw_response)
                total = min(estimated, RANKED_RESULT_LIMIT)
                hits: list[dict[str, Any]] = []
            else:
                effective_limit = min(page_size, RANKED_RESULT_LIMIT - offset)
                use_semantic_pool_sort = bool(sort) and effective_mode == "semantic"
                if sort and effective_mode == "hybrid":
                    # Filter out low-cosine noise when explicitly sorting hybrid search so
                    # `sort` as rankingRules[0] does not surface unrelated jobs or scan 38K vectors.
                    raw_response = self.search_documents(
                        query_text,
                        filter_expression=filter_expr,
                        sort=sort,
                        page=page,
                        hits_per_page=page_size,
                        retrieval_mode="hybrid",
                        semantic_ratio=_SORTED_HYBRID_SEMANTIC_RATIO,
                        ranking_score_threshold=_SORTED_HYBRID_SCORE_THRESHOLD,
                        query_vector=resolved_vector,
                        show_ranking_score=True,
                        attributes_to_retrieve=["id", "db_id", "job_id"],
                    )
                    estimated = _extract_total_hits(raw_response)
                    hits = list(raw_response.get("hits") or [])[:effective_limit]
                    if estimated == 0 and not hits:
                        use_semantic_pool_sort = True
                    else:
                        total = min(estimated, RANKED_RESULT_LIMIT)
                elif not use_semantic_pool_sort:
                    raw_response = self.search_documents(
                        query_text,
                        filter_expression=filter_expr,
                        sort=sort,
                        page=page,
                        hits_per_page=page_size,
                        retrieval_mode=effective_mode,
                        query_vector=resolved_vector,
                        show_ranking_score=True,
                        attributes_to_retrieve=["id", "db_id", "job_id"],
                    )
                    estimated = _extract_total_hits(raw_response)
                    total = min(estimated, RANKED_RESULT_LIMIT)
                    hits = list(raw_response.get("hits") or [])[:effective_limit]

                if use_semantic_pool_sort and sort:
                    pool_limit = min(
                        RANKED_RESULT_LIMIT,
                        max(_SORTED_SEMANTIC_POOL_SIZE, offset + page_size),
                    )
                    sort_attrs = _extract_sort_attributes(sort)
                    pool_response = self.search_documents(
                        query_text,
                        filter_expression=filter_expr,
                        sort=None,
                        offset=0,
                        limit=pool_limit,
                        retrieval_mode="semantic",
                        query_vector=resolved_vector,
                        show_ranking_score=True,
                        attributes_to_retrieve=list(
                            dict.fromkeys(["id", "db_id", "job_id", *sort_attrs])
                        ),
                    )
                    pool_hits = _sort_ranked_hits(
                        list(pool_response.get("hits") or []),
                        sort,
                    )
                    estimated = len(pool_hits)
                    total = min(estimated, RANKED_RESULT_LIMIT)
                    hits = pool_hits[offset : offset + effective_limit]
            ranked_candidate_count: int | None = min(estimated, RANKED_RESULT_LIMIT)
        else:
            piggyback_facets: list[str] | None = None
            if include_facets:
                grouped_dims, facet_query_text = self._plan_facet_groups(
                    db,
                    scope,
                    retrieval_mode="lexical",
                )
                prefetched_plan = (grouped_dims, facet_query_text)
                if facet_query_text == query_text and filter_expr in grouped_dims:
                    piggyback_facets = [
                        attr for _dim, attr in grouped_dims[filter_expr]
                    ]

            raw_response = self.search_documents(
                query_text,
                filter_expression=filter_expr,
                sort=sort,
                facets=piggyback_facets,
                page=page,
                hits_per_page=page_size,
                retrieval_mode="lexical",
                attributes_to_retrieve=["id", "db_id", "job_id"],
            )
            total = _extract_total_hits(raw_response)
            hits = list(raw_response.get("hits") or [])
            ranked_candidate_count = None
            if piggyback_facets and isinstance(raw_response.get("facetDistribution"), dict):
                prefetched_facet_distribution = raw_response["facetDistribution"]

        facets = (
            self.build_facets_for_scope(
                db,
                scope,
                retrieval_mode=effective_mode,
                _prefetched_distribution=prefetched_facet_distribution,
                _prefetched_filter_expr=filter_expr
                if prefetched_facet_distribution is not None and isinstance(filter_expr, str)
                else None,
                _prefetched_plan=prefetched_plan,
            )
            if include_facets
            else None
        )
        return MeilisearchScopeSearchResult(
            hits=hits,
            total=total,
            ranked_candidate_count=ranked_candidate_count,
            facets=facets,
            effective_mode=effective_mode,
        )

    def collect_scope_hits(
        self,
        db: Session,
        scope: JobSearchScopeSchema,
        *,
        retrieval_mode: str = "lexical",
        max_rows: int = JOB_SEARCH_EXPORT_MAX_ROWS,
        query_vector: Sequence[float] | None = None,
        sort_by: str = "relevance",
    ) -> tuple[list[dict[str, Any]], int]:
        """Collect ordered Meilisearch hits for CSV export with exact row-limit checking."""
        (
            query_text,
            filter_expr,
            impossible,
            effective_mode,
            resolved_vector,
        ) = self._compile_scope_search_params(
            db,
            scope,
            retrieval_mode=retrieval_mode,
            query_vector=query_vector,
        )
        if impossible:
            return [], 0

        is_ranked = effective_mode in {"semantic", "hybrid"}
        sort = _resolve_meilisearch_sort(
            sort_by,
            effective_mode=effective_mode,
            query_text=query_text,
        )
        fetch_cap = (
            min(max_rows + 1, RANKED_RESULT_LIMIT) if is_ranked else (max_rows + 1)
        )
        use_semantic_pool_sort = bool(sort) and effective_mode == "semantic"
        if is_ranked and sort and effective_mode == "hybrid":
            raw_response = self.search_documents(
                query_text,
                filter_expression=filter_expr,
                sort=sort,
                page=1,
                hits_per_page=fetch_cap,
                retrieval_mode="hybrid",
                semantic_ratio=_SORTED_HYBRID_SEMANTIC_RATIO,
                ranking_score_threshold=_SORTED_HYBRID_SCORE_THRESHOLD,
                query_vector=resolved_vector,
                attributes_to_retrieve=["id", "db_id", "job_id"],
            )
            hits = list(raw_response.get("hits") or [])
            estimated = _extract_total_hits(raw_response, len(hits))
            if estimated == 0 and not hits:
                use_semantic_pool_sort = True
            else:
                return hits, min(estimated, RANKED_RESULT_LIMIT)
        elif not use_semantic_pool_sort:
            raw_response = self.search_documents(
                query_text,
                filter_expression=filter_expr,
                sort=sort,
                page=1,
                hits_per_page=fetch_cap,
                retrieval_mode=effective_mode,
                query_vector=resolved_vector,
                attributes_to_retrieve=["id", "db_id", "job_id"],
            )
            hits = list(raw_response.get("hits") or [])
            estimated = _extract_total_hits(raw_response, len(hits))
            total = (
                min(estimated, RANKED_RESULT_LIMIT)
                if is_ranked
                else max(estimated, len(hits))
            )
            return hits, total

        sort_attrs = _extract_sort_attributes(sort)
        pool_limit = min(RANKED_RESULT_LIMIT, max(_SORTED_SEMANTIC_POOL_SIZE, fetch_cap))
        pool_response = self.search_documents(
            query_text,
            filter_expression=filter_expr,
            sort=None,
            offset=0,
            limit=pool_limit,
            retrieval_mode="semantic",
            query_vector=resolved_vector,
            attributes_to_retrieve=list(
                dict.fromkeys(["id", "db_id", "job_id", *sort_attrs])
            ),
        )
        sorted_hits = _sort_ranked_hits(
            list(pool_response.get("hits") or []),
            sort or (),
        )
        total = min(len(sorted_hits), RANKED_RESULT_LIMIT)
        return sorted_hits[:fetch_cap], total

    def _plan_facet_groups(
        self,
        db: Session,
        scope: JobSearchScopeSchema,
        *,
        retrieval_mode: str = "lexical",
    ) -> tuple[dict[str | None, list[tuple[str, str]]], str]:
        """Group disjunctive facet dimensions sharing an identical Meilisearch filter."""
        scope_currency = resolve_scope_effective_salary_currency(scope)
        facet_scope = scope
        if (
            self.has_vector_support
            and retrieval_mode in {"semantic", "hybrid"}
            and extract_semantic_query_text(scope)
        ):
            facet_scope = build_semantic_candidate_scope(scope)

        query_text = _prepare_meilisearch_query_text(
            extract_meilisearch_query_text(facet_scope)
        )
        dimensions = (
            ("sources", _SOURCE_FACET_FIELDS, "source_site"),
            ("employment_types", _EMPLOYMENT_TYPE_FACET_FIELDS, "employment_type_codes"),
            (
                "source_classifications",
                _CLASSIFICATION_FACET_FIELDS,
                "source_classification_ids",
            ),
            ("countries", _COUNTRY_FACET_FIELDS, "country_code"),
            (
                "company_industries",
                _COMPANY_INDUSTRY_FACET_FIELDS,
                "company_industry_codes",
            ),
            ("employer_kinds", _EMPLOYER_KIND_FACET_FIELDS, "employer_kind"),
        )
        grouped: dict[str | None, list[tuple[str, str]]] = {}
        locations: dict[str, str | None] = {}
        for dim_name, exclude_fields, facet_attr in dimensions:
            filter_expr, impossible = build_meilisearch_filter(
                facet_scope,
                db=db,
                exclude_fields=exclude_fields,
                resolved_salary_currency=scope_currency,
                _location_cache=locations,
            )
            if impossible:
                continue
            grouped.setdefault(filter_expr, []).append((dim_name, facet_attr))
        return grouped, query_text

    def build_facets_for_scope(
        self,
        db: Session,
        scope: JobSearchScopeSchema,
        *,
        retrieval_mode: str = "lexical",
        _prefetched_distribution: Mapping[str, Mapping[str, Any]] | None = None,
        _prefetched_filter_expr: str | None = None,
        _prefetched_plan: tuple[dict[str | None, list[tuple[str, str]]], str] | None = None,
    ) -> JobSearchFacetsSchema:
        """Compute disjunctive facet counts with filter deduplication in one multi_search."""
        if _prefetched_plan is not None:
            grouped_dims, query_text = _prefetched_plan
        else:
            grouped_dims, query_text = self._plan_facet_groups(
                db,
                scope,
                retrieval_mode=retrieval_mode,
            )

        counts_by_dimension: dict[str, dict[str, int]] = {
            "sources": {},
            "employment_types": {},
            "source_classifications": {},
            "countries": {},
            "company_industries": {},
            "employer_kinds": {},
        }
        queries: list[dict[str, Any]] = []
        active_groups: list[list[tuple[str, str]]] = []

        for group_filter, group_dims in grouped_dims.items():
            if (
                _prefetched_distribution is not None
                and group_filter == _prefetched_filter_expr
                and all(attr in _prefetched_distribution for _dim, attr in group_dims)
            ):
                for dim_name, facet_attr in group_dims:
                    dist = _prefetched_distribution.get(facet_attr) or {}
                    counts_by_dimension[dim_name] = {
                        str(key): int(val) for key, val in dist.items()
                    }
                continue

            q_payload: dict[str, Any] = {
                "indexUid": self.index_name,
                "q": query_text,
                "facets": [facet_attr for _dim, facet_attr in group_dims],
                "limit": 0,
                "matchingStrategy": "all",
            }
            if group_filter:
                q_payload["filter"] = group_filter
            queries.append(q_payload)
            active_groups.append(group_dims)

        if queries:
            multi_res = self._client.multi_search(queries)
            results = multi_res.get("results") or []
            for group_dims, res in zip(active_groups, results, strict=False):
                facet_dist = res.get("facetDistribution") or {}
                for dim_name, facet_attr in group_dims:
                    dist = facet_dist.get(facet_attr) or {}
                    counts_by_dimension[dim_name] = {
                        str(key): int(val) for key, val in dist.items()
                    }

        selected_sources: set[str] = set()
        for layer in scope.layers:
            if layer.structured_filters.source_site:
                selected_sources.add(layer.structured_filters.source_site)
            for site in getattr(layer.structured_filters, "source_sites", None) or ():
                if site:
                    selected_sources.add(site)
        return self._assemble_facet_schema(
            db,
            counts_by_dimension,
            selected_sources=selected_sources,
        )

    def _assemble_facet_schema(
        self,
        db: Session,
        counts: dict[str, dict[str, int]],
        *,
        selected_sources: set[str] | frozenset[str] = frozenset(),
    ) -> JobSearchFacetsSchema:
        from app.schemas.job_search import (
            ALWAYS_VISIBLE_FACET_SOURCES,
            JOB_ORIGIN_LABELS,
            JobSearchFacetOptionSchema,
            JobSearchFacetsSchema,
        )

        source_counts = counts.get("sources") or {}
        sources = [
            JobSearchFacetOptionSchema(
                id=source_site,
                label=label,
                count=source_counts.get(source_site, 0),
                order=order,
            )
            for order, (source_site, label) in enumerate(
                JOB_ORIGIN_LABELS.items(), start=1
            )
            if (
                source_site in ALWAYS_VISIBLE_FACET_SOURCES
                or source_counts.get(source_site, 0) > 0
                or source_site in selected_sources
            )
        ]

        emp_counts = counts.get("employment_types") or {}
        table_names = _get_cached_table_names(db)

        employment_types: list[JobSearchFacetOptionSchema] = []
        if "employment_types" in table_names:
            catalog = db.query(
                EmploymentType.code,
                EmploymentType.label,
                EmploymentType.sort_order,
            ).order_by(EmploymentType.sort_order)
            employment_types = [
                JobSearchFacetOptionSchema(
                    id=item.code,
                    label=item.label,
                    count=emp_counts.get(item.code, 0),
                    order=item.sort_order,
                )
                for item in catalog
            ]

        cls_counts = counts.get("source_classifications") or {}
        source_classifications: list[JobSearchFacetOptionSchema] = []
        if {
            "job_source_classification_paths",
            "job_source_classification_path_nodes",
        }.issubset(table_names):
            source_classifications = [
                JobSearchFacetOptionSchema(**entry)
                for entry in build_source_classification_facet_entries(
                    db, counts=cls_counts
                )
            ]

        country_labels = {"HK": "Hong Kong", "SG": "Singapore"}
        country_counts = counts.get("countries") or {}
        countries = [
            JobSearchFacetOptionSchema(
                id=code,
                label=country_labels.get(code, code),
                count=count,
                order=idx,
            )
            for idx, (code, count) in enumerate(
                sorted(country_counts.items()), start=1
            )
            if count > 0
        ]

        industry_counts = counts.get("company_industries") or {}
        company_industries: list[JobSearchFacetOptionSchema] = []
        if "company_industries" in table_names:
            ind_tbl = table(
                "company_industries",
                column("code"),
                column("parent_code"),
                column("name_en"),
                column("level"),
                column("sort_order"),
            )
            try:
                ind_rows = db.execute(
                    select(
                        ind_tbl.c.code,
                        ind_tbl.c.parent_code,
                        ind_tbl.c.name_en,
                        ind_tbl.c.level,
                    ).order_by(ind_tbl.c.level, ind_tbl.c.sort_order, ind_tbl.c.code)
                ).all()
                for idx, (code, parent_code, name_en, level) in enumerate(
                    ind_rows, start=1
                ):
                    code_str = str(code)
                    company_industries.append(
                        JobSearchFacetOptionSchema(
                            id=code_str,
                            label=str(name_en or code_str),
                            count=industry_counts.get(code_str, 0),
                            order=idx,
                            parent_id=str(parent_code) if parent_code else None,
                            level=str(level) if level is not None else None,
                        )
                    )
            except SQLAlchemyError:
                company_industries = []
        if not company_industries and industry_counts:
            company_industries = [
                JobSearchFacetOptionSchema(
                    id=code,
                    label=code,
                    count=count,
                    order=idx,
                )
                for idx, (code, count) in enumerate(
                    sorted(industry_counts.items()), start=1
                )
                if count > 0
            ]

        employer_kind_labels = {
            "direct": "Direct Employers",
            "agency": "Recruitment Agencies",
        }
        employer_kind_counts = counts.get("employer_kinds") or {}
        employer_kinds = [
            JobSearchFacetOptionSchema(
                id=kind,
                label=label,
                count=employer_kind_counts.get(kind, 0),
                order=idx,
            )
            for idx, (kind, label) in enumerate(employer_kind_labels.items(), start=1)
        ]

        return JobSearchFacetsSchema(
            sources=sources,
            employment_types=employment_types,
            source_classifications=source_classifications,
            countries=countries,
            company_industries=company_industries,
            employer_kinds=employer_kinds,
        )

    def get_similar_jobs(
        self,
        source_job_id: str,
        *,
        limit: int = 50,
        offset: int = 0,
        filter_expression: str | None = None,
        embedder: str = MEILISEARCH_EMBEDDER_NAME,
    ) -> list[MeilisearchSimilarHit]:
        """Query Meilisearch `similar` vector endpoint for Related Jobs candidates."""
        if limit <= 0:
            return []
        params: dict[str, Any] = {
            "id": encode_meilisearch_doc_id(source_job_id),
            "embedder": embedder,
            "limit": int(limit),
            "offset": int(offset),
            "showRankingScore": True,
            "attributesToRetrieve": ["id", "db_id", "job_id", "title"],
        }
        if filter_expression:
            params["filter"] = filter_expression

        try:
            response = self.index.get_similar_documents(params)
        except MeilisearchApiError as exc:
            if exc.code in {
                "not_found_similar_id",
                "invalid_similar_id",
                "index_not_found",
                "invalid_similar_embedder",
            }:
                return []
            raise

        hits: list[MeilisearchSimilarHit] = []
        for item in response.get("hits") or []:
            raw_score = item.get("_rankingScore")
            try:
                ranking_score = float(raw_score) if raw_score is not None else 0.5
            except (TypeError, ValueError):
                ranking_score = 0.5
            if not math.isfinite(ranking_score):
                ranking_score = 0.5
            # Meilisearch vector _rankingScore = (1 + cosine_similarity) / 2.
            cosine_score = max(0.0, min(1.0, (2.0 * ranking_score) - 1.0))
            hits.append(
                MeilisearchSimilarHit(
                    doc_id=str(item.get("id", "")),
                    db_id=str(item["db_id"]) if item.get("db_id") else None,
                    job_id=str(item.get("job_id") or item.get("id") or ""),
                    title=str(item.get("title") or ""),
                    cosine_score=cosine_score,
                    ranking_score=ranking_score,
                )
            )
        return hits


_default_service_lock = Lock()
_default_service: MeilisearchSyncService | None = None


def get_meilisearch_service() -> MeilisearchSyncService:
    """Return the process-wide default MeilisearchSyncService."""
    global _default_service
    if _default_service is not None:
        return _default_service
    with _default_service_lock:
        if _default_service is None:
            _default_service = MeilisearchSyncService()
    return _default_service


def reset_default_meilisearch_service() -> None:
    """Reset the cached default singleton (useful in tests after env overrides)."""
    global _default_service
    with _default_service_lock:
        _default_service = None


_SyncResult = TypeVar("_SyncResult")


def _try_index_write(
    db: Session | None,
    service: MeilisearchSyncService | None,
    action: str,
    write: Callable[[MeilisearchSyncService], _SyncResult],
    fallback: _SyncResult,
) -> _SyncResult:
    """Index committed data without letting an outage break the write response."""
    if service is None and db is not None and (not isinstance(db, Session) or _is_sqlite_session(db)):
        return fallback
    caller_transaction = isinstance(db, Session) and db.in_transaction()
    target = service
    try:
        if target is None:
            target = get_meilisearch_service()
            if not target.is_available():
                return fallback
        return write(target)
    except (
        SQLAlchemyError, MeilisearchError, requests.RequestException, OSError, RuntimeError, ValueError,
    ) as exc:
        # Never hide an aborted transaction owned by a caller, nor roll back
        # their writes. Our normal post-commit reads own their transaction.
        if caller_transaction and isinstance(exc, SQLAlchemyError):
            raise
        if not caller_transaction and isinstance(db, Session) and db.in_transaction():
            db.rollback()
        if isinstance(target, MeilisearchSyncService) and isinstance(
            exc, (MeilisearchCommunicationError, MeilisearchTimeoutError, requests.RequestException),
        ):
            target._invalidate_successful_probe()
        logger.warning("Meilisearch %s failed error_type=%s", action, type(exc).__name__)
        return fallback


def sync_job_id_best_effort(
    db: Session,
    job_id: UUID | str,
    *,
    service: MeilisearchSyncService | None = None,
) -> bool:
    return _try_index_write(
        db, service, "job sync", lambda target: target.sync_job_id(db, job_id, wait=False), False,
    )


def sync_job_ids_best_effort(
    db: Session,
    job_ids: Sequence[UUID],
    *,
    service: MeilisearchSyncService | None = None,
) -> JobSyncResult:
    fallback: JobSyncResult = {"indexed": 0, "deleted": 0}
    if not job_ids:
        return fallback
    return _try_index_write(
        db, service, "batch sync", lambda target: target.sync_job_ids(db, job_ids, wait=False),
        fallback,
    )


def sync_company_jobs_best_effort(
    db: Session,
    company_id: UUID,
    *,
    service: MeilisearchSyncService | None = None,
) -> dict[str, int]:
    return _try_index_write(
        db, service, "company sync", lambda target: target.sync_company_jobs(db, company_id, wait=False),
        {"indexed": 0, "deleted": 0},
    )


def delete_job_id_best_effort(
    job_id: str,
    *,
    db: Session | None = None,
    service: MeilisearchSyncService | None = None,
) -> bool:
    if not isinstance(job_id, str) or not job_id.strip():
        return False

    def remove(target: MeilisearchSyncService) -> bool:
        target.delete_job_id(job_id, wait=False)
        return True

    return _try_index_write(db, service, "job deletion", remove, False)


_SUPPRESS_POST_COMMIT_SYNC_KEY = "_meilisearch_suppress_post_commit_sync"
DEFAULT_BULK_MEILISEARCH_BATCH_SIZE = 25


@contextmanager
def suppress_post_commit_meilisearch_sync(db: Session):
    """Suppress per-item after_commit Meilisearch syncs inside a bulk write session."""
    info = getattr(db, "info", None)
    if not isinstance(info, dict):
        yield
        return
    previous = bool(info.get(_SUPPRESS_POST_COMMIT_SYNC_KEY, False))
    info[_SUPPRESS_POST_COMMIT_SYNC_KEY] = True
    try:
        yield
    finally:
        info[_SUPPRESS_POST_COMMIT_SYNC_KEY] = previous
        if not previous:
            info.pop(_SUPPRESS_POST_COMMIT_SYNC_KEY, None)


def _coerce_sync_count(value: Any) -> int | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, float) and (not math.isfinite(value) or not value.is_integer()):
        return None
    try:
        return int(value)
    except (TypeError, ValueError, OverflowError):
        return None


class BatchedMeilisearchSyncBuffer:
    """Thread-safe batching buffer for bulk crawl Meilisearch synchronization (ADR-0016)."""

    def __init__(
        self,
        *,
        batch_size: int = DEFAULT_BULK_MEILISEARCH_BATCH_SIZE,
        session_factory: Callable[[], Session] | None = None,
        sync_fn: Callable[[Session | None, Sequence[UUID]], Any] | None = None,
        manages_own_session: bool = False,
    ) -> None:
        if isinstance(batch_size, bool) or (
            isinstance(batch_size, float)
            and (not math.isfinite(batch_size) or not batch_size.is_integer())
        ):
            raise ValueError("batch_size must be an integer")
        self.batch_size = max(int(batch_size), 1)
        self._session_factory = session_factory
        self._sync_fn = sync_fn
        self._manages_own_session = bool(manages_own_session)
        self._lock = Lock()
        self._pending: dict[UUID, None] = {}
        self._retry: dict[UUID, None] = {}
        self.total_flushed = 0
        self.flush_calls = 0

    @property
    def pending_count(self) -> int:
        with self._lock:
            return len(self._pending) + len(self._retry)

    @property
    def available_batch_slots(self) -> int:
        """Capacity until the next automatic flush. Retries use the final drain."""
        with self._lock:
            return self.batch_size - len(self._pending)

    def add(self, job_id: UUID | str | None) -> int:
        if job_id is None:
            return 0
        try:
            parsed = job_id if isinstance(job_id, UUID) else UUID(str(job_id))
        except (TypeError, ValueError):
            return 0

        with self._lock:
            self._retry.pop(parsed, None)
            self._pending[parsed] = None
            if len(self._pending) < self.batch_size:
                return 0
            batch = list(self._pending)
            self._pending.clear()
        return self._flush_batch(batch)

    def flush(self) -> int:
        # Take a finite snapshot. Failed or interrupted IDs are restored to
        # `_retry` for the next explicit flush, never in a tight loop.
        with self._lock:
            retry, pending = self._retry, self._pending
            self._retry, self._pending = {}, {}
        batches = [list(batch) for batch in batched(retry | pending, self.batch_size)]
        total = 0
        completed = 0
        try:
            for batch in batches:
                total += self._flush_batch(batch)
                completed += 1
        except BaseException:
            remaining = [key for batch in batches[completed:] for key in batch]
            if remaining:
                with self._lock:
                    for key in remaining:
                        if key not in self._pending:
                            self._retry[key] = None
            raise
        return total

    @timed("index")
    def _send_batch(self, batch: list[UUID]):
        if self._manages_own_session and self._sync_fn is not None:
            return self._sync_fn(None, batch)
        sync_fn = self._sync_fn or sync_job_ids_best_effort
        session_factory = self._session_factory
        if session_factory is None:
            from app.database import SessionLocal

            session_factory = SessionLocal
        db = session_factory()
        try:
            return sync_fn(db, batch)
        finally:
            db.close()

    def _flush_batch(self, batch: list[UUID]) -> int:
        if not batch:
            return 0
        confirmed = set(batch)
        try:
            outcome = self._send_batch(batch)
            if isinstance(outcome, Mapping):
                keys = outcome.get("synced_ids", outcome.get("job_ids"))
                if keys is not None:
                    if isinstance(keys, (str, bytes, bytearray)):
                        confirmed.clear()
                    else:
                        reported = {str(value) for value in keys}
                        confirmed = {value for value in batch if str(value) in reported}
                else:
                    raw_count = outcome.get("synced_count")
                    if raw_count is not None:
                        count = _coerce_sync_count(raw_count)
                    else:
                        indexed = _coerce_sync_count(outcome.get("indexed") or 0)
                        deleted = _coerce_sync_count(outcome.get("deleted") or 0)
                        count = (
                            indexed + deleted
                            if indexed is not None and deleted is not None
                            else None
                        )
                    if count != len(batch):
                        confirmed.clear()
        except Exception as exc:  # Search is best effort after durable publication.
            confirmed.clear()
            logger.warning(
                "Batched Meilisearch sync failed count=%s error_type=%s", len(batch), type(exc).__name__,
            )
        with self._lock:
            self.flush_calls += 1
            self.total_flushed += len(confirmed)
            for key in batch:
                if key in confirmed:
                    self._retry.pop(key, None)
                elif key not in self._pending:
                    self._retry[key] = None
        return len(confirmed)


    def __enter__(self) -> "BatchedMeilisearchSyncBuffer":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.flush()

    async def __aenter__(self) -> "BatchedMeilisearchSyncBuffer":
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        from app.utils.async_work import run_sync_step

        await run_sync_step(self.flush)


def _mark_search_sync_committed(db: Session) -> None:
    # SQLAlchemy emits after_commit for SAVEPOINTs too. The owning connection
    # is still checked out here, so never open a second session in this hook.
    db.info[_POST_COMMIT_READY_KEY] = db.get_nested_transaction() or db.get_transaction()


def _finish_search_sync(db: Session, transaction: SessionTransaction) -> None:
    committed = db.info.get(_POST_COMMIT_READY_KEY) is transaction
    if committed:
        db.info.pop(_POST_COMMIT_READY_KEY, None)
    publish = committed and not db.info.get(_SUPPRESS_POST_COMMIT_SYNC_KEY)

    def resolve(key: str) -> list[UUID]:
        by_transaction = db.info.get(key)
        if not by_transaction:
            return []
        ids = by_transaction.pop(transaction, {})
        if publish and ids and transaction.parent is not None:
            by_transaction.setdefault(transaction.parent, {}).update(ids)
        if not by_transaction:
            db.info.pop(key, None)
        return list(ids) if publish and transaction.parent is None else []

    # Rollback and close discard only this transaction's pending work. Nested
    # commits inherit the parent's fate and preserve insertion order.
    jobs = resolve(_POST_COMMIT_JOB_IDS_KEY)
    companies = resolve(_POST_COMMIT_COMPANY_IDS_KEY)
    if not jobs and not companies:
        return
    try:
        target = get_meilisearch_service()
        if not target.is_available():
            return
        with Session(bind=db.get_bind()) as sync_session:
            if jobs:
                sync_job_ids_best_effort(sync_session, jobs, service=target)
            for company_id in companies:
                sync_company_jobs_best_effort(sync_session, company_id, service=target)
    except (
        SQLAlchemyError,
        MeilisearchError,
        requests.RequestException,
        OSError,
        RuntimeError,
        ValueError,
    ) as exc:
        logger.warning("Post-commit Meilisearch sync failed error_type=%s", type(exc).__name__)


def _schedule_search_sync(db: Session, key: str, value: UUID) -> None:
    if _is_sqlite_session(db) or db.info.get(_SUPPRESS_POST_COMMIT_SYNC_KEY):
        return
    if not db.info.get(_POST_COMMIT_HOOK_INSTALLED_KEY):
        event.listen(db, "after_commit", _mark_search_sync_committed)
        event.listen(db, "after_transaction_end", _finish_search_sync)
        db.info[_POST_COMMIT_HOOK_INSTALLED_KEY] = True
    transaction = db.get_nested_transaction() or db.get_transaction() or db.begin()
    db.info.setdefault(key, {}).setdefault(transaction, {})[value] = None


def schedule_post_commit_job_sync(db: Session, job_id: UUID) -> None:
    """Queue a Job UUID to sync to Meilisearch once the outer transaction commits."""
    _schedule_search_sync(db, _POST_COMMIT_JOB_IDS_KEY, job_id)


def schedule_post_commit_company_sync(db: Session, company_id: UUID) -> None:
    """Queue a Company UUID to re-sync its jobs to Meilisearch once committed."""
    _schedule_search_sync(db, _POST_COMMIT_COMPANY_IDS_KEY, company_id)


def build_source_classification_facet_entries(
    db: Session,
    *,
    counts: Mapping[str, int] | None = None,
) -> list[dict[str, Any]]:
    """Build deduplicated Source Category catalog entries with human-readable labels."""
    rows = get_cached_source_classification_catalog_rows(db)
    resolved_counts = counts or {}
    entries: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    current_path_id = None
    breadcrumb: list[str] = []
    parent_id: str | None = None
    for row in rows:
        if row.id != current_path_id:
            current_path_id = row.id
            breadcrumb = []
            parent_id = None
        classification_id = row.source_classification_id
        label = resolve_source_classification_label(
            classification_id,
            row.label,
            row.registry_label,
        )
        breadcrumb.append(label)
        if classification_id not in seen_ids:
            seen_ids.add(classification_id)
            entries.append(
                {
                    "id": classification_id,
                    "label": label,
                    "count": resolved_counts.get(classification_id, 0),
                    "order": len(entries) + 1,
                    "parent_id": parent_id,
                    "level": str(row.native_depth),
                    "source": row.source_site,
                    "path": " / ".join(breadcrumb),
                }
            )
        parent_id = classification_id
    return entries


__all__ = [
    "MEILISEARCH_EMBEDDER_NAME",
    "MEILISEARCH_FILTERABLE_ATTRIBUTES",
    "MEILISEARCH_MAX_TOTAL_HITS",
    "MEILISEARCH_NON_SEPARATOR_TOKENS",
    "MEILISEARCH_RANKING_RULES",
    "MEILISEARCH_SEARCHABLE_ATTRIBUTES",
    "MEILISEARCH_SORTABLE_ATTRIBUTES",
    "MEILISEARCH_SYNONYMS",
    "MEILISEARCH_TYPO_TOLERANCE",
    "BatchedMeilisearchSyncBuffer",
    "DEFAULT_BULK_MEILISEARCH_BATCH_SIZE",
    "DeterministicHashVectorProvider",
    "GeminiEmbeddingProvider",
    "MeilisearchScopeSearchResult",
    "MeilisearchSimilarHit",
    "MeilisearchSyncError",
    "MeilisearchSyncService",
    "OnnxEmbeddingProvider",
    "VectorProvider",
    "_get_cached_table_names",
    "_prepare_meilisearch_query_text",
    "_resolve_meilisearch_sort",
    "build_gemini_rest_embedder_config",
    "build_index_settings",
    "build_job_document",
    "build_meilisearch_filter",
    "build_user_provided_embedder_config",
    "delete_job_id_best_effort",
    "encode_meilisearch_doc_id",
    "get_meilisearch_service",
    "invalidate_table_names_cache",
    "reset_default_meilisearch_service",
    "resolve_effective_salary_currency_filter",
    "resolve_scope_effective_salary_currency",
    "schedule_post_commit_company_sync",
    "schedule_post_commit_job_sync",
    "suppress_post_commit_meilisearch_sync",
    "sync_company_jobs_best_effort",
    "sync_job_id_best_effort",
    "sync_job_ids_best_effort",
]
