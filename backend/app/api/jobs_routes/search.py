from __future__ import annotations

import contextvars
import logging
import re
from datetime import date
from typing import Any, List, Literal, Optional, Sequence
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query
from fastapi.exceptions import RequestValidationError
from pydantic import ValidationError
from sqlalchemy import (
    UUID as SA_UUID,
    and_,
    column,
    false,
    func,
    not_,
    or_,
    select,
    table,
    true,
)
from sqlalchemy.orm import Session, selectinload

from app.api.job_search_parser import (
    ParsedSearchClause,
    SearchExpressionError,
    parse_search_expression,
)
from app.api.query_limits import POSTGRESQL_MAX_LIMIT, query_page_offset
from app.config import settings
from app.database import get_db
from app.job_intelligence.current_taxonomies import (
    CurrentTaxonomyReadError,
    CurrentTaxonomyReader,
)
from app.job_intelligence.read_state import read_job_intelligence_states
from app.job_intelligence.source_attributes import SourceJobAttributes
from app.models import CanonicalEmployer, Company, Job
from app.models.current_taxonomy import CurrentTaxonomyNodeRecord
from app.models.source_job_attributes import (
    EmploymentType,
    JobEmploymentType,
    JobSourceClassificationPath,
)
from app.schemas import JobSchema
from app.search.experience_bounds import experience_levels_matching_window
from app.schemas.job import AlternateJobSourceSchema
from app.schemas.job_search import (
    JOB_ORIGIN_LABELS,
    EmployerKindFilter,
    EmploymentTypeOption,
    FilterOptionsResponse,
    JobSearchFacetsRequestSchema,
    JobSearchFacetsSchema,
    JobSearchFiltersSchema,
    JobSearchLayerSchema,
    JobSearchLayerSummarySchema,
    JobSearchRequestSchema,
    JobSearchResponse,
    JobSearchScopeSchema,
    JobSearchSortBy,
    JobWithCompanySchema,
    LocationHierarchyItem,
    SourceClassificationOption,
    SourceSiteFilter,
)
from app.search.browser_page_query import prepare_browser_page_query
from app.search.deterministic_order import apply_deterministic_lexical_order
from app.search.meilisearch_service import (
    _get_cached_table_names,
    _lookup_company_canonical_employer_id,
    _safe_orm_attr,
    build_source_classification_facet_entries,
    expand_company_industry_codes,
    resolve_effective_salary_currency_filter,
    resolve_scope_effective_salary_currency,
)
from app.search.posted_date_filters import apply_posted_date_filters
from app.services.job_search_facets import JobSearchFacets
from app.search.source_classification_labels import (
    is_raw_source_classification_label,
    resolve_source_classification_label,
)
from app.services.retrieval_client import (
    RetrievalClient,
    RetrievalClientResponseError,
    RetrievalClientUnavailableError,
    retrieval_api_invalid_response_detail,
)
from app.utils.async_work import run_sync_step
from app.utils.job_urls import build_job_url
from app.utils.sql_patterns import escape_like_literal
from app.utils.location_normalizer import (
    DISTRICT_TO_REGION,
    HK_REGION_ORDER,
    REGION_ORDER,
    REGION_OTHER,
    SG_DISTRICT_TO_REGION,
    SG_REGION_ORDER,
    SG_SPECIAL_REGION_VALUES,
    SPECIAL_REGION_VALUES,
    normalize_location,
)
from app.utils.salary_currency import (
    SOURCE_DEFAULT_COUNTRY,
    resolve_effective_salary_and_monthly,
)

router = APIRouter()
logger = logging.getLogger(__name__)
SOURCE_SITE_LABELS = JOB_ORIGIN_LABELS
_CURRENT_FOLD_DUPLICATES: contextvars.ContextVar[bool] = contextvars.ContextVar(
    "_current_fold_duplicates",
    default=True,
)


def _source_attribute_load_options(*, include_labels: bool = False):
    options = [
        selectinload(Job.source_classification_paths).options(
            selectinload(JobSourceClassificationPath.nodes),
        ),
        selectinload(Job.employment_type_assignments).joinedload(
            JobEmploymentType.employment_type
        ),
    ]
    if include_labels:
        options.append(selectinload(Job.source_employment_labels))
    return tuple(options)


def _validate_scope_expressions(
    request: JobSearchRequestSchema | JobSearchFacetsRequestSchema,
) -> None:
    for layer in request.scope.layers:
        try:
            parse_search_expression(layer.text_expression)
        except SearchExpressionError as exc:
            raise HTTPException(status_code=422, detail=exc.to_dict()) from exc


def _build_location_hierarchy(
    raw_locations: Sequence[str | tuple[str, str | None, str | None]],
) -> List[LocationHierarchyItem]:
    districts_by_region: dict[str, set[str]] = {
        region: set() for region in REGION_ORDER
    }

    for entry in raw_locations:
        if isinstance(entry, str):
            raw_location, country_code, source_site = entry, None, None
        else:
            raw_location, country_code, source_site = entry[0], entry[1], entry[2]
        normalized = normalize_location(
            raw_location,
            country_code=country_code,
            source_site=source_site,
        )
        if normalized.region not in districts_by_region:
            districts_by_region[normalized.region] = set()
        if normalized.district:
            districts_by_region[normalized.region].add(normalized.district)

    return [
        LocationHierarchyItem(
            region=region,
            districts=sorted(districts_by_region.get(region, set())),
        )
        for region in REGION_ORDER
    ]


_HK_REGIONS = frozenset(HK_REGION_ORDER) - {REGION_OTHER}
_SG_REGIONS = frozenset(SG_REGION_ORDER) - {REGION_OTHER}
_HK_DISTRICTS_LOWER = frozenset(d.casefold() for d in DISTRICT_TO_REGION)
_SG_DISTRICTS_LOWER = frozenset(d.casefold() for d in SG_DISTRICT_TO_REGION)


def _location_matches_token(column_expr, token: str):
    escaped = escape_like_literal(token)
    return or_(
        column_expr.ilike(escaped, escape="\\"),
        column_expr.ilike(f"{escaped},%", escape="\\"),
        column_expr.ilike(f"%,{escaped}", escape="\\"),
        column_expr.ilike(f"%, {escaped}", escape="\\"),
        column_expr.ilike(f"%,{escaped},%", escape="\\"),
        column_expr.ilike(f"%, {escaped},%", escape="\\"),
    )


def _job_country_scope_clause(country_code: str):
    country_col = getattr(Job, "country_code", None)
    if country_col is not None:
        return country_col == country_code
    if country_code == "SG":
        return Job.source_site == "jobstreet_sg"
    if country_code == "HK":
        return Job.source_site != "jobstreet_sg"
    return true()


def _location_matches_district(
    column_expr,
    district: str,
    *,
    country_code: str | None = None,
):
    token_match = _location_matches_token(column_expr, district)
    inferred_country = country_code
    if inferred_country is None:
        lowered = district.strip().casefold()
        in_hk = lowered in _HK_DISTRICTS_LOWER
        in_sg = lowered in _SG_DISTRICTS_LOWER
        if in_sg and not in_hk:
            inferred_country = "SG"
        elif in_hk and not in_sg:
            inferred_country = "HK"
    if inferred_country in {"HK", "SG"}:
        return and_(_job_country_scope_clause(inferred_country), token_match)
    return token_match


def _all_special_region_values() -> dict[str, str]:
    merged = dict(SPECIAL_REGION_VALUES)
    for key, value in SG_SPECIAL_REGION_VALUES.items():
        merged.setdefault(key, value)
    return merged


def _all_district_to_region() -> dict[str, str]:
    merged = dict(DISTRICT_TO_REGION)
    merged.update(SG_DISTRICT_TO_REGION)
    return merged


def _recognized_non_other_location_for_country(
    column_expr,
    *,
    special_values: dict[str, str],
    district_map: dict[str, str],
):
    exact_values = [
        raw_value
        for raw_value, normalized_value in special_values.items()
        if normalized_value != REGION_OTHER
    ]
    clauses = [_location_matches_token(column_expr, raw_value) for raw_value in exact_values]
    clauses.extend(
        _location_matches_token(column_expr, district) for district in district_map
    )
    return or_(*clauses) if clauses else false()


def _recognized_non_other_location(column_expr):
    return _recognized_non_other_location_for_country(
        column_expr,
        special_values=_all_special_region_values(),
        district_map=_all_district_to_region(),
    )


def _location_matches_region(
    column_expr,
    region: str,
    *,
    country_code: str | None = None,
):
    if region == REGION_OTHER:
        sg_other_values = [
            raw_value
            for raw_value, normalized_value in SG_SPECIAL_REGION_VALUES.items()
            if normalized_value == REGION_OTHER
        ]
        hk_other_values = [
            raw_value
            for raw_value, normalized_value in SPECIAL_REGION_VALUES.items()
            if normalized_value == REGION_OTHER
        ]
        sg_non_other = _recognized_non_other_location_for_country(
            column_expr,
            special_values=SG_SPECIAL_REGION_VALUES,
            district_map=SG_DISTRICT_TO_REGION,
        )
        hk_non_other = _recognized_non_other_location_for_country(
            column_expr,
            special_values=SPECIAL_REGION_VALUES,
            district_map=DISTRICT_TO_REGION,
        )
        sg_other_clause = and_(
            _job_country_scope_clause("SG"),
            or_(
                column_expr.is_(None),
                column_expr == "",
                *[
                    column_expr.ilike(escape_like_literal(val), escape="\\")
                    for val in sg_other_values
                ],
                not_(sg_non_other),
            ),
        )
        hk_other_clause = and_(
            not_(_job_country_scope_clause("SG")),
            or_(
                column_expr.is_(None),
                column_expr == "",
                *[
                    column_expr.ilike(escape_like_literal(val), escape="\\")
                    for val in hk_other_values
                ],
                not_(hk_non_other),
            ),
        )
        if country_code == "SG":
            return sg_other_clause
        if country_code == "HK":
            return hk_other_clause
        return or_(sg_other_clause, hk_other_clause)

    if region in _SG_REGIONS:
        special_values = SG_SPECIAL_REGION_VALUES
        district_map = SG_DISTRICT_TO_REGION
        scoped_country = "SG"
    elif region in _HK_REGIONS:
        special_values = SPECIAL_REGION_VALUES
        district_map = DISTRICT_TO_REGION
        scoped_country = "HK"
    else:
        special_values = _all_special_region_values()
        district_map = _all_district_to_region()
        scoped_country = country_code or ""

    exact_values = [
        raw_value
        for raw_value, normalized_value in special_values.items()
        if normalized_value == region
    ]
    clauses = [_location_matches_token(column_expr, raw_value) for raw_value in exact_values]
    clauses.extend(
        _location_matches_token(column_expr, district)
        for district, district_region in district_map.items()
        if district_region == region
    )
    if not clauses:
        return false()
    region_match = or_(*clauses)
    if scoped_country in {"HK", "SG"}:
        return and_(_job_country_scope_clause(scoped_country), region_match)
    return region_match


def parse_search_tokens(query: Optional[str]) -> list[str]:
    """Normalize a raw query string into non-empty comma/space separated tokens."""
    if not query:
        return []

    return [token for token in re.split(r"[\s,]+", query.strip()) if token]


def _build_experience_query_window(
    experience_years_from: Optional[int],
    experience_years_to: Optional[int],
):
    # Inclusive query window: [from, to]. Any side may be unbounded (None).
    return (experience_years_from, experience_years_to)


def _build_job_experience_window(job_min_years_column, job_max_years_column):
    # Inclusive job window: [min, max]. Any side may be unbounded (NULL).
    return (job_min_years_column, job_max_years_column)


def _experience_windows_overlap_clause(query_window, job_window, job_level_column):
    """
    Build an overlap clause between a query window and a job window.

    Semantics:
    - Jobs with explicit numeric bounds (`min` or `max` non-NULL) match when
      their inclusive `[min, max]` interval overlaps `[query_from, query_to]`.
    - Jobs with both numeric bounds NULL participate via canonical seniority
      fallback bounds (including virtual `[0, 1]` for `"not_specified"`),
      while genuinely unknown (`experience_level IS NULL`) jobs remain excluded.
    """
    query_from, query_to = query_window
    job_min_years, job_max_years = job_window
    has_explicit_bounds = or_(
        job_min_years.is_not(None),
        job_max_years.is_not(None),
    )
    no_explicit_bounds = and_(
        job_min_years.is_(None),
        job_max_years.is_(None),
    )
    matching_levels = experience_levels_matching_window(query_from, query_to)

    explicit_clauses = [has_explicit_bounds]
    if query_from is not None:
        explicit_clauses.append(
            or_(
                job_max_years.is_(None),
                job_max_years >= query_from,
            )
        )
    if query_to is not None:
        explicit_clauses.append(
            or_(
                job_min_years.is_(None),
                job_min_years <= query_to,
            )
        )
    explicit_branch = and_(*explicit_clauses)

    if not matching_levels:
        return explicit_branch

    return or_(
        explicit_branch,
        and_(
            no_explicit_bounds,
            job_level_column.in_(matching_levels),
        ),
    )


def _normalize_code_list(values: Optional[List[str]]) -> tuple[str, ...]:
    normalized: list[str] = []
    for raw_value in values or []:
        value = str(raw_value or "").strip()
        if not value:
            continue
        if value not in normalized:
            normalized.append(value)
    return tuple(normalized)


def _session_table_names(db: Session | None) -> set[str]:
    if db is None:
        return set()
    return set(_get_cached_table_names(db))


def _apply_structured_filters(
    query,
    filters: JobSearchFiltersSchema,
    *,
    resolved_salary_currency: str | None = None,
):
    if filters.source_site:
        query = query.filter(Job.source_site == filters.source_site)
    source_sites = getattr(filters, "source_sites", None)
    if source_sites:
        query = query.filter(Job.source_site.in_(source_sites))

    canonical_id_col = getattr(Company, "canonical_employer_id", None)
    canonical_employer_id = getattr(filters, "canonical_employer_id", None)
    if canonical_employer_id is not None:
        if canonical_id_col is not None:
            query = query.filter(
                Job.company.has(canonical_id_col == canonical_employer_id)
            )
        else:
            query = query.filter(false())

    company_id = getattr(filters, "company_id", None)
    if company_id is not None:
        linked_ce_id = _lookup_company_canonical_employer_id(
            query.session, company_id
        )
        if linked_ce_id is not None and canonical_id_col is not None:
            query = query.filter(
                or_(
                    Job.company_id == company_id,
                    Job.company.has(canonical_id_col == linked_ce_id),
                )
            )
        else:
            query = query.filter(Job.company_id == company_id)

    if filters.country_code:
        country_col = getattr(Job, "country_code", None)
        if country_col is not None:
            query = query.filter(country_col == filters.country_code)
        elif filters.country_code == "SG":
            query = query.filter(Job.source_site == "jobstreet_sg")
        elif filters.country_code == "HK":
            from app.sources.registry import ALL_SOURCE_SPECS

            hk_sources = tuple(
                spec.key for spec in ALL_SOURCE_SPECS if spec.country_code == "HK"
            ) + ("manual", "social_post")
            query = query.filter(Job.source_site.in_(hk_sources))
        else:
            query = query.filter(false())

    table_names = (
        _session_table_names(query.session)
        if (
            filters.employer_kind
            or filters.company_industry_code
            or filters.company_industry_codes
        )
        else set()
    )
    if filters.employer_kind:
        if canonical_id_col is not None and "canonical_employers" in table_names:
            ce_tbl = table(
                "canonical_employers",
                column("id", SA_UUID(as_uuid=True)),
                column("employer_kind"),
            )
            agency_ids = select(ce_tbl.c.id).where(ce_tbl.c.employer_kind == "agency")
            if filters.employer_kind == "agency":
                query = query.filter(
                    Job.company.has(canonical_id_col.in_(agency_ids))
                )
            else:
                query = query.filter(
                    Job.company.has(
                        or_(
                            canonical_id_col.is_(None),
                            not_(canonical_id_col.in_(agency_ids)),
                        )
                    )
                )
        elif filters.employer_kind == "agency":
            query = query.filter(false())

    requested_industries = _normalize_code_list(
        ([filters.company_industry_code] if filters.company_industry_code else [])
        + list(filters.company_industry_codes or [])
    )
    if requested_industries:
        if canonical_id_col is not None and "canonical_employers" in table_names:
            expanded_industries = expand_company_industry_codes(
                query.session, requested_industries
            )
            ce_tbl = table(
                "canonical_employers",
                column("id", SA_UUID(as_uuid=True)),
                column("employer_kind"),
                column("primary_industry_code"),
            )
            # ADR-0012: agency staffing industry NEVER matches client-vacancy filters.
            matching_employer_ids = select(ce_tbl.c.id).where(
                ce_tbl.c.primary_industry_code.in_(expanded_industries),
                func.coalesce(ce_tbl.c.employer_kind, "direct") != "agency",
            )
            query = query.filter(
                Job.company.has(canonical_id_col.in_(matching_employer_ids))
            )
        else:
            query = query.filter(false())

    if filters.location and not filters.region and not filters.district:
        query = query.filter(
            Job.location.ilike(
                f"%{escape_like_literal(filters.location)}%",
                escape="\\",
            )
        )
    query = SourceJobAttributes(query.session).build_filters(
        query,
        source_classification_ids=filters.source_classification_ids or [],
        employment_type_codes=tuple(filters.employment_type_codes or ()),
    )
    query = apply_posted_date_filters(
        query,
        posted_date_from=filters.posted_date_from,
        posted_date_to=filters.posted_date_to,
    )
    if (
        filters.experience_years_from is not None
        or filters.experience_years_to is not None
    ):
        query_window = _build_experience_query_window(
            experience_years_from=filters.experience_years_from,
            experience_years_to=filters.experience_years_to,
        )
        job_window = _build_job_experience_window(
            job_min_years_column=Job.experience_min_years,
            job_max_years_column=Job.experience_max_years,
        )
        query = query.filter(
            _experience_windows_overlap_clause(
                query_window,
                job_window,
                Job.experience_level,
            )
        )

    skill_codes = _normalize_code_list(filters.skill_ids)
    technology_codes = _normalize_code_list(filters.technology_ids)
    skill_category_codes = _normalize_code_list(filters.skill_category_ids)
    current_reader = CurrentTaxonomyReader(query.session)
    selected_skill_codes = skill_codes or technology_codes or skill_category_codes
    if not selected_skill_codes and filters.skills:
        selected_skill_codes = tuple(
            query.session.scalars(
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
    if selected_skill_codes or filters.skills:
        try:
            query = query.filter(current_reader.job_skill_filter(selected_skill_codes))
        except CurrentTaxonomyReadError as exc:
            raise HTTPException(status_code=422, detail=exc.context) from exc

    if filters.district:
        query = query.filter(
            _location_matches_district(
                Job.location,
                filters.district,
                country_code=filters.country_code,
            )
        )
    if filters.region:
        query = query.filter(
            _location_matches_region(
                Job.location,
                filters.region,
                country_code=filters.country_code,
            )
        )

    if filters.effective_salary_currency:
        target_currency: str | None = (
            str(filters.effective_salary_currency).strip().upper()
        )
    elif filters.salary_min is not None or filters.salary_max is not None:
        target_currency = (
            resolved_salary_currency
            if resolved_salary_currency is not None
            else resolve_effective_salary_currency_filter(filters)
        )
    else:
        target_currency = None

    eff_currency_col = getattr(Job, "effective_salary_currency", None)
    norm_min_col = getattr(Job, "normalized_monthly_salary_min", None)
    norm_max_col = getattr(Job, "normalized_monthly_salary_max", None)
    period_col = getattr(Job, "salary_period", None)

    if target_currency is not None:
        # Same-currency filter only (ADR-0007, ADR-0013); zero FX conversion.
        if eff_currency_col is not None:
            query = query.filter(
                func.coalesce(eff_currency_col, Job.salary_currency) == target_currency
            )
        else:
            query = query.filter(Job.salary_currency == target_currency)

    if filters.salary_min is not None:
        if norm_max_col is not None and norm_min_col is not None:
            fallback_period_ok = (
                or_(period_col.is_(None), period_col == "monthly")
                if period_col is not None
                else true()
            )
            query = query.filter(
                or_(
                    func.coalesce(norm_max_col, norm_min_col) >= filters.salary_min,
                    and_(
                        norm_min_col.is_(None),
                        norm_max_col.is_(None),
                        fallback_period_ok,
                        func.coalesce(Job.salary_max, Job.salary_min)
                        >= filters.salary_min,
                    ),
                )
            )
        else:
            query = query.filter(
                func.coalesce(Job.salary_max, Job.salary_min) >= filters.salary_min
            )

    if filters.salary_max is not None:
        if norm_min_col is not None and norm_max_col is not None:
            fallback_period_ok = (
                or_(period_col.is_(None), period_col == "monthly")
                if period_col is not None
                else true()
            )
            query = query.filter(
                or_(
                    func.coalesce(norm_min_col, norm_max_col) <= filters.salary_max,
                    and_(
                        norm_min_col.is_(None),
                        norm_max_col.is_(None),
                        fallback_period_ok,
                        func.coalesce(Job.salary_min, Job.salary_max)
                        <= filters.salary_max,
                    ),
                )
            )
        else:
            query = query.filter(
                func.coalesce(Job.salary_min, Job.salary_max) <= filters.salary_max
            )

    return query


def _summarize_layer(layer: JobSearchLayerSchema) -> JobSearchLayerSummarySchema:
    parts = []
    for clause in parse_search_expression(layer.text_expression):
        if clause.clause_type == "broad":
            parts.append(f"Broad: {clause.value}")
        elif clause.clause_type == "exact":
            parts.append(f"Exact: ={clause.value}")
        elif clause.clause_type == "phrase":
            parts.append(f'Phrase: "{clause.value}"')

    filters = layer.structured_filters
    if filters.source_site:
        parts.append(
            f"Source: {SOURCE_SITE_LABELS.get(filters.source_site, filters.source_site)}"
        )
    source_sites = getattr(filters, "source_sites", None)
    if source_sites:
        parts.append(
            "Sources: "
            + ", ".join(
                SOURCE_SITE_LABELS.get(site, site) for site in source_sites
            )
        )
    if getattr(filters, "company_id", None) is not None:
        parts.append(f"Company: {filters.company_id}")
    if getattr(filters, "canonical_employer_id", None) is not None:
        parts.append(f"Employer ID: {filters.canonical_employer_id}")
    if filters.country_code:
        parts.append(f"Country: {filters.country_code}")
    if filters.employer_kind:
        parts.append(
            "Employer: Direct Only"
            if filters.employer_kind == "direct"
            else "Employer: Agency"
        )
    if filters.company_industry_code:
        parts.append(f"Industry: {filters.company_industry_code}")
    elif filters.company_industry_codes:
        parts.append("Industry: " + ", ".join(filters.company_industry_codes))
    if filters.effective_salary_currency:
        parts.append(f"Currency: {filters.effective_salary_currency}")
    if filters.employment_type_codes:
        parts.append("Employment Types: " + ", ".join(filters.employment_type_codes))

    return JobSearchLayerSummarySchema(
        client_id=layer.client_id,
        label=" | ".join(parts) if parts else "Structured filters only",
    )


def _apply_sql_text_clauses(query, clauses: list[ParsedSearchClause]):
    """Lightweight SQL text fallback across title, company name, and description.

    Used only when Meilisearch is unavailable/unconfigured (e.g. isolated SQLite
    unit tests). Primary search runs through Meilisearch (ADR-0006).
    """
    for clause in clauses:
        if clause.clause_type in {"exact", "phrase"}:
            # Treat spaces and underscores as word separators, preserving
            # technical punctuation. Escape every term before building a regex.
            words = [re.escape(word) for word in re.split(r"[\s_]+", clause.value) if word]
            if words:
                phrase = r"[\s_]+".join(words)
                pattern = rf"(?i)(?:^|_|[^\w+#]){phrase}(?:$|_|[^\w+#])"
                query = query.filter(or_(
                    Job.title.regexp_match(pattern),
                    Job.description.regexp_match(pattern),
                    Job.company.has(Company.name.regexp_match(pattern)),
                ))
                continue
        pattern = f"%{escape_like_literal(clause.value)}%"
        query = query.filter(
            or_(
                Job.title.ilike(pattern, escape="\\"),
                Job.description.ilike(pattern, escape="\\"),
                Job.company.has(Company.name.ilike(pattern, escape="\\")),
            )
        )
    return query


def _apply_scope_filters(
    query,
    scope: JobSearchScopeSchema,
    *,
    resolved_salary_currency: str | None = None,
):
    query = query.filter(Job.is_deleted.is_(False))
    scope_currency = (
        resolved_salary_currency
        if resolved_salary_currency is not None
        else resolve_scope_effective_salary_currency(scope)
    )
    for layer in scope.layers:
        query = _apply_sql_text_clauses(
            query, parse_search_expression(layer.text_expression)
        )
        query = _apply_structured_filters(
            query,
            layer.structured_filters,
            resolved_salary_currency=scope_currency,
        )

    return query


def _build_query_from_scope(db: Session, scope: JobSearchScopeSchema):
    query = (
        db.query(Job, Company)
        .join(Company, Job.company_id == Company.id)
        .options(*_source_attribute_load_options())
    )
    return _apply_scope_filters(query, scope)


def _build_job_id_query_from_scope(db: Session, scope: JobSearchScopeSchema):
    # Facets consume IDs; the non-null Company FK already guarantees membership.
    return _apply_scope_filters(db.query(Job.id.label("job_id")), scope)


def _build_legacy_scope(
    *,
    q: Optional[str],
    source_site: Optional[SourceSiteFilter | str],
    source_sites: Optional[List[SourceSiteFilter | str]] = None,
    job_origin: Optional[SourceSiteFilter | str] = None,
    company_id: Optional[UUID] = None,
    canonical_employer_id: Optional[UUID] = None,
    country_code: Optional[str] = None,
    employer_kind: Optional[EmployerKindFilter | str] = None,
    direct_employers_only: Optional[bool] = None,
    company_industry_code: Optional[str] = None,
    company_industry_codes: Optional[List[str]] = None,
    location: Optional[str],
    region: Optional[str],
    district: Optional[str],
    employment_type: Optional[str],
    source_classification_ids: Optional[List[str]],
    employment_type_codes: Optional[List[str]],
    posted_date_from: Optional[date],
    posted_date_to: Optional[date],
    experience_years_from: Optional[int],
    experience_years_to: Optional[int],
    skills: Optional[List[str]],
    skill_ids: Optional[List[str]],
    technology_ids: Optional[List[str]],
    skill_category_ids: Optional[List[str]],
    effective_salary_currency: Optional[str] = None,
    salary_min: Optional[int],
    salary_max: Optional[int],
):
    return JobSearchScopeSchema(
        layers=[
            JobSearchLayerSchema(
                client_id="legacy-root",
                text_expression=q or "",
                structured_filters=JobSearchFiltersSchema(
                    source_site=source_site,
                    source_sites=source_sites,
                    job_origin=job_origin,
                    company_id=company_id,
                    canonical_employer_id=canonical_employer_id,
                    country_code=country_code,
                    employer_kind=employer_kind,
                    direct_employers_only=direct_employers_only,
                    company_industry_code=company_industry_code,
                    company_industry_codes=company_industry_codes,
                    location=location,
                    region=region,
                    district=district,
                    employment_type=employment_type,
                    source_classification_ids=source_classification_ids,
                    employment_type_codes=employment_type_codes,
                    posted_date_from=posted_date_from,
                    posted_date_to=posted_date_to,
                    experience_years_from=experience_years_from,
                    experience_years_to=experience_years_to,
                    skills=skills,
                    skill_ids=skill_ids,
                    technology_ids=technology_ids,
                    skill_category_ids=skill_category_ids,
                    effective_salary_currency=effective_salary_currency,
                    salary_min=salary_min,
                    salary_max=salary_max,
                ),
            )
        ]
    )


def _apply_duplicate_folding(
    results: list[tuple[Job, Company]],
    *,
    job_meta_map: dict[Any, dict[str, Any]] | None = None,
    company_meta_map: dict[Any, dict[str, Any]] | None = None,
) -> tuple[list[tuple[Job, Company]], dict[Any, list[AlternateJobSourceSchema]]]:
    """Fold suspected cross-source duplicates via canonical_employer_service when available."""
    if len(results) < 2:
        return results, {}
    try:
        from app.services import canonical_employer_service
    except ImportError:
        return results, {}
    folder = getattr(
        canonical_employer_service,
        "fold_suspected_cross_source_duplicates",
        None,
    )
    if not callable(folder):
        return results, {}

    job_meta_map = job_meta_map or {}
    company_meta_map = company_meta_map or {}
    company_by_job_id: dict[Any, Company] = {}
    candidates: list[dict[str, Any]] = []
    for job, company in results:
        company_by_job_id[job.id] = company
        j_meta = job_meta_map.get(job.id, {})
        c_meta = (
            company_meta_map.get(company.id, {})
            if company is not None and getattr(company, "id", None) is not None
            else {}
        )
        source_site = (
            j_meta.get("source_site")
            or _safe_orm_attr(job, "source_site", None)
            or "jobsdb"
        )
        country_code = (
            j_meta.get("country_code")
            or _safe_orm_attr(job, "country_code", None)
            or SOURCE_DEFAULT_COUNTRY.get(str(source_site).strip().lower(), "HK")
        )
        canonical_employer_id = (
            c_meta.get("canonical_employer_id")
            or _safe_orm_attr(company, "canonical_employer_id", None)
        )
        posted_date_val = _safe_orm_attr(job, "posted_date", None)
        candidates.append(
            {
                "job": job,
                "id": job.id,
                "job_id": job.job_id,
                "source_site": source_site,
                "title": job.title,
                "country_code": country_code,
                "company_name": company.name if company else None,
                "canonical_employer_id": canonical_employer_id,
                "original_job_url": build_job_url(source_site, job.job_id),
                "posted_date": (
                    posted_date_val.isoformat()
                    if hasattr(posted_date_val, "isoformat")
                    else posted_date_val
                ),
            }
        )

    try:
        folded_output = folder(candidates)
    except Exception as exc:
        logger.warning(
            "Search result folder %s failed (%s); returning unfolded results",
            getattr(folder, "__name__", type(folder).__name__),
            type(exc).__name__,
            exc_info=True,
        )
        return results, {}

    if not isinstance(folded_output, list):
        return results, {}

    folded_rows: list[tuple[Job, Company]] = []
    alternates_map: dict[Any, list[AlternateJobSourceSchema]] = {}
    for entry in folded_output:
        if isinstance(entry, dict) and "job" in entry:
            job_obj = entry["job"]
            comp_obj = company_by_job_id.get(job_obj.id)
            if comp_obj is not None:
                folded_rows.append((job_obj, comp_obj))
            raw_alts = entry.get("alternate_sources") or []
            if raw_alts:
                alternates_map[job_obj.id] = [
                    item
                    if isinstance(item, AlternateJobSourceSchema)
                    else AlternateJobSourceSchema.model_validate(item)
                    for item in raw_alts
                ]
    if folded_rows:
        return folded_rows, alternates_map
    return results, {}


def _load_card_stage3_metadata(
    db: Session | None,
    results: list[tuple[Job, Company]],
) -> tuple[dict[Any, dict[str, Any]], dict[Any, dict[str, Any]]]:
    """Batch-load Stage 3 job/company fields that may be unloaded under browser raiseload."""
    job_meta: dict[Any, dict[str, Any]] = {}
    company_meta: dict[Any, dict[str, Any]] = {}
    if db is None or not results:
        return job_meta, company_meta

    job_ids = [job.id for job, _company in results if getattr(job, "id", None) is not None]
    optional_job_cols = [
        name
        for name in (
            "source_site",
            "country_code",
            "salary_period",
            "effective_salary_currency",
            "currency_inferred",
            "normalized_monthly_salary_min",
            "normalized_monthly_salary_max",
        )
        if hasattr(Job, name)
    ]
    needs_job_fetch = bool(job_ids and optional_job_cols) and any(
        (state := getattr(job, "_sa_instance_state", None)) is not None
        and any(col in getattr(state, "unloaded", ()) for col in optional_job_cols)
        for job, _company in results
    )
    if needs_job_fetch:
        select_cols = [Job.id] + [getattr(Job, col) for col in optional_job_cols]
        rows = db.execute(select(*select_cols).where(Job.id.in_(job_ids))).all()
        for row in rows:
            job_meta[row[0]] = dict(zip(optional_job_cols, row[1:], strict=True))

    if "canonical_employers" not in _session_table_names(db):
        return job_meta, company_meta
    # Projected cards already include their employer. Backfill only callers
    # passing partially loaded ORM rows, in one query for the whole page.
    missing = set()
    for _job, company in results:
        if company is None or getattr(company, "id", None) is None:
            continue
        state = getattr(company, "_sa_instance_state", None)
        if state is not None and "canonical_employer" in state.unloaded:
            missing.add(company.id)
        elif _safe_orm_attr(company, "canonical_employer", None) is None:
            company_meta[company.id] = {"employer_kind": "direct"}
    if missing:
        for company_id, employer_id, kind, industry in db.execute(
            select(
                Company.id, Company.canonical_employer_id,
                CanonicalEmployer.employer_kind, CanonicalEmployer.primary_industry_code,
            )
            .outerjoin(CanonicalEmployer, CanonicalEmployer.id == Company.canonical_employer_id)
            .where(Company.id.in_(missing))
        ):
            company_meta[company_id] = {
                "canonical_employer_id": employer_id,
                "employer_kind": kind or "direct",
                "company_industry_code": None if kind == "agency" else industry,
            }
    return job_meta, company_meta


def _build_search_response(
    query,
    *,
    page: int,
    page_size: int,
    applied_scope: Optional[JobSearchScopeSchema] = None,
    layer_summaries: Optional[List[JobSearchLayerSummarySchema]] = None,
    preserve_query_order: bool = False,
    include_facets: bool = False,
    facet_scope: Optional[JobSearchScopeSchema] = None,
    facets_override: Optional[JobSearchFacetsSchema] = None,
    fold_duplicates: bool | None = None,
    sort_by: str = "relevance",
):
    results, total = execute_search_page(
        query,
        page=page,
        page_size=page_size,
        preserve_query_order=preserve_query_order,
        sort_by=sort_by,
    )
    facets = facets_override
    target_facet_scope = facet_scope or applied_scope
    if (
        facets is None
        and include_facets
        and target_facet_scope is not None
    ):
        facets = JobSearchFacets(query.session).build(target_facet_scope)
    return _build_search_response_from_results(
        results,
        total=total,
        page=page,
        page_size=page_size,
        applied_scope=applied_scope,
        layer_summaries=layer_summaries,
        facets=facets,
        db=query.session,
        fold_duplicates=fold_duplicates,
    )


def execute_search_page(
    query,
    *,
    page: int,
    page_size: int,
    preserve_query_order: bool = False,
    sort_by: str = "relevance",
):
    offset = (page - 1) * page_size
    results_query = prepare_browser_page_query(query)
    if not preserve_query_order:
        results_query = apply_deterministic_lexical_order(
            results_query, sort_by=sort_by
        )
    windowed_rows = (
        results_query.add_columns(func.count().over().label("_search_total"))
        .offset(offset)
        .limit(page_size)
        .all()
    )
    if windowed_rows:
        return (
            [(row[0], row[1]) for row in windowed_rows],
            int(windowed_rows[0][2]),
        )

    total = query.order_by(None).count() if offset else 0
    return [], total


def _serialize_card_classification_paths(paths):
    if not paths:
        return paths
    has_raw_node = any(
        is_raw_source_classification_label(
            node.source_classification_id,
            node.label,
        )
        for path in paths
        for node in getattr(path, "nodes", ()) or ()
    )
    if not has_raw_node:
        return paths
    return [
        {
            "id": path.id,
            "source_site": path.source_site,
            "source_order": path.source_order,
            "nodes": [
                {
                    "source_position": node.source_position,
                    "native_depth": node.native_depth,
                    "source_classification_id": node.source_classification_id,
                    "native_id": node.native_id,
                    "label": resolve_source_classification_label(
                        node.source_classification_id,
                        node.label,
                    ),
                }
                for node in (getattr(path, "nodes", ()) or ())
            ],
            "is_primary": path.is_primary,
            "primary_basis": path.primary_basis,
            "provenance": dict(path.provenance or {}),
        }
        for path in paths
    ]


def _build_search_response_from_results(
    results,
    *,
    total: int,
    page: int,
    page_size: int,
    applied_scope: Optional[JobSearchScopeSchema] = None,
    layer_summaries: Optional[List[JobSearchLayerSummarySchema]] = None,
    facets: Optional[JobSearchFacetsSchema] = None,
    db: Session | None = None,
    result_kind: Literal["exhaustive", "ranked"] = "exhaustive",
    result_limit: int | None = None,
    ranked_candidate_count: int | None = None,
    fold_duplicates: bool | None = None,
    fold_first_pair: bool = False,
):
    results = list(results)
    job_meta_map, company_meta_map = _load_card_stage3_metadata(db, results)
    should_fold = (
        _CURRENT_FOLD_DUPLICATES.get()
        if fold_duplicates is None
        else bool(fold_duplicates)
    )
    alternates_by_job_id: dict[Any, list[AlternateJobSourceSchema]] = {}
    if should_fold and results:
        raw_rows = results
        results, alternates_by_job_id = _apply_duplicate_folding(
            results,
            job_meta_map=job_meta_map,
            company_meta_map=company_meta_map,
        )
        if fold_first_pair and len(results) <= page_size and total > 2 * page_size:
            # Exceptionally dense duplicates must not empty an intermediate
            # page while later raw pages remain accessible.
            start = (page - 1) * page_size
            results, alternates_by_job_id = _apply_duplicate_folding(
                raw_rows[start:start + page_size],
                job_meta_map=job_meta_map,
                company_meta_map=company_meta_map,
            )
        else:
            start = (page - 1) * page_size if fold_first_pair else 0
            results = results[start:start + page_size]

    intelligence_states = (
        read_job_intelligence_states(db, (job.id for job, _company in results))
        if db is not None
        else {}
    )

    jobs = []
    for job, company in results:
        j_meta = job_meta_map.get(job.id, {})
        c_meta = (
            company_meta_map.get(company.id, {})
            if company is not None and getattr(company, "id", None) is not None
            else {}
        )
        source_site = (
            j_meta.get("source_site")
            or _safe_orm_attr(job, "source_site", None)
            or "jobsdb"
        )
        country_code = (
            j_meta.get("country_code")
            or _safe_orm_attr(job, "country_code", None)
            or SOURCE_DEFAULT_COUNTRY.get(str(source_site).strip().lower(), "HK")
        )
        persisted_period = (
            j_meta.get("salary_period")
            if "salary_period" in j_meta
            else _safe_orm_attr(job, "salary_period", None)
        )
        persisted_eff_curr = (
            j_meta.get("effective_salary_currency")
            if "effective_salary_currency" in j_meta
            else _safe_orm_attr(job, "effective_salary_currency", None)
        )
        persisted_inferred = (
            j_meta.get("currency_inferred")
            if "currency_inferred" in j_meta
            else _safe_orm_attr(job, "currency_inferred", None)
        )
        persisted_norm_min = (
            j_meta.get("normalized_monthly_salary_min")
            if "normalized_monthly_salary_min" in j_meta
            else _safe_orm_attr(job, "normalized_monthly_salary_min", None)
        )
        persisted_norm_max = (
            j_meta.get("normalized_monthly_salary_max")
            if "normalized_monthly_salary_max" in j_meta
            else _safe_orm_attr(job, "normalized_monthly_salary_max", None)
        )
        projection = resolve_effective_salary_and_monthly(
            salary_label=job.salary_range,
            salary_min=job.salary_min,
            salary_max=job.salary_max,
            salary_currency=job.salary_currency,
            salary_period=persisted_period,
            country_code=country_code,
            source_site=source_site,
        )
        effective_salary_currency = (
            persisted_eff_curr
            if persisted_eff_curr is not None
            else projection.effective_salary_currency
        )
        currency_inferred = (
            bool(persisted_inferred)
            if persisted_eff_curr is not None and persisted_inferred is not None
            else projection.currency_inferred
        )
        normalized_monthly_min = (
            persisted_norm_min
            if (persisted_norm_min is not None or persisted_norm_max is not None)
            else projection.normalized_monthly_salary_min
        )
        normalized_monthly_max = (
            persisted_norm_max
            if (persisted_norm_min is not None or persisted_norm_max is not None)
            else projection.normalized_monthly_salary_max
        )
        salary_period = persisted_period or projection.salary_period

        inline_canonical = _safe_orm_attr(company, "canonical_employer", None)
        canonical_employer_id = (
            c_meta.get("canonical_employer_id")
            or _safe_orm_attr(inline_canonical, "id", None)
            or _safe_orm_attr(company, "canonical_employer_id", None)
        )
        raw_kind = (
            c_meta.get("employer_kind")
            or _safe_orm_attr(inline_canonical, "employer_kind", None)
            or _safe_orm_attr(company, "employer_kind", None)
        )
        employer_kind: EmployerKindFilter | None = (
            "agency"
            if str(raw_kind or "").strip().lower() == "agency"
            else ("direct" if raw_kind is not None else None)
        )
        raw_industry = (
            c_meta.get("company_industry_code")
            if "company_industry_code" in c_meta
            else (
                _safe_orm_attr(inline_canonical, "primary_industry_code", None)
                or _safe_orm_attr(company, "primary_industry_code", None)
            )
        )
        company_industry_code = None if employer_kind == "agency" else raw_industry

        jobs.append(
            JobWithCompanySchema(
                id=job.id,
                job_id=job.job_id,
                source_site=source_site,
                country_code=country_code,
                title=job.title,
                description=job.description[:200] + "..."
                if job.description and len(job.description) > 200
                else job.description,
                location=job.location,
                salary_range=job.salary_range,
                salary_min=job.salary_min,
                salary_max=job.salary_max,
                salary_currency=job.salary_currency,
                salary_period=salary_period,
                effective_salary_currency=effective_salary_currency,
                currency_inferred=currency_inferred,
                normalized_monthly_salary_min=normalized_monthly_min,
                normalized_monthly_salary_max=normalized_monthly_max,
                employment_type=job.employment_type,
                company_name=company.name if company else None,
                canonical_employer_id=canonical_employer_id,
                employer_kind=employer_kind,
                company_industry_code=company_industry_code,
                alternate_sources=alternates_by_job_id.get(job.id, []),
                posted_date=job.posted_date.isoformat() if job.posted_date else None,
                experience_level=job.experience_level,
                experience_min_years=job.experience_min_years,
                experience_max_years=job.experience_max_years,
                experience_evidence=job.experience_evidence,
                source_classification_paths=_serialize_card_classification_paths(
                    job.source_classification_paths
                ),
                employment_types=job.employment_types,
                job_intelligence_freshness=(
                    intelligence_states[job.id].freshness
                    if job.id in intelligence_states
                    else None
                ),
            )
        )

    total_pages = (total + page_size - 1) // page_size
    return JobSearchResponse(
        jobs=jobs,
        total=total,
        page=page,
        page_size=page_size,
        total_pages=total_pages,
        result_kind=result_kind,
        result_limit=result_limit,
        ranked_candidate_count=ranked_candidate_count,
        applied_scope=applied_scope,
        layer_summaries=layer_summaries,
        facets=facets,
    )


async def _search_via_retrieval_api(
    request: JobSearchRequestSchema,
    *,
    layer_summaries: List[JobSearchLayerSummarySchema],
) -> JobSearchResponse:
    import app.api.jobs as jobs_api

    payload = request.model_dump(mode="json")
    payload["layer_summaries"] = [
        layer_summary.model_dump(mode="json") for layer_summary in layer_summaries
    ]

    client = jobs_api.RetrievalClient(base_url=settings.retrieval_api_url)
    try:
        response_payload = await client.search_jobs(payload)
    except RetrievalClientResponseError as exc:
        raise HTTPException(status_code=exc.status_code, detail=exc.detail) from exc
    except RetrievalClientUnavailableError as exc:
        raise HTTPException(
            status_code=503,
            detail={
                "code": "retrieval_api_unavailable",
                "message": str(exc),
            },
        ) from exc

    try:
        return JobSearchResponse.model_validate(response_payload)
    except ValidationError as exc:
        raise HTTPException(
            status_code=502,
            detail=retrieval_api_invalid_response_detail(),
        ) from exc


@router.get("", response_model=list[JobSchema])
def list_jobs(
    skip: int = Query(0, ge=0, le=POSTGRESQL_MAX_LIMIT),
    limit: int = Query(10, ge=1, le=100),
    db: Session = Depends(get_db),
):
    """List all jobs with pagination."""
    jobs_query = (
        db.query(Job)
        .options(*_source_attribute_load_options())
        .filter(Job.is_deleted.is_(False))
    )
    return apply_deterministic_lexical_order(jobs_query).offset(skip).limit(limit).all()


@router.get("/search", response_model=JobSearchResponse)
def search_jobs(
    q: Optional[str] = Query(None, description="Full-text search query"),
    source_site: Optional[SourceSiteFilter | Literal[""]] = Query(
        None,
        description="Filter by job source site",
    ),
    source_sites: Optional[List[SourceSiteFilter]] = Query(
        None,
        description="Filter by multiple job source sites",
    ),
    job_origin: Optional[str] = Query(
        None,
        description="Filter by job origin (mapped as fallback to source_site)",
    ),
    company_id: Optional[UUID] = Query(
        None,
        description="Filter by Company UUID (expands to sibling companies sharing canonical_employer_id)",
    ),
    canonical_employer_id: Optional[UUID] = Query(
        None,
        description="Filter by Canonical Employer UUID",
    ),
    country_code: Optional[str] = Query(
        None, description="Filter by two-letter country code (e.g. HK, SG)"
    ),
    employer_kind: Optional[Literal["direct", "agency", ""]] = Query(
        None, description="Filter by employer kind (direct or agency)"
    ),
    direct_employers_only: Optional[bool] = Query(
        None, description="Exclude recruitment agencies (Direct Employers Only)"
    ),
    company_industry_code: Optional[str] = Query(
        None, description="Filter by Company Industry taxonomy code (L1 or L2)"
    ),
    company_industry_codes: Optional[List[str]] = Query(
        None, description="Filter by Company Industry taxonomy codes (L1 or L2)"
    ),
    location: Optional[str] = Query(None, description="Filter by location"),
    region: Optional[str] = Query(None, description="Filter by normalized region"),
    district: Optional[str] = Query(None, description="Filter by normalized district"),
    employment_type: Optional[str] = Query(
        None, description="Filter by employment type"
    ),
    source_classification_ids: Optional[List[str]] = Query(
        None,
        description="Filter by Source Classification identities",
    ),
    employment_type_codes: Optional[List[str]] = Query(
        None,
        description="Filter by governed Employment Type codes",
    ),
    posted_date_from: Optional[date] = Query(
        None, description="Filter by posted date from"
    ),
    posted_date_to: Optional[date] = Query(
        None, description="Filter by posted date to"
    ),
    experience_years_from: Optional[int] = Query(
        None, ge=0, description="Filter by minimum required experience years"
    ),
    experience_years_to: Optional[int] = Query(
        None, ge=0, description="Filter by maximum required experience years"
    ),
    skills: Optional[List[str]] = Query(None, description="Filter by skills"),
    skill_ids: Optional[List[str]] = Query(
        None, description="Filter by skill IDs (L3)"
    ),
    technology_ids: Optional[List[str]] = Query(
        None, description="Filter by technology IDs (L2)"
    ),
    skill_category_ids: Optional[List[str]] = Query(
        None, description="Filter by skill category IDs (L1)"
    ),
    effective_salary_currency: Optional[str] = Query(
        None, description="Effective salary currency for numeric salary bounds (e.g. HKD, SGD)"
    ),
    salary_min: Optional[int] = Query(
        None, ge=0, description="Minimum normalized monthly salary"
    ),
    salary_max: Optional[int] = Query(
        None, ge=0, description="Maximum normalized monthly salary"
    ),
    fold_duplicates: bool = Query(
        True, description="Fold suspected cross-source duplicate listings"
    ),
    sort_by: Optional[JobSearchSortBy | Literal[""]] = Query(
        "relevance", description="Sort order for search results"
    ),
    page: int = Query(1, ge=1, description="Page number"),
    page_size: int = Query(20, ge=1, le=100, description="Items per page"),
    db: Session = Depends(get_db),
):
    """Search jobs with filters and pagination."""
    query_page_offset(page, page_size)
    try:
        scope = _build_legacy_scope(
            q=q,
            source_site=source_site,
            source_sites=list(source_sites) if source_sites is not None else None,
            job_origin=job_origin,
            company_id=company_id,
            canonical_employer_id=canonical_employer_id,
            country_code=country_code,
            employer_kind=employer_kind,
            direct_employers_only=direct_employers_only,
            company_industry_code=company_industry_code,
            company_industry_codes=company_industry_codes,
            location=location,
            region=region,
            district=district,
            employment_type=employment_type,
            source_classification_ids=source_classification_ids,
            employment_type_codes=employment_type_codes,
            posted_date_from=posted_date_from,
            posted_date_to=posted_date_to,
            experience_years_from=experience_years_from,
            experience_years_to=experience_years_to,
            skills=skills,
            skill_ids=skill_ids,
            technology_ids=technology_ids,
            skill_category_ids=skill_category_ids,
            effective_salary_currency=effective_salary_currency,
            salary_min=salary_min,
            salary_max=salary_max,
        )
    except ValidationError as exc:
        raise RequestValidationError(exc.errors()) from exc
    import app.api.jobs as jobs_api

    search_request = JobSearchRequestSchema(
        scope=scope,
        retrieval_mode="lexical",
        sort_by=sort_by or "relevance",
        page=page,
        page_size=page_size,
        include_facets=False,
        fold_duplicates=fold_duplicates,
    )
    _validate_scope_expressions(search_request)
    token = _CURRENT_FOLD_DUPLICATES.set(fold_duplicates)
    try:
        return jobs_api.RetrievalService(db).search(search_request)
    finally:
        _CURRENT_FOLD_DUPLICATES.reset(token)


@router.post("/search", response_model=JobSearchResponse)
async def search_jobs_post(
    request: JobSearchRequestSchema,
    db: Session = Depends(get_db),
):
    import app.api.jobs as jobs_api

    _validate_scope_expressions(request)
    layer_summaries = [_summarize_layer(layer) for layer in request.scope.layers]

    if request.retrieval_mode != "lexical" and (
        jobs_api._search_via_retrieval_api is not _search_via_retrieval_api
        or jobs_api.RetrievalClient is not RetrievalClient
    ):
        return await jobs_api._search_via_retrieval_api(
            request,
            layer_summaries=layer_summaries,
        )

    def _run_search():
        token = _CURRENT_FOLD_DUPLICATES.set(request.fold_duplicates)
        try:
            return jobs_api.RetrievalService(db).search(
                request,
                layer_summaries=layer_summaries,
            )
        finally:
            _CURRENT_FOLD_DUPLICATES.reset(token)

    try:
        return await run_sync_step(_run_search)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


@router.post("/search/facets", response_model=JobSearchFacetsSchema)
def search_job_facets(
    request: JobSearchFacetsRequestSchema,
    db: Session = Depends(get_db),
):
    import app.api.jobs as jobs_api

    _validate_scope_expressions(request)
    return jobs_api.RetrievalService(db).facets(request)


@router.get("/filters", response_model=FilterOptionsResponse)
def get_filter_options(
    db: Session = Depends(get_db),
    include_source_classifications: bool = True,
    include_all_employment_types: bool = False,
):
    """Get retained filter metadata or the complete Manual authoring registry."""
    location_rows = (
        db.query(Job.location, Job.country_code, Job.source_site)
        .filter(Job.is_deleted.is_(False), Job.location.isnot(None), Job.location != "")
        .distinct()
        .order_by(Job.location.asc())
        .all()
    )

    employment_type_query = db.query(EmploymentType)
    if not include_all_employment_types:
        employment_type_query = (
            employment_type_query.join(
                JobEmploymentType,
                JobEmploymentType.employment_type_code == EmploymentType.code,
            )
            .join(Job, Job.id == JobEmploymentType.job_id)
            .filter(Job.is_deleted.is_(False))
            .distinct()
        )
    employment_types = employment_type_query.order_by(EmploymentType.sort_order).all()

    source_classifications: list[SourceClassificationOption] = []
    if include_source_classifications:
        source_classifications = [
            SourceClassificationOption(
                id=entry["id"],
                label=entry["label"],
                source=entry["source"],
                path=entry["path"],
            )
            for entry in build_source_classification_facet_entries(db)
        ]

    raw_locations = list(dict.fromkeys(row[0] for row in location_rows if row[0]))
    location_entries: list[tuple[str, str | None, str | None]] = [
        (row[0], row[1], row[2]) for row in location_rows if row[0] is not None
    ]

    return FilterOptionsResponse(
        locations=raw_locations,
        regions=REGION_ORDER,
        location_hierarchy=_build_location_hierarchy(location_entries),
        employment_types=[
            EmploymentTypeOption(
                code=item.code,
                label=item.label,
                order=item.sort_order,
            )
            for item in employment_types
        ],
        source_classifications=source_classifications,
        industries=[],
    )
