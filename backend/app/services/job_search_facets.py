from __future__ import annotations

from collections import defaultdict

from sqlalchemy import (
    UUID as SA_UUID,
    case,
    column,
    func,
    literal,
    select,
    table,
    union_all,
)
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from app.database import runtime_table_names
from app.models import CanonicalEmployer, Company, Job
from app.models.source_job_attributes import (
    EmploymentType,
    JobEmploymentType,
    JobSourceClassificationPath,
    JobSourceClassificationPathNode,
)
from app.schemas.job_search import (
    ALWAYS_VISIBLE_FACET_SOURCES,
    JOB_ORIGIN_LABELS,
    JobSearchFacetsSchema,
    JobSearchFacetOptionSchema,
    JobSearchScopeSchema,
)
from app.search.lexical_query import build_lexical_job_id_query
from app.search.meilisearch_service import (
    build_source_classification_facet_entries,
    resolve_scope_effective_salary_currency,
)


_SOURCE_FIELDS = frozenset({"source_site", "source_sites", "job_origin"})
_SOURCE_CLASSIFICATION_FIELDS = frozenset({"source_classification_ids"})
_EMPLOYMENT_TYPE_FIELDS = frozenset(
    {
        "employment_type",
        "employment_type_codes",
    }
)
_COUNTRY_FIELDS = frozenset({"country_code"})
_COMPANY_INDUSTRY_FIELDS = frozenset(
    {"company_industry_code", "company_industry_codes"}
)
_EMPLOYER_KIND_FIELDS = frozenset({"employer_kind", "direct_employers_only"})

_FACET_DIMENSIONS = {
    "sources": _SOURCE_FIELDS,
    "employment_types": _EMPLOYMENT_TYPE_FIELDS,
    "source_classifications": _SOURCE_CLASSIFICATION_FIELDS,
    "countries": _COUNTRY_FIELDS,
    "company_industries": _COMPANY_INDUSTRY_FIELDS,
    "employer_kinds": _EMPLOYER_KIND_FIELDS,
}
_FACET_FIELDS = frozenset().union(*_FACET_DIMENSIONS.values())

_COUNTRY_LABELS = {"HK": "Hong Kong", "SG": "Singapore"}
_EMPLOYER_KIND_LABELS = {
    "direct": "Direct Employers",
    "agency": "Recruitment Agencies",
}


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


def _pin_scope_salary_currency(
    scope: JobSearchScopeSchema,
    resolved_currency: str | None,
) -> JobSearchScopeSchema:
    """Pin resolved currency on salary-bounded layers before disjunctive stripping."""
    if resolved_currency is None:
        return scope
    layers = []
    changed = False
    for layer in scope.layers:
        filters = layer.structured_filters
        if (
            (filters.salary_min is not None or filters.salary_max is not None)
            and filters.effective_salary_currency is None
        ):
            filters = filters.model_copy(
                update={"effective_salary_currency": resolved_currency}
            )
            layers.append(layer.model_copy(update={"structured_filters": filters}))
            changed = True
        else:
            layers.append(layer)
    return scope.model_copy(update={"layers": layers}) if changed else scope


class JobSearchFacets:
    def __init__(self, db: Session):
        self.db = db

    def _table_names(self) -> frozenset[str]:
        return runtime_table_names(self.db)

    def build(self, scope: JobSearchScopeSchema) -> JobSearchFacetsSchema:
        # Resolve effective salary currency ONCE across the full un-stripped scope
        # so stripping country_code or source_site does not alter salary currency.
        scope_currency = resolve_scope_effective_salary_currency(scope)
        effective_scope = _pin_scope_salary_currency(scope, scope_currency)
        common_scope = _scope_without_fields(effective_scope, _FACET_FIELDS)
        counts = self._shared_facet_counts(effective_scope, common_scope)
        return JobSearchFacetsSchema(
            sources=self._source_options(effective_scope, counts=counts.get("sources")),
            employment_types=self._employment_type_options(
                effective_scope, counts=counts.get("employment_types")
            ),
            source_classifications=self._source_classification_options(
                effective_scope, counts=counts.get("source_classifications")
            ),
            countries=self._country_options(
                effective_scope, counts=counts.get("countries")
            ),
            company_industries=self._company_industry_options(
                effective_scope, counts=counts.get("company_industries")
            ),
            employer_kinds=self._employer_kind_options(
                effective_scope, counts=counts.get("employer_kinds")
            ),
        )

    def _shared_facet_counts(
        self, scope: JobSearchScopeSchema, common_scope: JobSearchScopeSchema
    ) -> dict[str, dict[str, int]]:
        """Evaluate each active filter once and omit its flag in its own facet."""
        has_canonical = CanonicalEmployer.__tablename__ in self._table_names()
        base = build_lexical_job_id_query(self.db, common_scope).add_columns(
            Job.source_site.label("source_site"),
            func.coalesce(Job.country_code, "HK").label("country_code"),
        )
        if has_canonical:
            # Only scalar employer fields participate. All six counters use
            # this one company join, independent of the number of filters.
            base = (
                base.join(Company, Company.id == Job.company_id)
                .outerjoin(CanonicalEmployer, CanonicalEmployer.id == Company.canonical_employer_id)
                .add_columns(
                    func.coalesce(CanonicalEmployer.employer_kind, "direct").label("employer_kind"),
                    CanonicalEmployer.primary_industry_code.label("industry_code"),
                )
            )
        else:
            base = base.add_columns(literal("direct").label("employer_kind"))

        active = []
        for dimension, fields in _FACET_DIMENSIONS.items():
            layers = []
            for layer in scope.layers:
                filters = layer.structured_filters
                if not any(getattr(filters, name) not in (None, "", []) for name in fields):
                    continue
                isolated = filters.model_copy(update={
                    name: None for name in type(filters).model_fields if name not in fields
                })
                layers.append(layer.model_copy(update={
                    "text_expression": "", "structured_filters": isolated,
                }))
            if layers:
                isolated_scope = scope.model_copy(update={"layers": layers})
                predicate = build_lexical_job_id_query(self.db, isolated_scope).whereclause
                base = base.add_columns(predicate.label(f"matches_{dimension}"))
                active.append(dimension)

        common = base.order_by(None).statement.cte("facet_common_jobs")
        common = common.prefix_with("MATERIALIZED", dialect="postgresql")
        columns = common.c
        selections = {
            "sources": columns.source_site,
            "countries": columns.country_code,
            "employer_kinds": columns.employer_kind,
            "employment_types": JobEmploymentType.employment_type_code,
            "source_classifications": JobSourceClassificationPathNode.source_classification_id,
        }
        if has_canonical:
            selections["company_industries"] = columns.industry_code

        branches = []
        for dimension, identity in selections.items():
            # Only multivalued dimensions can repeat a job.
            count = (
                func.count(func.distinct(columns.job_id))
                if dimension in {"employment_types", "source_classifications"}
                else func.count()
            )
            branch = (
                select(literal(dimension), identity, count)
                .select_from(common)
                .where(*(
                    columns[f"matches_{name}"].is_(True)
                    for name in active if name != dimension
                ))
                .group_by(identity)
            )
            if dimension == "employment_types":
                branch = branch.join(JobEmploymentType, JobEmploymentType.job_id == columns.job_id)
            elif dimension == "source_classifications":
                branch = branch.join(
                    JobSourceClassificationPath,
                    JobSourceClassificationPath.job_id == columns.job_id,
                ).join(
                    JobSourceClassificationPathNode,
                    JobSourceClassificationPathNode.path_id == JobSourceClassificationPath.id,
                )
            elif dimension == "company_industries":
                # Agencies cannot transfer their staffing industry to a client Job.
                branch = branch.where(columns.employer_kind != "agency", identity.is_not(None))
            branches.append(branch)

        counts: dict[str, dict[str, int]] = {dimension: {} for dimension in _FACET_DIMENSIONS}
        for dimension, identity, count in self.db.execute(union_all(*branches)):
            if identity is not None:
                counts[dimension][str(identity)] = int(count or 0)
        return counts

    def _candidate_job_ids(
        self,
        scope: JobSearchScopeSchema,
        *,
        without_fields: frozenset[str],
    ):
        candidate_scope = _scope_without_fields(scope, without_fields)
        return (
            build_lexical_job_id_query(self.db, candidate_scope)
            .order_by(None)
            .subquery()
        )

    def _source_options(
        self,
        scope: JobSearchScopeSchema,
        *,
        counts: dict[str, int] | None = None,
    ) -> list[JobSearchFacetOptionSchema]:
        if counts is None:
            candidate_jobs = self._candidate_job_ids(
                scope,
                without_fields=_SOURCE_FIELDS,
            )
            count_rows = (
                self.db.query(
                    Job.source_site,
                    func.count(func.distinct(candidate_jobs.c.job_id)),
                )
                .join(candidate_jobs, candidate_jobs.c.job_id == Job.id)
                .group_by(Job.source_site)
                .all()
            )
            counts = {source_site: count for source_site, count in count_rows}
        selected_sources: set[str] = set()
        for layer in scope.layers:
            if layer.structured_filters.source_site:
                selected_sources.add(layer.structured_filters.source_site)
            for site in getattr(layer.structured_filters, "source_sites", None) or ():
                if site:
                    selected_sources.add(site)
        return [
            JobSearchFacetOptionSchema(
                id=source_site,
                label=label,
                count=counts.get(source_site, 0),
                order=order,
            )
            for order, (source_site, label) in enumerate(
                JOB_ORIGIN_LABELS.items(), start=1
            )
            if (
                source_site in ALWAYS_VISIBLE_FACET_SOURCES
                or counts.get(source_site, 0) > 0
                or source_site in selected_sources
            )
        ]

    def _employment_type_options(
        self,
        scope: JobSearchScopeSchema,
        *,
        counts: dict[str, int] | None = None,
    ) -> list[JobSearchFacetOptionSchema]:
        if counts is None:
            candidate_jobs = self._candidate_job_ids(
                scope,
                without_fields=_EMPLOYMENT_TYPE_FIELDS,
            )
            count_rows = (
                self.db.query(
                    JobEmploymentType.employment_type_code,
                    func.count(func.distinct(candidate_jobs.c.job_id)),
                )
                .join(
                    candidate_jobs,
                    candidate_jobs.c.job_id == JobEmploymentType.job_id,
                )
                .group_by(JobEmploymentType.employment_type_code)
                .all()
            )
            counts = {code: count for code, count in count_rows}
        catalog = self.db.query(
            EmploymentType.code,
            EmploymentType.label,
            EmploymentType.sort_order,
        ).order_by(EmploymentType.sort_order)
        return [
            JobSearchFacetOptionSchema(
                id=item.code,
                label=item.label,
                count=counts.get(item.code, 0),
                order=item.sort_order,
            )
            for item in catalog
        ]

    def _source_classification_options(
        self,
        scope: JobSearchScopeSchema,
        *,
        counts: dict[str, int] | None = None,
    ) -> list[JobSearchFacetOptionSchema]:
        if counts is None:
            candidate_jobs = self._candidate_job_ids(
                scope,
                without_fields=_SOURCE_CLASSIFICATION_FIELDS,
            )
            count_rows = (
                self.db.query(
                    JobSourceClassificationPathNode.source_classification_id,
                    func.count(func.distinct(candidate_jobs.c.job_id)),
                )
                .join(
                    JobSourceClassificationPath,
                    JobSourceClassificationPath.id
                    == JobSourceClassificationPathNode.path_id,
                )
                .join(
                    candidate_jobs,
                    candidate_jobs.c.job_id == JobSourceClassificationPath.job_id,
                )
                .group_by(JobSourceClassificationPathNode.source_classification_id)
                .all()
            )
            counts = {
                classification_id: count for classification_id, count in count_rows
            }
        return [
            JobSearchFacetOptionSchema(**entry)
            for entry in build_source_classification_facet_entries(
                self.db, counts=counts
            )
        ]

    def _country_options(
        self,
        scope: JobSearchScopeSchema,
        *,
        counts: dict[str, int] | None = None,
    ) -> list[JobSearchFacetOptionSchema]:
        if counts is None:
            candidate_jobs = self._candidate_job_ids(
                scope,
                without_fields=_COUNTRY_FIELDS,
            )
            country_col = getattr(Job, "country_code", None)
            country_expr = (
                func.coalesce(country_col, literal("HK"))
                if country_col is not None
                else case(
                    (Job.source_site == "jobstreet_sg", literal("SG")),
                    else_=literal("HK"),
                )
            )
            count_rows = (
                self.db.query(
                    country_expr,
                    func.count(func.distinct(candidate_jobs.c.job_id)),
                )
                .select_from(Job)
                .join(candidate_jobs, candidate_jobs.c.job_id == Job.id)
                .group_by(country_expr)
                .all()
            )
            counts = {
                str(code).upper(): int(count or 0)
                for code, count in count_rows
                if code
            }
        return [
            JobSearchFacetOptionSchema(
                id=code,
                label=_COUNTRY_LABELS.get(code, code),
                count=count,
                order=idx,
            )
            for idx, (code, count) in enumerate(sorted(counts.items()), start=1)
            if count > 0
        ]

    def _company_industry_options(
        self,
        scope: JobSearchScopeSchema,
        *,
        counts: dict[str, int] | None = None,
    ) -> list[JobSearchFacetOptionSchema]:
        table_names = self._table_names()
        has_canonical = (
            "canonical_employers" in table_names
            and getattr(Company, "canonical_employer_id", None) is not None
        )
        raw_counts: dict[str, int] = dict(counts) if counts is not None else {}
        if counts is None and has_canonical:
            candidate_jobs = self._candidate_job_ids(
                scope,
                without_fields=_COMPANY_INDUSTRY_FIELDS,
            )
            ce_tbl = table(
                "canonical_employers",
                column("id", SA_UUID(as_uuid=True)),
                column("employer_kind"),
                column("primary_industry_code"),
            )
            count_rows = (
                self.db.query(
                    ce_tbl.c.primary_industry_code,
                    func.count(func.distinct(candidate_jobs.c.job_id)),
                )
                .select_from(Job)
                .join(candidate_jobs, candidate_jobs.c.job_id == Job.id)
                .join(Company, Company.id == Job.company_id)
                .join(ce_tbl, ce_tbl.c.id == Company.canonical_employer_id)
                .filter(
                    ce_tbl.c.primary_industry_code.is_not(None),
                    func.coalesce(ce_tbl.c.employer_kind, "direct") != "agency",
                )
                .group_by(ce_tbl.c.primary_industry_code)
                .all()
            )
            raw_counts = {
                str(code).strip(): int(count or 0)
                for code, count in count_rows
                if code and str(code).strip()
            }

        parent_by_code: dict[str, str] = {}
        catalog_rows: list[tuple[str, str | None, str, int | None]] = []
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
                rows = self.db.execute(
                    select(
                        ind_tbl.c.code,
                        ind_tbl.c.parent_code,
                        ind_tbl.c.name_en,
                        ind_tbl.c.level,
                    ).order_by(ind_tbl.c.level, ind_tbl.c.sort_order, ind_tbl.c.code)
                ).all()
                for code, parent_code, name_en, level in rows:
                    code_str = str(code)
                    parent_str = str(parent_code) if parent_code else None
                    catalog_rows.append(
                        (code_str, parent_str, str(name_en or code_str), level)
                    )
                    if parent_str:
                        parent_by_code[code_str] = parent_str
            except SQLAlchemyError:
                catalog_rows = []

        # Roll L2 counts up to their L1 parent codes (each job belongs to at most
        # one canonical employer -> one primary industry code, so L2 counts are disjoint).
        rolled_counts: dict[str, int] = defaultdict(int)
        for code, count in raw_counts.items():
            if count <= 0:
                continue
            rolled_counts[code] += count
            parent_code = parent_by_code.get(code)
            if not parent_code:
                try:
                    from app.data.company_industries import get_industry_seed

                    seed = get_industry_seed(code)
                    if seed is not None and seed.parent_code:
                        parent_code = seed.parent_code
                except ImportError:
                    parent_code = None
            if parent_code and parent_code != code:
                rolled_counts[parent_code] += count

        if catalog_rows:
            return [
                JobSearchFacetOptionSchema(
                    id=code_str,
                    label=name_en,
                    count=rolled_counts.get(code_str, 0),
                    order=idx,
                    parent_id=parent_str,
                    level=str(level) if level is not None else None,
                )
                for idx, (code_str, parent_str, name_en, level) in enumerate(
                    catalog_rows, start=1
                )
            ]

        return [
            JobSearchFacetOptionSchema(
                id=code,
                label=code,
                count=count,
                order=idx,
            )
            for idx, (code, count) in enumerate(sorted(rolled_counts.items()), start=1)
            if count > 0
        ]

    def _employer_kind_options(
        self,
        scope: JobSearchScopeSchema,
        *,
        counts: dict[str, int] | None = None,
    ) -> list[JobSearchFacetOptionSchema]:
        if counts is None:
            table_names = self._table_names()
            has_canonical = (
                "canonical_employers" in table_names
                and getattr(Company, "canonical_employer_id", None) is not None
            )
            candidate_jobs = self._candidate_job_ids(
                scope,
                without_fields=_EMPLOYER_KIND_FIELDS,
            )
            if has_canonical:
                ce_tbl = table(
                    "canonical_employers",
                    column("id", SA_UUID(as_uuid=True)),
                    column("employer_kind"),
                )
                kind_expr = case(
                    (ce_tbl.c.employer_kind == "agency", literal("agency")),
                    else_=literal("direct"),
                )
                count_rows = (
                    self.db.query(
                        kind_expr,
                        func.count(func.distinct(candidate_jobs.c.job_id)),
                    )
                    .select_from(Job)
                    .join(candidate_jobs, candidate_jobs.c.job_id == Job.id)
                    .join(Company, Company.id == Job.company_id)
                    .outerjoin(ce_tbl, ce_tbl.c.id == Company.canonical_employer_id)
                    .group_by(kind_expr)
                    .all()
                )
                counts = {str(kind): int(count or 0) for kind, count in count_rows}
            else:
                direct_count = (
                    self.db.query(func.count(func.distinct(candidate_jobs.c.job_id)))
                    .select_from(Job)
                    .join(candidate_jobs, candidate_jobs.c.job_id == Job.id)
                    .scalar()
                    or 0
                )
                counts = {"direct": int(direct_count)} if direct_count else {}
        return [
            JobSearchFacetOptionSchema(
                id=kind,
                label=label,
                count=counts.get(kind, 0),
                order=idx,
            )
            for idx, (kind, label) in enumerate(_EMPLOYER_KIND_LABELS.items(), start=1)
        ]
