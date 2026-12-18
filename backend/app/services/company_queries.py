"""Canonical Employer projections shared by browsing and enrichment (ADR 0008)."""

from typing import Any

from sqlalchemy import and_, case, exists, func, or_
from sqlalchemy.orm import Session, aliased, joinedload, undefer

from app.database import runtime_table_names
from app.models import CanonicalEmployer, Company, CompanyIndustry
from app.utils.company_descriptions import company_description_present_clause


def company_profile_options(db: Session) -> list:
    tables = runtime_table_names(db)
    options = [undefer(Company.source_site)]
    if CanonicalEmployer.__tablename__ in tables:
        employer = joinedload(Company.canonical_employer)
        if CompanyIndustry.__tablename__ in tables:
            employer = employer.joinedload(CanonicalEmployer.primary_industry)
        options.append(employer)
    return options


def description_present(db: Session):
    source_ready = company_description_present_clause(Company.ai_description)
    if CanonicalEmployer.__tablename__ not in runtime_table_names(db):
        return source_ready
    return or_(
        company_description_present_clause(CanonicalEmployer.ai_description),
        source_ready,
    )


def _sibling_outranks_clause(
    rep,
    sib,
    rep_ce,
    *,
    has_employers: bool,
    mode: str,
):
    """Return a SQL predicate that is True when live sibling ``sib`` outranks ``rep``."""
    rep_src_ready = company_description_present_clause(rep.ai_description)
    sib_src_ready = company_description_present_clause(sib.ai_description)
    if has_employers:
        ce_ready = company_description_present_clause(rep_ce.ai_description)
        sib_beats_missing = and_(~ce_ready, sib_src_ready, ~rep_src_ready)
        tied_missing = or_(
            ce_ready,
            and_(sib_src_ready, rep_src_ready),
            and_(~sib_src_ready, ~rep_src_ready),
        )
    else:
        ce_ready = None
        sib_beats_missing = and_(sib_src_ready, ~rep_src_ready)
        tied_missing = or_(
            and_(sib_src_ready, rep_src_ready),
            and_(~sib_src_ready, ~rep_src_ready),
        )

    same_created_at = or_(
        sib.created_at == rep.created_at,
        and_(sib.created_at.is_(None), rep.created_at.is_(None)),
    )
    if mode == "browse":
        tie_breaker = or_(
            and_(sib.created_at.isnot(None), rep.created_at.is_(None)),
            sib.created_at > rep.created_at,
            and_(same_created_at, sib.id > rep.id),
        )
    elif mode == "generate_missing":
        tie_breaker = or_(
            and_(sib.created_at.isnot(None), rep.created_at.is_(None)),
            sib.created_at < rep.created_at,
            and_(same_created_at, sib.id < rep.id),
        )
    elif mode == "regenerate_existing":
        sib_u = sib.ai_description_updated_at
        rep_u = rep.ai_description_updated_at
        local_tie_breaker = or_(
            and_(sib_u.is_(None), rep_u.isnot(None)),
            and_(sib_u.is_(None), rep_u.is_(None), sib.id < rep.id),
            and_(
                sib_u.isnot(None),
                rep_u.isnot(None),
                or_(sib_u < rep_u, and_(sib_u == rep_u, sib.id < rep.id)),
            ),
        )
        if ce_ready is not None:
            tie_breaker = or_(
                and_(ce_ready, sib.id < rep.id),
                and_(~ce_ready, local_tie_breaker),
            )
        else:
            tie_breaker = local_tie_breaker
    else:
        raise ValueError(f"Unsupported Company Enrichment mode: {mode}")

    return or_(sib_beats_missing, and_(tied_missing, tie_breaker))


def ranked_employers(
    db: Session,
    *,
    mode: str = "browse",
    matches: tuple = (),
):
    """Choose one representative before applying status filters or pagination.

    A ready legacy Source takes priority over a pending sibling. Name and
    country filters may each match any live sibling, independently of the
    representative used to display the shared description.

    Uses NOT EXISTS anti-join + optional group-level INTERSECT/DISTINCT instead
    of filtering ``employer_rank = 1 AND matches_0 = 1`` over a WindowAgg so
    PostgreSQL keeps accurate cardinality estimates and uses hash joins.
    """
    if mode not in {"browse", "generate_missing", "regenerate_existing"}:
        raise ValueError(f"Unsupported Company Enrichment mode: {mode}")

    has_employers = CanonicalEmployer.__tablename__ in runtime_table_names(db)
    rep = aliased(Company)
    sib = aliased(Company)
    rep_ce = aliased(CanonicalEmployer) if has_employers else None

    updated: Any
    if rep_ce is not None:
        missing = case(
            (
                or_(
                    company_description_present_clause(rep_ce.ai_description),
                    company_description_present_clause(rep.ai_description),
                ),
                0,
            ),
            else_=1,
        )
        updated = case(
            (
                company_description_present_clause(rep_ce.ai_description),
                rep_ce.ai_description_updated_at,
            ),
            else_=rep.ai_description_updated_at,
        )
    else:
        missing = case((company_description_present_clause(rep.ai_description), 0), else_=1)
        updated = rep.ai_description_updated_at

    outranked = exists().where(
        sib.canonical_employer_id == rep.canonical_employer_id,
        sib.is_deleted.is_(False),
        sib.id != rep.id,
        _sibling_outranks_clause(rep, sib, rep_ce, has_employers=has_employers, mode=mode),
    )
    query = (
        db.query(
            rep.id.label("company_id"),
            rep.canonical_employer_id.label("canonical_employer_id"),
            rep.created_at.label("created_at"),
            updated.label("ai_description_updated_at"),
            missing.label("missing"),
        )
        .select_from(rep)
    )
    if rep_ce is not None:
        query = query.outerjoin(rep_ce, rep.canonical_employer_id == rep_ce.id)

    if matches:
        group_is_standalone = case((Company.canonical_employer_id.is_(None), 1), else_=0)
        group_id = func.coalesce(Company.canonical_employer_id, Company.id)
        per_predicate_queries = []
        for predicate in matches:
            pred_q = db.query(
                group_is_standalone.label("is_standalone"),
                group_id.label("group_id"),
            ).select_from(Company)
            if has_employers:
                pred_q = pred_q.outerjoin(
                    CanonicalEmployer,
                    Company.canonical_employer_id == CanonicalEmployer.id,
                )
            per_predicate_queries.append(
                pred_q.filter(Company.is_deleted.is_(False), predicate)
            )
        if len(per_predicate_queries) == 1:
            matching_groups = per_predicate_queries[0].distinct().subquery()
        else:
            matching_groups = (
                per_predicate_queries[0]
                .intersect(*per_predicate_queries[1:])
                .subquery()
            )
        query = query.join(
            matching_groups,
            and_(
                case((rep.canonical_employer_id.is_(None), 1), else_=0)
                == matching_groups.c.is_standalone,
                func.coalesce(rep.canonical_employer_id, rep.id)
                == matching_groups.c.group_id,
            ),
        )

    return query.filter(
        rep.is_deleted.is_(False),
        or_(rep.canonical_employer_id.is_(None), ~outranked),
    ).subquery()
