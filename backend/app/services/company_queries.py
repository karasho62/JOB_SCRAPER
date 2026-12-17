"""Canonical Employer projections shared by browsing and enrichment (ADR 0008)."""

from sqlalchemy import case, func, or_
from sqlalchemy.orm import Session, joinedload, undefer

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
    """
    has_employers = CanonicalEmployer.__tablename__ in runtime_table_names(db)
    missing = case((description_present(db), 0), else_=1)
    group = (
        Company.canonical_employer_id.is_(None),
        func.coalesce(Company.canonical_employer_id, Company.id),
    )
    updated = Company.ai_description_updated_at
    if has_employers:
        updated = case(
            (
                company_description_present_clause(CanonicalEmployer.ai_description),
                CanonicalEmployer.ai_description_updated_at,
            ),
            else_=updated,
        )
    if mode == "generate_missing":
        ordering = (Company.created_at.asc(), Company.id.asc())
    elif mode == "regenerate_existing":
        ordering = (updated.asc().nullsfirst(), Company.id.asc())
    elif mode == "browse":
        ordering = (Company.created_at.desc(), Company.id.desc())
    else:
        raise ValueError(f"Unsupported Company Enrichment mode: {mode}")

    query = db.query(
        Company.id.label("company_id"),
        Company.canonical_employer_id.label("canonical_employer_id"),
        Company.created_at.label("created_at"),
        updated.label("ai_description_updated_at"),
        missing.label("missing"),
        func.row_number()
        .over(partition_by=group, order_by=(missing, *ordering))
        .label("employer_rank"),
        *(
            func.max(case((predicate, 1), else_=0))
            .over(partition_by=group)
            .label(f"matches_{index}")
            for index, predicate in enumerate(matches)
        ),
    ).select_from(Company)
    if has_employers:
        query = query.outerjoin(CanonicalEmployer, Company.canonical_employer_id == CanonicalEmployer.id)
    ranked = query.filter(Company.is_deleted.is_(False)).subquery()
    return (
        db.query(ranked)
        .filter(
            ranked.c.employer_rank == 1,
            *(ranked.c[f"matches_{index}"] == 1 for index in range(len(matches))),
        )
        .subquery()
    )
