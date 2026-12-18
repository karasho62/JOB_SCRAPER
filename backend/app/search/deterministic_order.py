from __future__ import annotations

from typing import Any

from sqlalchemy import case, func

from app.models.job import Job


def _salary_desc_expr():
    norm_max = getattr(Job, "normalized_monthly_salary_max", None)
    norm_min = getattr(Job, "normalized_monthly_salary_min", None)
    if norm_max is not None and norm_min is not None:
        return func.coalesce(norm_max, norm_min, Job.salary_max, Job.salary_min)
    return func.coalesce(Job.salary_max, Job.salary_min)


def _salary_asc_expr():
    norm_min = getattr(Job, "normalized_monthly_salary_min", None)
    norm_max = getattr(Job, "normalized_monthly_salary_max", None)
    if norm_min is not None and norm_max is not None:
        return func.coalesce(norm_min, norm_max, Job.salary_min, Job.salary_max)
    return func.coalesce(Job.salary_min, Job.salary_max)


def apply_deterministic_lexical_order(
    query,
    *,
    prefix_job_ids=(),
    sort_by: str = "relevance",
):
    """One total lexical order shared by pages, previews, and CSV exports."""
    ordered = query.order_by(None)
    prefix = list(prefix_job_ids)
    if prefix:
        positions = {job_id: position for position, job_id in enumerate(prefix)}
        ordered = ordered.order_by(
            case(positions, value=Job.id, else_=len(prefix)),
        )

    normalized_sort = str(sort_by or "relevance").strip().lower() or "relevance"
    recency_desc = func.coalesce(Job.posted_date, Job.created_at).desc().nulls_last()
    tie_breakers = (
        Job.source_site.asc(),
        Job.source_job_id.asc(),
        Job.id.asc(),
    )

    primary: tuple[Any, ...]
    if normalized_sort == "posted_date_desc":
        primary = (
            Job.posted_date.desc().nulls_last(),
            Job.created_at.desc().nulls_last(),
        )
    elif normalized_sort == "posted_date_asc":
        primary = (
            Job.posted_date.asc().nulls_last(),
            Job.created_at.asc().nulls_last(),
        )
    elif normalized_sort == "salary_desc":
        primary = (_salary_desc_expr().desc().nulls_last(), recency_desc)
    elif normalized_sort == "salary_asc":
        primary = (_salary_asc_expr().asc().nulls_last(), recency_desc)
    elif normalized_sort == "created_at_desc":
        primary = (
            Job.created_at.desc().nulls_last(),
            Job.posted_date.desc().nulls_last(),
        )
    elif normalized_sort == "experience_asc":
        primary = (Job.experience_min_years.asc().nulls_last(), recency_desc)
    elif normalized_sort == "experience_desc":
        primary = (Job.experience_min_years.desc().nulls_last(), recency_desc)
    else:
        primary = (recency_desc,)

    return ordered.order_by(*primary, *tie_breakers)


__all__ = ["apply_deterministic_lexical_order"]
