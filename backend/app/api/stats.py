"""Statistics endpoints backed by ordinary current taxonomy assignments."""

from typing import Annotated, Any, Dict

from fastapi import APIRouter, Depends, Query
from sqlalchemy import and_, exists, func, select, true
from sqlalchemy.orm import Session, aliased

from app.database import get_db
from app.models.current_taxonomy import (
    CurrentJobSkillAssignment,
    CurrentTaxonomyNodeRecord,
)
from app.models.job import Job
from app.schemas.stats import (
    DashboardOverviewStatsSchema,
    DashboardSkillStatsSchema,
)
from app.services.enrichment_run_service import EnrichmentRunService


router = APIRouter(prefix="/api/stats", tags=["stats"])


def get_skill_dashboard_bucket(skill_name: str, category_name: str) -> str | None:
    """Map current Skills into stable Dashboard presentation buckets."""
    category = str(category_name or "")
    name = str(skill_name or "").lower()
    if category == "Other":
        return None
    if category == "DevOps":
        if any(
            token in name
            for token in (
                "azure",
                "aws",
                "kubernetes",
                "docker",
                "ci/cd",
                "microsoft 365",
                "jenkins",
                "github actions",
            )
        ):
            return "Platform & Cloud"
        if any(
            token in name
            for token in (
                "linux",
                "windows server",
                "windows",
                "network",
                "vpn",
                "active directory",
                "unix",
                "vmware",
            )
        ):
            return "Systems & Network"
        if any(
            token in name
            for token in ("firewall", "cybersecurity", "security", "identity")
        ):
            return "Security & Identity"
        return "Infrastructure"
    return category


def _english_label(node):
    return node.labels["en"].as_string()


def _percentage(numerator: int, denominator: int) -> int:
    return round((numerator / denominator) * 100) if denominator else 0


def _dashboard_job_population_predicate():
    """Return the shared retained-corpus predicate for Dashboard Job metrics."""
    return Job.is_deleted.is_(False)


@router.get("/overview", response_model=DashboardOverviewStatsSchema)
def get_overview(db: Session = Depends(get_db)) -> Dict[str, Any]:
    queue_counts = EnrichmentRunService(db).get_job_queue_counts()
    return {
        "total_jobs": queue_counts["total_jobs"],
        "enriched_jobs": queue_counts["enriched_jobs"],
        "eligible_enriched_jobs": queue_counts["eligible_enriched_jobs"],
        "ai_eligible_jobs": queue_counts["ai_eligible_jobs"],
        "ineligible_jobs": queue_counts["ineligible_jobs"],
        "pending_enrichment": queue_counts["pending_jobs"],
    }


@router.get("/skills", response_model=DashboardSkillStatsSchema)
def get_skill_stats(
    limit: Annotated[int, Query(ge=1, le=100)] = 20,
    category: str | None = None,
    db: Session = Depends(get_db),
) -> Dict[str, Any]:
    skill = aliased(CurrentTaxonomyNodeRecord)
    technology = aliased(CurrentTaxonomyNodeRecord)
    skill_category = aliased(CurrentTaxonomyNodeRecord)
    # Resolve labels once per governed Skill, rather than once per assignment.
    metadata = (
        db.query(
            skill.code.label("code"),
            _english_label(skill).label("name"),
            _english_label(skill_category).label("category"),
        )
        .select_from(skill)
        .join(
            technology,
            and_(
                technology.taxonomy == "skill",
                technology.code == skill.parent_code,
            ),
        )
        .join(
            skill_category,
            and_(
                skill_category.taxonomy == "skill",
                skill_category.code == technology.parent_code,
            ),
        )
        .filter(
            skill.taxonomy == "skill",
            skill.is_active.is_(True),
            skill.is_assignable.is_(True),
            technology.is_active.is_(True),
            skill_category.is_active.is_(True),
        )
        .cte("dashboard_skills")
    )
    # Avoid materializing a full per-assignment CTE: group assignments directly by
    # skill_code (unique per Job via PK) and compute cross-skill coverage with a
    # decorrelated EXISTS semi-join against active governed skill codes.
    counts = (
        select(
            CurrentJobSkillAssignment.skill_code.label("code"),
            func.count().label("count"),
        )
        .select_from(CurrentJobSkillAssignment)
        .join(Job, Job.id == CurrentJobSkillAssignment.job_id)
        .where(_dashboard_job_population_predicate(), Job.ai_enriched_at.isnot(None))
        .group_by(CurrentJobSkillAssignment.skill_code)
        .subquery("skill_counts")
    )
    ranked_subquery = (
        select(metadata, counts.c.count)
        .join(counts, counts.c.code == metadata.c.code)
    )
    if category:
        ranked_subquery = ranked_subquery.where(metadata.c.category == category)
    ranked = ranked_subquery.order_by(
        counts.c.count.desc(), metadata.c.code.asc(),
    ).limit(limit).subquery("ranked_skills")
    has_governed_skill = exists(
        select(1)
        .select_from(CurrentJobSkillAssignment)
        .where(
            CurrentJobSkillAssignment.job_id == Job.id,
            CurrentJobSkillAssignment.skill_code.in_(select(metadata.c.code)),
        )
    )
    totals = select(
        select(func.count(Job.id)).where(
            _dashboard_job_population_predicate(),
            Job.ai_enriched_at.isnot(None),
        ).scalar_subquery().label("processed_total"),
        select(func.count(Job.id)).where(
            _dashboard_job_population_predicate(),
            Job.ai_enriched_at.isnot(None),
            has_governed_skill,
        ).scalar_subquery().label("matched_job_total"),
    ).subquery("skill_totals")
    # One statement gives all metrics the same PostgreSQL snapshot. The outer
    # join retains the totals even when the requested ranking has no rows.
    results = db.execute(
        select(*totals.c, *ranked.c)
        .select_from(totals.outerjoin(ranked, true()))
        .order_by(ranked.c.count.desc(), ranked.c.code.asc())
    ).all()
    processed_total = int(results[0].processed_total or 0)
    matched_job_total = int(results[0].matched_job_total or 0)
    return {
        "processed_total": processed_total,
        "matched_job_total": matched_job_total,
        "match_coverage": _percentage(matched_job_total, processed_total),
        "skills": [
            {
                "code": row.code,
                "name": row.name,
                "category": row.category,
                "count": int(row._mapping["count"] or 0),
                "prevalence": _percentage(
                    int(row._mapping["count"] or 0), processed_total
                ),
                "dashboard_bucket": get_skill_dashboard_bucket(
                    row.name,
                    row.category,
                ),
            }
            for row in results
            if row.code is not None
        ],
    }
