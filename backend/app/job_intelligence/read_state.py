from __future__ import annotations

from dataclasses import dataclass
from typing import Iterable, Literal
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.database import runtime_table_names
from app.job_intelligence.enrichment_evidence import (
    MANUAL_ORIGIN,
    SOCIAL_POST_ORIGIN,
    source_enrichment_input_fingerprint,
)
from app.models.job import Job
from app.models.manual_job import ManualJobEvidence
from app.models.related_jobs_snapshot import JobRelatedJobsSnapshot
from app.models.social_hiring import SocialPostJobEvidence
from app.models.source_job_attributes import JobSourceAttributeProjection


@dataclass(frozen=True)
class JobIntelligenceReadState:
    freshness: Literal["not_enriched", "current", "stale"]
    eligibility: Literal["needs_job_description", "pending", "current", "stale"]
    is_manual: bool
    is_social_post: bool = False


def resolve_job_intelligence_state(
    job,
    *,
    saved_source_hash: str | None,
    attribute_hash: str | None,
    saved_manual_hash: str | None,
    manual_hash: str | None,
    saved_social_post_hash: str | None = None,
    social_post_hash: str | None = None,
) -> JobIntelligenceReadState:
    """Resolve saved analysis from one coherent set of facts and input markers."""
    origin = str(job.source_site or "").strip().lower()
    is_manual = origin == MANUAL_ORIGIN
    is_social_post = origin == SOCIAL_POST_ORIGIN
    if is_manual:
        is_stale = saved_manual_hash is not None and saved_manual_hash != manual_hash
    elif is_social_post:
        is_stale = (
            saved_social_post_hash is not None
            and saved_social_post_hash != social_post_hash
        )
    else:
        is_stale = job.ai_enriched_at is not None and (
            saved_source_hash is None
            or attribute_hash is None
            or source_enrichment_input_fingerprint(job, attribute_hash)
            != saved_source_hash
        )
    freshness: Literal["not_enriched", "current", "stale"]
    if is_stale:
        freshness = "stale"
    elif job.ai_enriched_at is not None:
        freshness = "current"
    else:
        freshness = "not_enriched"

    eligibility: Literal["needs_job_description", "pending", "current", "stale"]
    if (is_manual or is_social_post) and not str(job.description or "").strip():
        eligibility = "needs_job_description"
    elif is_stale:
        eligibility = "stale"
    elif job.ai_enriched_at is not None:
        eligibility = "current"
    else:
        eligibility = "pending"
    return JobIntelligenceReadState(
        freshness,
        eligibility,
        is_manual,
        is_social_post=is_social_post,
    )


def read_job_intelligence_states(
    db: Session, job_ids: Iterable[UUID]
) -> dict[UUID, JobIntelligenceReadState]:
    """Read only returned page IDs, once, without relying on loaded ORM state."""
    identities = tuple(dict.fromkeys(job_ids))
    if not identities:
        return {}
    has_social = SocialPostJobEvidence.__tablename__ in runtime_table_names(db)
    columns = [
        Job.id,
        Job.source_site,
        Job.source_job_id,
        Job.title,
        Job.description,
        Job.source_classification_name,
        Job.source_subclassification_name,
        Job.ai_enriched_at,
        JobRelatedJobsSnapshot.source_evidence_hash.label("saved_source_hash"),
        JobSourceAttributeProjection.evidence_hash.label("attribute_hash"),
        ManualJobEvidence.enriched_evidence_hash.label("saved_manual_hash"),
        ManualJobEvidence.evidence_hash.label("manual_hash"),
    ]
    if has_social:
        columns.extend(
            [
                SocialPostJobEvidence.enriched_evidence_hash.label(
                    "saved_social_post_hash"
                ),
                SocialPostJobEvidence.evidence_hash.label("social_post_hash"),
            ]
        )
    stmt = (
        select(*columns)
        .outerjoin(
            JobRelatedJobsSnapshot, JobRelatedJobsSnapshot.source_job_id == Job.id
        )
        .outerjoin(
            JobSourceAttributeProjection, JobSourceAttributeProjection.job_id == Job.id
        )
        .outerjoin(ManualJobEvidence, ManualJobEvidence.job_id == Job.id)
    )
    if has_social:
        stmt = stmt.outerjoin(
            SocialPostJobEvidence, SocialPostJobEvidence.job_id == Job.id
        )
    rows = db.execute(
        stmt.where(Job.id.in_(identities), Job.is_deleted.is_(False))
    ).all()
    return {
        row.id: resolve_job_intelligence_state(
            row,
            saved_source_hash=row.saved_source_hash,
            attribute_hash=row.attribute_hash,
            saved_manual_hash=row.saved_manual_hash,
            manual_hash=row.manual_hash,
            saved_social_post_hash=(
                row.saved_social_post_hash if has_social else None
            ),
            social_post_hash=(row.social_post_hash if has_social else None),
        )
        for row in rows
    }
