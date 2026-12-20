from __future__ import annotations

from collections.abc import Sequence
from typing import Any, cast
from uuid import UUID

from sqlalchemy import delete, or_, select
from sqlalchemy.orm import Session, aliased, undefer

from app.database import runtime_table_names
from app.job_intelligence.enrichment_evidence import (
    MANUAL_ORIGIN,
    SOCIAL_POST_ORIGIN,
    source_enrichment_input_fingerprint,
)
from app.job_intelligence.product_read_model import JobIntelligenceProductReadModel
from app.models.company import Company
from app.models.job import Job
from app.models.manual_job import ManualJobEvidence
from app.models.related_jobs_snapshot import (
    JobRelatedJobsSnapshot,
    JobRelatedJobsSnapshotItem,
)
from app.models.social_hiring import SocialPostJobEvidence
from app.models.source_job_attributes import JobSourceAttributeProjection
from app.search.meilisearch_service import MeilisearchSyncService
from app.services.job_recommendation_service import JobRecommendationService
from app.utils.time import utc_now


class RelatedJobsService:
    """Persist and read the current provider-neutral Related Jobs result."""

    MAX_RESULTS = 5

    def __init__(
        self,
        db: Session,
        *,
        meilisearch_service: MeilisearchSyncService | None = None,
    ) -> None:
        self.db = db
        self.meilisearch_service = meilisearch_service

    def replace_snapshot(
        self,
        *,
        source_job_id: UUID,
        source_evidence_hash: str,
        model_provenance: dict[str, object],
        selections: Sequence[dict[str, object]],
        require_empty: bool = False,
    ) -> None:
        if len(selections) > self.MAX_RESULTS:
            raise ValueError(
                f"Related Jobs snapshot supports at most {self.MAX_RESULTS} items"
            )
        normalized_selections: list[tuple[UUID, str]] = []
        seen_targets: set[UUID] = set()
        for selection in selections:
            target_job_id = UUID(str(selection.get("job_id") or ""))
            if target_job_id == source_job_id:
                raise ValueError("Related Jobs snapshot cannot reference source job")
            if target_job_id in seen_targets:
                raise ValueError("Related Jobs snapshot cannot contain duplicate target jobs")
            reason = str(selection.get("reason") or "").strip()
            if not reason:
                raise ValueError("Related Jobs snapshot reason is required")
            seen_targets.add(target_job_id)
            normalized_selections.append((target_job_id, reason))

        snapshot = self.db.get(JobRelatedJobsSnapshot, source_job_id)
        if require_empty and snapshot is not None:
            raise ValueError("Job already has a related jobs snapshot")
        now = utc_now()
        if snapshot is None:
            snapshot = JobRelatedJobsSnapshot(
                # Column(UUID) leaves SQLAlchemy's _UUID_RETURN unbound.
                source_job_id=cast(Any, source_job_id),
                source_evidence_hash=source_evidence_hash,
                model_provenance=dict(model_provenance),
                completed_at=now,
                updated_at=now,
            )
            self.db.add(snapshot)
            self.db.flush()
        else:
            snapshot.source_evidence_hash = source_evidence_hash
            snapshot.model_provenance = dict(model_provenance)
            snapshot.completed_at = now
            snapshot.updated_at = now
            self.db.execute(
                delete(JobRelatedJobsSnapshotItem).where(
                    JobRelatedJobsSnapshotItem.source_job_id == source_job_id
                )
            )
            self.db.flush()

        for position, (target_job_id, reason) in enumerate(normalized_selections):
            self.db.add(
                JobRelatedJobsSnapshotItem(
                    source_job_id=cast(Any, source_job_id),
                    target_job_id=cast(Any, target_job_id),
                    position=position,
                    reason=reason,
                )
            )
        self.db.flush()

    def recommend_for_job(self, job_id: UUID, *, limit: int = 5) -> dict[str, Any]:
        if isinstance(limit, bool):
            raise ValueError("limit must be an integer")
        if limit <= 0:
            return {"result_source": "similarity", "recommendations": []}
        source_job = aliased(Job)
        has_social = SocialPostJobEvidence.__tablename__ in runtime_table_names(self.db)
        stmt = (
            select(
                JobRelatedJobsSnapshotItem,
                Job,
                Company,
                source_job,
                JobRelatedJobsSnapshot.source_evidence_hash,
                JobSourceAttributeProjection.evidence_hash,
            )
            .join(
                JobRelatedJobsSnapshot,
                JobRelatedJobsSnapshot.source_job_id
                == JobRelatedJobsSnapshotItem.source_job_id,
            )
            .join(source_job, source_job.id == JobRelatedJobsSnapshot.source_job_id)
            .outerjoin(ManualJobEvidence, ManualJobEvidence.job_id == source_job.id)
            .outerjoin(
                JobSourceAttributeProjection,
                JobSourceAttributeProjection.job_id == source_job.id,
            )
        )
        if has_social:
            stmt = stmt.outerjoin(
                SocialPostJobEvidence,
                SocialPostJobEvidence.job_id == source_job.id,
            )
        evidence_match_clauses = [
            or_(
                source_job.source_site != MANUAL_ORIGIN,
                ManualJobEvidence.evidence_hash
                == JobRelatedJobsSnapshot.source_evidence_hash,
            )
        ]
        if has_social:
            evidence_match_clauses.append(
                or_(
                    source_job.source_site != SOCIAL_POST_ORIGIN,
                    SocialPostJobEvidence.evidence_hash
                    == JobRelatedJobsSnapshot.source_evidence_hash,
                )
            )
        rows = tuple(
            self.db.execute(
                stmt.join(Job, Job.id == JobRelatedJobsSnapshotItem.target_job_id)
                .join(Company, Company.id == Job.company_id)
                .where(
                    JobRelatedJobsSnapshotItem.source_job_id == job_id,
                    source_job.is_deleted.is_(False),
                    *evidence_match_clauses,
                    Job.is_deleted.is_(False),
                )
                .order_by(JobRelatedJobsSnapshotItem.position)
                .limit(min(max(limit, 0), self.MAX_RESULTS))
                .options(
                    undefer(source_job.source_site),
                    undefer(source_job.source_job_id),
                    undefer(Job.source_site),
                )
                .execution_options(populate_existing=True)
            )
        )
        if rows:
            _, _, _, source, saved_hash, attribute_hash = rows[0]
            if source.source_site not in {MANUAL_ORIGIN, SOCIAL_POST_ORIGIN} and (
                attribute_hash is None
                or source_enrichment_input_fingerprint(source, attribute_hash)
                != saved_hash
            ):
                rows = ()
        if rows:
            employment_states = JobIntelligenceProductReadModel(
                self.db
            ).get_employment_type_states([job.id for _item, job, *_rest in rows])
            return {
                "result_source": "ai_ranked",
                "recommendations": [
                    {
                        "id": job.id,
                        "job_id": job.job_id,
                        "origin": "manual_entry"
                        if job.source_site == "manual"
                        else job.source_site,
                        "title": job.title,
                        "company_name": company.name,
                        "location": job.location,
                        "employment_types": employment_states[job.id][
                            "employment_types"
                        ],
                        "job_intelligence_availability": {
                            "source_attributes": employment_states[job.id][
                                "source_attributes_availability"
                            ],
                            "skills": {
                                "available": False,
                                "unavailable_code": "JOB_INTELLIGENCE_NOT_COMPOSED",
                            },
                        },
                        "posted_date": job.posted_date.isoformat()
                        if job.posted_date
                        else None,
                        "reason": item.reason,
                    }
                    for item, job, company, _source, _snapshot_hash, _attribute_hash in rows
                ],
            }
        return {
            "result_source": "similarity",
            "recommendations": JobRecommendationService(
                self.db,
                meilisearch_service=self.meilisearch_service,
            ).recommend_for_job(job_id, limit=limit),
        }


__all__ = ["RelatedJobsService"]
