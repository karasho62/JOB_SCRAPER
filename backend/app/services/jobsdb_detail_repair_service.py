from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

from sqlalchemy import exists, or_, select
from sqlalchemy.orm import Query, Session, undefer

from app.database import runtime_table_names
from app.job_intelligence.source_attributes import (
    SourceJobAttributeEvidence,
    SourceJobAttributes,
)
from app.models import Job
from app.models.source_job_attributes import JobSourceClassificationPath, JobSourceClassificationPathNode
from app.search.meilisearch_service import schedule_post_commit_job_sync
from app.services.embedding_document_builder import EmbeddingDocumentBuilder
from app.services.job_description_projection import JobDescriptionProjection
from app.utils.data_mapper import parse_listing_date, parse_salary_range
from app.utils.salary_currency import resolve_effective_salary_and_monthly
from app.utils.sql_patterns import stripped_length
from app.utils.time import utc_now_naive


@dataclass(frozen=True, slots=True)
class JobsDBRepairTarget:
    job_id: UUID
    source_job_id: str
    updated_at: datetime | None


class JobsDBDetailRepairService:
    def __init__(self, db: Session):
        self.db = db

    def _jobs(self) -> Query[Job]:
        return (
            self.db.query(Job)
            .options(undefer(Job.source_site), undefer(Job.source_job_id))
            .filter(Job.source_site == "jobsdb", Job.is_deleted.is_(False))
            .order_by(Job.updated_at.desc(), Job.created_at.desc(), Job.id.desc())
        )

    def list_candidate_jobs(self, *, limit: int = 100) -> list[Job]:
        return self._jobs().limit(limit).all()

    def _subcategory_present(self, job_id):
        # Current writers project paths, leaving the legacy subclass column
        # empty. A child in a projected JobsDB path is sufficient evidence.
        path, node = JobSourceClassificationPath, JobSourceClassificationPathNode
        if not {path.__tablename__, node.__tablename__}.issubset(runtime_table_names(self.db)):
            return False
        return exists(
            select(path.id)
            .join(node, node.path_id == path.id)
            .where(path.job_id == job_id, path.source_site == "jobsdb", node.source_position > 0,
                   stripped_length(node.label) > 0)
        )

    def _repair_query(self) -> Query[Job]:
        has_subcategory = or_(
            stripped_length(Job.source_subclassification_name) > 0,
            self._subcategory_present(Job.id),
        )
        return self._jobs().filter(or_(stripped_length(Job.description) < 250, ~has_subcategory))

    def is_degraded_job(self, job: Job) -> bool:
        if getattr(job, "source_site", None) != "jobsdb":
            return False

        description = str(job.description or "").strip()
        if not description:
            return True
        if len(description) < 250:
            return True
        if str(job.source_subclassification_name or "").strip():
            return False
        return not self.db.scalar(select(self._subcategory_present(job.id)))

    def list_repair_targets(self, *, limit: int = 100) -> list[JobsDBRepairTarget]:
        rows = (
            self._repair_query()
            .with_entities(Job.id, Job.source_job_id, Job.updated_at)
            .limit(limit)
        )
        return [JobsDBRepairTarget(*row) for row in rows]

    def apply_if_current(self, target: JobsDBRepairTarget, parsed_detail: dict) -> bool | None:
        """Skip a deleted, reassigned, repaired or edited job during a browser wait."""
        current = (
            self._repair_query()
            .filter(
                Job.id == target.job_id,
                Job.source_job_id == target.source_job_id,
                Job.updated_at == target.updated_at,
            )
            .populate_existing()
            .with_for_update(of=Job)
            .one_or_none()
        )
        if current is None:
            return None
        before = str(current.description or "").strip()
        self._apply_locked_detail(current, parsed_detail)
        after = str(current.description or "").strip()
        return bool(after and after != before)

    def apply_parsed_detail(self, job: Job, parsed_detail: dict) -> None:
        current = self._jobs().filter(Job.id == job.id).populate_existing().with_for_update(of=Job).one_or_none()
        if current is None:
            raise ValueError("JobsDB repair requires a current JobsDB Job")
        self._apply_locked_detail(current, parsed_detail)

    def _apply_locked_detail(self, job: Job, parsed_detail: dict) -> None:
        source_attribute_payload = parsed_detail.get("source_attribute_evidence")
        if source_attribute_payload is None:
            raise ValueError("JobsDB repaired detail has no Source Job Attribute evidence")
        evidence = SourceJobAttributeEvidence.from_payload(source_attribute_payload)
        previous_document = EmbeddingDocumentBuilder().build_for_job(job)
        description = parsed_detail.get("description_html") or parsed_detail.get("abstract")
        if description:
            job.description = description
        if parsed_detail.get("title"):
            job.title = parsed_detail["title"]
        if "location" in parsed_detail:
            job.location = parsed_detail.get("location")
        if "salary" in parsed_detail:
            job.salary_range = parsed_detail.get("salary")
            job.salary_min, job.salary_max, job.salary_currency = parse_salary_range(job.salary_range)
            projection = resolve_effective_salary_and_monthly(
                salary_label=job.salary_range, salary_min=job.salary_min, salary_max=job.salary_max,
                salary_currency=job.salary_currency, salary_period=parsed_detail.get("salary_period"),
                country_code=job.country_code, source_site=job.source_site,
            )
            job.salary_period = projection.salary_period
            job.effective_salary_currency = projection.effective_salary_currency
            job.currency_inferred = projection.currency_inferred
            job.normalized_monthly_salary_min = projection.normalized_monthly_salary_min
            job.normalized_monthly_salary_max = projection.normalized_monthly_salary_max
        if "listing_date" in parsed_detail:
            job.posted_date = parse_listing_date(parsed_detail.get("listing_date"))

        existing_raw = dict(job.raw_data or {})
        existing_raw.update(parsed_detail)
        job.raw_data = existing_raw
        job.updated_at = utc_now_naive()

        assert isinstance(job.id, UUID)
        SourceJobAttributes(self.db).project(job.id, evidence, load_view=False)
        JobDescriptionProjection(self.db).sync(
            job, previous_hash=previous_document.document_hash,
        )
        schedule_post_commit_job_sync(self.db, job.id)

    def iter_repair_candidates(self, *, limit: int = 100) -> list[Job]:
        return self._repair_query().limit(limit).all()
