from __future__ import annotations

from uuid import UUID

from sqlalchemy.orm import Session

from app.models.job import Job
from app.search.meilisearch_service import schedule_post_commit_job_sync
from app.services.embedding_document_builder import EmbeddingDocumentBuilder


class JobDescriptionProjection:
    """Schedule Meilisearch search synchronization on Job write."""

    def __init__(self, db: Session):
        self.db = db

    def sync(
        self,
        job: Job,
        *,
        previous_hash: str | None = None,
        event_type: str = "job.description_changed",
        source_service: str = "job-description-projection",
    ) -> None:
        """Caller holds the existing Job lock and owns the surrounding commit."""
        _ = (event_type, source_service)
        document = EmbeddingDocumentBuilder().build_for_job(job)
        if document.document_hash == previous_hash:
            return
        if isinstance(job.id, UUID):
            schedule_post_commit_job_sync(self.db, job.id)
