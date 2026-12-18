from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Iterable, Literal, cast as typing_cast
from uuid import UUID

from sqlalchemy import Text, cast, func, literal
from sqlalchemy.orm import Session
from sqlalchemy.sql import ColumnElement

from app.job_intelligence.foundation.hashing import canonical_json, normalized_content_hash

from app.job_intelligence.source_attributes import (
    EmploymentTypeView,
    SourceJobAttributes,
    SourceJobAttributesView,
)
from app.models.job import Job
from app.models.manual_job import ManualJobEvidence
from app.models.social_hiring import SocialPostJobEvidence
from app.models.source_job_attributes import JobSourceAttributeProjection


MANUAL_ORIGIN = "manual"
SOCIAL_POST_ORIGIN = "social_post"
_SOURCE_INPUT_JOB_FIELDS = (
    "source_site", "source_job_id", "title", "description",
    "source_classification_name", "source_subclassification_name",
)
_SOURCE_INPUT_EMPTY_FIELDS = (
    "description", "source_classification_name", "source_subclassification_name",
)


@dataclass(frozen=True)
class JobEnrichmentInput:
    origin: str
    evidence: SourceJobAttributesView
    operator_authored_fields: frozenset[str]
    input_fingerprint: str


def _source_input_fields(job, source_evidence_hash):
    return {
        "contract": "source-job-enrichment-input-v1",
        **{field: getattr(job, field) for field in _SOURCE_INPUT_JOB_FIELDS},
        "source_attribute_evidence_hash": source_evidence_hash,
    }


def source_enrichment_input_fingerprint(job: Job, source_evidence_hash: str) -> str:
    """Fingerprint Source-owned facts used by one AI request, not search text."""
    fields = _source_input_fields(job, source_evidence_hash)
    fields["source_site"] = str(job.source_site or "").strip().lower()
    for field in _SOURCE_INPUT_EMPTY_FIELDS:
        fields[field] = fields[field] or ""
    return normalized_content_hash(fields)


def source_enrichment_input_fingerprint_expression(
    source_evidence_hash: ColumnElement[str],
) -> ColumnElement[str]:
    """Compare the same complete Source input inside PostgreSQL selection SQL."""
    fields = _source_input_fields(Job, source_evidence_hash)
    fields["contract"] = literal(fields["contract"])
    fields["source_site"] = func.lower(func.trim(func.coalesce(Job.source_site, "")))
    for field in _SOURCE_INPUT_EMPTY_FIELDS:
        fields[field] = func.coalesce(fields[field], "")
    # Serialize each scalar with PostgreSQL's JSON escaping, keeping the Python
    # canonical key order and compact separators without touching string contents.
    parts: list[ColumnElement[str]] = [literal("{")]
    for position, key in enumerate(sorted(fields)):
        if position:
            parts.append(literal(","))
        parts.extend(
            [
                literal(canonical_json(key) + ":"),
                func.coalesce(cast(func.to_json(cast(fields[key], Text)), Text), "null"),
            ]
        )
    parts.append(literal("}"))
    return func.encode(func.sha256(func.convert_to(func.concat(*parts), "UTF8")), "hex")


@dataclass(frozen=True)
class JobEnrichmentInspection:
    status: Literal["supported", "needs_job_description", "excluded"]
    reason: str | None = None
    enrichment_input: JobEnrichmentInput | None = None

    @property
    def supported(self) -> bool:
        return self.status == "supported" and self.enrichment_input is not None


class JobEnrichmentEvidence:
    """Resolve Source and Manual facts behind one enrichment boundary."""

    def __init__(self, db: Session) -> None:
        self.db = db

    def inspect(self, job: Job) -> JobEnrichmentInspection:
        origin = str(job.source_site or "").strip().lower()
        if origin == MANUAL_ORIGIN:
            return self._inspect_manual(job)
        if origin == SOCIAL_POST_ORIGIN:
            return self._inspect_social_post(job)
        return self._inspect_source(job)

    def _existing_evidence_ids(
        self, model: Any, job_ids: list[UUID], *, chunk_size: int = 500
    ) -> set[UUID]:
        if not job_ids:
            return set()
        found: set[UUID] = set()
        for start in range(0, len(job_ids), chunk_size):
            chunk = job_ids[start : start + chunk_size]
            rows = (
                self.db.query(model.job_id)
                .filter(model.job_id.in_(chunk))
                .all()
            )
            found.update(row[0] for row in rows)
        return found

    def inspect_support_batch(
        self, jobs: Iterable[Job]
    ) -> dict[UUID, tuple[bool, str | None]]:
        """Batch-check enrichment eligibility without N+1 attribute hydration queries."""
        job_list = list(jobs)
        if not job_list:
            return {}

        manual_ids: list[UUID] = []
        social_ids: list[UUID] = []
        source_ids: list[UUID] = []
        for job in job_list:
            job_uuid = typing_cast(UUID, job.id)
            origin = str(job.source_site or "").strip().lower()
            if origin == MANUAL_ORIGIN:
                manual_ids.append(job_uuid)
            elif origin == SOCIAL_POST_ORIGIN:
                social_ids.append(job_uuid)
            else:
                source_ids.append(job_uuid)

        manual_present = self._existing_evidence_ids(ManualJobEvidence, manual_ids)
        social_present = self._existing_evidence_ids(SocialPostJobEvidence, social_ids)
        source_present = self._existing_evidence_ids(
            JobSourceAttributeProjection, source_ids
        )

        results: dict[UUID, tuple[bool, str | None]] = {}
        for job in job_list:
            job_uuid = typing_cast(UUID, job.id)
            origin = str(job.source_site or "").strip().lower()
            has_description = getattr(job, "has_description", None)
            if has_description is None:
                has_description = bool(str(getattr(job, "description", "") or "").strip())
            if origin == MANUAL_ORIGIN:
                if job_uuid not in manual_present:
                    results[job_uuid] = (False, "manual_evidence_missing")
                elif not has_description:
                    results[job_uuid] = (False, "needs_job_description")
                else:
                    results[job_uuid] = (True, None)
            elif origin == SOCIAL_POST_ORIGIN:
                if job_uuid not in social_present:
                    results[job_uuid] = (False, "social_post_evidence_missing")
                elif not has_description:
                    results[job_uuid] = (False, "needs_job_description")
                else:
                    results[job_uuid] = (True, None)
            else:
                if job_uuid not in source_present:
                    results[job_uuid] = (False, "source_attributes_missing")
                else:
                    results[job_uuid] = (True, None)
        return results

    def _inspect_manual(self, job: Job) -> JobEnrichmentInspection:
        evidence = self.db.get(ManualJobEvidence, job.id, populate_existing=True)
        if evidence is None:
            return JobEnrichmentInspection(
                status="excluded",
                reason="manual_evidence_missing",
            )
        if not str(job.description or "").strip():
            return JobEnrichmentInspection(
                status="needs_job_description",
                reason="needs_job_description",
            )
        employment_types = tuple(
            EmploymentTypeView(
                code=item.code,
                label=item.label,
                sort_order=item.sort_order,
            )
            for item in job.employment_types
        )
        evidence_hash = str(evidence.evidence_hash or "")
        view = SourceJobAttributesView(
            job_id=typing_cast(UUID, job.id),
            source_site=MANUAL_ORIGIN,
            evidence_hash=evidence_hash,
            source_classification_paths=(),
            employment_types=employment_types,
            source_employment_labels=(),
        )
        return JobEnrichmentInspection(
            status="supported",
            enrichment_input=JobEnrichmentInput(
                origin=MANUAL_ORIGIN,
                evidence=view,
                operator_authored_fields=frozenset(
                    str(field) for field in (evidence.operator_authored_fields or [])
                ),
                input_fingerprint=evidence_hash,
            ),
        )

    def _inspect_social_post(self, job: Job) -> JobEnrichmentInspection:
        evidence = self.db.get(SocialPostJobEvidence, job.id, populate_existing=True)
        if evidence is None:
            return JobEnrichmentInspection(
                status="excluded",
                reason="social_post_evidence_missing",
            )
        if not str(job.description or "").strip():
            return JobEnrichmentInspection(
                status="needs_job_description",
                reason="needs_job_description",
            )
        employment_types = tuple(
            EmploymentTypeView(
                code=item.code,
                label=item.label,
                sort_order=item.sort_order,
            )
            for item in job.employment_types
        )
        evidence_hash = str(evidence.evidence_hash or "")
        view = SourceJobAttributesView(
            job_id=typing_cast(UUID, job.id),
            source_site=SOCIAL_POST_ORIGIN,
            evidence_hash=evidence_hash,
            source_classification_paths=(),
            employment_types=employment_types,
            source_employment_labels=(),
        )
        return JobEnrichmentInspection(
            status="supported",
            enrichment_input=JobEnrichmentInput(
                origin=SOCIAL_POST_ORIGIN,
                evidence=view,
                operator_authored_fields=frozenset(
                    str(field) for field in (evidence.operator_authored_fields or [])
                ),
                input_fingerprint=evidence_hash,
            ),
        )

    def _inspect_source(self, job: Job) -> JobEnrichmentInspection:
        try:
            evidence = SourceJobAttributes(self.db).get(typing_cast(UUID, job.id))
        except ValueError:
            return JobEnrichmentInspection(
                status="excluded",
                reason="source_attributes_missing",
            )
        return JobEnrichmentInspection(
            status="supported",
            enrichment_input=JobEnrichmentInput(
                origin=str(job.source_site or "").strip().lower(),
                evidence=evidence,
                operator_authored_fields=frozenset(),
                input_fingerprint=source_enrichment_input_fingerprint(
                    job, evidence.evidence_hash
                ),
            ),
        )


__all__ = [
    "JobEnrichmentEvidence",
    "JobEnrichmentInput",
    "JobEnrichmentInspection",
    "MANUAL_ORIGIN",
    "SOCIAL_POST_ORIGIN",
    "source_enrichment_input_fingerprint",
    "source_enrichment_input_fingerprint_expression",
]
