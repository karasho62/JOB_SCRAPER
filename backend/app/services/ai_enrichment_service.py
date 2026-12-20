"""
AI Enrichment Service

Orchestrates unified job insight enrichment with batch processing.
"""

import asyncio
import logging
import re
from typing import Any, Callable, Dict, List, Optional, cast
from uuid import UUID

from sqlalchemy import ColumnElement, and_, func, or_
from sqlalchemy.orm import Session, aliased, load_only, undefer

from app.ai.job_insight_extractor import (
    JobInsightExtractor,
    JobInsightValidationError,
    get_job_insight_extractor,
)
from app.ai.schemas import normalize_experience_level, resolve_experience_bounds
from app.ai.llm_client import get_llm_status, safe_llm_error_message
from app.job_intelligence.current_taxonomies.enrichment import (
    CurrentSkillEnrichment,
)
from app.job_intelligence.enrichment_evidence import (
    JobEnrichmentEvidence,
    JobEnrichmentInput,
    SOCIAL_POST_ORIGIN,
)
from app.models.current_taxonomy import CurrentJobSkillAssignment
from app.models.job import Job
from app.models.related_jobs_snapshot import JobRelatedJobsSnapshot
from app.models.social_hiring import SocialPostJobEvidence
from app.database import SessionLocal, runtime_table_names
from app.search.meilisearch_service import (
    BatchedMeilisearchSyncBuffer,
    sync_job_id_best_effort,
)
from app.services.job_recommendation_service import JobRecommendationService
from app.services.job_role_mode import resolve_job_role_mode
from app.services.related_jobs_service import RelatedJobsService
from app.utils.async_work import run_sync_step
from app.utils.time import utc_now

logger = logging.getLogger(__name__)


class AIEnrichmentService:
    """Orchestrates AI enrichment for jobs."""

    def __init__(self):
        self.insight_extractor = get_job_insight_extractor()
        self.batch_size = 10

    async def enrich_job(
        self,
        job: Job,
        db: Session,
        *,
        defer_meilisearch_sync: bool = False,
        meilisearch_sync_buffer: BatchedMeilisearchSyncBuffer | None = None,
        llm_client: Any = None,
        llm_runtime_status: dict[str, Any] | None = None,
        reuse_identical_enrichment: bool = False,
    ) -> Dict[str, Any]:
        """Enrich one Job; callers must give this invocation exclusive Session use."""
        try:
            job_id = await run_sync_step(lambda: str(job.id))
        except asyncio.CancelledError:
            await run_sync_step(db.rollback)
            raise
        results: Dict[str, Any] = {"job_id": job_id, "status": "success"}
        try:
            prepared = await run_sync_step(self._prepare_job, job, db, results)
            if prepared is None:
                return results
            enrichment_input, inputs = prepared
            reused = None
            if reuse_identical_enrichment:
                reused = await run_sync_step(
                    self._find_reusable_enrichment,
                    db,
                    job_id=UUID(results["job_id"]),
                    enrichment_input=enrichment_input,
                    inputs=inputs,
                )
            if reused is not None:
                donor_id, insight, llm_status = reused
                results["reused_from_job_id"] = str(donor_id)
            else:
                extract_with_runtime = getattr(
                    self.insight_extractor, "extract_with_runtime", None
                )
                if callable(extract_with_runtime):
                    if (
                        llm_client is not None
                        and isinstance(self.insight_extractor, JobInsightExtractor)
                        and self.insight_extractor.llm is None
                    ):
                        captured = await extract_with_runtime(
                            **inputs,
                            client=llm_client,
                            runtime_status=llm_runtime_status,
                        )
                    else:
                        captured = await extract_with_runtime(**inputs)
                    insight, llm_status = captured.insight, captured.runtime_status
                else:
                    # Keep extract-only adapters compatible. Capture their existing
                    # status seam before generation rather than relabeling afterwards.
                    llm_status = dict(await run_sync_step(get_llm_status, "jobs"))
                    insight = await self.insight_extractor.extract(**inputs)
            await run_sync_step(
                self._publish_job,
                job,
                db,
                results,
                enrichment_input,
                inputs,
                insight,
                llm_status,
                defer_meilisearch_sync=defer_meilisearch_sync,
                meilisearch_sync_buffer=meilisearch_sync_buffer,
            )

        except asyncio.CancelledError:
            await run_sync_step(db.rollback)
            raise
        except Exception as exc:
            if getattr(exc, "abort_run", False):
                await run_sync_step(db.rollback)
                raise
            # Never re-serialize the response envelope. Fields outside output
            # may include echoed prompts, job text, request headers or credentials.
            # Local contract errors contain field names and indexes only.
            message = (
                str(exc) if isinstance(exc, JobInsightValidationError)
                else safe_llm_error_message(exc)
            )
            logger.error("Enrichment failed for job %s: %s", results["job_id"], message)
            results["status"] = "error"
            results["error"] = message
            await run_sync_step(db.rollback)

        return results

    def _prepare_job(
        self, job: Job, db: Session, results: Dict[str, Any],
        *, frozen_related_job_ids: list[str] | None = None,
        locked: bool = False,
    ) -> tuple[JobEnrichmentInput, dict[str, Any]] | None:
        """Capture complete plain input and release the read transaction."""
        if not locked and not self._refresh_job_for_update(
            job, db, job_id=UUID(results["job_id"])
        ):
            db.rollback()
            results.update(self._changed_evidence_result(results["job_id"]))
            return None
        inspection = JobEnrichmentEvidence(db).inspect(job)
        if not inspection.supported or job.is_deleted:
            db.rollback()
            results.update({
                "job_id": results["job_id"],
                "status": "excluded",
                "error": inspection.reason or "job_enrichment_not_supported",
                "error_code": inspection.reason or "job_enrichment_not_supported",
            })
            return None
        enrichment_input = inspection.enrichment_input
        assert enrichment_input is not None
        skill_candidates: dict[str, Any]
        if frozen_related_job_ids is not None:
            # Batch publication validates against the exact candidates sent to
            # the provider, even if newer postings have changed the ranking.
            skill_candidates = {
                "assignable_skill_codes": CurrentSkillEnrichment(db).assignable_skill_codes()
            }
            related_jobs_candidates = [{"id": value} for value in frozen_related_job_ids]
        else:
            role_mode = resolve_job_role_mode(
                title=str(job.title or ""),
                source_subclassification_name=job.source_subclassification_name or "",
                source_classification_name=job.source_classification_name or "",
            )
            job_text = f"{job.title or ''}\n{job.description or ''}"
            skill_enrichment = CurrentSkillEnrichment(db)
            try:
                skill_candidates = skill_enrichment.build_skill_prompt(
                    role_mode=role_mode,
                    job_text=job_text,
                )
            except TypeError:
                skill_candidates = skill_enrichment.build_skill_prompt(
                    role_mode=role_mode,
                )
            assert isinstance(job.id, UUID)
            related_jobs_candidates = JobRecommendationService(db).recommend_for_job(
                job.id,
                limit=10,
            )
        title = job.title
        description = job.description or ""
        # Release the read lock before the provider so Source repair and
        # Manual intake can commit while generation is in flight.
        db.rollback()
        inputs = {
            "title": title,
            "description": description,
            "skill_taxonomy_candidates": skill_candidates,
            "related_jobs_candidates": related_jobs_candidates,
        }
        return enrichment_input, inputs

    @staticmethod
    def _normalize_reuse_text(value: object) -> str:
        return re.sub(r"\s+", " ", str(value or "").strip()).casefold()

    def _find_reusable_enrichment(
        self,
        db: Session,
        *,
        job_id: UUID,
        enrichment_input: JobEnrichmentInput,
        inputs: dict[str, Any],
        locked_donor_id: UUID | None = None,
    ) -> tuple[UUID, dict[str, Any], dict[str, Any]] | None:
        """Reuse verified enrichment from an identical active source posting."""
        if enrichment_input.origin in {"manual", SOCIAL_POST_ORIGIN}:
            return None
        raw_title = str(inputs.get("title") or "").strip()
        norm_title = self._normalize_reuse_text(raw_title)
        norm_desc = self._normalize_reuse_text(inputs.get("description") or "")
        if not norm_title or len(norm_desc) < 120:
            return None
        skill_candidates = inputs.get("skill_taxonomy_candidates") or {}
        allowed_skill_codes = {
            str(code).strip()
            for code in skill_candidates.get("assignable_skill_codes", [])
            if str(code).strip()
        }
        code_labels: dict[str, str] = {}
        for item in skill_candidates.get("existing_skills", []):
            text = str(item or "").strip()
            if ":" in text:
                code_part, label_part = text.split(":", 1)
                if code_part.strip() and label_part.strip():
                    code_labels[code_part.strip()] = label_part.strip()

        try:
            target = aliased(Job)
            valid_snapshot: ColumnElement[bool] = Job.source_enrichment_input_hash.is_(None)
            if JobRelatedJobsSnapshot.__tablename__ in runtime_table_names(db):
                valid_snapshot = or_(valid_snapshot, db.query(JobRelatedJobsSnapshot.source_job_id).filter(
                    JobRelatedJobsSnapshot.source_job_id == Job.id,
                    JobRelatedJobsSnapshot.source_evidence_hash == Job.source_enrichment_input_hash,
                ).exists())
            if locked_donor_id is not None:
                valid_snapshot = and_(valid_snapshot, Job.id == locked_donor_id)
            donors = (
                db.query(Job)
                .options(load_only(
                    Job.id, Job.description, Job.ai_summary, Job.experience_level,
                    Job.experience_min_years, Job.experience_max_years,
                    Job.experience_summary, Job._experience_evidence,
                ))
                .join(target, and_(
                    target.id == job_id, target.company_id == Job.company_id,
                    target.source_site == Job.source_site,
                    target.salary_range.is_not_distinct_from(Job.salary_range),
                    target.location.is_not_distinct_from(Job.location),
                ))
                .filter(
                    valid_snapshot,
                    Job.id != job_id,
                    Job.is_deleted.is_(False),
                    Job.source_site.notin_(("manual", SOCIAL_POST_ORIGIN)),
                    Job.ai_enriched_at.is_not(None),
                    Job.ai_summary.is_not(None),
                    func.length(func.trim(Job.ai_summary)) > 0,
                    Job.title == raw_title,
                )
                .order_by(Job.ai_enriched_at.desc(), Job.id.desc())
                .limit(10)
                .all()
            )
            for donor in donors:
                donor_desc = self._normalize_reuse_text(donor.description or "")
                if len(donor_desc) < 120 or donor_desc != norm_desc:
                    continue
                assignments = (
                    db.query(CurrentJobSkillAssignment)
                    .filter(CurrentJobSkillAssignment.job_id == donor.id)
                    .order_by(CurrentJobSkillAssignment.skill_code.asc())
                    .all()
                )
                valid_assignments = [
                    row
                    for row in assignments
                    if row.source == "ai-extraction" and (not allowed_skill_codes or row.skill_code in allowed_skill_codes)
                ]
                if not valid_assignments or len(valid_assignments) != len(assignments) or len(valid_assignments) > 20:
                    continue

                skills = [
                    {
                        "name": code_labels.get(str(row.skill_code or ""))
                        or str(row.skill_code or "").rsplit(".", 1)[-1],
                        "disposition": "match_existing",
                        "existing_skill": row.skill_code,
                        "evidence": "Reused from verified identical posting",
                    }
                    for row in valid_assignments[:20]
                ]
                level = normalize_experience_level(donor.experience_level)
                if level not in JobInsightExtractor._ALLOWED_EXPERIENCE_LEVELS:
                    level = "not_specified"
                min_years = donor.experience_min_years
                max_years = donor.experience_max_years
                if (
                    isinstance(min_years, bool)
                    or not isinstance(min_years, int)
                    or min_years < 0
                ):
                    min_years = None
                if (
                    isinstance(max_years, bool)
                    or not isinstance(max_years, int)
                    or max_years < 0
                ):
                    max_years = None
                if (
                    min_years is not None
                    and max_years is not None
                    and max_years < min_years
                ):
                    min_years = None
                    max_years = None

                raw_ev = donor.experience_evidence or []
                evidence = [
                    item.strip()
                    for item in (raw_ev if isinstance(raw_ev, list) else [])
                    if isinstance(item, str)
                    and item.strip()
                    and "operator-authored value preserved" not in item
                ][:3]
                summary_str = (
                    donor.experience_summary.strip() or None
                    if isinstance(donor.experience_summary, str)
                    else None
                )
                min_years, max_years, _source = resolve_experience_bounds(
                    level,
                    min_years,
                    max_years,
                    summary=summary_str,
                    evidence=evidence,
                    description=donor.description,
                )
                related_jobs: list[dict[str, str]] = []
                seen_rel: set[str] = set()
                for cand in inputs.get("related_jobs_candidates") or []:
                    if not isinstance(cand, dict):
                        continue
                    cid = str(cand.get("id") or "").strip()
                    if not cid or cid == str(job_id) or cid in seen_rel:
                        continue
                    seen_rel.add(cid)
                    cand_title = str(cand.get("title") or "related role").strip()
                    reason = (
                        f"Similar {cand_title} role with overlapping responsibilities."
                    )[:300]
                    related_jobs.append({"job_id": cid, "reason": reason})
                    if len(related_jobs) >= 5:
                        break

                confidences = [
                    float(row.confidence)
                    for row in valid_assignments
                    if isinstance(row.confidence, (int, float))
                ]
                confidence = (
                    max(0.0, min(1.0, sum(confidences) / len(confidences)))
                    if confidences
                    else 0.9
                )
                insight: dict[str, Any] = {
                    "summary": str(donor.ai_summary).strip(),
                    "skills": skills,
                    "experience": {
                        "experience_level": level,
                        "experience_min_years": min_years,
                        "experience_max_years": max_years,
                        "summary": summary_str,
                        "evidence": evidence,
                    },
                    "related_jobs": related_jobs,
                    "confidence": confidence,
                }
                llm_status: dict[str, Any] = {
                    "active_provider": "reuse",
                    "active_model": "exact-content-reuse",
                }
                if not isinstance(donor.id, UUID):
                    continue
                return donor.id, insight, llm_status
            return None
        finally:
            # The manual exact path owns the locked pair until publication.
            if locked_donor_id is None:
                db.rollback()

    def _publish_job(
        self,
        job: Job,
        db: Session,
        results: Dict[str, Any],
        enrichment_input: JobEnrichmentInput,
        inputs: dict[str, Any],
        insight: Dict[str, Any],
        llm_status: Dict[str, Any],
        *,
        defer_meilisearch_sync: bool = False,
        meilisearch_sync_buffer: BatchedMeilisearchSyncBuffer | None = None,
        locked: bool = False,
        commit_publication: Callable[[Session], bool] | None = None,
        require_empty: bool = False,
    ) -> None:
        """Validate, fence and publish the complete response in one transaction."""
        skill_candidates = inputs["skill_taxonomy_candidates"]
        related_jobs_candidates = inputs["related_jobs_candidates"]
        # The service validates again so injected/test extractors cannot bypass
        # the transaction boundary's strict pre-mutation contract.
        JobInsightExtractor().validate_result(
            insight,
            skill_taxonomy_candidates=skill_candidates,
            related_jobs_candidates=related_jobs_candidates,
        )

        # Writers take the same lock. Keep it through the single publication
        # commit so comparison cannot race with a newer Source/Manual write.
        present = locked or self._refresh_job_for_update(
            job, db, job_id=UUID(results["job_id"])
        )
        if (
            not present
            or job.is_deleted
            or JobEnrichmentEvidence(db).inspect(job).enrichment_input != enrichment_input
        ):
            db.rollback()
            results.update(self._changed_evidence_result(results["job_id"]))
            return

        extracted_skills = insight.get("skills") or []
        results["skills"] = {
            "skills": extracted_skills,
            "confidence": insight.get("confidence"),
        }

        model_provenance = self._model_provenance(llm_status)
        job.ai_enriched_at = utc_now()

        job.ai_summary = insight.get("summary")

        experience = insight.get("experience") or {}
        if not isinstance(experience, dict):
            experience = {}
        normalized_level = normalize_experience_level(experience.get("experience_level"))
        if normalized_level not in JobInsightExtractor._ALLOWED_EXPERIENCE_LEVELS:
            normalized_level = "not_specified"
        job.experience_level = normalized_level
        operator_fields = enrichment_input.operator_authored_fields
        extracted_min = experience.get("experience_min_years")
        extracted_max = experience.get("experience_max_years")
        if "experience_min_years" not in operator_fields:
            job.experience_min_years = extracted_min
        if "experience_max_years" not in operator_fields:
            job.experience_max_years = extracted_max
        # Enforce searchability contract even if an operator-locked field left both bounds null.
        if (
            job.experience_level != "not_specified"
            and job.experience_min_years is None
            and job.experience_max_years is None
            and "experience_min_years" not in operator_fields
            and "experience_max_years" not in operator_fields
        ):
            resolved_min, resolved_max, _source = resolve_experience_bounds(
                job.experience_level,
                None,
                None,
                summary=experience.get("summary")
                if isinstance(experience.get("summary"), str)
                else None,
                evidence=(
                    [item for item in experience.get("evidence", []) if isinstance(item, str)]
                    if isinstance(experience.get("evidence"), list)
                    else ()
                ),
                description=job.description,
            )
            job.experience_min_years = resolved_min
            job.experience_max_years = resolved_max
        job.experience_summary = experience.get("summary")
        job.experience_evidence = self._experience_evidence(
            experience.get("evidence"),
            extracted_min=extracted_min,
            extracted_max=extracted_max,
            job=job,
            operator_fields=operator_fields,
        )

        assert isinstance(job.id, UUID)
        raw_confidence = insight.get("confidence")
        confidence = (
            float(raw_confidence)
            if isinstance(raw_confidence, (int, float))
            else None
        )
        results["skill_projection"] = CurrentSkillEnrichment(db).replace_job_skills(
            job_id=job.id,
            extracted_skills=extracted_skills,
            confidence=confidence,
            provenance={
                "method": "constrained-ai-extraction",
                "model": model_provenance,
                "job_evidence_hash": enrichment_input.input_fingerprint,
            },
            source="ai-extraction",
            require_empty=require_empty,
        )
        related_jobs = insight.get("related_jobs") or []
        RelatedJobsService(db).replace_snapshot(
            source_job_id=job.id,
            source_evidence_hash=enrichment_input.input_fingerprint,
            model_provenance=model_provenance,
            selections=related_jobs,
            require_empty=require_empty,
        )
        results["related_jobs"] = related_jobs
        if enrichment_input.origin == "manual" and job.manual_evidence is not None:
            cast(Any, job.manual_evidence).enriched_evidence_hash = (
                enrichment_input.evidence_hash
            )
        elif (
            enrichment_input.origin == SOCIAL_POST_ORIGIN
            and job.social_post_evidence is not None
        ):
            cast(Any, job.social_post_evidence).enriched_evidence_hash = (
                enrichment_input.evidence_hash
            )
        # Keep the handoff in the owned publication step. Cancellation can
        # arrive during commit, before the coroutine would resume. Reading an
        # expired Job after commit would also pin a connection during a flush.
        published_id = job.id
        if commit_publication is None:
            db.commit()
        else:
            # Stage all independent writes before serializing on the run.
            # A displaced worker rolls them back in the same transaction.
            db.flush()
            if not commit_publication(db):
                return
        if meilisearch_sync_buffer is not None:
            meilisearch_sync_buffer.add(published_id)
        elif not defer_meilisearch_sync:
            sync_job_id_best_effort(db, published_id)

    @staticmethod
    def _load_locked_job(db: Session, job_id: UUID) -> Job | None:
        """The isolated prepare/publish sessions fetch and lock in one statement."""
        return (
            db.query(Job)
            .options(undefer(Job.source_site), undefer(Job.source_job_id))
            .filter(Job.id == job_id)
            .populate_existing()
            .with_for_update(of=Job)
            .one_or_none()
        )

    @staticmethod
    def _refresh_job_for_update(job: Job, db: Session, *, job_id: UUID) -> bool:
        current = AIEnrichmentService._load_locked_job(db, job_id)
        if current is None or current is not job:
            return False
        db.expire(
            job,
            ["manual_evidence", "social_post_evidence", "employment_type_assignments"],
        )
        return True

    @staticmethod
    def _changed_evidence_result(job_id: str) -> Dict[str, Any]:
        return {
            "job_id": job_id,
            "status": "error",
            "error_code": "job_evidence_changed",
            "error": "Job facts changed during AI generation. Retry to use the current facts.",
        }

    @staticmethod
    def _experience_evidence(
        raw_evidence: object,
        *,
        extracted_min: object,
        extracted_max: object,
        job: Job,
        operator_fields: frozenset[str],
    ) -> list[str] | None:
        if isinstance(raw_evidence, list):
            evidence = [str(item) for item in raw_evidence if str(item).strip()]
        elif raw_evidence is None:
            evidence = []
        else:
            evidence = [str(raw_evidence)]

        conflicts: list[str] = []
        for field, extracted in (
            ("experience_min_years", extracted_min),
            ("experience_max_years", extracted_max),
        ):
            if (
                field in operator_fields
                and extracted is not None
                and extracted != getattr(job, field)
            ):
                conflicts.append(
                    f"AI suggested {field}={extracted}; operator-authored value preserved"
                )
        return [*evidence, *conflicts] or None

    @staticmethod
    def _model_provenance(llm_status: Dict[str, Any]) -> dict[str, object]:
        values = {
            "provider": llm_status.get("active_provider"),
            "name": llm_status.get("active_model"),
        }
        return {
            key: value.strip()
            for key, value in values.items()
            if isinstance(value, str) and value.strip()
        }

    async def enrich_batch(
        self,
        job_ids: List[UUID],
        on_progress: Optional[Callable[[int, int], None]] = None,
    ) -> Dict[str, Any]:
        """Backward-compatible alias for enriching an explicit set of job IDs."""
        return await self.enrich_job_ids(job_ids, on_progress)

    async def enrich_job_ids(
        self,
        job_ids: List[UUID],
        on_progress: Optional[Callable[[int, int], None]] = None,
    ) -> Dict[str, Any]:
        """Enrich multiple jobs by ID."""
        db = SessionLocal()
        results: Dict[str, Any] = {
            "total": len(job_ids),
            "success": 0,
            "failed": 0,
            "jobs": [],
        }

        try:
            for i, job_id in enumerate(job_ids):
                job = await run_sync_step(self._load_job, db, job_id)
                if job:
                    result = await self.enrich_job(job, db)
                    results["jobs"].append(result)
                    if result["status"] == "success":
                        results["success"] += 1
                    else:
                        results["failed"] += 1

                if on_progress:
                    on_progress(i + 1, len(job_ids))

                # Small delay between jobs
                await asyncio.sleep(0.5)

        finally:
            await run_sync_step(db.close)

        return results

    async def enrich_job_id(
        self,
        job_id: UUID,
        *,
        defer_meilisearch_sync: bool = False,
        meilisearch_sync_buffer: BatchedMeilisearchSyncBuffer | None = None,
        llm_client: Any = None,
        llm_runtime_status: dict[str, Any] | None = None,
        reuse_identical_enrichment: bool = False,
    ) -> Dict[str, Any]:
        """Enrich a single job by ID using an isolated DB session."""
        db = SessionLocal()
        try:
            job = await run_sync_step(self._load_job, db, job_id)
            if job is None:
                return {
                    "job_id": str(job_id),
                    "status": "error",
                    "error": "job not found",
                }
            return await self.enrich_job(
                job,
                db,
                defer_meilisearch_sync=defer_meilisearch_sync,
                meilisearch_sync_buffer=meilisearch_sync_buffer,
                llm_client=llm_client,
                llm_runtime_status=llm_runtime_status,
                reuse_identical_enrichment=reuse_identical_enrichment,
            )
        finally:
            await run_sync_step(db.close)

    async def enrich_unenriched(
        self,
        limit: int = 100,
        on_progress: Optional[Callable[[int, int], None]] = None,
    ) -> Dict[str, Any]:
        """Enrich jobs that haven't been processed yet."""
        db = SessionLocal()

        try:
            job_ids = await run_sync_step(self._load_unenriched_ids, db, limit)
        finally:
            await run_sync_step(db.close)

        return await self.enrich_batch(job_ids, on_progress)

    @staticmethod
    def _load_job(db: Session, job_id: UUID) -> Job | None:
        return db.query(Job).filter(Job.id == job_id).first()

    @staticmethod
    def _load_unenriched_ids(db: Session, limit: int) -> List[UUID]:
        has_social = SocialPostJobEvidence.__tablename__ in runtime_table_names(db)
        evidence_filter = (
            or_(
                Job.source_attribute_projection.has(),
                Job.social_post_evidence.has(),
            )
            if has_social
            else Job.source_attribute_projection.has()
        )
        jobs = (
            db.query(Job)
            .filter(
                Job.ai_enriched_at.is_(None),
                Job.is_deleted.is_(False),
                evidence_filter,
            )
            .limit(limit)
            .all()
        )
        return [job.id for job in jobs if isinstance(job.id, UUID)]


_service: Optional[AIEnrichmentService] = None


def get_ai_enrichment_service() -> AIEnrichmentService:
    """Get singleton AIEnrichmentService instance."""
    global _service
    if _service is None:
        _service = AIEnrichmentService()
    return _service
