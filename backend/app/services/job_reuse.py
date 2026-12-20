"""A manual, provider-free path for pristine copies of published source jobs."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from typing import TYPE_CHECKING, Any
from uuid import UUID

from sqlalchemy import Text, and_, cast, exists, func, or_, select
from sqlalchemy.orm import Session, aliased

from app.models.current_taxonomy import CurrentJobSkillAssignment as Assignment
from app.models.current_taxonomy import CurrentJobSkillMention as Mention
from app.models.enrichment_run import MANUAL_REUSE, EnrichmentRun, EnrichmentRunItem
from app.models.job import Job
from app.models.related_jobs_snapshot import JobRelatedJobsSnapshot as Snapshot
from app.models.source_job_attributes import JobSourceAttributeProjection
from app.sources.registry import SOURCE_SPEC_BY_KEY

if TYPE_CHECKING:
    from app.search.meilisearch_service import BatchedMeilisearchSyncBuffer
    from app.services.ai_enrichment_service import AIEnrichmentService
    from app.services.enrichment_run_service import EnrichmentRunService


def exact_plan(run: Any) -> dict[str, Any] | None:
    """None is a normal run. An invalid exact plan still forbids generation."""
    snapshot = getattr(run, "run_snapshot", None)
    snapshot = snapshot if isinstance(snapshot, dict) else {}
    if getattr(run, "source_type", None) != MANUAL_REUSE:
        return {} if "exact_reuse" in snapshot else None
    frozen = snapshot.get("exact_reuse")
    return frozen if isinstance(frozen, dict) and run.execution_mode == "interactive" else {}


def require_local_index() -> None:
    from app.search.meilisearch_service import get_meilisearch_service

    if get_meilisearch_service().embedding_backend != "onnx":
        raise ValueError("Manual exact reuse requires local ONNX indexing")


def _pairs():
    """Keep both sides of the match in SQL. Never read the corpus into memory."""
    donor = aliased(Job)
    previous = aliased(Snapshot)
    same = (
        "country_code", "location", "salary_range", "salary_min", "salary_max",
        "salary_currency", "salary_period", "employment_type", "source_classification_id",
        "source_classification_name", "source_subclassification_id", "source_subclassification_name",
    )
    return (
        select(
            Job.id.label("target"), Job.source_site.label("site"), Job.created_at.label("created"),
            Job.source_enrichment_input_hash.label("target_hash"), Job.updated_at.label("target_updated"),
            donor.id.label("donor"), donor.source_enrichment_input_hash.label("donor_hash"),
            donor.updated_at.label("donor_updated"), Snapshot.updated_at.label("snapshot_updated"),
            func.row_number().over(
                partition_by=Job.id, order_by=(donor.ai_enriched_at.desc(), donor.id.desc()),
            ).label("priority"),
        )
        .select_from(Job)
        .join(JobSourceAttributeProjection, JobSourceAttributeProjection.job_id == Job.id)
        .join(donor, and_(
            donor.source_site == Job.source_site, donor.company_id == Job.company_id,
            donor.title == Job.title, donor.description == Job.description,
            *(getattr(donor, field).is_not_distinct_from(getattr(Job, field)) for field in same),
        ))
        .join(Snapshot, Snapshot.source_job_id == donor.id)
        .where(
            Job.source_site.in_(tuple(SOURCE_SPEC_BY_KEY)), Job.is_deleted.is_(False),
            Job.ai_enriched_at.is_(None), Job.source_enrichment_input_hash.is_not(None),
            Job.ai_summary.is_(None), Job.experience_level.is_(None), Job.experience_min_years.is_(None),
            Job.experience_max_years.is_(None), Job.experience_summary.is_(None),
            func.coalesce(cast(Job._experience_evidence, Text), "null").in_(("null", "[]")),
            ~exists().where(previous.source_job_id == Job.id),
            ~exists().where(Assignment.job_id == Job.id),
            ~exists().where(Mention.job_id == Job.id),
            ~exists().where(EnrichmentRunItem.job_id == Job.id, EnrichmentRunItem.error_code == "worker_interrupted"),
            func.length(func.trim(Job.description)) >= 120, func.length(func.trim(Job.title)) > 0,
            donor.ai_enriched_at.is_not(None), donor.is_deleted.is_(False),
            func.length(func.trim(donor.ai_summary)) > 0,
            Snapshot.source_evidence_hash == donor.source_enrichment_input_hash,
            Snapshot.model_provenance["provider"].as_string().in_(("openai", "custom", "anthropic", "gemini")),
            func.length(func.trim(Snapshot.model_provenance["name"].as_string())) > 0,
            func.lower(Snapshot.model_provenance["name"].as_string()).not_like("%mock%"),
            func.lower(Snapshot.model_provenance["name"].as_string()) != "exact-content-reuse",
            exists().where(Assignment.job_id == donor.id),
            ~exists().where(Assignment.job_id == donor.id, Assignment.source != "ai-extraction"),
            ~exists().where(
                Mention.job_id == donor.id, Mention.status == "active",
                or_(Mention.source != "ai-extraction", Mention.resolution != "match_existing"),
            ),
        )
    )


def _seal(row: Any) -> dict[str, str]:
    return {k: str(getattr(row, k)) for k in (
        "target_hash", "target_updated", "donor", "donor_hash", "donor_updated", "snapshot_updated",
    )}


def preview(service: EnrichmentRunService, *, limit: int, sites: Sequence[str] = ()) -> list[Any]:
    """Oldest eligible sources first, one direct donor per job. No model resolution."""
    if not 1 <= limit <= 100 or set(sites).difference(SOURCE_SPEC_BY_KEY):
        raise ValueError("Use 1–100 jobs and registered sources")
    require_local_index()
    pairs = _pairs().where(~service._reserved_job_exists())
    if sites:
        pairs = pairs.where(Job.source_site.in_(sites))
    choices = pairs.subquery()
    return list(service.db.execute(
        select(choices).where(choices.c.priority == 1)
        .order_by(choices.c.created, choices.c.target).limit(limit)
    ))


def create_run(service: EnrichmentRunService, *, limit: int, sites: Sequence[str] = ()) -> EnrichmentRun | None:
    """The existing manual slot protects discovery and creation in one transaction."""
    from app.services.enrichment_metrics import record_selection
    from app.utils.run_metrics import capture_totals, timed

    service._require_active_slot()
    with capture_totals() as totals, timed("selection"):
        pairs = preview(service, limit=limit, sites=sites)
        if not pairs:
            return None
        frozen = {str(row.target): _seal(row) for row in pairs}
        run = service._create_run(
            source_type=MANUAL_REUSE, job_ids=list(frozen),
            run_snapshot={"exact_reuse": frozen, "delivery": 0}, execution_mode="interactive",
        )
    record_selection(service.db, "job_ai", str(run.id), totals)
    return run


def lock_match(db: Session, target: UUID, seal: dict[str, str]) -> Job | None:
    """Refresh both jobs under the publication lock, then repeat the admission checks."""
    donor = UUID(seal["donor"])
    locked = list(db.scalars(
        select(Job).where(Job.id.in_((target, donor))).order_by(Job.id)
        .execution_options(populate_existing=True).with_for_update()
    ))
    if len(locked) != 2:
        return None
    # A newer eligible posting cannot silently replace the frozen donor.
    pairs = _pairs().where(Job.id == target).subquery()
    row = db.execute(select(pairs).where(pairs.c.donor == donor)).one_or_none()
    if row is None or _seal(row) != seal:
        return None
    from app.job_intelligence.enrichment_evidence import JobEnrichmentEvidence

    original = next(job for job in locked if job.id == donor)
    check = JobEnrichmentEvidence(db).inspect(original).enrichment_input
    if check is None or check.input_fingerprint != seal["donor_hash"]:
        return None
    return next(job for job in locked if job.id == target)


def publish_match(
    service: AIEnrichmentService, job_id: UUID, plan: dict[str, Any],
    sync_buffer: BatchedMeilisearchSyncBuffer, publication: Callable[[Session], bool] | None,
) -> dict[str, object]:
    """No fallback into the inference path, including for lost or stale donors."""
    from app.services.ai_enrichment_service import SessionLocal
    from app.utils.run_metrics import timed

    excluded: dict[str, object] = {
        "job_id": str(job_id), "status": "excluded",
        "error": "No longer eligible for manual exact reuse",
        "error_code": "exact_reuse_not_available",
    }
    seal = plan.get(str(job_id))
    if not isinstance(seal, dict) or publication is None:
        return excluded
    try:
        donor_id = UUID(str(seal.get("donor")))
    except ValueError:
        return excluded
    require_local_index()
    result: dict[str, Any] = {"job_id": str(job_id), "status": "success"}
    with SessionLocal() as db:
        with timed("prepare"):
            target = service._load_locked_job(db, job_id)
            if target is None or target.source_enrichment_input_hash != seal.get("target_hash"):
                return excluded
            prepared = service._prepare_job(target, db, result, locked=True)
            if prepared is None:
                return result
            evidence, inputs = prepared
            if evidence.input_fingerprint != seal.get("target_hash"):
                return excluded
            if not inputs["skill_taxonomy_candidates"].get("assignable_skill_codes"):
                return excluded
        with timed("publish"):
            job = lock_match(db, job_id, seal)
            if job is None:
                return excluded
            reused = service._find_reusable_enrichment(
                db, job_id=job_id, enrichment_input=evidence, inputs=inputs, locked_donor_id=donor_id,
            )
            if reused is None or reused[0] != donor_id:
                return excluded
            _, insight, provenance = reused
            result["reused_from_job_id"] = str(donor_id)
            service._publish_job(
                job, db, result, evidence, inputs, insight, provenance, locked=True,
                commit_publication=publication, meilisearch_sync_buffer=sync_buffer,
                defer_meilisearch_sync=True, require_empty=True,
            )
    return result
