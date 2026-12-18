"""Prepare and publish batch items inside a worker-owned database phase."""

from __future__ import annotations

from typing import Any
from uuid import UUID

from sqlalchemy.orm import Session

from app.ai.job_insight_extractor import JobInsightExtractor
from app.ai.schemas import CanonicalEmployerProfileOutput, JobInsightOutput
from app.database import runtime_table_names
from app.models.company import Company
from app.models.job import Job
from app.services.ai_enrichment_service import AIEnrichmentService
from app.services.company_enrichment_service import CompanyEnrichmentService
from app.utils.time import utc_now


def _has_full_job_enrichment_tables(db: Session) -> bool:
    return "job_source_attribute_projections" in runtime_table_names(db)


def item_session(parent: Session) -> Session:
    # The existing publishers release their read transaction, then commit
    # their write. Isolate each in a savepoint on the locked run's connection.
    # Only the outer commit makes the item and its publication durable.
    return Session(
        bind=parent.connection(), join_transaction_mode="create_savepoint",
        autoflush=False, expire_on_commit=False, info={"runtime_table_names": runtime_table_names(parent)},
    )


def _build_job_batch_system_prompt(
    extractor: JobInsightExtractor,
    skill_taxonomy_candidates: dict[str, Any] | None = None,
) -> str:
    """Build cacheable static instructions + shared skill taxonomy for batch jobs."""
    candidates = skill_taxonomy_candidates or {}
    return (
        "You are a careful job-posting analyst.\n"
        "You MUST return JSON only (no markdown, no extra keys), matching the schema below.\n\n"
        "**1) Skill Taxonomy Candidate Guidance**\n"
        "Use this candidate slice to prefer matching existing skills and naming consistently.\n"
        "Existing categories:\n"
        f"{extractor._format_candidates(candidates.get('existing_categories', []))}\n\n"
        "Existing technologies:\n"
        f"{extractor._format_candidates(candidates.get('existing_technologies', []))}\n\n"
        "Existing skills:\n"
        f"{extractor._format_candidates(candidates.get('existing_skills', []))}\n\n"
        "Review-only technical terms from this context:\n"
        f"{extractor._format_candidates(candidates.get('review_only_terms', []))}\n\n"
        "Suppressed broad technical terms from this context:\n"
        f"{extractor._format_candidates(candidates.get('suppressed_review_terms', []))}\n\n"
        "Rules:\n"
        "- Extract only technical / hard skills (languages, frameworks, tools, platforms).\n"
        "- Aim for 3-20 technical skills when the posting clearly supports that many.\n"
        "- Never invent skills just to reach a minimum count; if fewer than 3 concrete skills are evidenced, return fewer.\n"
        "- Exclude soft skills.\n"
        "- Normalize common abbreviations (e.g., JS -> JavaScript, K8s -> Kubernetes).\n"
        "- Prefer `match_existing` only for concrete tools, platforms, frameworks, and technologies.\n"
        "- If a term appears in the review-only list, use `disposition=unresolved`.\n"
        "- If a term appears in the suppressed list, do not emit it as a skill unless the posting clearly names a concrete product/tool instead.\n"
        "- Use exactly one disposition for every emitted term: `match_existing` (set `existing_skill` to exact active code), `unresolved`, `generic`, or `rejected`.\n"
        "- Never create or propose a new governed Skill.\n\n"
        "**2) Summary Instructions**\n"
        "Write a concise 2-3 sentence summary focusing on responsibilities, impact, and core requirements.\n"
        "Do not mention the taxonomy or that you are an AI.\n\n"
        "**3) Experience Extraction Rules**\n"
        "- `experience_level`: one of not_specified, internship, entry_level, junior_level, mid_level, senior_level, lead_level, manager_level, director_level, executive_level.\n"
        "- `experience_min_years` and `experience_max_years`: non-negative integers or null (max >= min). If `experience_level != not_specified` and no explicit year count appears, use the seniority defaults (internship=0..1, entry_level=0..2, junior_level=1..3, mid_level=3..5, senior_level=5..null, lead_level=7..null, manager_level=5..null, director_level=8..null, executive_level=10..null).\n"
        "- `summary`: short user-facing sentence or null; `evidence`: 0-3 short supporting snippets.\n\n"
        "**4) Related Jobs Ranking**\n"
        "- Select 0-5 jobs ONLY from the per-job frozen candidate list using exact candidate `id` as `job_id`.\n"
        "- Never invent or repeat a Job ID. Give one concise grounded reason per match.\n\n"
        "Required JSON schema:\n"
        '{\n'
        '  "summary": "",\n'
        '  "skills": [{"name": "", "disposition": "match_existing|unresolved|generic|rejected", "existing_skill": "", "evidence": ""}],\n'
        '  "experience": {"experience_level": "not_specified", "experience_min_years": null, "experience_max_years": null, "summary": null, "evidence": []},\n'
        '  "related_jobs": [{"job_id": "", "reason": ""}],\n'
        '  "confidence": 0.0\n'
        "}"
    )


def _build_job_batch_user_prompt(
    extractor: JobInsightExtractor,
    *,
    title: str,
    description: str,
    skill_taxonomy_candidates: dict[str, Any] | None = None,
    related_jobs_candidates: list[dict[str, Any]] | None = None,
    include_override_taxonomy: bool = False,
) -> str:
    candidates = skill_taxonomy_candidates or {}
    role_mode = str(candidates.get("role_mode") or "technical_heavy")
    role_guidance = str(
        candidates.get("role_mode_guidance") or "No additional role-specific guidance."
    )
    parts = [
        f"Role extraction mode: {role_mode}",
        f"Additional role-specific guidance: {role_guidance}",
    ]
    if include_override_taxonomy:
        parts.extend(
            [
                "",
                "Role-specific skill taxonomy candidates:",
                f"Existing skills:\n{extractor._format_candidates(candidates.get('existing_skills', []))}",
                f"Review-only terms:\n{extractor._format_candidates(candidates.get('review_only_terms', []))}",
                f"Suppressed terms:\n{extractor._format_candidates(candidates.get('suppressed_review_terms', []))}",
            ]
        )
    parts.extend(
        [
            "",
            "Frozen Related Jobs Candidates:",
            extractor._format_related_jobs_candidates(related_jobs_candidates or []),
            "",
            f"Job Title: {title}",
            "Job Description:",
            extractor._build_description_context(description),
        ]
    )
    return "\n".join(parts)


def prepare_job_request(
    db: Any,
    run_id: str,
    items: list[Any],
    *,
    fingerprints: dict[str, str],
    related_ids: dict[str, list[str]],
) -> tuple[str, list[Any], list[tuple[Any, str]]]:
    from app.ai.batch_adapter import BatchRequestItem

    extractor = JobInsightExtractor()
    ai_service = AIEnrichmentService()
    has_full_tables = _has_full_job_enrichment_tables(db)
    batch_items: list[Any] = []
    excluded_items: list[tuple[Any, str]] = []
    shared_taxonomy: dict[str, Any] | None = None
    shared_taxonomy_key: tuple[tuple[str, ...], ...] | None = None

    for item in items:
        job_id = str(item.job_id)
        prepared_inputs: dict[str, Any] | None = None
        if has_full_tables:
            prep_db = item_session(db)
            try:
                job = prep_db.get(Job, item.job_id)
                if job is None or job.is_deleted:
                    excluded_items.append((item, "job_not_found"))
                    continue
                prep_results: dict[str, Any] = {"job_id": job_id, "status": "success"}
                prepared = ai_service._prepare_job(job, prep_db, prep_results)
                if prepared is None:
                    if prep_results.get("status") == "excluded":
                        excluded_items.append(
                            (
                                item,
                                str(
                                    prep_results.get("error")
                                    or "job_enrichment_not_supported"
                                ),
                            )
                        )
                        continue
                    excluded_items.append(
                        (
                            item,
                            str(prep_results.get("error") or "job_not_eligible"),
                        )
                    )
                    continue
                enrichment_input, prepared_inputs = prepared
                fingerprints[job_id] = enrichment_input.input_fingerprint
                related_ids[job_id] = [
                    str(candidate["id"]) for candidate in prepared_inputs.get("related_jobs_candidates") or ()
                    if candidate.get("id")
                ]
            except Exception:
                prep_db.rollback()
                raise
            finally:
                prep_db.close()
        else:
            job = db.get(Job, item.job_id) if hasattr(db, "get") else None
            prepared_inputs = {
                "title": getattr(job, "title", "") or f"Job {job_id}",
                "description": getattr(job, "description", "") or "",
                "skill_taxonomy_candidates": {},
                "related_jobs_candidates": [],
            }

        skill_candidates = prepared_inputs.get("skill_taxonomy_candidates") or {}
        candidate_key = (
            tuple(str(v) for v in skill_candidates.get("existing_skills", [])),
            tuple(str(v) for v in skill_candidates.get("review_only_terms", [])),
            tuple(str(v) for v in skill_candidates.get("suppressed_review_terms", [])),
        )
        include_override_taxonomy = False
        if shared_taxonomy is None:
            shared_taxonomy = skill_candidates
            shared_taxonomy_key = candidate_key
        elif candidate_key != shared_taxonomy_key:
            include_override_taxonomy = True

        user_prompt = _build_job_batch_user_prompt(
            extractor,
            title=str(prepared_inputs["title"]),
            description=str(prepared_inputs["description"]),
            skill_taxonomy_candidates=skill_candidates,
            related_jobs_candidates=prepared_inputs.get("related_jobs_candidates") or [],
            include_override_taxonomy=include_override_taxonomy,
        )
        batch_items.append(
            BatchRequestItem(
                custom_id=job_id,
                user_prompt=user_prompt,
                metadata={"run_id": run_id, "job_id": job_id},
            )
        )

    shared_system_prompt = _build_job_batch_system_prompt(extractor, shared_taxonomy)
    return shared_system_prompt, batch_items, excluded_items


def prepare_company_request(db, run, items):
    from app.ai.batch_adapter import BatchRequestItem

    helper = CompanyEnrichmentService(llm=object())
    system_prompt = helper.build_batch_system_prompt(allow_web_search=bool(run.web_search_enabled))
    requests = []
    failures = []
    for start in range(0, len(items), 250):
        chunk = items[start:start + 250]
        companies = {
            c.id: c for c in db.query(Company)
            .options(helper.batch_company_columns())
            .filter(Company.id.in_([item.company_id for item in chunk]), Company.is_deleted.is_(False))
        }
        valid = []
        for item in chunk:
            company = companies.get(item.company_id)
            if company is None:
                failures.append((item, f"Company not found: {item.company_id}"))
            elif item.canonical_employer_id and company.canonical_employer_id != item.canonical_employer_id:
                failures.append((item, "Source Company no longer belongs to the scheduled employer"))
            else:
                valid.append(item)
        prompts = helper.build_batch_user_prompts([companies[item.company_id] for item in valid], db)
        for item in valid:
            requests.append(BatchRequestItem(
                custom_id=str(item.canonical_employer_id or item.company_id),
                user_prompt=prompts[item.company_id],
                metadata={
                    "run_id": run.id, "company_id": str(item.company_id),
                    "canonical_employer_id": str(item.canonical_employer_id) if item.canonical_employer_id else None,
                },
            ))
    return system_prompt, requests, failures


def publish_job_batch_entry(
    *,
    resolved_factory: Any,
    ai_service: AIEnrichmentService,
    job_id: Any,
    parsed_output: Any,
    llm_status: dict[str, Any],
    expected_fingerprint: str | None = None,
    frozen_related_job_ids: list[str] | None = None,
) -> tuple[bool, str, str | None]:
    """Validate and persist one JobInsightOutput onto Job via AIEnrichmentService._publish_job."""
    try:
        payload = (
            parsed_output[0]
            if isinstance(parsed_output, list)
            and len(parsed_output) == 1
            and isinstance(parsed_output[0], dict)
            else parsed_output
        )
        validated = (
            payload
            if isinstance(payload, JobInsightOutput)
            else JobInsightOutput.model_validate(payload)
        )
    except Exception as exc:  # noqa: BLE001
        return False, "failed", str(exc)

    resolved_job_id = job_id
    if isinstance(job_id, str):
        try:
            resolved_job_id = UUID(job_id)
        except ValueError:
            resolved_job_id = job_id

    publish_db = resolved_factory()
    try:
        job = publish_db.get(Job, resolved_job_id)
        if job is None or job.is_deleted:
            publish_db.rollback()
            return False, "failed", f"Job not found: {job_id}"

        repaired = JobInsightExtractor._repair_output_experience(
            validated,
            description=getattr(job, "description", None) or "",
        )
        insight = repaired.to_insight_dict()

        if _has_full_job_enrichment_tables(publish_db):
            results: dict[str, Any] = {"job_id": str(job_id), "status": "success"}
            prepared = ai_service._prepare_job(
                job, publish_db, results, frozen_related_job_ids=frozen_related_job_ids,
            )
            if prepared is None:
                publish_db.rollback()
                status = str(results.get("status") or "failed")
                return (
                    False,
                    "excluded" if status == "excluded" else "failed",
                    str(results.get("error") or "Job evidence changed"),
                )
            enrichment_input, inputs = prepared
            if expected_fingerprint is not None and enrichment_input.input_fingerprint != expected_fingerprint:
                publish_db.rollback()
                return False, "failed", "Job evidence changed since batch submission"
            ai_service._publish_job(
                job,
                publish_db,
                results,
                enrichment_input,
                inputs,
                insight,
                llm_status,
                defer_meilisearch_sync=True,
            )
            if results.get("status") != "success":
                publish_db.rollback()
                return (
                    False,
                    "failed",
                    str(results.get("error") or "Failed to publish job insight"),
                )
            return True, "completed", None

        # Fallback for minimal SQLite test schemas lacking full evidence/taxonomy tables.
        job.ai_enriched_at = utc_now()
        job.ai_summary = insight.get("summary")
        experience = insight.get("experience") or {}
        job.experience_level = experience.get("experience_level") or "not_specified"
        job.experience_min_years = experience.get("experience_min_years")
        job.experience_max_years = experience.get("experience_max_years")
        job.experience_summary = experience.get("summary")
        job.experience_evidence = experience.get("evidence") or None
        publish_db.commit()
        return True, "completed", None
    except Exception as exc:  # noqa: BLE001
        publish_db.rollback()
        return False, "failed", str(exc)
    finally:
        publish_db.close()


def publish_company_batch_entry(
    *,
    resolved_factory: Any,
    company_enrichment_service: CompanyEnrichmentService,
    linked_companies: set,
    company_id: Any,
    parsed_output: Any,
    canonical_employer_id: Any = None,
) -> tuple[bool, str | None]:
    """Validate and persist one CanonicalEmployerProfileOutput + mirror siblings + sync."""
    try:
        profile = (
            parsed_output
            if isinstance(parsed_output, CanonicalEmployerProfileOutput)
            else CanonicalEmployerProfileOutput.model_validate(parsed_output)
        )
    except Exception as exc:  # noqa: BLE001
        return False, str(exc)

    publish_db = resolved_factory()
    try:
        company = publish_db.get(Company, company_id)
        if company is None or company.is_deleted:
            publish_db.rollback()
            return False, f"Company not found: {company_id}"
        if canonical_employer_id is not None and company.canonical_employer_id != canonical_employer_id:
            publish_db.rollback()
            return False, "Source Company no longer belongs to the scheduled employer"
        linked_ids = company_enrichment_service._stage_description(
            company, profile, db=publish_db
        )
        publish_db.commit()
        linked_companies.update(linked_ids)
        return True, None
    except Exception as exc:  # noqa: BLE001
        publish_db.rollback()
        return False, str(exc)
    finally:
        publish_db.close()
