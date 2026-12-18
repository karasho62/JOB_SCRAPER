"""
Job Insight Extractor

Unified extractor that requests a single JSON payload from the LLM containing:
- skill taxonomy candidate guidance
- a concise summary
- explicit experience extraction fields
- a ranking over frozen Related Jobs candidates
"""

from __future__ import annotations

import json
import logging
import math
import re
from dataclasses import dataclass
from typing import Any

from starlette.concurrency import run_in_threadpool

from app.ai.gateway import GatewayLLMClient, run_structured_output, sanitize_prompt_text
from app.ai.llm_client import LLMUpstreamError, resolve_current_llm_runtime
from app.ai.schemas import (
    SENIORITY_DEFAULT_EXPERIENCE_BOUNDS,
    JobInsightOutput,
    extract_experience_years_from_description,
    extract_explicit_experience_years,
    normalize_experience_level,
    resolve_experience_bounds,
)
from app.job_intelligence.current_taxonomies.normalization import (
    normalize_exact_skill_key,
)

logger = logging.getLogger(__name__)


class JobInsightValidationError(ValueError):
    """Local contract violation. Use only fixed names and indexes, never input values."""


@dataclass(frozen=True)
class CapturedJobInsight:
    """One generation and the runtime selected before awaiting its provider."""

    insight: dict[str, Any]
    runtime_status: dict[str, Any]


INSIGHT_PROMPT = """You are a careful job-posting analyst.

You MUST return JSON only, matching the schema at the end of this prompt.

**1) Skill Taxonomy Candidate Guidance**
Use this candidate slice to prefer matching existing skills and naming consistently.
Existing categories:
__EXISTING_CATEGORIES__

Existing technologies:
__EXISTING_TECHNOLOGIES__

Existing skills:
__EXISTING_SKILLS__

Review-only technical terms from this context:
__REVIEW_ONLY_TERMS__

Suppressed broad technical terms from this context:
__SUPPRESSED_REVIEW_TERMS__

Role extraction mode:
__ROLE_MODE__

Additional role-specific guidance:
__ROLE_MODE_GUIDANCE__

Rules:
- Extract only technical / hard skills (languages, frameworks, tools, platforms).
- Aim for 3-20 technical skills when the posting clearly supports that many.
- Never invent skills just to reach a minimum count; if fewer than 3 concrete skills are evidenced, return fewer.
- Exclude soft skills.
- Normalize common abbreviations (e.g., JS -> JavaScript, K8s -> Kubernetes).
- Prefer `match_existing` only for concrete tools, platforms, frameworks, and technologies.
- If a term appears in the review-only list, use `disposition=unresolved`.
- If a term appears in the suppressed list, do not emit it as a skill unless the posting clearly names a concrete product/tool instead.
- Do not force broad infrastructure, architecture, platform, or discipline terms into an existing skill.
- Use exactly one disposition for every emitted term:
  - `match_existing`: an exact active Skill from the supplied list; put its stable code in `existing_skill`.
  - `unresolved`: an evidenced technical term that cannot be mapped safely.
  - `generic`: a broad activity or workplace concept that is not a governed Skill.
  - `rejected`: unsupported, incidental, or otherwise insufficient evidence.
- Never create or propose a new governed Skill.

**2) Summary Instructions**
Write a concise 2-3 sentence summary. Focus on responsibilities, impact, and the core requirements.
Do not mention the taxonomy or that you are an AI.

**3) Experience Extraction Rules (explicit fields required)**
Extract experience into:
- `experience_level`: one of
  - not_specified
  - internship
  - entry_level
  - junior_level
  - mid_level
  - senior_level
  - lead_level
  - manager_level
  - director_level
  - executive_level

And numeric bounds:
- `experience_min_years`: integer years or null
- `experience_max_years`: integer years or null

Rules:
- If the posting does not specify experience (or it's unclear), set:
  - experience_level = not_specified
  - experience_min_years = null
  - experience_max_years = null
  - experience.summary = null
  - experience.evidence = []
- If you see "X-Y years", set min=X, max=Y.
- If you see "X+ years", "at least X years", "minimum X years", or "X years of experience", set min=X, max=null.
- If seniority is stated or inferred (`experience_level != not_specified`) without explicit year numbers, populate the seniority default bounds so every specified level is year-searchable:
  - internship: min=0, max=1
  - entry_level: min=0, max=2
  - junior_level: min=1, max=3
  - mid_level: min=3, max=5
  - senior_level: min=5, max=null
  - lead_level: min=7, max=null
  - manager_level: min=5, max=null
  - director_level: min=8, max=null
  - executive_level: min=10, max=null
- Never output negative years.
- Output integers only (no strings).
- `summary` should be a short user-facing sentence.
- `evidence` should contain 0-3 short supporting snippets from the posting.

**4) Related Jobs Ranking**
Select zero to five Jobs only from this frozen candidate list:
__RELATED_JOBS_CANDIDATES__

Rules:
- Use the exact candidate `id` as `job_id`.
- Never invent a Job ID or repeat one.
- Return the most relevant Jobs first.
- Give one concise reason grounded in the role and requirements.
- If there are no suitable candidates, return an empty list.

Job Title: __TITLE__
Job Description (first 2000 chars):
__DESCRIPTION__

Respond with JSON only (no markdown, no extra keys):
{{
  "summary": "",
  "skills": [
    {
      "name": "",
      "disposition": "match_existing|unresolved|generic|rejected",
      "existing_skill": "",
      "evidence": ""
    }
  ],
  "experience": {{
    "experience_level": "not_specified",
    "experience_min_years": null,
    "experience_max_years": null,
    "summary": null,
    "evidence": []
  }},
  "related_jobs": [
    {
      "job_id": "",
      "reason": ""
    }
  ],
  "confidence": 0.0
}}
""".replace(
    "{{", "{"
).replace(
    "}}", "}"
)


class JobInsightExtractor:
    """Unified extractor that returns the complete current Job insight."""

    _TITLE_CONTEXT_LIMIT = 500
    _ROLE_MODE_LIMIT = 100
    _ROLE_GUIDANCE_LIMIT = 1000
    _CANDIDATE_TEXT_LIMIT = 500
    _CANDIDATE_LIST_LIMIT = 200
    _DESCRIPTION_CONTEXT_LIMIT = 3200
    _DESCRIPTION_PREFIX_CHARS = 1200
    _DESCRIPTION_TAIL_CHARS = 600
    _SECTION_LINE_BUDGET = 8
    _SECTION_HEADING_PATTERN = re.compile(
        r"\b(requirement|requirements|qualification|qualifications|skill|skills|tool|tools|technology|technologies|preferred|experience)\b",
        re.IGNORECASE,
    )

    _ALLOWED_EXPERIENCE_LEVELS = frozenset({
        "not_specified",
        "internship",
        "entry_level",
        "junior_level",
        "mid_level",
        "senior_level",
        "lead_level",
        "manager_level",
        "director_level",
        "executive_level",
    })
    _ALLOWED_SKILL_DISPOSITIONS = frozenset({
        "match_existing",
        "unresolved",
        "generic",
        "rejected",
    })
    _RELATED_JOB_LIMIT = 5
    _RELATED_JOB_REASON_LIMIT = 300
    _COMPACT_RELATED_JOB_FIELDS = (
        "id",
        "title",
        "company",
        "company_name",
        "location",
        "employment_types",
        "posted_date",
    )

    def __init__(self):
        self.llm = None

    def build_prompt(
        self,
        *,
        title: str,
        description: str,
        skill_taxonomy_candidates: dict[str, Any] | None = None,
        related_jobs_candidates: list[dict[str, Any]] | None = None,
    ) -> str:
        skill_taxonomy_candidates = skill_taxonomy_candidates or {}
        replacements = {
            "__EXISTING_CATEGORIES__": self._format_candidates(
                skill_taxonomy_candidates.get("existing_categories", [])
            ),
            "__EXISTING_TECHNOLOGIES__": self._format_candidates(
                skill_taxonomy_candidates.get("existing_technologies", [])
            ),
            "__EXISTING_SKILLS__": self._format_candidates(
                skill_taxonomy_candidates.get("existing_skills", [])
            ),
            "__REVIEW_ONLY_TERMS__": self._format_candidates(
                skill_taxonomy_candidates.get("review_only_terms", [])
            ),
            "__SUPPRESSED_REVIEW_TERMS__": self._format_candidates(
                skill_taxonomy_candidates.get("suppressed_review_terms", [])
            ),
            "__ROLE_MODE__": sanitize_prompt_text(
                skill_taxonomy_candidates.get("role_mode"),
                max_chars=self._ROLE_MODE_LIMIT,
                default="technical_heavy",
            ),
            "__ROLE_MODE_GUIDANCE__": sanitize_prompt_text(
                skill_taxonomy_candidates.get("role_mode_guidance"),
                max_chars=self._ROLE_GUIDANCE_LIMIT,
                default="No additional role-specific guidance.",
            ),
            "__TITLE__": sanitize_prompt_text(
                title,
                max_chars=self._TITLE_CONTEXT_LIMIT,
                default="Untitled role",
            ),
            "__DESCRIPTION__": self._build_description_context(description),
            "__RELATED_JOBS_CANDIDATES__": self._format_related_jobs_candidates(
                related_jobs_candidates or []
            ),
        }

        placeholder_re = re.compile("|".join(re.escape(key) for key in replacements))
        return placeholder_re.sub(
            lambda match: replacements[match.group(0)],
            INSIGHT_PROMPT,
        )

    def _build_description_context(self, description: str) -> str:
        text = sanitize_prompt_text(description, default="")
        if not text:
            return "No description"
        if len(text) <= self._DESCRIPTION_CONTEXT_LIMIT:
            return text

        segments: list[str] = []
        seen: set[str] = set()

        def add_segment(value: str) -> None:
            cleaned = value.strip()
            if not cleaned or cleaned in seen:
                return
            seen.add(cleaned)
            segments.append(cleaned)

        add_segment(text[: self._DESCRIPTION_PREFIX_CHARS])

        lines = [line.rstrip() for line in text.splitlines()]
        for index, line in enumerate(lines):
            if not self._SECTION_HEADING_PATTERN.search(line):
                continue

            chunk = [line.strip()]
            for candidate in lines[index + 1 : index + 1 + self._SECTION_LINE_BUDGET]:
                stripped = candidate.strip()
                if not stripped:
                    break
                if (
                    chunk
                    and stripped == stripped.upper()
                    and len(stripped.split()) <= 6
                    and self._SECTION_HEADING_PATTERN.search(stripped)
                ):
                    break
                chunk.append(stripped)
            add_segment("\n".join(chunk))

        add_segment(text[-self._DESCRIPTION_TAIL_CHARS :])

        context = "\n\n".join(segments)
        if len(context) <= self._DESCRIPTION_CONTEXT_LIMIT:
            return context
        return context[: self._DESCRIPTION_CONTEXT_LIMIT].rstrip()

    async def extract(
        self,
        *,
        title: str,
        description: str,
        skill_taxonomy_candidates: dict[str, Any] | None = None,
        related_jobs_candidates: list[dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        """Make one validated JSON request, preserving the plain insight shape."""
        client, _runtime = await self._resolve_runtime()
        return await self._extract(
            client,
            title=title,
            description=description,
            skill_taxonomy_candidates=skill_taxonomy_candidates,
            related_jobs_candidates=related_jobs_candidates,
        )

    async def extract_with_runtime(
        self,
        *,
        title: str,
        description: str,
        skill_taxonomy_candidates: dict[str, Any] | None = None,
        related_jobs_candidates: list[dict[str, Any]] | None = None,
        client: Any = None,
        runtime_status: dict[str, Any] | None = None,
    ) -> CapturedJobInsight:
        if self.llm is None and client is not None:
            resolved_client = client
            resolved_runtime = (
                dict(runtime_status)
                if runtime_status is not None
                else {"active_model": getattr(client, "model", None)}
            )
        else:
            resolved_client, resolved_runtime = await self._resolve_runtime()
        insight = await self._extract(
            resolved_client,
            title=title,
            description=description,
            skill_taxonomy_candidates=skill_taxonomy_candidates,
            related_jobs_candidates=related_jobs_candidates,
        )
        return CapturedJobInsight(insight=insight, runtime_status=resolved_runtime)

    async def _extract(
        self,
        client,
        *,
        title: str,
        description: str,
        skill_taxonomy_candidates: dict[str, Any] | None,
        related_jobs_candidates: list[dict[str, Any]] | None,
    ) -> dict[str, Any]:
        prompt = self.build_prompt(
            title=title,
            description=description,
            skill_taxonomy_candidates=skill_taxonomy_candidates,
            related_jobs_candidates=related_jobs_candidates,
        )
        skill_candidates = skill_taxonomy_candidates or {}
        related_candidates = related_jobs_candidates or []

        if isinstance(client, GatewayLLMClient):
            try:
                output = await run_structured_output(
                    JobInsightOutput,
                    prompt,
                    client=client,
                    max_retries=2,
                    temperature=0.0,
                    validator=lambda candidate: self._validate_output_model(
                        self._repair_output_experience(
                            self._repair_output_skills(candidate, skill_candidates),
                            description=description,
                        ),
                        skill_taxonomy_candidates=skill_candidates,
                        related_jobs_candidates=related_candidates,
                    ),
                )
            except (LLMUpstreamError, JobInsightValidationError):
                raise
            except Exception as exc:
                logger.error("Unified insight extraction failed for '%s': %s", title, exc)
                raise
            return output.to_insight_dict()

        result: dict[str, Any]
        try:
            result = await client.generate_json(prompt)
        except LLMUpstreamError:
            raise
        except Exception as exc:
            logger.error("Unified insight extraction failed for '%s': %s", title, exc)
            raise

        normalized = self._resolve_experience_bounds_in_payload(
            self._normalize_raw_insight_payload(result),
            description=description,
        )
        self.validate_result(
            normalized,
            skill_taxonomy_candidates=skill_candidates,
            related_jobs_candidates=related_candidates,
        )
        validated = JobInsightOutput.model_validate(normalized)
        return validated.to_insight_dict()

    @staticmethod
    def _normalize_raw_insight_payload(result: Any) -> Any:
        if isinstance(result, list) and len(result) == 1 and isinstance(result[0], dict):
            result = result[0]
        if not isinstance(result, dict):
            return result
        normalized = dict(result)
        if "experience" in normalized:
            exp = normalized["experience"]
            if exp is None:
                normalized["experience"] = {
                    "experience_level": "not_specified",
                    "experience_min_years": None,
                    "experience_max_years": None,
                    "summary": None,
                    "evidence": [],
                }
            elif isinstance(exp, str):
                cleaned = exp.strip()
                if not cleaned or cleaned.lower() in {
                    "none",
                    "null",
                    "n/a",
                    "not_specified",
                    "not specified",
                }:
                    normalized["experience"] = {
                        "experience_level": "not_specified",
                        "experience_min_years": None,
                        "experience_max_years": None,
                        "summary": None,
                        "evidence": [],
                    }
                else:
                    try:
                        parsed_exp = json.loads(cleaned)
                    except json.JSONDecodeError:
                        normalized["experience"] = {
                            "experience_level": "not_specified",
                            "experience_min_years": None,
                            "experience_max_years": None,
                            "summary": cleaned,
                            "evidence": [cleaned],
                        }
                    else:
                        if parsed_exp is None:
                            normalized["experience"] = {
                                "experience_level": "not_specified",
                                "experience_min_years": None,
                                "experience_max_years": None,
                                "summary": None,
                                "evidence": [],
                            }
                        elif isinstance(parsed_exp, dict):
                            normalized["experience"] = parsed_exp
            if isinstance(normalized.get("experience"), dict):
                exp_dict = dict(normalized["experience"])
                ev = exp_dict.get("evidence")
                if isinstance(ev, list) and all(
                    item is None or isinstance(item, str) for item in ev
                ):
                    exp_dict["evidence"] = [
                        item.strip()
                        for item in ev
                        if isinstance(item, str) and item.strip()
                    ][:3]
                normalized["experience"] = exp_dict
        return normalized

    @staticmethod
    def _is_bare_seniority_default(
        *,
        level: str,
        min_years: int | None,
        max_years: int | None,
        summary: str | None,
        evidence: list[str] | tuple[str, ...],
    ) -> bool:
        expected_default = SENIORITY_DEFAULT_EXPERIENCE_BOUNDS.get(level)
        if expected_default is None or (min_years, max_years) != expected_default:
            return False
        if extract_explicit_experience_years(summary) is not None:
            return False
        return not any(
            extract_explicit_experience_years(item) is not None for item in evidence
        )

    @staticmethod
    def _repair_output_experience(
        candidate: JobInsightOutput,
        *,
        description: str,
    ) -> JobInsightOutput:
        """Upgrade seniority-default bounds when explicit years appear in the description."""
        exp = candidate.experience
        should_check_description = (
            exp._bounds_source == "seniority_default"
            or JobInsightExtractor._is_bare_seniority_default(
                level=exp.experience_level,
                min_years=exp.experience_min_years,
                max_years=exp.experience_max_years,
                summary=exp.summary,
                evidence=exp.evidence,
            )
        )
        if not should_check_description:
            return candidate
        matched = extract_experience_years_from_description(description)
        if matched is None:
            return candidate
        min_years, max_years = matched
        repaired_exp = exp.model_copy(
            update={
                "experience_min_years": min_years,
                "experience_max_years": max_years,
            }
        )
        repaired_exp._bounds_source = "text"
        return candidate.model_copy(update={"experience": repaired_exp})

    @staticmethod
    def _resolve_experience_bounds_in_payload(
        result: Any,
        *,
        description: str,
    ) -> Any:
        if not isinstance(result, dict):
            return result
        exp = result.get("experience")
        if not isinstance(exp, dict):
            return result
        level = normalize_experience_level(exp.get("experience_level"))
        evidence = (
            [item for item in exp.get("evidence", []) if isinstance(item, str)]
            if isinstance(exp.get("evidence"), list)
            else []
        )
        summary_str = exp.get("summary") if isinstance(exp.get("summary"), str) else None
        raw_min = exp.get("experience_min_years")
        raw_max = exp.get("experience_max_years")
        if level != "not_specified" and (
            (raw_min is None and raw_max is None)
            or JobInsightExtractor._is_bare_seniority_default(
                level=level,
                min_years=raw_min,
                max_years=raw_max,
                summary=summary_str,
                evidence=evidence,
            )
        ):
            resolved_min, resolved_max, _source = resolve_experience_bounds(
                level,
                None,
                None,
                summary=summary_str,
                evidence=evidence,
                description=description,
            )
            if resolved_min is not None or resolved_max is not None:
                updated_exp = dict(exp)
                updated_exp["experience_level"] = level
                updated_exp["experience_min_years"] = resolved_min
                updated_exp["experience_max_years"] = resolved_max
                updated = dict(result)
                updated["experience"] = updated_exp
                return updated
        return result

    @staticmethod
    def _repair_output_skills(
        candidate: JobInsightOutput,
        skill_taxonomy_candidates: dict[str, Any],
    ) -> JobInsightOutput:
        """Deterministically normalize/repair skill mappings before strict validation.

        Never mutates ``related_jobs`` so hallucinated Job IDs still trigger retries.
        """
        if not candidate.skills:
            return candidate

        allowed_codes = {
            str(code).strip()
            for code in skill_taxonomy_candidates.get("assignable_skill_codes", [])
            if str(code).strip()
        }
        lower_code_map = {code.casefold(): code for code in allowed_codes}

        exact_map: dict[str, str] = {}
        raw_exact_map = skill_taxonomy_candidates.get("exact_skill_map")
        if isinstance(raw_exact_map, dict):
            for key, code in raw_exact_map.items():
                norm_key = normalize_exact_skill_key(key)
                code_str = str(code).strip()
                if norm_key and code_str and (not allowed_codes or code_str in allowed_codes):
                    exact_map.setdefault(norm_key, code_str)
        for code in allowed_codes:
            norm_code = normalize_exact_skill_key(code)
            if norm_code:
                exact_map.setdefault(norm_code, code)
        for item in skill_taxonomy_candidates.get("existing_skills", []):
            text = str(item or "").strip()
            if ":" in text:
                code_part, label_part = text.split(":", 1)
                code_str = code_part.strip()
                label_key = normalize_exact_skill_key(label_part)
                if (
                    code_str
                    and label_key
                    and (not allowed_codes or code_str in allowed_codes)
                ):
                    exact_map.setdefault(label_key, code_str)

        slug_counts: dict[str, int] = {}
        slug_target: dict[str, str] = {}
        for code in allowed_codes:
            slug = code.rsplit(".", 1)[-1].casefold()
            if not slug:
                continue
            slug_counts[slug] = slug_counts.get(slug, 0) + 1
            slug_target[slug] = code
        unique_slug_map = {
            slug: code for slug, code in slug_target.items() if slug_counts.get(slug) == 1
        }

        def _resolve_code(raw_value: str | None, *, allow_slug: bool) -> str | None:
            cleaned = str(raw_value or "").strip()
            if not cleaned:
                return None
            if cleaned in allowed_codes:
                return cleaned
            if match := lower_code_map.get(cleaned.casefold()):
                return match
            norm_key = normalize_exact_skill_key(cleaned)
            if norm_key and (match := exact_map.get(norm_key)):
                return match
            if allow_slug:
                trailing = cleaned.rsplit(".", 1)[-1].casefold()
                if match := unique_slug_map.get(trailing):
                    return match
                norm_trailing = normalize_exact_skill_key(trailing)
                if norm_trailing and (match := unique_slug_map.get(norm_trailing)):
                    return match
            return None

        repaired_skills = []
        changed = False
        for skill in candidate.skills:
            if skill.disposition == "match_existing":
                if skill.existing_skill in allowed_codes:
                    repaired_skills.append(skill)
                    continue
                resolved = _resolve_code(
                    skill.existing_skill, allow_slug=True
                ) or _resolve_code(skill.name, allow_slug=True)
                if resolved is not None:
                    repaired_skills.append(
                        skill.model_copy(update={"existing_skill": resolved})
                    )
                else:
                    repaired_skills.append(
                        skill.model_copy(
                            update={"disposition": "unresolved", "existing_skill": None}
                        )
                    )
                changed = True
            elif skill.disposition == "unresolved":
                exact_code = _resolve_code(skill.name, allow_slug=False)
                if exact_code is not None:
                    repaired_skills.append(
                        skill.model_copy(
                            update={
                                "disposition": "match_existing",
                                "existing_skill": exact_code,
                            }
                        )
                    )
                    changed = True
                else:
                    repaired_skills.append(skill)
            else:
                repaired_skills.append(skill)

        if not changed:
            return candidate
        return candidate.model_copy(update={"skills": repaired_skills})

    def _validate_output_model(
        self,
        candidate: JobInsightOutput,
        *,
        skill_taxonomy_candidates: dict[str, Any],
        related_jobs_candidates: list[dict[str, Any]],
    ) -> JobInsightOutput:
        self.validate_result(
            candidate.to_insight_dict(),
            skill_taxonomy_candidates=skill_taxonomy_candidates,
            related_jobs_candidates=related_jobs_candidates,
        )
        return candidate

    async def _resolve_runtime(self):
        client = self.llm
        if client is not None:
            # Explicit overrides do not imply a configured factory provider.
            return client, {"active_model": getattr(client, "model", None)}
        # The resolver owns synchronous SQL and its own session. Capture client
        # and provenance together before awaiting the provider on this loop.
        return await run_in_threadpool(resolve_current_llm_runtime)

    def validate_result(
        self,
        result: object,
        *,
        skill_taxonomy_candidates: dict[str, Any],
        related_jobs_candidates: list[dict[str, Any]],
    ) -> None:
        if not isinstance(result, dict):
            raise JobInsightValidationError("Job insight response must be an object")
        required = {"summary", "skills", "experience", "related_jobs"}
        missing = sorted(required.difference(result))
        if missing:
            raise JobInsightValidationError(
                f"Job insight response is missing required sections: {', '.join(missing)}"
            )
        if not isinstance(result["summary"], str) or not result["summary"].strip():
            raise JobInsightValidationError("summary must be a non-empty string")
        if not isinstance(result["skills"], list):
            raise JobInsightValidationError("skills must be a list")
        if not isinstance(result["experience"], dict):
            raise JobInsightValidationError("experience must be an object")
        if not isinstance(result["related_jobs"], list):
            raise JobInsightValidationError("related_jobs must be a list")

        experience = result["experience"]
        experience_fields = {
            "experience_level",
            "experience_min_years",
            "experience_max_years",
            "summary",
            "evidence",
        }
        missing_experience = sorted(experience_fields.difference(experience))
        if missing_experience:
            raise JobInsightValidationError(
                "experience is missing required fields: "
                + ", ".join(missing_experience)
            )
        level = experience["experience_level"]
        if level not in self._ALLOWED_EXPERIENCE_LEVELS:
            raise JobInsightValidationError("experience.experience_level is invalid")
        for field_name in ("experience_min_years", "experience_max_years"):
            value = experience[field_name]
            if value is not None and (
                isinstance(value, bool) or not isinstance(value, int) or value < 0
            ):
                raise JobInsightValidationError(
                    f"experience.{field_name} must be a non-negative integer or null"
                )
        minimum = experience["experience_min_years"]
        maximum = experience["experience_max_years"]
        if minimum is not None and maximum is not None and maximum < minimum:
            raise JobInsightValidationError(
                "experience.experience_max_years cannot be below the minimum"
            )
        if level != "not_specified" and minimum is None and maximum is None:
            raise JobInsightValidationError(
                "experience bounds are required when experience_level is specified"
            )
        if experience["summary"] is not None and not isinstance(
            experience["summary"], str
        ):
            raise JobInsightValidationError(
                "experience.summary must be a string or null"
            )
        evidence = experience["evidence"]
        if (
            not isinstance(evidence, list)
            or any(not isinstance(item, str) for item in evidence)
        ):
            raise JobInsightValidationError(
                "experience.evidence must be a list of strings"
            )

        allowed_skill_codes = {
            str(code).strip()
            for code in skill_taxonomy_candidates.get("assignable_skill_codes", [])
            if str(code).strip()
        }

        for index, raw in enumerate(result["skills"]):
            if not isinstance(raw, dict):
                raise JobInsightValidationError(f"skills[{index}] must be an object")
            name = str(raw.get("name") or raw.get("skill") or "").strip()
            disposition = str(raw.get("disposition") or "").strip().lower()
            if not name:
                raise JobInsightValidationError(f"skills[{index}].name is required")
            if disposition not in self._ALLOWED_SKILL_DISPOSITIONS:
                raise JobInsightValidationError(
                    f"skills[{index}].disposition is invalid"
                )
            existing_skill = str(raw.get("existing_skill") or "").strip()
            if disposition == "match_existing":
                if not existing_skill:
                    raise JobInsightValidationError(
                        f"skills[{index}].existing_skill is required for match_existing"
                    )
                if existing_skill not in allowed_skill_codes:
                    raise JobInsightValidationError(
                        f"skills[{index}].existing_skill is not an active assignable Skill code"
                    )

        allowed_ids = {
            str(candidate.get("id") or "").strip()
            for candidate in related_jobs_candidates
            if isinstance(candidate, dict) and str(candidate.get("id") or "").strip()
        }
        if len(result["related_jobs"]) > self._RELATED_JOB_LIMIT:
            raise JobInsightValidationError(
                f"related_jobs may contain at most {self._RELATED_JOB_LIMIT} items"
            )
        seen_ids: set[str] = set()
        for index, raw in enumerate(result["related_jobs"]):
            if not isinstance(raw, dict):
                raise JobInsightValidationError(
                    f"related_jobs[{index}] must be an object"
                )
            job_id = str(raw.get("job_id") or "").strip()
            reason = str(raw.get("reason") or "").strip()
            if job_id not in allowed_ids:
                raise JobInsightValidationError(
                    f"related_jobs[{index}].job_id is outside the frozen candidate set"
                )
            if job_id in seen_ids:
                raise JobInsightValidationError(
                    f"related_jobs[{index}].job_id is duplicated"
                )
            if not reason or len(reason) > self._RELATED_JOB_REASON_LIMIT:
                raise JobInsightValidationError(
                    f"related_jobs[{index}].reason must contain 1-"
                    f"{self._RELATED_JOB_REASON_LIMIT} characters"
                )
            seen_ids.add(job_id)

    def _format_candidates(self, values: Any) -> str:
        if not isinstance(values, (list, tuple)) or not values:
            return "- None"
        lines: list[str] = []
        for value in values:
            cleaned = sanitize_prompt_text(
                value, max_chars=self._CANDIDATE_TEXT_LIMIT
            )
            if cleaned:
                lines.append(f"- {cleaned}")
                if len(lines) >= self._CANDIDATE_LIST_LIMIT:
                    break
        return "\n".join(lines) or "- None"

    def _format_related_jobs_candidates(self, values: Any) -> str:
        if not isinstance(values, list) or not values:
            return "- None"
        lines: list[str] = []
        for value in values:
            if not isinstance(value, dict):
                continue
            compact: dict[str, Any] = {}
            for field in self._COMPACT_RELATED_JOB_FIELDS:
                if field not in value:
                    continue
                field_value = value[field]
                if field_value is None or field_value == "" or field_value == []:
                    continue
                if isinstance(field_value, str):
                    cleaned = sanitize_prompt_text(
                        field_value, max_chars=self._CANDIDATE_TEXT_LIMIT
                    )
                    if not cleaned:
                        continue
                    compact[field] = cleaned
                else:
                    compact[field] = field_value
            if compact:
                lines.append(
                    f"- {json.dumps(compact, default=str, sort_keys=True, separators=(',', ':'))}"
                )
        return "\n".join(lines) or "- None"

    def _normalize_skills(self, skills_value: Any) -> list[dict[str, Any]]:
        if not isinstance(skills_value, list):
            return []

        normalized: list[dict[str, Any]] = []
        seen = set()

        for raw in skills_value:
            skill = ""
            item: dict[str, Any] = {}
            if isinstance(raw, dict):
                skill = str(raw.get("skill") or raw.get("name") or "").strip()
                item = {"name": skill}
                for key in (
                    "disposition",
                    "existing_skill",
                    "evidence",
                    "decision_reason",
                ):
                    value = str(raw.get(key) or "").strip()
                    if value:
                        item[key] = value.lower() if key == "disposition" else value
            elif isinstance(raw, str):
                skill = raw.strip()
                item = {"name": skill}
            else:
                continue

            if not skill:
                continue
            key = skill.lower()
            if key in seen:
                continue
            seen.add(key)
            normalized.append(item)

        return normalized[:20]

    def _normalize_related_jobs(self, value: Any) -> list[dict[str, str]]:
        if not isinstance(value, list):
            return []
        normalized: list[dict[str, str]] = []
        for raw in value:
            if not isinstance(raw, dict):
                continue
            job_id = str(raw.get("job_id") or "").strip()
            reason = str(raw.get("reason") or "").strip()
            if job_id and reason:
                normalized.append({"job_id": job_id, "reason": reason})
        return normalized

    def _normalize_experience(self, value: Any) -> dict[str, Any]:
        if not isinstance(value, dict):
            return {
                "experience_level": "not_specified",
                "experience_min_years": None,
                "experience_max_years": None,
                "summary": None,
                "evidence": [],
            }

        level_raw = value.get("experience_level")
        level = (
            normalize_experience_level(level_raw)
            if isinstance(level_raw, (str, int, float))
            else "not_specified"
        )
        if level not in self._ALLOWED_EXPERIENCE_LEVELS:
            level = "not_specified"

        min_years = self._coerce_years(value.get("experience_min_years"))
        max_years = self._coerce_years(value.get("experience_max_years"))

        # Be conservative for inconsistent bounds.
        if min_years is not None and max_years is not None and min_years > max_years:
            min_years = None
            max_years = None
        if level == "not_specified":
            min_years = None
            max_years = None

        return {
            "experience_level": level,
            "experience_min_years": min_years,
            "experience_max_years": max_years,
            "summary": self._normalize_summary(value.get("summary")),
            "evidence": self._normalize_evidence(value.get("evidence")),
        }

    def _coerce_years(self, value: Any) -> int | None:
        if isinstance(value, bool):
            return None
        if isinstance(value, int):
            return value if value >= 0 else None
        if isinstance(value, str):
            text = value.strip()
            if text.isdigit():
                years = int(text)
                return years if years >= 0 else None
        return None

    def _normalize_summary(self, value: Any) -> str | None:
        if not isinstance(value, str):
            return None
        normalized = value.strip()
        return normalized or None

    def _normalize_evidence(self, value: Any) -> list[str]:
        if isinstance(value, str):
            value = [value]
        if not isinstance(value, list):
            return []

        normalized: list[str] = []
        for item in value:
            if not isinstance(item, str):
                continue
            cleaned = item.strip()
            if cleaned:
                normalized.append(cleaned)
        return normalized[:3]

    def _coerce_confidence(self, value: Any) -> float | None:
        if isinstance(value, bool):
            return None
        try:
            parsed = float(value)
        except (TypeError, ValueError):
            return None
        if not math.isfinite(parsed):
            return None
        return max(0.0, min(1.0, parsed))


_insight_extractor: JobInsightExtractor | None = None


def get_job_insight_extractor() -> JobInsightExtractor:
    """Get singleton JobInsightExtractor instance."""
    global _insight_extractor
    if _insight_extractor is None:
        _insight_extractor = JobInsightExtractor()
    return _insight_extractor
