"""Strict Pydantic v2 output schemas for the Stage 4 AI gateway."""

from __future__ import annotations

import json
import re
from collections.abc import Sequence
from typing import Any, Literal

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    PrivateAttr,
    field_validator,
    model_validator,
)

from app.data.company_industries import is_valid_industry_code
from app.search.experience_bounds import (
    SENIORITY_DEFAULT_EXPERIENCE_BOUNDS,
    normalize_experience_level,
)
from app.utils.company_descriptions import (
    COMPANY_DESCRIPTION_WHITESPACE,
    has_company_description,
)

ExperienceLevel = Literal[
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
]

SkillDisposition = Literal[
    "match_existing",
    "unresolved",
    "generic",
    "rejected",
]

EmployerKind = Literal["direct", "agency"]

_PROCESS_NARRATION_PREFIXES = (
    "searching ",
    "looking up ",
    "looking for ",
    "checking ",
    "verifying ",
    "i am checking ",
    "i am verifying ",
    "i am searching ",
    "i am looking up ",
    "i'm checking ",
    "i'm verifying ",
    "i'm searching ",
    "i'm looking up ",
)
_PROCESS_NARRATION_RE = re.compile(r"\bthen i(?:'| a)?ll\b|\bcondense\b|\bdistill\b")
_MARKDOWN_LINK_RE = re.compile(r"\[([^\]]+)\]\([^)]+\)")
_COMPANY_WHITESPACE_RE = re.compile(f"[{re.escape(COMPANY_DESCRIPTION_WHITESPACE)}]+")

_MAX_CAREER_YEARS = 30
_CALENDAR_YEAR_RE = re.compile(r"(?<!\d)(?:19|20)\d{2}(?!\d)")
_NON_CAREER_AFTER_RE = re.compile(
    r"^\s*(?:of\s+)?(?:university\s+|college\s+)?(?:bachelor(?:'s)?|master(?:'s)?|diploma|degree|history|anniversary)\b",
    re.IGNORECASE,
)
_NON_CAREER_WINDOW_RE = re.compile(
    r"\b(?:history|founded|established|anniversary|old|age|copyright)\b",
    re.IGNORECASE,
)
_NON_CAREER_BEFORE_RE = re.compile(r"\bsince\b", re.IGNORECASE)
_UPPER_BOUND_PREFIX_RE = re.compile(
    r"(?:up\s+to|less\s+than|under|below|within|max(?:imum)?(?:\s+of)?|no\s+more\s+than)\s*$",
    re.IGNORECASE,
)
_EXPERIENCE_SENTENCE_HINT_RE = re.compile(
    r"(?:\b(?:experience|exp|requirement|requirements|qualification|qualifications|background)\b|經驗|年資|经验|年资)",
    re.IGNORECASE,
)
_EXPERIENCE_SECTION_HEADING_RE = re.compile(
    r"(?:\b(?:requirements?|qualifications?|experience|background|your\s+profile|what\s+you\s+bring|what\s+we(?:'re|\s+are)\s+looking\s+for)\b|入職要求|職位要求|职位要求|工作經驗|工作经验)",
    re.IGNORECASE,
)
_NON_EXPERIENCE_SECTION_HEADING_RE = re.compile(
    r"(?:\b(?:about\s+us|company\s+overview|who\s+we\s+are|benefits?|perks|what\s+we\s+offer|responsibilities|duties|role\s+overview|job\s+description)\b|公司簡介|公司简介|工作職責|工作职责|福利)",
    re.IGNORECASE,
)
_YEAR_RANGE_PATTERNS = (
    re.compile(
        r"\b(\d{1,2})\s*\+?\s*(?:-|–|—|~|\bto\b)\s*(\d{1,2})\s*\+?\s*(?:years?|yrs?)\b",
        re.IGNORECASE,
    ),
    re.compile(r"(\d{1,2})\s*(?:-|–|—|~|至|到)\s*(\d{1,2})\s*年"),
)
_YEAR_MAX_ONLY_PATTERNS = (
    re.compile(
        r"\b(?:up\s+to|max(?:imum)?(?:\s+of)?|no\s+more\s+than)\s*(\d{1,2})\s*(?:years?|yrs?)(?:['’]\s*|\s+)(?:of\s+)?(?:[A-Za-z0-9/+&.,-]+\s+){0,5}?(?:experience|exp\.?)\b",
        re.IGNORECASE,
    ),
)
_YEAR_MIN_PATTERNS = (
    re.compile(
        r"(?:at\s+least|minimum(?:\s+of)?|min\.?|over|more\s+than)\s*(\d{1,2})\s*\+?\s*(?:years?|yrs?)\b",
        re.IGNORECASE,
    ),
    re.compile(r"\b(\d{1,2})\s*\+\s*(?:years?|yrs?)\b", re.IGNORECASE),
    re.compile(r"\b(\d{1,2})\s*(?:years?|yrs?)\s*\+", re.IGNORECASE),
    re.compile(
        r"\b(\d{1,2})\s*(?:or\s+more|and\s+above|above)\s*(?:years?|yrs?)\b",
        re.IGNORECASE,
    ),
    re.compile(r"(?:至少|最少|不少於|不少于)\s*(\d{1,2})\s*年"),
    re.compile(r"(\d{1,2})\s*\+\s*年"),
    re.compile(r"(\d{1,2})\s*年\s*\+"),
    re.compile(r"(\d{1,2})\s*年\s*(?:或以上|以上)"),
    re.compile(
        r"\b(\d{1,2})\s*(?:years?|yrs?)(?:['’]\s*|\s+)(?:of\s+)?(?:[A-Za-z0-9/+&.,-]+\s+){0,5}?(?:experience|exp\.?)\b",
        re.IGNORECASE,
    ),
)


def _has_non_career_year_context(text: str, start: int, end: int) -> bool:
    matched_span = text[max(0, start - 2) : min(len(text), end + 2)]
    if _CALENDAR_YEAR_RE.search(matched_span):
        return True
    before = text[max(0, start - 25) : start]
    after = text[end : min(len(text), end + 35)]
    if _NON_CAREER_AFTER_RE.search(after):
        return True
    if _NON_CAREER_BEFORE_RE.search(before):
        return True
    window = text[max(0, start - 35) : min(len(text), end + 35)]
    return _NON_CAREER_WINDOW_RE.search(window) is not None


def _is_section_heading_line(line: str) -> bool:
    stripped = line.strip()
    if not stripped or stripped.startswith(("-", "*", "•", "·")):
        return False
    return stripped.endswith((":", "：")) or (len(stripped.split()) <= 6 and not any(ch.isdigit() for ch in stripped))


def extract_explicit_experience_years(text: str | None) -> tuple[int, int | None] | None:
    """Extract an explicit career-experience year range or minimum from text."""
    cleaned = str(text or "").strip()
    if not cleaned:
        return None
    for pattern in _YEAR_RANGE_PATTERNS:
        for match in pattern.finditer(cleaned):
            if _has_non_career_year_context(cleaned, match.start(), match.end()):
                continue
            low = int(match.group(1))
            high = int(match.group(2))
            if 0 <= low <= high <= _MAX_CAREER_YEARS:
                return (low, high)
    for pattern in _YEAR_MAX_ONLY_PATTERNS:
        for match in pattern.finditer(cleaned):
            if _has_non_career_year_context(cleaned, match.start(), match.end()):
                continue
            max_years = int(match.group(1))
            if 0 <= max_years <= _MAX_CAREER_YEARS:
                return (0, max_years)
    for pattern in _YEAR_MIN_PATTERNS:
        for match in pattern.finditer(cleaned):
            if _has_non_career_year_context(cleaned, match.start(), match.end()):
                continue
            prefix = cleaned[max(0, match.start() - 25) : match.start()]
            if _UPPER_BOUND_PREFIX_RE.search(prefix):
                continue
            years = int(match.group(1))
            if 0 <= years <= _MAX_CAREER_YEARS:
                return (years, None)
    return None


def extract_experience_years_from_description(
    description: str | None,
) -> tuple[int, int | None] | None:
    """Scan experience-relevant description lines and requirements sections for explicit year bounds."""
    cleaned = str(description or "").strip()
    if not cleaned:
        return None
    in_experience_section = False
    for raw_line in re.split(r"[\r\n]+|(?<=[.!?。！？])\s+", cleaned):
        line = raw_line.strip()
        if not line:
            continue
        is_heading = _is_section_heading_line(line)
        if is_heading:
            if _EXPERIENCE_SECTION_HEADING_RE.search(line):
                in_experience_section = True
            elif _NON_EXPERIENCE_SECTION_HEADING_RE.search(line):
                in_experience_section = False
        has_hint = _EXPERIENCE_SENTENCE_HINT_RE.search(line) is not None
        if not has_hint and not (in_experience_section and not is_heading):
            continue
        matched = extract_explicit_experience_years(line)
        if matched is not None:
            return matched
    return None


def resolve_experience_bounds(
    level: str,
    min_years: int | None,
    max_years: int | None,
    *,
    summary: str | None = None,
    evidence: Sequence[str] = (),
    description: str | None = None,
) -> tuple[int | None, int | None, str]:
    """Ensure every specified seniority level resolves to searchable numeric year bounds."""
    normalized_level = normalize_experience_level(level)
    if normalized_level == "not_specified":
        return None, None, "unspecified"
    if min_years is not None or max_years is not None:
        return min_years, max_years, "explicit"

    for snippet in (summary, *evidence):
        matched = extract_explicit_experience_years(snippet)
        if matched is not None:
            return matched[0], matched[1], "text"

    matched_desc = extract_experience_years_from_description(description)
    if matched_desc is not None:
        return matched_desc[0], matched_desc[1], "text"

    if normalized_level in SENIORITY_DEFAULT_EXPERIENCE_BOUNDS:
        default_min, default_max = SENIORITY_DEFAULT_EXPERIENCE_BOUNDS[normalized_level]
        return default_min, default_max, "seniority_default"
    return None, None, "unspecified"


def normalize_company_description_text(text: str) -> str:
    """Reject process narration and normalize final company description text."""
    normalized = _COMPANY_WHITESPACE_RE.sub(" ", str(text or ""))
    normalized = _MARKDOWN_LINK_RE.sub(r"\1", normalized).strip(
        COMPANY_DESCRIPTION_WHITESPACE
    )
    if not has_company_description(normalized):
        raise ValueError("LLM returned an empty company description")

    lowered = normalized.lower()
    if lowered.startswith(_PROCESS_NARRATION_PREFIXES) and _PROCESS_NARRATION_RE.search(
        lowered
    ):
        raise ValueError(
            "LLM returned process narration instead of a final company description"
        )

    return normalized


class JobInsightSkillOutput(BaseModel):
    """Structured Skill Mention projection emitted by Job Insight extraction."""

    model_config = ConfigDict(extra="ignore")

    name: str = Field(min_length=1)
    disposition: SkillDisposition
    existing_skill: str | None = None
    evidence: str | None = None
    decision_reason: str | None = None

    @model_validator(mode="before")
    @classmethod
    def _coerce_aliases(cls, value: Any) -> Any:
        if not isinstance(value, dict):
            return value
        data = dict(value)
        if not data.get("name"):
            fallback = data.get("skill") or data.get("raw")
            if fallback is not None:
                data["name"] = fallback
        if not data.get("existing_skill") and data.get("canonical") is not None:
            data["existing_skill"] = data["canonical"]
        if isinstance(data.get("disposition"), str):
            data["disposition"] = data["disposition"].strip().lower()
        return data

    @field_validator("name")
    @classmethod
    def _strip_name(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("skill name must be a non-empty string")
        return cleaned

    @field_validator("existing_skill", "evidence", "decision_reason", mode="before")
    @classmethod
    def _strip_optional_text(cls, value: Any) -> str | None:
        if value is None:
            return None
        cleaned = str(value).strip()
        return cleaned or None

    @model_validator(mode="after")
    def _check_match_existing(self) -> JobInsightSkillOutput:
        if self.disposition == "match_existing" and not self.existing_skill:
            raise ValueError("existing_skill is required for match_existing")
        return self

    @property
    def canonical(self) -> str | None:
        return self.existing_skill

    @property
    def raw(self) -> str:
        return self.name

    def to_item_dict(self) -> dict[str, Any]:
        item: dict[str, Any] = {
            "name": self.name,
            "disposition": self.disposition,
        }
        if self.existing_skill:
            item["existing_skill"] = self.existing_skill
        if self.evidence:
            item["evidence"] = self.evidence
        if self.decision_reason:
            item["decision_reason"] = self.decision_reason
        return item


class JobInsightExperienceOutput(BaseModel):
    """Structured experience requirement extracted from a Job posting."""

    model_config = ConfigDict(extra="ignore")

    experience_level: ExperienceLevel = "not_specified"
    experience_min_years: int | None = None
    experience_max_years: int | None = None
    summary: str | None = None
    evidence: list[str] = Field(default_factory=list, max_length=3)
    _bounds_source: str = PrivateAttr(default="explicit")

    @field_validator("experience_level", mode="before")
    @classmethod
    def _normalize_level(cls, value: Any) -> Any:
        if value is None or isinstance(value, str):
            return normalize_experience_level(value)
        return value

    @field_validator("experience_min_years", "experience_max_years", mode="before")
    @classmethod
    def _validate_non_bool_int(cls, value: Any) -> int | None:
        if value is None:
            return None
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise ValueError("experience years must be a non-negative integer or null")
        return value

    @field_validator("summary", mode="before")
    @classmethod
    def _validate_summary(cls, value: Any) -> str | None:
        if value is None:
            return None
        if not isinstance(value, str):
            raise TypeError("experience.summary must be a string or null")
        cleaned = value.strip()
        return cleaned or None

    @field_validator("evidence", mode="before")
    @classmethod
    def _validate_evidence(cls, value: Any) -> list[str]:
        if value is None:
            return []
        if isinstance(value, str):
            cleaned = value.strip()
            return [cleaned] if cleaned else []
        if not isinstance(value, list):
            raise TypeError("experience.evidence must be a list of strings")
        if any(item is not None and not isinstance(item, str) for item in value):
            raise ValueError("experience.evidence must be a list of strings")
        return [
            item.strip()
            for item in value
            if isinstance(item, str) and item.strip()
        ][:3]

    @model_validator(mode="after")
    def _check_bounds(self) -> JobInsightExperienceOutput:
        if (
            self.experience_min_years is not None
            and self.experience_max_years is not None
            and self.experience_max_years < self.experience_min_years
        ):
            raise ValueError(
                "experience.experience_max_years cannot be below the minimum"
            )
        if self.experience_level == "not_specified":
            self.experience_min_years = None
            self.experience_max_years = None
            self._bounds_source = "unspecified"
            return self
        if self.experience_min_years is None and self.experience_max_years is None:
            resolved_min, resolved_max, source = resolve_experience_bounds(
                self.experience_level,
                None,
                None,
                summary=self.summary,
                evidence=self.evidence,
            )
            self.experience_min_years = resolved_min
            self.experience_max_years = resolved_max
            self._bounds_source = source
        else:
            self._bounds_source = "explicit"
        return self

    def to_experience_dict(self) -> dict[str, Any]:
        min_years = self.experience_min_years
        max_years = self.experience_max_years
        if self.experience_level == "not_specified":
            min_years = None
            max_years = None
        return {
            "experience_level": self.experience_level,
            "experience_min_years": min_years,
            "experience_max_years": max_years,
            "summary": self.summary,
            "evidence": list(self.evidence[:3]),
        }


class RelatedJobSelectionOutput(BaseModel):
    """One ranked Related Job selected from the frozen candidate list."""

    model_config = ConfigDict(extra="ignore")

    job_id: str = Field(min_length=1)
    reason: str = Field(min_length=1, max_length=300)

    @field_validator("job_id", "reason")
    @classmethod
    def _strip_required(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("value must be non-empty")
        if len(cleaned) > 300:
            raise ValueError("value must be at most 300 characters")
        return cleaned


class JobInsightOutput(BaseModel):
    """Unified structured Job Intelligence payload returned by the AI gateway."""

    model_config = ConfigDict(extra="ignore")

    summary: str = Field(min_length=1)
    skills: list[JobInsightSkillOutput] = Field(default_factory=list, max_length=20)
    experience: JobInsightExperienceOutput
    related_jobs: list[RelatedJobSelectionOutput] = Field(
        default_factory=list,
        max_length=5,
    )
    confidence: float | None = Field(default=None, ge=0.0, le=1.0)

    @field_validator("skills", mode="before")
    @classmethod
    def _normalize_skills_input(cls, value: Any) -> Any:
        if value is None:
            return []
        if isinstance(value, str):
            cleaned = value.strip()
            if not cleaned or cleaned.lower() in {"none", "null"}:
                return []
            try:
                parsed = json.loads(cleaned)
            except json.JSONDecodeError:
                return value
            if parsed is None:
                return []
            value = parsed
        if not isinstance(value, list):
            return value
        normalized: list[Any] = []
        for item in value:
            if isinstance(item, str):
                text = item.strip()
                if text:
                    normalized.append({"name": text, "disposition": "unresolved"})
            else:
                normalized.append(item)
            if len(normalized) >= 20:
                break
        return normalized

    @field_validator("experience", mode="before")
    @classmethod
    def _normalize_experience_input(cls, value: Any) -> Any:
        if value is None:
            return {}
        if isinstance(value, str):
            cleaned = value.strip()
            if not cleaned or cleaned.lower() in {
                "none",
                "null",
                "n/a",
                "not_specified",
                "not specified",
            }:
                return {}
            try:
                parsed = json.loads(cleaned)
            except json.JSONDecodeError:
                return {
                    "experience_level": "not_specified",
                    "experience_min_years": None,
                    "experience_max_years": None,
                    "summary": cleaned,
                    "evidence": [cleaned],
                }
            if parsed is None:
                return {}
            value = parsed
        if isinstance(value, list):
            if len(value) == 1 and isinstance(value[0], dict):
                return value[0]
            if all(item is None or isinstance(item, str) for item in value):
                cleaned_items = [
                    item.strip()
                    for item in value
                    if isinstance(item, str) and item.strip()
                ]
                return {
                    "experience_level": "not_specified",
                    "experience_min_years": None,
                    "experience_max_years": None,
                    "summary": cleaned_items[0] if cleaned_items else None,
                    "evidence": cleaned_items[:3],
                }
        return value

    @field_validator("related_jobs", mode="before")
    @classmethod
    def _normalize_related_jobs_input(cls, value: Any) -> Any:
        if value is None:
            return []
        if isinstance(value, str):
            cleaned = value.strip()
            if not cleaned or cleaned.lower() in {"none", "null"}:
                return []
            try:
                parsed = json.loads(cleaned)
            except json.JSONDecodeError:
                return value
            return [] if parsed is None else parsed
        return value

    @field_validator("summary")
    @classmethod
    def _strip_summary(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("summary must be a non-empty string")
        return cleaned

    @field_validator("confidence", mode="before")
    @classmethod
    def _coerce_confidence(cls, value: Any) -> float | None:
        if value is None or isinstance(value, bool):
            return None
        try:
            numeric = float(value)
        except (TypeError, ValueError):
            return None
        return max(0.0, min(1.0, numeric))

    @model_validator(mode="after")
    def _deduplicate_check(self) -> JobInsightOutput:
        seen_ids: set[str] = set()
        for item in self.related_jobs:
            if item.job_id in seen_ids:
                raise ValueError(f"related_jobs contains duplicate job_id: {item.job_id}")
            seen_ids.add(item.job_id)
        return self

    @property
    def experience_min_years(self) -> int | None:
        return self.experience.experience_min_years

    @property
    def experience_max_years(self) -> int | None:
        return self.experience.experience_max_years

    @property
    def related_job_ids(self) -> list[str]:
        return [item.job_id for item in self.related_jobs]

    def to_insight_dict(self) -> dict[str, Any]:
        deduped_skills: list[dict[str, Any]] = []
        seen_names: set[str] = set()
        for skill in self.skills:
            key = skill.name.lower()
            if key in seen_names:
                continue
            seen_names.add(key)
            deduped_skills.append(skill.to_item_dict())
            if len(deduped_skills) >= 20:
                break
        return {
            "summary": self.summary,
            "skills": deduped_skills,
            "experience": self.experience.to_experience_dict(),
            "related_jobs": [
                {"job_id": item.job_id, "reason": item.reason}
                for item in self.related_jobs
            ],
            "confidence": self.confidence,
        }


class CanonicalEmployerProfileOutput(BaseModel):
    """Structured employer-level enrichment output for a global CanonicalEmployer."""

    model_config = ConfigDict(extra="ignore")

    ai_description: str = Field(min_length=1)
    employer_kind: EmployerKind = "direct"
    primary_industry_code: str | None = None
    confidence: float = Field(default=0.8, ge=0.0, le=1.0)

    @field_validator("ai_description")
    @classmethod
    def _validate_description(cls, value: str) -> str:
        return normalize_company_description_text(value)

    @field_validator("employer_kind", mode="before")
    @classmethod
    def _normalize_employer_kind(cls, value: Any) -> Any:
        if isinstance(value, str):
            return value.strip().lower()
        return value

    @field_validator("confidence", mode="before")
    @classmethod
    def _coerce_confidence(cls, value: Any) -> float:
        if value is None or isinstance(value, bool):
            return 0.8
        try:
            numeric = float(value)
        except (TypeError, ValueError):
            return 0.8
        return max(0.0, min(1.0, numeric))

    @field_validator("primary_industry_code", mode="before")
    @classmethod
    def _validate_industry_code(cls, value: Any) -> str | None:
        if value is None:
            return None
        cleaned = str(value).strip()
        if not cleaned or cleaned.lower() in {"none", "null", "unknown"}:
            return None
        if not is_valid_industry_code(cleaned):
            raise ValueError(
                f"primary_industry_code '{cleaned}' is not a valid Company Industry code"
            )
        return cleaned


class JobsProbeOutput(BaseModel):
    """Strict probe output for the Jobs AI runtime health check."""

    model_config = ConfigDict(extra="ignore")

    status: Literal["ok"]
    items: list[str]
    count: int


class CompaniesProbeOutput(BaseModel):
    """Strict probe output for the Companies AI runtime health check."""

    model_config = ConfigDict(extra="ignore")

    status: str = Field(min_length=1)

    @field_validator("status")
    @classmethod
    def _strip_status(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("probe status must be non-empty")
        return cleaned


__all__ = [
    "CanonicalEmployerProfileOutput",
    "CompaniesProbeOutput",
    "EmployerKind",
    "ExperienceLevel",
    "JobInsightExperienceOutput",
    "JobInsightOutput",
    "JobInsightSkillOutput",
    "JobsProbeOutput",
    "RelatedJobSelectionOutput",
    "SENIORITY_DEFAULT_EXPERIENCE_BOUNDS",
    "SkillDisposition",
    "extract_experience_years_from_description",
    "extract_explicit_experience_years",
    "normalize_company_description_text",
    "normalize_experience_level",
    "resolve_experience_bounds",
]
