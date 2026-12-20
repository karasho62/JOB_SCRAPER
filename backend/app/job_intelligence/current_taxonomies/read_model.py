from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
import math
from typing import Any, cast
from uuid import UUID

from sqlalchemy import Select, exists, false, select
from sqlalchemy.orm import Session

from app.job_intelligence.current_taxonomies.contracts import TaxonomyKind
from app.models.current_taxonomy import (
    CurrentJobSkillAssignment,
    CurrentJobSkillMention,
    CurrentTaxonomyNodeRecord,
)
from app.models.job import Job


class CurrentTaxonomyReadError(ValueError):
    def __init__(
        self,
        code: str,
        message: str,
        *,
        context: dict[str, object] | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.context = dict(context or {})


@dataclass(frozen=True)
class CurrentTaxonomyNodeView:
    code: str
    parent_code: str | None
    level: str
    labels: dict[str, str]
    order: int
    is_assignable: bool


@dataclass(frozen=True)
class CurrentTaxonomyTreeView:
    taxonomy: TaxonomyKind
    nodes: tuple[CurrentTaxonomyNodeView, ...]


@dataclass(frozen=True)
class CurrentJobSkillView:
    code: str
    name: str
    source: str
    confidence: float | None
    provenance: dict[str, object]
    mention_count: int


@dataclass(frozen=True)
class CurrentSkillCandidateMentionView:
    id: UUID
    raw_name: str
    normalized_key: str
    candidate_id: UUID
    source: str
    confidence: float | None
    provenance: dict[str, object]


@dataclass(frozen=True)
class CurrentJobSkillStateView:
    job_id: UUID
    skills: tuple[CurrentJobSkillView, ...]
    candidate_mentions: tuple[CurrentSkillCandidateMentionView, ...]


def _finite_confidence(raw_conf: Any) -> float | None:
    if raw_conf is None or isinstance(raw_conf, bool):
        return None
    try:
        parsed = float(raw_conf)
    except (TypeError, ValueError):
        return None
    return parsed if math.isfinite(parsed) else None


class CurrentTaxonomyReader:
    """Read ordinary mutable taxonomies without release or revision identity."""

    def __init__(self, db: Session) -> None:
        self.db = db

    def get_tree(self, taxonomy: TaxonomyKind) -> CurrentTaxonomyTreeView:
        rows = self._active_nodes(taxonomy)
        return CurrentTaxonomyTreeView(
            taxonomy=taxonomy,
            nodes=tuple(
                CurrentTaxonomyNodeView(
                    code=str(row.code or ""),
                    parent_code=row.parent_code,
                    level=str(row.level or ""),
                    labels=dict(row.labels or {}),
                    order=int(row.sort_order or 0),
                    is_assignable=bool(row.is_assignable),
                )
                for row in rows
            ),
        )

    def get_job_skills(self, job_id: UUID) -> CurrentJobSkillStateView:
        return self.get_job_skill_states((job_id,))[job_id]

    @staticmethod
    def _assigned_skills(
        ordered_ids: tuple[UUID, ...],
    ) -> Select[tuple[CurrentJobSkillAssignment, CurrentTaxonomyNodeRecord]]:
        return (
            select(CurrentJobSkillAssignment, CurrentTaxonomyNodeRecord)
            .join(
                CurrentTaxonomyNodeRecord,
                (
                    CurrentTaxonomyNodeRecord.taxonomy
                    == CurrentJobSkillAssignment.taxonomy
                )
                & (
                    CurrentTaxonomyNodeRecord.code
                    == CurrentJobSkillAssignment.skill_code
                ),
            )
            .where(
                CurrentJobSkillAssignment.job_id.in_(ordered_ids),
                CurrentTaxonomyNodeRecord.is_active.is_(True),
                CurrentTaxonomyNodeRecord.is_assignable.is_(True),
            )
            .order_by(
                CurrentJobSkillAssignment.job_id,
                CurrentTaxonomyNodeRecord.sort_order,
                CurrentTaxonomyNodeRecord.code,
            )
        )

    def get_job_skill_names(self, job_ids: tuple[UUID, ...]) -> dict[UUID, list[str]]:
        """Read the same ordered labels without loading skill evidence or mentions."""
        grouped: dict[UUID, list[str]] = {job_id: [] for job_id in job_ids}
        if grouped:
            statement = self._assigned_skills(tuple(grouped)).with_only_columns(
                CurrentJobSkillAssignment.job_id, CurrentTaxonomyNodeRecord.labels,
            )
            for job_id, labels in self.db.execute(statement):
                grouped[job_id].append(self._display_label(labels))
        return grouped

    def get_job_skill_states(
        self,
        job_ids: tuple[UUID, ...],
    ) -> dict[UUID, CurrentJobSkillStateView]:
        ordered_ids = tuple(dict.fromkeys(job_ids))
        grouped: dict[UUID, list[CurrentJobSkillView]] = defaultdict(list)
        candidate_mentions: dict[
            UUID, list[CurrentSkillCandidateMentionView]
        ] = defaultdict(list)
        rows = self.db.execute(self._assigned_skills(ordered_ids)) if ordered_ids else ()
        for assignment, node in rows:
            grouped[assignment.job_id].append(
                CurrentJobSkillView(
                    code=node.code,
                    name=self._display_label(node.labels),
                    source=assignment.source,
                    confidence=_finite_confidence(assignment.confidence),
                    provenance=dict(assignment.provenance),
                    mention_count=assignment.mention_count,
                )
            )
        mention_rows = self.db.scalars(
            select(CurrentJobSkillMention)
            .where(
                CurrentJobSkillMention.job_id.in_(ordered_ids),
                CurrentJobSkillMention.status == "active",
                CurrentJobSkillMention.resolution == "candidate",
            )
            .order_by(
                CurrentJobSkillMention.job_id,
                CurrentJobSkillMention.normalized_key,
                CurrentJobSkillMention.id,
            )
        ) if ordered_ids else ()
        for mention in mention_rows:
            if mention.candidate_id is None:
                continue
            candidate_mentions[cast(UUID, mention.job_id)].append(
                CurrentSkillCandidateMentionView(
                    id=cast(UUID, mention.id),
                    raw_name=str(mention.raw_name or ""),
                    normalized_key=str(mention.normalized_key or ""),
                    candidate_id=cast(UUID, mention.candidate_id),
                    source=str(mention.source or ""),
                    confidence=_finite_confidence(mention.confidence),
                    provenance=dict(mention.provenance or {}),
                )
            )
        return {
            job_id: CurrentJobSkillStateView(
                job_id=job_id,
                skills=tuple(grouped[job_id]),
                candidate_mentions=tuple(candidate_mentions[job_id]),
            )
            for job_id in ordered_ids
        }

    def resolve_assignable_codes(
        self,
        taxonomy: TaxonomyKind,
        codes: tuple[str, ...],
    ) -> tuple[str, ...]:
        if not codes:
            return ()
        rows = self._active_nodes(taxonomy)
        by_code = {row.code: row for row in rows}
        requested = set(codes)
        unknown = sorted(requested - by_code.keys())
        if unknown:
            raise CurrentTaxonomyReadError(
                "CURRENT_TAXONOMY_CODE_NOT_FOUND",
                "Current taxonomy code was not found",
                context={"taxonomy": taxonomy, "codes": unknown},
            )

        resolved: list[str] = []
        for row in rows:
            if not row.is_assignable:
                continue
            row_code = str(row.code or "")
            cursor: CurrentTaxonomyNodeRecord | None = row
            visited: set[str] = set()
            while cursor is not None:
                cursor_code = str(cursor.code or "")
                if cursor_code in visited:
                    break
                if cursor_code in requested:
                    resolved.append(row_code)
                    break
                visited.add(cursor_code)
                cursor = by_code.get(cursor.parent_code) if cursor.parent_code else None
        return tuple(resolved)

    def job_skill_filter(self, codes: tuple[str, ...]) -> object:
        assignable_codes = self.resolve_assignable_codes("skill", codes)
        if not assignable_codes:
            return false()
        return exists().where(
            CurrentJobSkillAssignment.job_id == Job.id,
            CurrentJobSkillAssignment.skill_code.in_(assignable_codes),
        )

    def _active_nodes(
        self,
        taxonomy: TaxonomyKind,
    ) -> tuple[CurrentTaxonomyNodeRecord, ...]:
        return tuple(
            self.db.scalars(
                select(CurrentTaxonomyNodeRecord)
                .where(
                    CurrentTaxonomyNodeRecord.taxonomy == taxonomy,
                    CurrentTaxonomyNodeRecord.is_active.is_(True),
                )
                .order_by(
                    CurrentTaxonomyNodeRecord.level,
                    CurrentTaxonomyNodeRecord.sort_order,
                    CurrentTaxonomyNodeRecord.code,
                )
            )
        )

    @staticmethod
    def _display_label(labels: dict[str, Any]) -> str:
        for key in ("en", "en_HK", "zh_HK", "zh"):
            value = str(labels.get(key) or "").strip()
            if value:
                return value
        return next(
            (str(value).strip() for value in labels.values() if str(value).strip()),
            "",
        )

__all__ = [
    "CurrentJobSkillStateView",
    "CurrentJobSkillView",
    "CurrentSkillCandidateMentionView",
    "CurrentTaxonomyNodeView",
    "CurrentTaxonomyReadError",
    "CurrentTaxonomyReader",
    "CurrentTaxonomyTreeView",
]
