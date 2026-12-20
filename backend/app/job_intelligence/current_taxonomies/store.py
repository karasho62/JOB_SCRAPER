from __future__ import annotations

from typing import Any, cast

from sqlalchemy import delete, select
from sqlalchemy.orm import Session

from app.job_intelligence.current_taxonomies.contracts import (
    CurrentTaxonomySnapshot,
    ReplaceCurrentJobSkillsCommand,
    TaxonomyKind,
)
from app.models.current_taxonomy import (
    CurrentJobSkillAssignment,
    CurrentTaxonomyAliasRecord,
    CurrentTaxonomyNodeRecord,
)


class CurrentTaxonomyStore:
    """Persist one mutable current hierarchy per taxonomy, without releases."""

    def __init__(self, db: Session) -> None:
        self.db = db

    def synchronize(self, snapshot: CurrentTaxonomySnapshot) -> None:
        existing = {
            row.code: row
            for row in self.db.scalars(
                select(CurrentTaxonomyNodeRecord).where(
                    CurrentTaxonomyNodeRecord.taxonomy == snapshot.taxonomy
                )
            )
        }
        observed_codes: set[str] = set()
        for node in snapshot.nodes:
            row = existing.get(node.code)
            if row is None:
                row = CurrentTaxonomyNodeRecord(
                    taxonomy=snapshot.taxonomy,
                    code=node.code,
                )
                self.db.add(row)
                existing[node.code] = row
            row.parent_code = node.parent_code
            row.level = node.level
            row.labels = dict(node.labels)
            row.sort_order = node.order
            row.is_assignable = node.is_assignable
            row.is_active = node.is_active
            observed_codes.add(node.code)
            self.db.flush()

        for code, row in existing.items():
            if code not in observed_codes:
                row.is_active = False

        self.db.execute(
            delete(CurrentTaxonomyAliasRecord).where(
                CurrentTaxonomyAliasRecord.taxonomy == snapshot.taxonomy
            )
        )
        self.db.add_all(
            CurrentTaxonomyAliasRecord(
                taxonomy=alias.taxonomy,
                node_code=alias.node_code,
                alias=alias.alias,
                normalized_alias=alias.normalized_alias,
            )
            for alias in snapshot.aliases
        )
        self.db.flush()

    def list_nodes(
        self,
        taxonomy: TaxonomyKind,
        *,
        active_only: bool = True,
    ) -> tuple[CurrentTaxonomyNodeRecord, ...]:
        statement = select(CurrentTaxonomyNodeRecord).where(
            CurrentTaxonomyNodeRecord.taxonomy == taxonomy
        )
        if active_only:
            statement = statement.where(CurrentTaxonomyNodeRecord.is_active.is_(True))
        return tuple(
            self.db.scalars(
                statement.order_by(
                    CurrentTaxonomyNodeRecord.level,
                    CurrentTaxonomyNodeRecord.sort_order,
                    CurrentTaxonomyNodeRecord.code,
                )
            )
        )

    def replace_job_skills(self, command: ReplaceCurrentJobSkillsCommand) -> None:
        codes = tuple(row.skill_code for row in command.skills)
        self._require_unique_codes(codes, label="Job Skill")
        self._require_assignable_codes("skill", codes)
        if any(row.mention_count < 1 for row in command.skills):
            raise ValueError("Job Skill mention_count must be positive")
        if command.require_empty:
            if self.db.scalar(select(CurrentJobSkillAssignment.job_id).where(
                CurrentJobSkillAssignment.job_id == command.job_id
            ).limit(1)) is not None:
                raise ValueError("Job already has skill assignments")
        else:
            self.db.execute(
                delete(CurrentJobSkillAssignment).where(
                    CurrentJobSkillAssignment.job_id == command.job_id
                )
            )
        self.db.add_all(
            CurrentJobSkillAssignment(
                job_id=cast(Any, command.job_id),
                skill_code=row.skill_code,
                taxonomy="skill",
                source=row.source,
                confidence=cast(Any, row.confidence),
                provenance=dict(row.provenance),
                mention_count=row.mention_count,
                updated_at=row.updated_at,
            )
            for row in command.skills
        )
        self.db.flush()

    def _require_assignable_codes(
        self,
        taxonomy: TaxonomyKind,
        codes: tuple[str, ...],
    ) -> None:
        if not codes:
            return
        available = set(
            self.db.scalars(
                select(CurrentTaxonomyNodeRecord.code).where(
                    CurrentTaxonomyNodeRecord.taxonomy == taxonomy,
                    CurrentTaxonomyNodeRecord.code.in_(codes),
                    CurrentTaxonomyNodeRecord.is_active.is_(True),
                    CurrentTaxonomyNodeRecord.is_assignable.is_(True),
                )
            )
        )
        missing = sorted(set(codes) - available)
        if missing:
            raise ValueError(
                f"Unknown or non-assignable current {taxonomy} codes: {missing}"
            )

    @staticmethod
    def _require_unique_codes(codes: tuple[str, ...], *, label: str) -> None:
        if len(codes) != len(set(codes)):
            raise ValueError(f"{label} assignments contain duplicate codes")
