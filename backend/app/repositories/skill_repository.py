from dataclasses import dataclass

from sqlalchemy import and_, exists, or_, select
from sqlalchemy.orm import Session, aliased

from app.models.current_taxonomy import (
    CurrentTaxonomyAliasRecord,
    CurrentTaxonomyNodeRecord,
)


@dataclass(frozen=True)
class CurrentSkillSearchResult:
    id: str
    name: str
    category_name: str


def _label(labels: dict[str, str]) -> str:
    return str(
        labels.get("en") or labels.get("zh_HK") or next(iter(labels.values()), "")
    )


class SkillRepository:
    @staticmethod
    def _tree(db: Session):
        from app.job_intelligence.current_taxonomies.read_model import (
            CurrentTaxonomyReader,
        )

        return CurrentTaxonomyReader(db).get_tree("skill").nodes

    def get_or_create_skill(self, *_args, **_kwargs):
        raise RuntimeError(
            "Direct Skill creation is unavailable; new Skills are created by "
            "automatic candidate processing"
        )

    def search_skills(
        self,
        db: Session,
        query: str,
        limit: int = 10,
    ) -> list[CurrentSkillSearchResult]:
        pattern = f"%{query.strip()}%"
        rows = db.scalars(
            select(CurrentTaxonomyNodeRecord)
            .where(
                CurrentTaxonomyNodeRecord.taxonomy == "skill",
                CurrentTaxonomyNodeRecord.level == "skill",
                CurrentTaxonomyNodeRecord.is_active.is_(True),
                CurrentTaxonomyNodeRecord.is_assignable.is_(True),
                or_(
                    CurrentTaxonomyNodeRecord.labels["en"]
                    .as_string()
                    .ilike(pattern),
                    exists().where(
                        CurrentTaxonomyAliasRecord.taxonomy
                        == CurrentTaxonomyNodeRecord.taxonomy,
                        CurrentTaxonomyAliasRecord.node_code
                        == CurrentTaxonomyNodeRecord.code,
                        CurrentTaxonomyAliasRecord.alias.ilike(pattern),
                    ),
                ),
            )
            .order_by(
                CurrentTaxonomyNodeRecord.sort_order,
                CurrentTaxonomyNodeRecord.code,
            )
            .limit(limit)
        )
        tree = self._tree(db)
        by_code = {node.code: node for node in tree}
        results: list[CurrentSkillSearchResult] = []
        for row in rows:
            technology = by_code.get(row.parent_code or "")
            category = by_code.get(technology.parent_code or "") if technology else None
            results.append(
                CurrentSkillSearchResult(
                    id=str(row.code or ""),
                    name=_label(dict(row.labels or {})),
                    category_name=_label(category.labels) if category else "",
                )
            )
        return results

    def get_skills_by_category(
        self,
        db: Session,
        category: str,
    ) -> list[CurrentSkillSearchResult]:
        cat_rows = db.execute(
            select(
                CurrentTaxonomyNodeRecord.code,
                CurrentTaxonomyNodeRecord.labels,
            ).where(
                CurrentTaxonomyNodeRecord.taxonomy == "skill",
                CurrentTaxonomyNodeRecord.level == "category",
                CurrentTaxonomyNodeRecord.is_active.is_(True),
            )
        ).all()
        matching_category_codes = [
            code
            for code, labels in cat_rows
            if _label(dict(labels)) == category
        ]
        if not matching_category_codes:
            return []

        skill_node = aliased(CurrentTaxonomyNodeRecord)
        tech_node = aliased(CurrentTaxonomyNodeRecord)
        rows = db.execute(
            select(skill_node.code, skill_node.labels)
            .join(
                tech_node,
                and_(
                    tech_node.taxonomy == "skill",
                    tech_node.level == "technology",
                    tech_node.is_active.is_(True),
                    tech_node.code == skill_node.parent_code,
                ),
            )
            .where(
                skill_node.taxonomy == "skill",
                skill_node.level == "skill",
                skill_node.is_active.is_(True),
                skill_node.is_assignable.is_(True),
                tech_node.parent_code.in_(matching_category_codes),
            )
            .order_by(skill_node.sort_order, skill_node.code)
        ).all()
        return [
            CurrentSkillSearchResult(
                id=code,
                name=_label(dict(labels)),
                category_name=category,
            )
            for code, labels in rows
        ]

    def get_visible_categories(self, db: Session) -> list[str]:
        return [
            _label(node.labels)
            for node in self._tree(db)
            if node.level == "category"
        ]
