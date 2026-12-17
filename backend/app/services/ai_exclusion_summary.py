"""Read exclusion group facts without materializing unused Job membership."""

from typing import NotRequired, TypedDict

from sqlalchemy import func, select
from sqlalchemy.orm import Session, aliased

from app.models.enrichment_run import EnrichmentRunItem
from app.models.job import Job
from app.models.source_job_attributes import (
    JobSourceClassificationPath,
    JobSourceClassificationPathNode,
)


class ExcludedDetail(TypedDict):
    source_classification_id: str | None
    source_classification_name: str | None
    count: int
    reason: str
    job_ids: NotRequired[list[str]]


def derive_excluded_summary(
    db: Session, run_ids: list[str]
) -> dict[str, list[ExcludedDetail]]:
    """Aggregate raw facts in SQL, then merge with legacy Python normalization.

    A path without a position-zero node is not an authoritative root. Unicode
    whitespace and independently empty root fields use the existing str.strip
    fallback rules. Transfer size follows distinct raw groups, not item count.
    """
    if not run_ids:
        return {}

    # The per-job (job_id, source_order) and (path_id, source_position)
    # indexes provide the first authoritative root without re-ranking all
    # excluded jobs for each outer row on a cold PostgreSQL query plan.
    root = aliased(JobSourceClassificationPathNode)
    first_root_id = (
        select(JobSourceClassificationPathNode.id)
        .select_from(JobSourceClassificationPath)
        .join(
            JobSourceClassificationPathNode,
            JobSourceClassificationPathNode.path_id == JobSourceClassificationPath.id,
        )
        .where(
            JobSourceClassificationPath.job_id == EnrichmentRunItem.job_id,
            JobSourceClassificationPathNode.source_position == 0,
        )
        .order_by(JobSourceClassificationPath.source_order, JobSourceClassificationPath.id)
        .limit(1)
        .correlate(EnrichmentRunItem)
        .scalar_subquery()
    )
    ordered_items = (
        db.query(
            EnrichmentRunItem.run_id.label("run_id"),
            root.source_classification_id.label("root_id"),
            root.label.label("root_name"),
            Job.source_classification_id.label("source_id"),
            Job.source_classification_name.label("source_name"),
            EnrichmentRunItem.error_message.label("reason"),
            func.row_number()
            .over(
                partition_by=EnrichmentRunItem.run_id,
                order_by=(EnrichmentRunItem.position.asc(), EnrichmentRunItem.id.asc()),
            )
            .label("item_order"),
        )
        .join(Job, Job.id == EnrichmentRunItem.job_id)
        .outerjoin(root, root.id == first_root_id)
        .filter(
            EnrichmentRunItem.run_id.in_(run_ids),
            EnrichmentRunItem.status == "excluded",
        )
        .subquery()
    )
    facts = [
        ordered_items.c.run_id,
        ordered_items.c.root_id,
        ordered_items.c.root_name,
        ordered_items.c.source_id,
        ordered_items.c.source_name,
        ordered_items.c.reason,
    ]
    rows = (
        db.query(*facts, func.count(), func.min(ordered_items.c.item_order))
        .group_by(*facts)
        .order_by(ordered_items.c.run_id.asc(), func.min(ordered_items.c.item_order))
        .all()
    )
    grouped: dict[tuple[str, str | None, str | None, str], ExcludedDetail] = {}
    for (
        run_id,
        root_id,
        root_name,
        source_id,
        source_name,
        error,
        count,
        _order,
    ) in rows:
        normalized_id = (
            (str(root_id).strip() if root_id is not None else None)
            or (str(source_id).strip() if source_id is not None else None)
            or None
        )
        normalized_name = (
            (str(root_name).strip() if root_name is not None else None)
            or (str(source_name).strip() if source_name is not None else None)
            or None
        )
        reason = str(error or "job_enrichment_not_supported")
        key = (str(run_id), normalized_id, normalized_name, reason)
        group = grouped.setdefault(
            key,
            {
                "source_classification_id": normalized_id,
                "source_classification_name": normalized_name,
                "count": 0,
                "reason": reason,
            },
        )
        group["count"] += int(count)

    details: dict[str, list[ExcludedDetail]] = {}
    for (run_id, _source_id, _source_name, _reason), detail in grouped.items():
        details.setdefault(run_id, []).append(detail)
    return details
