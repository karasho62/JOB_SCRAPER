from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from itertools import batched, chain, groupby
from typing import Any, cast
from uuid import UUID, uuid4

from sqlalchemy import insert, select, text
from sqlalchemy.orm import Session, selectinload

from app.crawl_control.dispatch_plan_contracts import (
    DispatchPlanContentV1,
    DispatchPlanReadinessV1,
    DispatchPlanTargetRowV1,
    DispatchPlanTargetV1,
)
from app.models.crawl_dispatch_plan import (
    CrawlDispatchPlan,
    CrawlDispatchPlanTarget,
    CrawlDispatchPlanTargetRow,
)


@dataclass(frozen=True, slots=True)
class DetailProgressSnapshot:
    version: tuple[str, str, str, int, int]
    primary_counts: tuple[tuple[str, bool | None, int], ...]


class DispatchPlanRepository:
    """Locking persistence seam for immutable Dispatch Plan snapshots."""

    def add_prepared(
        self,
        db: Session,
        *,
        plan_id: UUID,
        content: DispatchPlanContentV1,
        readiness: DispatchPlanReadinessV1,
        targets: tuple[DispatchPlanTargetV1, ...],
        plan_fingerprint: str,
        confirmation_required: bool,
        confirmation_token_hash: str | None,
        prepared_by: str,
        prepared_at: datetime,
        expires_at: datetime,
    ) -> CrawlDispatchPlan:
        plan = CrawlDispatchPlan(
            id=cast(Any, plan_id),
            state="prepared",
            source_site=content.source_site,
            crawl_phase=content.crawl_phase,
            trigger_kind=content.trigger_kind,
            automation_id=cast(Any, content.automation_id),
            automation_id_snapshot=cast(Any, content.automation_id),
            authored_scope=content.authored_scope.model_dump(mode="json"),
            resolved_scope=content.resolved_scope.model_dump(mode="json"),
            listing_settings=(
                content.listing_settings.model_dump(mode="json")
                if content.listing_settings is not None
                else None
            ),
            detail_settings=(
                content.detail_settings.model_dump(mode="json")
                if content.detail_settings is not None
                else None
            ),
            readiness=readiness.model_dump(mode="json"),
            detail_target_count=len(targets),
            plan_fingerprint=plan_fingerprint,
            confirmation_required=confirmation_required,
            confirmation_token_hash=confirmation_token_hash,
            prepared_by=prepared_by,
            prepared_at=prepared_at,
            expires_at=expires_at,
        )
        db.add(plan)
        db.flush()
        self._insert_membership(db, plan_id, targets)
        return plan

    def get(
        self,
        db: Session,
        plan_id: UUID,
        *,
        for_update: bool = False,
    ) -> CrawlDispatchPlan | None:
        # Snapshot validation reads the ordered membership separately,
        # without building a second object graph in the identity map.
        query = db.query(CrawlDispatchPlan).filter(CrawlDispatchPlan.id == plan_id)
        if for_update:
            query = query.populate_existing().with_for_update()
        return query.one_or_none()

    @staticmethod
    def detail_progress_snapshot(
        db: Session, *, plan_id: UUID, job_id: UUID, fingerprint: str, source_site: str,
    ) -> DetailProgressSnapshot | None:
        """Read fresh status counts while checking the worker's cached plan.

        Preparation inserts every target and member in one transaction. A
        changed PostgreSQL row gets a new xmin, a deletion changes a count.
        Mixed versions, invalid links and other dialects require a full read.
        Never persist the version hint or use it to authorize a fetch.
        """
        if db.get_bind().dialect.name != "postgresql":
            return None
        # Each target has exactly one primary (row_order=0). Its status counts
        # once. Siblings still participate in version and membership checks.
        rows = db.execute(
            text("""
                SELECT p.xmin::text AS plan_version,
                       min(t.xmin::text) AS first_target, max(t.xmin::text) AS last_target,
                       min(r.xmin::text) AS first_member, max(r.xmin::text) AS last_member,
                       count(r.id) AS members, count(*) AS joined, count(l.id) AS primaries,
                       l.detail_status AS status, l.last_detail_crawl_job_id = :job_id AS owned
                  FROM crawl_dispatch_plans p
                  JOIN crawl_dispatch_plan_targets t ON t.plan_id = p.id
                  LEFT JOIN crawl_dispatch_plan_target_rows r ON r.plan_target_id = t.id
                  LEFT JOIN crawl_job_listings l ON r.row_order = 0 AND l.id = r.crawl_job_listing_id
                 WHERE p.id = :plan_id AND p.crawl_job_id = :job_id
                   AND p.state = 'consumed' AND p.crawl_phase = 'detail'
                   AND p.plan_fingerprint = :fingerprint AND p.source_site = :source_site
                   AND NOT EXISTS (
                       SELECT 1 FROM schedule_executions s WHERE s.crawl_job_id = :job_id
                         AND (s.dispatch_plan_id IS DISTINCT FROM :plan_id OR
                              s.dispatch_plan_fingerprint IS DISTINCT FROM :fingerprint)
                   )
                 GROUP BY p.xmin::text, l.detail_status, owned
            """),
            dict(plan_id=plan_id, job_id=job_id, fingerprint=fingerprint, source_site=source_site),
        ).all()
        if not rows:
            return None
        first = rows[0]
        if any(
            row.members != row.joined
            or not (row.first_target == row.last_target == first.first_target)
            or not (row.first_member == row.last_member == first.first_member)
            for row in rows
        ):
            return None
        return DetailProgressSnapshot(
            version=(
                first.plan_version, first.first_target, first.first_member,
                sum(row.primaries for row in rows), sum(row.members for row in rows),
            ),
            primary_counts=tuple((row.status, row.owned, row.primaries) for row in rows if row.primaries),
        )

    def get_by_crawl_job_id(
        self,
        db: Session,
        crawl_job_id: UUID,
    ) -> CrawlDispatchPlan | None:
        return (
            db.query(CrawlDispatchPlan)
            .options(
                selectinload(CrawlDispatchPlan.targets).selectinload(
                    CrawlDispatchPlanTarget.rows
                )
            )
            .filter(CrawlDispatchPlan.crawl_job_id == crawl_job_id)
            .one_or_none()
        )

    def mark_consumed(
        self,
        plan: CrawlDispatchPlan,
        *,
        crawl_job_id: UUID,
        consumed_at: datetime,
    ) -> None:
        plan.state = "consumed"
        plan.crawl_job_id = cast(Any, crawl_job_id)
        plan.consumed_at = consumed_at

    def mark_expired(self, plan: CrawlDispatchPlan) -> None:
        plan.state = "expired"

    def expire_due(self, db: Session, *, now: datetime) -> int:
        rows = (
            db.query(CrawlDispatchPlan)
            .filter(
                CrawlDispatchPlan.state == "prepared",
                CrawlDispatchPlan.expires_at <= now,
            )
            .with_for_update()
            .all()
        )
        for row in rows:
            self.mark_expired(row)
        if rows:
            db.flush()
        return len(rows)

    def delete_expired_before(
        self,
        db: Session,
        *,
        retention_cutoff: datetime,
    ) -> int:
        return int(
            db.query(CrawlDispatchPlan)
            .filter(
                CrawlDispatchPlan.state == "expired",
                CrawlDispatchPlan.expires_at < retention_cutoff,
            )
            .delete(synchronize_session=False)
        )

    @staticmethod
    def _insert_membership(
        db: Session, plan_id: UUID, targets: tuple[DispatchPlanTargetV1, ...],
    ) -> None:
        """Insert immutable targets and their siblings in the parent transaction."""
        target_table = CrawlDispatchPlanTarget.__table__
        row_table = CrawlDispatchPlanTargetRow.__table__
        # RETURNING selects SQLAlchemy's insertmanyvalues path on PostgreSQL.
        put_targets = insert(target_table).returning(target_table.c.id)
        put_rows = insert(row_table).returning(row_table.c.id)
        for segment in batched(targets, 1000):
            entries = [(uuid4(), target) for target in segment]
            db.execute(put_targets, [
                {
                    "id": target_id,
                    "plan_id": plan_id,
                    "source_site": target.source_site,
                    "source_job_id": target.source_job_id,
                    "selection_order": target.selection_order,
                    "eligibility_fingerprint": target.eligibility_fingerprint,
                    "eligibility_status": target.eligibility_status,
                    "status_metadata": target.status_metadata,
                }
                for target_id, target in entries
            ]).close()
            rows = (
                {
                    "plan_target_id": target_id,
                    "crawl_job_listing_id": row.crawl_job_listing_id,
                    "row_order": row.row_order,
                    "eligibility_fingerprint": row.eligibility_fingerprint,
                    "eligibility_status": row.eligibility_status,
                    "status_metadata": row.status_metadata,
                }
                for target_id, target in entries for row in target.rows
            )
            for chunk in batched(rows, 1000):
                db.execute(put_rows, list(chunk)).close()

    @staticmethod
    def snapshot_targets(db: Session, plan_id: UUID) -> tuple[DispatchPlanTargetV1, ...]:
        """Read target and member data together, including corrupt targets with no rows."""
        target = CrawlDispatchPlanTarget
        member = CrawlDispatchPlanTargetRow
        statement = (
            select(
                target.id,
                target.source_site,
                target.source_job_id,
                target.selection_order,
                target.eligibility_fingerprint,
                target.eligibility_status,
                target.status_metadata,
                member.crawl_job_listing_id,
                member.row_order,
                member.eligibility_fingerprint.label("row_fingerprint"),
                member.eligibility_status.label("row_status"),
                member.status_metadata.label("row_metadata"),
            )
            .select_from(target)
            .outerjoin(member, member.plan_target_id == target.id)
            .where(target.plan_id == plan_id)
            .order_by(target.selection_order, member.row_order)
            .execution_options(yield_per=500)
        )
        targets = []
        with db.execute(statement) as result:
            for _, group in groupby(result, key=lambda row: row.id):
                first = next(group)
                targets.append(DispatchPlanTargetV1(
                    source_site=first.source_site,
                    source_job_id=first.source_job_id,
                    selection_order=first.selection_order,
                    eligibility_fingerprint=first.eligibility_fingerprint,
                    eligibility_status=first.eligibility_status,
                    status_metadata=first.status_metadata,
                    rows=tuple(
                        DispatchPlanTargetRowV1(
                            crawl_job_listing_id=row.crawl_job_listing_id,
                            row_order=row.row_order,
                            eligibility_fingerprint=row.row_fingerprint,
                            eligibility_status=row.row_status,
                            status_metadata=row.row_metadata,
                        )
                        for row in chain((first,), group)
                    ),
                ))
        return tuple(targets)
