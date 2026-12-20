from __future__ import annotations

from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass
from datetime import datetime
from itertools import batched
from typing import Any, cast as typing_cast
from uuid import UUID, uuid4

from sqlalchemy import JSON, Row, and_, case, cast, false, func, literal, or_, select, update
from sqlalchemy.dialects.postgresql import insert as postgres_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.exc import NoResultFound
from sqlalchemy.orm import Query, Session, aliased, defer
from sqlalchemy.orm.exc import StaleDataError
from sqlalchemy.sql import ColumnElement

from app.crawl_phases import DEFAULT_DETAIL_RETRY_STATUSES, resolve_detail_statuses
from app.models.crawl_dispatch_plan import CrawlDispatchPlanTarget, CrawlDispatchPlanTargetRow
from app.models.crawl_job import CrawlJob
from app.models.crawl_job_execution import CrawlJobExecution
from app.models.crawl_job_listing import CrawlJobListing
from app.models.job import Job
from app.repositories.offertoday_identity_evidence import related_offertoday_identity_evidence
from app.utils.sql_patterns import PYTHON_WHITESPACE
from app.utils.time import as_utc, utc_now


class ListingIdentityMismatch(ValueError):
    """A detail response cannot publish to a listing with a different identity."""


def _detail_category_filter_values(
    source_site: str,
    category_ids: Iterable[str | int] | None,
) -> list[str]:
    """Accept source-qualified IDs while matching native staging values.

    Crawl-control contracts identify Source Classifications as
    ``<source>:<native-id>``. Listing staging historically stores the native
    token, so include both representations at this persistence boundary.
    """

    normalized_source_site = str(source_site).strip().lower()
    values: list[str] = []
    seen: set[str] = set()
    for category_id in category_ids or ():
        value = str(category_id).strip()
        if not value:
            continue
        candidates = [value]
        prefix, separator, native_id = value.partition(":")
        if separator and prefix == normalized_source_site and native_id:
            candidates.append(native_id)
        for candidate in candidates:
            if candidate not in seen:
                values.append(candidate)
                seen.add(candidate)
    return values


@dataclass(frozen=True)
class StagedListingPage:
    listing_ids: dict[str, UUID]
    created_source_ids: frozenset[str]


class CrawlJobListingRepository:
    """Repository for listing-stage staging rows and detail execution state."""

    OFFERTODAY_STAGING_LOCK_KEY = "job_scraper:offertoday:staging"
    DETAIL_OUTCOME_STATUSES = frozenset(
        {
            "failed",
            "manual_action_required",
            "terminal_unavailable",
            "identity_conflict",
        }
    )

    def acquire_staging_lock(self, db: Session, *, crawl_job_id, source_site: str) -> None:
        """Serialize rank and counter allocation within a job, never browser I/O.

        OfferToday additionally checks identity across jobs, so its conflict
        writer and all staging writers must retain the same global lock key.
        """
        if db.get_bind().dialect.name != "postgresql":
            return
        key = (
            self.OFFERTODAY_STAGING_LOCK_KEY if source_site == "offertoday"
            else f"job_scraper:listing:{crawl_job_id}"
        )
        db.execute(select(func.pg_advisory_xact_lock(func.hashtext(key))))

    def get_by_source_key(
        self,
        db: Session,
        *,
        crawl_job_id,
        source_site: str,
        source_job_id: str,
    ) -> CrawlJobListing | None:
        return (
            db.query(CrawlJobListing)
            .filter(
                CrawlJobListing.crawl_job_id == crawl_job_id,
                CrawlJobListing.source_site == str(source_site).strip().lower(),
                CrawlJobListing.source_job_id == str(source_job_id).strip(),
            )
            .first()
        )

    def upsert_listing(
        self,
        db: Session,
        *,
        crawl_job_id,
        source_site: str,
        source_job_id: str,
        source_url: str,
        source_classification_id: str | None,
        source_classification_name: str | None,
        listing_page: int | None,
        listing_rank: int | None,
        listing_payload: dict[str, Any],
        auto_commit: bool = True,
    ) -> tuple[CrawlJobListing, str]:
        normalized_source_site = str(source_site).strip().lower()
        normalized_source_job_id = str(source_job_id).strip()
        existing = self.get_by_source_key(
            db,
            crawl_job_id=crawl_job_id,
            source_site=normalized_source_site,
            source_job_id=normalized_source_job_id,
        )
        if existing is None:
            listing = CrawlJobListing(
                crawl_job_id=crawl_job_id,
                source_site=normalized_source_site,
                source_job_id=normalized_source_job_id,
                source_url=source_url,
                source_classification_id=source_classification_id,
                source_classification_name=source_classification_name,
                listing_page=listing_page,
                listing_rank=listing_rank,
                listing_payload=dict(listing_payload or {}),
            )
            db.add(listing)
            if auto_commit:
                db.commit()
                db.refresh(listing)
            else:
                db.flush()
            return listing, "created"

        existing.source_url = source_url
        existing.source_classification_id = source_classification_id
        existing.source_classification_name = source_classification_name
        existing.listing_page = listing_page
        existing.listing_rank = listing_rank
        existing.listing_payload = dict(listing_payload or {})
        if auto_commit:
            db.commit()
            db.refresh(existing)
        else:
            db.flush()
        return existing, "updated"

    def upsert_listing_page(
        self,
        db: Session,
        *,
        crawl_job_id,
        source_site: str,
        cards: Iterable[dict[str, Any]],
    ) -> StagedListingPage:
        """Stage one page atomically without touching previously settled detail state.

        The caller commits. Deduplicate before ON CONFLICT (Postgres disallows
        affecting a row twice in one statement), retaining the last observation
        like the single-card upsert. Stable lock order avoids overlapping pages
        taking row locks in reverse order across workers.
        """
        by_id = {card["source_job_id"]: card for card in cards}
        if not by_id:
            return StagedListingPage({}, frozenset())
        insert = sqlite_insert if db.get_bind().dialect.name == "sqlite" else postgres_insert
        table = CrawlJobListing.__table__
        stmt = insert(table)
        fields = (
            "source_url", "source_classification_id", "source_classification_name",
            "listing_page", "listing_rank", "listing_payload",
        )
        upsert = stmt.on_conflict_do_update(
            index_elements=["crawl_job_id", "source_site", "source_job_id"],
            set_={**{key: stmt.excluded[key] for key in fields}, "updated_at": utc_now()},
        ).returning(table.c.source_job_id, table.c.id)

        staged: dict[str, UUID] = {}
        created = set()
        for keys in batched(sorted(by_id), 250):
            # The conflict branch preserves the original primary key. Matching
            # RETURNING against a candidate UUID distinguishes an insert from an
            # update even when another transaction stages the same card first.
            candidates = {key: uuid4() for key in keys}
            # A uniform shape lets the driver batch parameters without building
            # one SQL expression tree per card. Always include nullable fields,
            # even if the first row in the batch is missing those fields.
            rows = [
                {
                    "id": candidates[key], "crawl_job_id": crawl_job_id,
                    "source_site": source_site, "source_job_id": key,
                    **{name: by_id[key].get(name) for name in fields},
                }
                for key in keys
            ]
            for key, listing_id in db.execute(upsert, rows):
                staged[key] = listing_id
                if listing_id == candidates[key]:
                    created.add(key)
        return StagedListingPage(staged, frozenset(created))

    def list_source_job_ids_for_crawl_job(
        self,
        db: Session,
        *,
        crawl_job_id,
        source_site: str | None = None,
    ) -> set[str]:
        query = db.query(CrawlJobListing.source_job_id).filter(
            CrawlJobListing.crawl_job_id == crawl_job_id,
        )
        if source_site:
            query = query.filter(
                CrawlJobListing.source_site == str(source_site).strip().lower(),
            )
        rows = query.all()
        return {str(source_job_id).strip() for (source_job_id,) in rows if str(source_job_id).strip()}

    def list_existing_source_job_ids(
        self,
        db: Session,
        *,
        source_site: str,
        source_job_ids: Iterable[str],
        exclude_crawl_job_id=None,
    ) -> set[str]:
        normalized_source_site = str(source_site).strip().lower()
        normalized_source_job_ids = [
            str(source_job_id).strip()
            for source_job_id in source_job_ids
            if str(source_job_id).strip()
        ]
        if not normalized_source_job_ids:
            return set()

        query = select(CrawlJobListing.source_job_id).where(
            CrawlJobListing.source_site == normalized_source_site,
        )
        if exclude_crawl_job_id is not None:
            query = query.where(CrawlJobListing.crawl_job_id != exclude_crawl_job_id)
        found: set[str] = set()
        for ids in batched(dict.fromkeys(normalized_source_job_ids), 500):
            found.update(db.scalars(query.where(CrawlJobListing.source_job_id.in_(ids)).distinct()))
        return found

    def iter_listing_history(
        self, db: Session, *, source_site: str, source_job_ids: Iterable[str],
    ) -> Iterator[Any]:
        """Stream evidence without retaining ORM rows or historic card bodies."""
        keys = dict.fromkeys(str(key).strip() for key in source_job_ids if str(key).strip())
        for ids in batched(keys, 500):
            statement = (
                select(
                    CrawlJobListing.crawl_job_id, CrawlJobListing.source_job_id,
                    CrawlJobListing.detail_status, CrawlJobListing.listing_payload,
                )
                .where(
                    CrawlJobListing.source_site == source_site.strip().lower(),
                    CrawlJobListing.source_job_id.in_(ids),
                )
                .order_by(CrawlJobListing.created_at.asc(), CrawlJobListing.id.asc())
                .execution_options(yield_per=32)
            )
            with db.execute(statement) as rows:
                yield from rows

    def get_max_listing_rank_for_crawl_job(
        self,
        db: Session,
        *,
        crawl_job_id,
        source_site: str | None = None,
    ) -> int:
        query = db.query(func.max(CrawlJobListing.listing_rank)).filter(
            CrawlJobListing.crawl_job_id == crawl_job_id,
        )
        if source_site:
            query = query.filter(
                CrawlJobListing.source_site == str(source_site).strip().lower(),
            )
        value = query.scalar()
        return int(value or 0)

    def list_detail_candidates(
        self,
        db: Session,
        *,
        source_site: str,
        source_listing_crawl_job_id=None,
        detail_scope: str | None = None,
        category_ids: Iterable[str | int] | None = None,
        statuses: Iterable[str] | None = None,
        source_job_ids: Iterable[str] | None = None,
        detail_crawl_job_id=None,
        eligible_at_or_before: datetime | None = None,
        limit: int | None = None,
        offset: int = 0,
        include_detail_payload: bool = True,
    ) -> list[CrawlJobListing]:
        query = self.ordered_detail_candidates(
            db, source_site=source_site, source_listing_crawl_job_id=source_listing_crawl_job_id,
            detail_scope=detail_scope, category_ids=category_ids, statuses=statuses,
            source_job_ids=source_job_ids, detail_crawl_job_id=detail_crawl_job_id,
            eligible_at_or_before=eligible_at_or_before,
        )
        if not include_detail_payload:
            query = query.options(defer(CrawlJobListing.detail_payload))
        query = query.offset(max(int(offset or 0), 0))
        if limit is not None:
            query = query.limit(max(int(limit), 0))
        return query.all()

    def ordered_detail_candidates(self, db: Session, **filters: Any) -> Query:
        """Apply the same retry priority to full rows and ID-only snapshots."""
        return self._detail_candidates_query(db, **filters).order_by(*self._detail_order())

    @staticmethod
    def _detail_order():
        return (
            case(
                (CrawlJobListing.detail_status == "manual_action_required", 0),
                (CrawlJobListing.detail_status == "failed", 1),
                (CrawlJobListing.detail_status == "pending", 2),
                else_=3,
            ),
            CrawlJobListing.listing_rank.asc().nullslast(),
            CrawlJobListing.created_at.asc(),
            CrawlJobListing.id.asc(),
        )

    @staticmethod
    def _detail_target_key(db: Session, column=CrawlJobListing.source_job_id):
        trim = func.btrim if db.get_bind().dialect.name == "postgresql" else func.trim
        return func.nullif(trim(column, PYTHON_WHITESPACE), "")

    def count_eligible_detail_targets(self, db: Session, **filters: Any) -> int:
        key = self._detail_target_key(db)
        return int(self._detail_candidates_query(db, **filters).with_entities(
            func.count(func.distinct(key))
        ).scalar() or 0)

    def detail_snapshot_rows(
        self, db: Session, *, target_limit: int, **filters: Any,
    ) -> Iterator[tuple[str, int, CrawlJobListing]]:
        """Rank distinct jobs by the first eligible sibling, in one database snapshot.

        Keep the ranking narrow. Only selected jobs need the listing JSON used
        for fingerprints, including their lower-priority siblings.
        """
        key = self._detail_target_key(db)
        eligible = (
            self._detail_candidates_query(db, **filters)
            .filter(key.is_not(None))
            .with_entities(
                CrawlJobListing.id.label("listing_id"),
                key.label("job_key"),
                func.row_number().over(order_by=self._detail_order()).label("position"),
            )
            .cte("eligible_listings")
        )
        targets = (
            select(
                eligible.c.job_key,
                func.row_number().over(order_by=func.min(eligible.c.position)).label("priority"),
                func.count().over().label("eligible_count"),
            )
            .group_by(eligible.c.job_key)
            .cte("ranked_jobs")
        )
        statement = (
            select(targets.c.job_key, targets.c.eligible_count, CrawlJobListing)
            .select_from(targets)
            .join(eligible, eligible.c.job_key == targets.c.job_key)
            .join(CrawlJobListing, CrawlJobListing.id == eligible.c.listing_id)
            .where(targets.c.priority <= target_limit)
            .order_by(targets.c.priority, eligible.c.position)
            .options(defer(CrawlJobListing.detail_payload))
            .execution_options(yield_per=256)
        )
        with db.execute(statement) as result:
            for source_job_id, count, row in result:
                yield source_job_id, count, row

    @staticmethod
    def _eligible_detail_status(detail_crawl_job_id=None):
        # A terminated owner alone does not release a still-active execution.
        # Keep the owner set in SQL even when thousands of tasks were interrupted.
        stale_owners = select(CrawlJob.id).where(
            CrawlJob.status.in_(("completed", "failed", "cancelled")),
            ~select(CrawlJobExecution.id).where(
                CrawlJobExecution.crawl_job_id == CrawlJob.id,
                CrawlJobExecution.status.in_(("launching", "running", "stop_requested")),
            ).correlate(CrawlJob).exists(),
        )
        allowed_owner: ColumnElement[bool] = CrawlJobListing.last_detail_crawl_job_id.in_(
            stale_owners
        )
        if detail_crawl_job_id is not None:
            allowed_owner = or_(allowed_owner, CrawlJobListing.last_detail_crawl_job_id == detail_crawl_job_id)
        return or_(
            CrawlJobListing.detail_status.in_(DEFAULT_DETAIL_RETRY_STATUSES),
            and_(CrawlJobListing.detail_status == "running", allowed_owner),
        )

    def _unblocked_offertoday_target(self, db: Session, cutoff: datetime | None):
        history = aliased(CrawlJobListing)
        key = self._detail_target_key(db, history.source_job_id)
        blocked = select(key).where(
            history.source_site == "offertoday",
            history.detail_status.in_(("terminal_unavailable", "identity_conflict")),
            key.is_not(None),
        )
        if cutoff is not None:
            blocked = blocked.where(history.created_at <= cutoff)
        return self._detail_target_key(db).not_in(blocked)

    def count_eligible_targets_by_source(
        self, db: Session, *, source_sites: Iterable[str], cutoff: datetime,
    ) -> dict[str, int]:
        key = self._detail_target_key(db)
        rows = db.execute(
            select(CrawlJobListing.source_site, func.count(func.distinct(key)))
            .where(
                CrawlJobListing.source_site.in_(tuple(source_sites)),
                CrawlJobListing.created_at <= cutoff,
                self._eligible_detail_status(),
                or_(
                    CrawlJobListing.source_site != "offertoday",
                    self._unblocked_offertoday_target(db, cutoff),
                ),
            )
            .group_by(CrawlJobListing.source_site)
        )
        return {source: count for source, count in rows}

    def _detail_candidates_query(
        self,
        db: Session,
        *,
        source_site: str,
        source_listing_crawl_job_id=None,
        detail_scope: str | None = None,
        category_ids: Iterable[str | int] | None = None,
        statuses: Iterable[str] | None = None,
        source_job_ids: Iterable[str] | None = None,
        detail_crawl_job_id=None,
        eligible_at_or_before: datetime | None = None,
    ) -> Query:
        normalized_source_site = str(source_site).strip().lower()
        query = db.query(CrawlJobListing).filter(
            CrawlJobListing.source_site == normalized_source_site,
        )
        normalized_source_job_ids: list[str] | None = None
        if source_job_ids is not None:
            normalized_source_job_ids = [
                str(source_job_id).strip()
                for source_job_id in source_job_ids
                if str(source_job_id).strip()
            ]
            if not normalized_source_job_ids:
                return query.filter(false())
            query = query.filter(
                CrawlJobListing.source_job_id.in_(normalized_source_job_ids)
            )
        if statuses is None:
            query = query.filter(self._eligible_detail_status(detail_crawl_job_id))
        else:
            normalized_statuses = resolve_detail_statuses(crawl_phase="detail", detail_statuses=statuses)
            query = query.filter(CrawlJobListing.detail_status.in_(normalized_statuses))
        if eligible_at_or_before is not None:
            query = query.filter(
                CrawlJobListing.created_at <= eligible_at_or_before
            )
        if normalized_source_job_ids is None:
            normalized_detail_scope = str(detail_scope or "").strip().lower()
            if normalized_source_site == "offertoday":
                if normalized_detail_scope not in {"", "global", "listing_batch"}:
                    raise ValueError(
                        f"Unsupported OfferToday detail scope: {normalized_detail_scope}"
                    )
                if normalized_detail_scope == "global" and source_listing_crawl_job_id is not None:
                    raise ValueError(
                        "OfferToday global detail scope cannot carry a listing batch ID"
                    )
                if normalized_detail_scope == "listing_batch" and source_listing_crawl_job_id is None:
                    raise ValueError(
                        "OfferToday listing_batch detail scope requires a listing batch ID"
                    )
            if source_listing_crawl_job_id is not None:
                query = query.filter(
                    CrawlJobListing.crawl_job_id == source_listing_crawl_job_id
                )

            normalized_category_ids = _detail_category_filter_values(
                normalized_source_site,
                category_ids,
            )
            if normalized_category_ids:
                query = query.filter(
                    CrawlJobListing.source_classification_id.in_(
                        normalized_category_ids
                    )
                )

        if normalized_source_site == "offertoday":
            query = query.filter(self._unblocked_offertoday_target(db, eligible_at_or_before))

        return query

    def count_future_detail_targets(
        self,
        db: Session,
        *,
        source_site: str,
        source_listing_crawl_job_id,
        detail_scope: str | None,
        category_ids: Iterable[str],
        dispatch_plan_id: UUID,
    ) -> int:
        """Count distinct eligible IDs outside the consumed plan."""
        source_id = self._detail_target_key(db)
        # EXCEPT deduplicates siblings and normalizes each eligible key once.
        # COUNT(key) ignores blank IDs, which _detail_target_key maps to NULL.
        frozen = select(CrawlDispatchPlanTarget.source_job_id).where(
            CrawlDispatchPlanTarget.plan_id == dispatch_plan_id,
            CrawlDispatchPlanTarget.source_site == source_site,
        )
        query = self._detail_candidates_query(
            db, source_site=source_site, source_listing_crawl_job_id=source_listing_crawl_job_id,
            detail_scope=detail_scope, category_ids=category_ids,
        )
        candidates = query.with_entities(source_id.label("job_key")).statement
        remaining = candidates.except_(frozen).subquery()
        return int(db.scalar(select(func.count(remaining.c.job_key))) or 0)

    def grouped_snapshot_statuses(
        self, db: Session, *, dispatch_plan_id: UUID, detail_crawl_job_id: UUID,
    ) -> list[tuple[str, bool | None, int]]:
        """Each target's first frozen row is authoritative, regardless of sibling count."""
        belongs_to_run = CrawlJobListing.last_detail_crawl_job_id == detail_crawl_job_id
        rows = (
            db.query(CrawlJobListing.detail_status, belongs_to_run, func.count())
            .select_from(CrawlDispatchPlanTarget)
            .join(CrawlDispatchPlanTargetRow)
            .join(
                CrawlJobListing,
                CrawlJobListing.id == CrawlDispatchPlanTargetRow.crawl_job_listing_id,
            )
            .filter(
                CrawlDispatchPlanTarget.plan_id == dispatch_plan_id,
                CrawlDispatchPlanTargetRow.row_order == 0,
            )
            .group_by(CrawlJobListing.detail_status, belongs_to_run)
            .all()
        )
        return [
            (str(status or ""), bool(belongs) if belongs is not None else None, int(total))
            for status, belongs, total in rows
        ]

    def list_by_ids(
        self,
        db: Session,
        *,
        listing_ids: Iterable[Any],
        for_update: bool = False,
        include_detail_payload: bool = True,
    ) -> list[CrawlJobListing]:
        normalized_ids = tuple(dict.fromkeys(listing_ids))
        if not normalized_ids:
            return []
        # Keep batches below driver parameter limits, preserving a single lock
        # order across segments for callers that update several sibling rows.
        rows = []
        for chunk in batched(sorted(normalized_ids, key=str), 500):
            query = (
                db.query(CrawlJobListing)
                .filter(CrawlJobListing.id.in_(chunk))
                .order_by(CrawlJobListing.id.asc())
            )
            if not include_detail_payload:
                query = query.options(defer(CrawlJobListing.detail_payload))
            if for_update:
                query = query.populate_existing().with_for_update()
            rows.extend(query.all())
        return rows

    @staticmethod
    def claim_locked_detail_rows(
        db: Session, *, listing_ids: Iterable[UUID], crawl_job_id: UUID, claimed_at: datetime,
    ) -> None:
        """Claim already-locked and verified members within the dispatch transaction."""
        for chunk in batched(listing_ids, 500):
            updated = db.query(CrawlJobListing).filter(CrawlJobListing.id.in_(chunk)).update(
                {
                    CrawlJobListing.detail_status: "running",
                    CrawlJobListing.last_detail_crawl_job_id: crawl_job_id,
                    CrawlJobListing.detail_started_at: claimed_at,
                    CrawlJobListing.detail_completed_at: None,
                    CrawlJobListing.detail_error_message: None,
                },
                synchronize_session="fetch",
            )
            if updated != len(chunk):
                raise StaleDataError("Locked detail rows changed during dispatch")

    def detail_identity_evidence(self, db: Session, *, source_job_ids, crawl_jobs):
        if db.get_bind().dialect.name == "postgresql":
            return related_offertoday_identity_evidence(db, source_job_ids)
        return (
            self.list_offertoday_identity_history(db),
            crawl_jobs.list_offertoday_listing_identity_observations(db),
        )

    def list_offertoday_identity_history(
        self,
        db: Session,
    ) -> list[CrawlJobListing]:
        """Return OfferToday staging identity evidence in deterministic creation order."""

        return (
            db.query(CrawlJobListing)
            .filter(CrawlJobListing.source_site == "offertoday")
            .order_by(CrawlJobListing.created_at.asc(), CrawlJobListing.id.asc())
            .all()
        )

    def defer_identity_conflicts(
        self,
        db: Session,
        *,
        source_site: str,
        source_job_ids: Iterable[str],
        statuses: Iterable[str] = DEFAULT_DETAIL_RETRY_STATUSES,
        error_message: str,
        affected_batches: set[UUID] | None = None,
        auto_commit: bool = True,
    ) -> int:
        normalized_source_job_ids = [
            str(source_job_id).strip()
            for source_job_id in source_job_ids
            if str(source_job_id).strip()
        ]
        normalized_statuses = [
            str(status).strip().lower() for status in statuses if str(status).strip()
        ]
        if not normalized_source_job_ids or not normalized_statuses:
            return 0

        # Lock by ID in the same order as detail publication. Recheck the
        # status in SQL so a simultaneous claim or completion wins over a
        # delayed listing observation. No listing or detail JSON is needed.
        listing = CrawlJobListing
        eligible = (
            select(listing.id)
            .where(
                listing.source_site == str(source_site).strip().lower(),
                listing.source_job_id.in_(normalized_source_job_ids),
                listing.detail_status.in_(normalized_statuses),
            )
            .order_by(listing.id)
            .with_for_update()
        )
        db.flush()
        changed = db.scalars(
            update(listing)
            .where(listing.id.in_(eligible), listing.detail_status.in_(normalized_statuses))
            .values(detail_status="identity_conflict", detail_error_message=error_message)
            .returning(listing.crawl_job_id)
            .execution_options(synchronize_session="fetch")
        ).all()
        if affected_batches is not None:
            affected_batches.update(cid for cid in changed if isinstance(cid, UUID))
        if auto_commit:
            db.commit()
        return len(changed)

    def list_listing_batches(
        self,
        db: Session,
        *,
        source_site: str | None = None,
        category_id: str | None = None,
        detail_status: str | None = None,
        limit: int = 20,
    ) -> list[dict[str, Any]]:
        effective_limit = int(limit or 20)
        normalized_source_site = str(source_site).strip().lower() if source_site else None
        normalized_category_id = str(category_id).strip() if category_id else None
        normalized_detail_status = str(detail_status).strip().lower() if detail_status else None

        latest_listing_at = func.max(CrawlJobListing.created_at).label("latest_listing_at")
        grouped_query = db.query(CrawlJobListing.crawl_job_id, latest_listing_at)
        if normalized_source_site:
            grouped_query = grouped_query.filter(CrawlJobListing.source_site == normalized_source_site)
        if normalized_category_id:
            grouped_query = grouped_query.filter(CrawlJobListing.source_classification_id == normalized_category_id)
        if normalized_detail_status:
            grouped_query = grouped_query.filter(CrawlJobListing.detail_status == normalized_detail_status)

        grouped_rows = (
            grouped_query.group_by(CrawlJobListing.crawl_job_id)
            .order_by(latest_listing_at.desc(), CrawlJobListing.crawl_job_id.desc())
            .limit(effective_limit)
            .all()
        )

        crawl_job_ids = [crawl_job_id for crawl_job_id, _latest_listing_at in grouped_rows]
        if not crawl_job_ids:
            return []

        crawl_jobs_by_id = {
            crawl_job.id: crawl_job
            for crawl_job in db.query(CrawlJob).filter(CrawlJob.id.in_(crawl_job_ids)).all()
        }

        counts_query = db.query(
            CrawlJobListing.crawl_job_id,
            CrawlJobListing.detail_status,
            func.count(CrawlJobListing.id),
        ).filter(CrawlJobListing.crawl_job_id.in_(crawl_job_ids))
        if normalized_source_site:
            counts_query = counts_query.filter(CrawlJobListing.source_site == normalized_source_site)
        if normalized_category_id:
            counts_query = counts_query.filter(CrawlJobListing.source_classification_id == normalized_category_id)

        status_counts_by_job_id: dict[Any, dict[str, int]] = {}
        for crawl_job_id, status, count in counts_query.group_by(
            CrawlJobListing.crawl_job_id,
            CrawlJobListing.detail_status,
        ).all():
            status_counts_by_job_id.setdefault(crawl_job_id, {})[str(status)] = int(count)

        category_ids_by_job_id: dict[Any, list[str]] = {}
        jobs_needing_category_lookup: list[Any] = []
        for crawl_job_id in crawl_job_ids:
            crawl_job = crawl_jobs_by_id.get(crawl_job_id)
            if crawl_job is None:
                continue
            request_payload = crawl_job.request_payload if isinstance(crawl_job.request_payload, dict) else {}
            if not normalized_category_id and not list(request_payload.get("category_ids") or []):
                jobs_needing_category_lookup.append(crawl_job_id)

        if jobs_needing_category_lookup:
            category_query = (
                db.query(CrawlJobListing.crawl_job_id, CrawlJobListing.source_classification_id)
                .filter(CrawlJobListing.crawl_job_id.in_(jobs_needing_category_lookup))
                .filter(CrawlJobListing.source_classification_id.isnot(None))
            )
            if normalized_source_site:
                category_query = category_query.filter(CrawlJobListing.source_site == normalized_source_site)

            for crawl_job_id, source_classification_id in (
                category_query.group_by(
                    CrawlJobListing.crawl_job_id,
                    CrawlJobListing.source_classification_id,
                )
                .order_by(
                    CrawlJobListing.crawl_job_id.asc(),
                    CrawlJobListing.source_classification_id.asc(),
                )
                .all()
            ):
                category_ids_by_job_id.setdefault(crawl_job_id, []).append(str(source_classification_id))

        batches: list[dict[str, Any]] = []
        for crawl_job_id, _latest_listing_at in grouped_rows:
            crawl_job = crawl_jobs_by_id.get(crawl_job_id)
            if crawl_job is None:
                continue

            request_payload = crawl_job.request_payload if isinstance(crawl_job.request_payload, dict) else {}
            status_counts = status_counts_by_job_id.get(crawl_job.id, {})
            listings_staged = sum(status_counts.values())
            if listings_staged == 0:
                continue

            payload_category_ids = list(request_payload.get("category_ids") or [])
            if normalized_category_id:
                category_ids = [normalized_category_id]
            elif payload_category_ids:
                category_ids = payload_category_ids
            else:
                category_ids = category_ids_by_job_id.get(crawl_job.id, [])

            batches.append(
                {
                    "crawl_job_id": str(crawl_job.id),
                    "source_site": crawl_job.source_site,
                    "status": crawl_job.status,
                    "category_ids": category_ids,
                    "queued_at": crawl_job.queued_at.isoformat() if crawl_job.queued_at else None,
                    "completed_at": crawl_job.completed_at.isoformat() if crawl_job.completed_at else None,
                    "listings_staged": listings_staged,
                    "detail_pending": status_counts.get("pending", 0),
                    "detail_running": status_counts.get("running", 0),
                    "detail_completed": status_counts.get("completed", 0),
                    "detail_failed": status_counts.get("failed", 0),
                    "detail_manual_action_required": status_counts.get("manual_action_required", 0),
                    "detail_terminal_unavailable": status_counts.get(
                        "terminal_unavailable", 0
                    ),
                    "detail_identity_conflict": status_counts.get(
                        "identity_conflict", 0
                    ),
                }
            )

        return batches

    def summarize_detail_status_counts(
        self,
        db: Session,
    ) -> dict[str, int]:
        rows = (
            db.query(CrawlJobListing.detail_status, func.count())
            .group_by(CrawlJobListing.detail_status)
            .all()
        )
        return {str(status): int(count) for status, count in rows}

    def count_detail_statuses(
        self,
        db: Session,
        *,
        source_site: str | None = None,
        source_listing_crawl_job_id=None,
        category_ids: Iterable[str | int] | None = None,
    ) -> dict[str, int]:
        query = db.query(
            CrawlJobListing.detail_status,
            func.count(),
        )

        normalized_source_site = str(source_site).strip().lower() if source_site else None
        if normalized_source_site:
            query = query.filter(CrawlJobListing.source_site == normalized_source_site)
        if source_listing_crawl_job_id is not None:
            query = query.filter(CrawlJobListing.crawl_job_id == source_listing_crawl_job_id)

        normalized_category_ids = [str(category_id).strip() for category_id in (category_ids or []) if str(category_id).strip()]
        if normalized_category_ids:
            query = query.filter(CrawlJobListing.source_classification_id.in_(normalized_category_ids))

        rows = query.group_by(CrawlJobListing.detail_status).all()
        return {str(status): int(count) for status, count in rows}

    def count_progress_batches(
        self, db: Session, *, crawl_job_ids: Iterable[UUID], source_site: str,
        detail_crawl_job_id: UUID | None = None,
    ) -> dict[UUID, dict[str, int]]:
        """Recount from the same snapshot after locking the affected jobs.

        A listing batch can span multiple detail runs. A run can also have rows
        outside the batches just touched. Keep the two index scans independent.
        """
        counts: dict[UUID, dict[str, int]] = {job_id: {} for job_id in crawl_job_ids}
        rows = CrawlJobListing
        staged = (
            select(rows.crawl_job_id, rows.detail_status, func.count())
            .where(rows.crawl_job_id.in_(tuple(counts)), rows.source_site == source_site)
            .group_by(rows.crawl_job_id, rows.detail_status)
        )
        if detail_crawl_job_id is None:
            result = db.execute(staged)
        else:
            if detail_crawl_job_id in counts:
                raise ValueError("A progress batch cannot count the same job in two roles")
            counts[detail_crawl_job_id] = {}
            run = (
                select(rows.last_detail_crawl_job_id, rows.detail_status, func.count())
                .where(
                    rows.last_detail_crawl_job_id == detail_crawl_job_id,
                    rows.source_site == source_site,
                )
                .group_by(rows.last_detail_crawl_job_id, rows.detail_status)
            )
            result = db.execute(staged.union_all(run))
        for job_id, status, total in result:
            counts[job_id][status] = total
        return counts

    def count_detail_statuses_for_detail_crawl_job(
        self,
        db: Session,
        *,
        detail_crawl_job_id,
        source_site: str | None = None,
    ) -> dict[str, int]:
        query = db.query(
            CrawlJobListing.detail_status,
            func.count(),
        ).filter(CrawlJobListing.last_detail_crawl_job_id == detail_crawl_job_id)

        normalized_source_site = str(source_site).strip().lower() if source_site else None
        if normalized_source_site:
            query = query.filter(CrawlJobListing.source_site == normalized_source_site)

        rows = query.group_by(CrawlJobListing.detail_status).all()
        return {str(status): int(count) for status, count in rows}

    @staticmethod
    def _apply_detail_transition(
        row: CrawlJobListing, *, status: str, detail_crawl_job_id, timestamp: datetime,
        error_message: str | None = None, detail_payload: dict[str, Any] | None = None,
        published_job_id=None,
    ) -> None:
        row.detail_status = status
        row.last_detail_crawl_job_id = detail_crawl_job_id
        row.detail_error_message = error_message
        if status == "running":
            row.detail_attempts = int(row.detail_attempts or 0) + 1
            row.detail_started_at = timestamp
            row.detail_completed_at = None
        else:
            row.detail_started_at = row.detail_started_at or timestamp
            row.detail_completed_at = timestamp
            if status == "completed":
                row.published_job_id = published_job_id
            if detail_payload is not None:
                row.detail_payload = dict(detail_payload)

    def reconcile_detail_candidates(
        self,
        db: Session,
        *,
        detail_crawl_job_id,
        rows: Iterable[CrawlJobListing],
        published_jobs: Mapping[str, Job],
        conflict_errors: Mapping[str, str],
    ) -> None:
        """Resolve mixed outcomes under one lock order, without a query per row."""
        members: dict[UUID, CrawlJobListing] = {
            typing_cast(Any, row.id): row for row in rows
        }
        if not members:
            return

        # A new page, another detail job, or cancellation could have updated
        # the selection during the published-job lookup. Verify the version
        # and ownership before altering any of the caller's loaded ORM rows.
        db.flush()
        fields = (
            CrawlJobListing.id, CrawlJobListing.crawl_job_id, CrawlJobListing.source_site,
            CrawlJobListing.source_job_id, CrawlJobListing.updated_at,
            CrawlJobListing.detail_status, CrawlJobListing.last_detail_crawl_job_id,
            CrawlJobListing.published_job_id, CrawlJobListing.detail_attempts,
        )
        for ids in batched(sorted(members, key=str), 500):
            locked = db.execute(
                select(*fields)
                .where(CrawlJobListing.id.in_(ids))
                .order_by(CrawlJobListing.id)
                .with_for_update()
            ).all()
            if len(locked) != len(ids) or any(
                tuple(version) != tuple(getattr(members[version.id], field.key) for field in fields)
                for version in locked
            ):
                raise StaleDataError("Detail candidate changed during reconciliation")

        timestamp = utc_now()
        # Keep large source payloads in PostgreSQL. All rows have already
        # been locked in a stable order, including any identity conflicts.
        if db.get_bind().dialect.name == "postgresql":
            published: dict[UUID, UUID] = {
                typing_cast(Any, row.id): typing_cast(
                    Any, published_jobs[str(row.source_job_id or "").strip()].id
                )
                for row in members.values()
                if str(row.source_job_id or "").strip() not in conflict_errors
            }
            self._reconcile_published_jobs(
                db, published=published, detail_crawl_job_id=detail_crawl_job_id, timestamp=timestamp,
            )
            for listing_id in published:
                db.expire(members.pop(listing_id), [
                    "detail_status", "last_detail_crawl_job_id", "detail_error_message",
                    "detail_started_at", "detail_completed_at", "detail_payload",
                    "published_job_id", "updated_at",
                ])
        for row in members.values():
            source_id = str(row.source_job_id or "").strip()
            if source_id in conflict_errors:
                self._apply_detail_transition(
                    row, status="identity_conflict", timestamp=timestamp,
                    detail_crawl_job_id=detail_crawl_job_id, error_message=conflict_errors[source_id],
                )
            else:
                job = published_jobs[source_id]
                self._apply_detail_transition(
                    row, status="completed", timestamp=timestamp,
                    detail_crawl_job_id=detail_crawl_job_id, published_job_id=job.id,
                    detail_payload=job.raw_data if isinstance(job.raw_data, dict) else {},
                )
        db.flush()

    @staticmethod
    def _reconcile_published_jobs(
        db: Session, *, published: Mapping[UUID, UUID], detail_crawl_job_id, timestamp: datetime,
    ) -> None:
        listings, jobs = CrawlJobListing.__table__, Job.__table__
        for ids in batched(published, 500):
            statement = (
                listings.update()
                .where(
                    listings.c.id.in_(ids),
                    jobs.c.source_site == listings.c.source_site,
                    jobs.c.source_job_id == func.btrim(listings.c.source_job_id),
                    jobs.c.is_deleted.is_(False),
                )
                .values(
                    detail_status="completed",
                    last_detail_crawl_job_id=detail_crawl_job_id,
                    detail_error_message=None,
                    detail_started_at=func.coalesce(listings.c.detail_started_at, timestamp),
                    detail_completed_at=timestamp,
                    updated_at=timestamp,
                    published_job_id=jobs.c.id,
                    detail_payload=case(
                        (func.json_typeof(jobs.c.raw_data) == "object", jobs.c.raw_data),
                        else_=cast(literal("{}"), JSON),
                    ),
                )
                .returning(listings.c.id, listings.c.published_job_id)
            )
            returned = {row[0]: row[1] for row in db.execute(statement).all()}
            if returned != {key: published[key] for key in ids}:
                raise StaleDataError("Published job changed during detail reconciliation")

    @staticmethod
    def require_detail_ownership(
        rows, detail_crawl_job_id, *, claiming: bool = False,
        locked_job: CrawlJob | Row[Any] | None = None,
        attempt_started_at: datetime | None = None,
    ) -> None:
        """Distinguish claiming a retry from a late result for the old owner."""
        for row in rows:
            if locked_job is not None and row.source_site != locked_job.source_site:
                raise ListingIdentityMismatch("Listing source differs from the current crawl job")
            owner = row.last_detail_crawl_job_id
            if owner is None or str(owner) == str(detail_crawl_job_id):
                continue
            # Dispatch claims all members before publishing the run. A later
            # owner supersedes the plan even if that owner's attempt failed.
            dispatched = locked_job is not None and locked_job.dispatch_plan_id is not None
            if not dispatched and row.detail_status in DEFAULT_DETAIL_RETRY_STATUSES:
                # Separate workers claim the row before fetching. Inline
                # workers can retry an earlier failure, but cannot overwrite
                # a different worker's update made during their request.
                if claiming or (
                    attempt_started_at is not None
                    and as_utc(row.updated_at) <= as_utc(attempt_started_at)
                ):
                    continue
            raise StaleDataError(f"Detail listing {row.id} belongs to another crawl job")

    def transition_detail_group(
        self,
        db: Session,
        *,
        listing_ids: Iterable[UUID],
        detail_crawl_job_id,
        status: str,
        locked_job: CrawlJob | None = None,
        error_message: str | None = None,
        detail_payload: dict[str, Any] | None = None,
        published_job_id=None,
        published_identity: tuple[str, str] | None = None,
        auto_commit: bool = False,
    ) -> tuple[CrawlJobListing, ...]:
        """Lock sibling rows in a stable order, then flush the whole outcome together."""
        if status not in self.DETAIL_OUTCOME_STATUSES | {"running", "completed"}:
            raise ValueError(f"Unsupported detail status {status!r}")
        ids = tuple(dict.fromkeys(listing_ids))
        if not ids:
            raise ValueError("At least one detail staging-row ID is required")
        db.flush()
        # Status changes never depend on a prior failure's raw response.
        locked = self.list_by_ids(
            db, listing_ids=ids, for_update=True, include_detail_payload=False,
        )
        by_id = {str(row.id): row for row in locked}
        if len(by_id) != len(ids):
            raise NoResultFound("One or more detail staging rows no longer exist")
        ordered = tuple(by_id[str(listing_id)] for listing_id in ids)
        self.require_detail_ownership(
            ordered, detail_crawl_job_id, claiming=status == "running", locked_job=locked_job,
        )
        if published_identity is not None:
            self.require_listing_identity(ordered, published_identity)
        timestamp = utc_now()
        for row in ordered:
            self._apply_detail_transition(
                row, status=status, timestamp=timestamp, detail_crawl_job_id=detail_crawl_job_id,
                error_message=error_message, detail_payload=detail_payload,
                published_job_id=published_job_id,
            )
        if auto_commit:
            db.commit()
            for row in ordered:
                db.refresh(row)
        else:
            db.flush()
        return ordered

    def mark_detail_running(
        self,
        db: Session,
        *,
        listing_id,
        detail_crawl_job_id,
        auto_commit: bool = True,
    ) -> CrawlJobListing:
        return self.transition_detail_group(
            db, listing_ids=(listing_id,), detail_crawl_job_id=detail_crawl_job_id,
            status="running", auto_commit=auto_commit,
        )[0]

    def mark_detail_completed(
        self,
        db: Session,
        *,
        listing_id,
        detail_crawl_job_id,
        detail_payload: dict[str, Any] | None = None,
        published_job_id=None,
        auto_commit: bool = True,
    ) -> CrawlJobListing:
        return self.transition_detail_group(
            db, listing_ids=(listing_id,), detail_crawl_job_id=detail_crawl_job_id,
            status="completed", auto_commit=auto_commit,
            detail_payload=detail_payload, published_job_id=published_job_id,
        )[0]

    def revert_detail_running_to_pending(
        self,
        db: Session,
        *,
        listing_id,
        detail_crawl_job_id=None,
        auto_commit: bool = True,
    ) -> CrawlJobListing | None:
        listing = (
            db.query(CrawlJobListing)
            .filter(CrawlJobListing.id == listing_id)
            .one_or_none()
        )
        if listing is None:
            return None
        if str(listing.detail_status or "").lower() != "running":
            return listing
        if (
            detail_crawl_job_id is not None
            and listing.last_detail_crawl_job_id is not None
            and str(listing.last_detail_crawl_job_id) != str(detail_crawl_job_id)
        ):
            return listing
        listing.detail_status = "pending"
        listing.detail_started_at = None
        listing.detail_completed_at = None
        listing.detail_error_message = None
        if auto_commit:
            db.commit()
            db.refresh(listing)
        else:
            db.flush()
        return listing

    def mark_detail_outcome(
        self,
        db: Session,
        *,
        listing_id,
        detail_crawl_job_id,
        status: str | None = None,
        error_message: str,
        detail_payload: dict[str, Any] | None = None,
        detail_status: str | None = None,
        auto_commit: bool = True,
    ) -> CrawlJobListing:
        if status is not None and detail_status is not None and status != detail_status:
            raise ValueError("Conflicting detail outcome status values")
        requested_status = status if status is not None else detail_status
        normalized_status = str(requested_status or "").strip().lower()
        if normalized_status not in self.DETAIL_OUTCOME_STATUSES:
            allowed = ", ".join(sorted(self.DETAIL_OUTCOME_STATUSES))
            raise ValueError(
                f"Unsupported detail outcome status {requested_status!r}; allowed: {allowed}"
            )

        return self.transition_detail_group(
            db, listing_ids=(listing_id,), detail_crawl_job_id=detail_crawl_job_id,
            status=normalized_status, auto_commit=auto_commit,
            error_message=error_message, detail_payload=detail_payload,
        )[0]

    def mark_detail_identity_conflict(
        self,
        db: Session,
        *,
        listing_id,
        detail_crawl_job_id,
        error_message: str,
        auto_commit: bool = True,
    ) -> CrawlJobListing:
        return self.transition_detail_group(
            db, listing_ids=(listing_id,), detail_crawl_job_id=detail_crawl_job_id,
            status="identity_conflict", auto_commit=auto_commit,
            error_message=error_message,
        )[0]

    @staticmethod
    def require_listing_identity(rows, identity: tuple[str, str]) -> None:
        source_site, source_job_id = identity
        expected = str(source_job_id or "").strip()
        if not expected or any(
            row.source_site != source_site or row.source_job_id.strip() != expected
            for row in rows
        ):
            raise ListingIdentityMismatch("Detail source or job ID differs from the staged listing")

    @staticmethod
    def detail_completion_fields(
        detail_crawl_job_id, started_at: datetime | None,
    ) -> dict[str, Any]:
        """An inline fetch has an explicit start. A dispatch claim alone is no attempt."""
        row = CrawlJobListing
        completed_at = utc_now()
        updates = {
            "detail_status": "completed",
            "detail_error_message": None,
            "detail_completed_at": completed_at,
            "detail_attempts": row.detail_attempts + 1,
            "detail_started_at": started_at or completed_at,
        }
        if started_at is None:
            # Separate detail workers can persist 'running' and the increment
            # before fetching. Finish these without counting them twice.
            recorded = and_(
                row.detail_status == "running",
                row.last_detail_crawl_job_id == detail_crawl_job_id,
                row.detail_attempts > 0,
            )
            updates["detail_attempts"] = case(
                (recorded, row.detail_attempts), else_=row.detail_attempts + 1,
            )
            updates["detail_started_at"] = case(
                (recorded, func.coalesce(row.detail_started_at, completed_at)), else_=completed_at,
            )
        return updates

    @classmethod
    def update_owned_detail_rows(
        cls, db: Session, *, listing_ids: Iterable[UUID], detail_crawl_job_id,
        updates: dict[str, Any], identity: tuple[str, str] | None = None,
        locked_job: CrawlJob | Row[Any] | None = None,
        attempt_started_at: datetime | None = None,
    ) -> None:
        """Update a frozen group after locking its owning crawl, without loading JSON."""
        for chunk in batched(sorted(set(listing_ids)), 500):
            locked = db.execute(
                select(
                    CrawlJobListing.id, CrawlJobListing.source_site, CrawlJobListing.source_job_id,
                    CrawlJobListing.detail_status, CrawlJobListing.last_detail_crawl_job_id,
                    CrawlJobListing.updated_at,
                )
                .where(CrawlJobListing.id.in_(chunk))
                .order_by(CrawlJobListing.id)
                .with_for_update()
            ).all()
            if len(locked) != len(chunk):
                raise StaleDataError("Detail listing disappeared before settlement")
            cls.require_detail_ownership(
                locked, detail_crawl_job_id, claiming=updates.get("detail_status") == "running",
                attempt_started_at=attempt_started_at, locked_job=locked_job,
            )
            if identity is not None:
                cls.require_listing_identity(locked, identity)
            db.query(CrawlJobListing).filter(CrawlJobListing.id.in_(chunk)).update(
                typing_cast(Any, updates), synchronize_session=False,
            )

    def mark_detail_failed(
        self,
        db: Session,
        *,
        listing_id,
        detail_crawl_job_id,
        error_message: str,
        auto_commit: bool = True,
    ) -> CrawlJobListing:
        return self.transition_detail_group(
            db, listing_ids=(listing_id,), detail_crawl_job_id=detail_crawl_job_id,
            status="failed", auto_commit=auto_commit,
            error_message=error_message,
        )[0]

    def mark_detail_manual_action_required(
        self,
        db: Session,
        *,
        listing_id,
        detail_crawl_job_id,
        error_message: str,
        auto_commit: bool = True,
    ) -> CrawlJobListing:
        return self.transition_detail_group(
            db, listing_ids=(listing_id,), detail_crawl_job_id=detail_crawl_job_id,
            status="manual_action_required", auto_commit=auto_commit,
            error_message=error_message,
        )[0]
