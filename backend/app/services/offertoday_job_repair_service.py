from __future__ import annotations

from collections.abc import Iterator, Mapping, Sequence
from copy import deepcopy
from dataclasses import dataclass
from datetime import UTC, datetime
from itertools import batched
import json
from types import MappingProxyType
from typing import Any
from uuid import UUID

from sqlalchemy import and_, exists, func, select
from sqlalchemy.orm import Query, Session, joinedload, undefer

from app.job_intelligence.source_attributes import (
    SourceJobAttributeEvidence,
    SourceJobAttributes,
)
from app.models.crawl_job_listing import CrawlJobListing
from app.models.job import Job
from app.repositories.company_repository import CompanyRepository
from app.repositories.crawl_job_listing_repository import CrawlJobListingRepository
from app.repositories.crawl_job_repository import CrawlJobRepository
from app.repositories.job_repository import JobRepository
from app.repositories.offertoday_identity_evidence import related_offertoday_identity_evidence
from app.search.meilisearch_service import schedule_post_commit_job_sync
from app.sources.contracts import (
    CanonicalScrapedJob,
    build_offertoday_canonical_job,
    build_offertoday_company_data,
    build_offertoday_job_data,
)
from app.sources.offertoday.detail_identity import (
    OfferTodayDetailFetchResult,
    OfferTodayDetailIdentity,
    OfferTodayIdentityAuthorityIndex,
    OfferTodayIdentityError,
    build_offertoday_identity_authority_index,
    resolve_offertoday_detail_identity,
    validate_offertoday_detail_identity,
)
from app.sources.offertoday.response_policy import OfferTodayResponseKind
from app.utils.sql_patterns import stripped_length


_AUTO_REPAIR_BLOCKING_DETAIL_STATUSES = (
    "running",
    "terminal_unavailable",
    "identity_conflict",
)


def _with_canonical_identity(
    payload: Mapping[str, Any],
    identity: OfferTodayDetailIdentity,
) -> dict[str, Any]:
    return {
        **deepcopy(dict(payload)),
        "job_id": identity.job_id,
        "encrypted_job_id": identity.encrypted_job_id,
        "encrypted_job_id_source": identity.encrypted_job_id_source,
    }


@dataclass(frozen=True, slots=True)
class OfferTodayRepairTarget:
    job_id: UUID
    source_job_id: str
    updated_at: datetime | None


@dataclass(frozen=True)
class OfferTodayRepairResult:
    action: str
    description_repaired: bool
    company_reassigned: bool
    listing_attached: bool


class OfferTodayJobRepairService:
    def __init__(
        self,
        db: Session | None,
        *,
        company_repository: CompanyRepository | None = None,
        job_repository: JobRepository | None = None,
        crawl_job_listing_repository: CrawlJobListingRepository | None = None,
        crawl_job_repository: CrawlJobRepository | None = None,
    ) -> None:
        self.db = db
        self.company_repository = company_repository or CompanyRepository()
        self.job_repository = job_repository or JobRepository()
        self.crawl_job_listing_repository = crawl_job_listing_repository
        if self.crawl_job_listing_repository is None and db is not None:
            self.crawl_job_listing_repository = CrawlJobListingRepository()
        self.crawl_job_repository = crawl_job_repository
        if self.crawl_job_repository is None and db is not None:
            self.crawl_job_repository = CrawlJobRepository()
        self._cached_identity_authority_index: (
            OfferTodayIdentityAuthorityIndex | None
        ) = None
        self._cached_identity_error_by_job: Mapping[str, OfferTodayIdentityError] = (
            MappingProxyType({})
        )

        self._latest: dict[str, CrawlJobListing | None] = {}
        self._completed: dict[str, CrawlJobListing | None] = {}
        self._identity_scope: list[str] | None = None

    def list_candidate_jobs(self, *, limit: int | None = None) -> list[Job]:
        if self.db is None:
            return []

        query = (
            self.db.query(Job)
            .options(joinedload(Job.company), undefer(Job.source_site), undefer(Job.source_job_id))
            .filter(Job.source_site == "offertoday", Job.is_deleted.is_(False))
            .order_by(Job.updated_at.desc(), Job.created_at.desc(), Job.id.desc())
        )
        if limit is not None:
            query = query.limit(limit)
        return query.all()

    def is_degraded_job(self, job: Job | Any) -> bool:
        if getattr(job, "source_site", None) != "offertoday":
            return False
        return not str(getattr(job, "description", "") or "").strip()

    def _require_db(self) -> Session:
        if self.db is None:
            raise ValueError("OfferTodayJobRepairService requires an active database session")
        return self.db

    def _repair_query(self) -> Query[Job]:
        return (
            self._require_db().query(Job)
            .options(joinedload(Job.company), undefer(Job.source_site), undefer(Job.source_job_id))
            .filter(Job.source_site == "offertoday", Job.is_deleted.is_(False))
            .filter(stripped_length(Job.description) == 0)
            .filter(
                ~exists().where(
                    and_(
                        CrawlJobListing.source_site == "offertoday",
                        CrawlJobListing.source_job_id == Job.source_job_id,
                        CrawlJobListing.detail_status.in_(
                            _AUTO_REPAIR_BLOCKING_DETAIL_STATUSES
                        ),
                    )
                )
            )
            .order_by(Job.updated_at.desc(), Job.created_at.desc(), Job.id.desc())
        )
    def iter_repair_candidates(self, *, limit: int | None = None) -> list[Job]:
        if self.db is None:
            return []
        return self._repair_query().limit(limit).all()

    def list_repair_targets(self, *, limit: int | None = None) -> list[OfferTodayRepairTarget]:
        rows = self._repair_query().with_entities(Job.id, Job.source_job_id, Job.updated_at)
        return [OfferTodayRepairTarget(*row) for row in rows.limit(limit)]

    def _load_latest(self, keys: Sequence[str], *, completed: bool) -> dict[str, CrawlJobListing | None]:
        db = self._require_db()
        row = CrawlJobListing
        ranking: list[Any] = [row.updated_at.desc(), row.created_at.desc(), row.id.desc()]
        if completed:
            ranking.insert(0, row.detail_completed_at.desc().nullslast())
        ranked = select(row.id, func.row_number().over(
            partition_by=row.source_job_id, order_by=ranking,
        ).label("rank")).where(row.source_site == "offertoday", row.source_job_id.in_(keys))
        if completed:
            ranked = ranked.where(row.detail_status == "completed", row.detail_payload.isnot(None))
        ranked_subquery = ranked.subquery()
        query = select(row).join(ranked_subquery, ranked_subquery.c.id == row.id).where(ranked_subquery.c.rank == 1)
        result = dict.fromkeys(keys)
        result.update((str(item.source_job_id), item) for item in db.scalars(query))
        return result

    def current_jobs(
        self, targets: Sequence[OfferTodayRepairTarget], *, lock: bool = False,
    ) -> Iterator[Job]:
        """Load bounded evidence, rechecking ownership after a browser wait."""
        if not targets:
            return
        db = self._require_db()
        if lock:
            # Share the identity writer's lock only during the final DB phase.
            assert self.crawl_job_listing_repository is not None
            self.crawl_job_listing_repository.acquire_staging_lock(
                db, source_site="offertoday", crawl_job_id=None,
            )
        self._identity_scope = [target.source_job_id for target in targets]
        self._cached_identity_authority_index = None
        try:
            for group in batched(targets, 100):
                ids = [target.job_id for target in group]
                keys = [target.source_job_id for target in group]
                query = self._repair_query().filter(Job.id.in_(ids)).order_by(None).order_by(Job.id)
                if lock:
                    query = query.with_for_update(of=Job, skip_locked=True)
                jobs: dict[UUID, Job] = {
                    UUID(str(job.id)): job for job in query if job.id is not None
                }
                blocked = set()
                if lock:
                    row = CrawlJobListing
                    # A detail worker may have claimed a listing after selection.
                    rows = db.execute(
                        select(row.source_job_id, row.detail_status, row.published_job_id)
                        .where(row.source_site == "offertoday", row.source_job_id.in_(keys))
                        .order_by(row.id).with_for_update(nowait=True)
                    )
                    owners = {t.source_job_id: t.job_id for t in group}
                    blocked = {
                        key for key, status, owner in rows
                        if status in _AUTO_REPAIR_BLOCKING_DETAIL_STATUSES
                        or owner is not None and owner != owners[key]
                    }
                self._latest = self._load_latest(keys, completed=False)
                self._completed = self._load_latest(keys, completed=True)
                for target in group:
                    job = jobs.get(target.job_id)
                    if (job is not None and job.source_job_id == target.source_job_id
                            and job.source_job_id not in blocked and job.updated_at == target.updated_at):
                        yield job
        finally:
            self._latest.clear()
            self._completed.clear()
            self._identity_scope = None
            self._cached_identity_authority_index = None

    def cached_snapshot(
        self, job: Job,
    ) -> tuple[CanonicalScrapedJob, CrawlJobListing | None]:
        if self.db is None:
            raise ValueError("repair_job requires an active database session")

        source_job_id = str(job.source_job_id or "")
        listing = self.get_latest_completed_listing(
            source_job_id
        ) or self.get_latest_listing(source_job_id)
        identity = self.resolve_detail_identity(job, listing)
        detail_payload = getattr(listing, "detail_payload", None)
        # Failure payloads are error evidence, never Job content.
        repair_payload: Mapping[str, Any] = {}
        if getattr(listing, "detail_status", None) == "completed" and isinstance(detail_payload, Mapping):
            validate_offertoday_detail_identity(identity, detail_payload)
            repair_payload = detail_payload
        canonical_detail = _with_canonical_identity(repair_payload, identity)
        canonical = self.build_canonical_job_snapshot(
            job,
            listing,
            detail_payload_override=canonical_detail,
            identity=identity,
        )
        return canonical, listing

    def repair_job(self, job: Job) -> OfferTodayRepairResult:
        canonical, listing = self.cached_snapshot(job)
        if canonical.source_attribute_evidence is None:
            # Older cached cards may still have valid routing evidence for a live request.
            return OfferTodayRepairResult("skipped", False, False, False)
        return self._persist_canonical_job(job, canonical, listing)

    def repair_job_with_parsed_detail(
        self,
        job: Job,
        parsed_detail: dict[str, Any],
    ) -> OfferTodayRepairResult:
        if self.db is None:
            raise ValueError(
                "repair_job_with_parsed_detail requires an active database session"
            )

        listing = self.get_latest_listing(str(job.source_job_id or ""))
        expected_identity = self.resolve_detail_identity(job, listing)
        validate_offertoday_detail_identity(expected_identity, parsed_detail)
        canonical_detail = _with_canonical_identity(parsed_detail, expected_identity)

        canonical = self.build_canonical_job_snapshot(
            job,
            listing,
            detail_payload_override=canonical_detail,
            identity=expected_identity,
        )
        repair_result = self._persist_canonical_job(job, canonical, listing)
        if listing is not None:
            listing.detail_payload = deepcopy(canonical_detail)
            listing.detail_status = "completed"
            listing.detail_error_message = None
            listing.detail_completed_at = datetime.now(UTC)
        return repair_result

    def repair_job_with_detail_result(
        self,
        job: Job,
        result: OfferTodayDetailFetchResult,
    ) -> OfferTodayRepairResult:
        if self.db is None:
            raise ValueError(
                "repair_job_with_detail_result requires an active database session"
            )

        listing = self.get_latest_listing(str(job.source_job_id or ""))
        expected_identity = self.resolve_detail_identity(job, listing)
        if result.identity != expected_identity:
            raise OfferTodayIdentityError(
                "OfferToday detail result ownership mismatch: "
                f"expected jobId={expected_identity.job_id!r}, "
                f"encryptJobId={expected_identity.encrypted_job_id!r}, "
                f"source={expected_identity.encrypted_job_id_source!r}; "
                f"result jobId={result.identity.job_id!r}, "
                f"encryptJobId={result.identity.encrypted_job_id!r}, "
                f"source={result.identity.encrypted_job_id_source!r}"
            )

        if result.classification.kind is OfferTodayResponseKind.SUCCESS:
            if result.canonical_detail is None:
                raise ValueError(
                    "Successful OfferToday detail result has no canonical_detail"
                )
            if result.parsed_detail is None:
                raise ValueError(
                    "Successful OfferToday detail result has no parsed_detail"
                )

            validate_offertoday_detail_identity(
                expected_identity,
                result.parsed_detail,
            )
            canonical_detail = deepcopy(result.canonical_detail)

            canonical = self.build_canonical_job_snapshot(
                job,
                listing,
                detail_payload_override=canonical_detail,
                identity=expected_identity,
            )
            repair_result = self._persist_canonical_job(job, canonical, listing)
            if listing is not None:
                listing.detail_payload = deepcopy(canonical_detail)
                listing.detail_status = "completed"
                listing.detail_error_message = None
                listing.detail_completed_at = datetime.now(UTC)
            return repair_result

        detail_status = {
            OfferTodayResponseKind.TERMINAL_UNAVAILABLE: "terminal_unavailable",
            OfferTodayResponseKind.ID_MISMATCH: "identity_conflict",
        }.get(result.classification.kind, "failed")
        affected_listings = (
            self.get_listings_for_canonical_id(str(job.source_job_id or ""))
            if detail_status in _AUTO_REPAIR_BLOCKING_DETAIL_STATUSES
            else ([listing] if listing is not None else [])
        )
        error_message = json.dumps(
            {
                "code": result.classification.code,
                "encrypted_job_id": result.identity.encrypted_job_id,
                "encrypted_job_id_source": (result.identity.encrypted_job_id_source),
                "job_id": result.identity.job_id,
                "kind": result.classification.kind.value,
                "message": result.classification.message,
                "retryable": result.classification.retryable,
                "stop_batch": result.classification.stop_batch,
            },
            sort_keys=True,
        )
        completed_at = datetime.now(UTC)
        for affected_listing in affected_listings:
            affected_listing.detail_payload = deepcopy(result.raw_response)
            affected_listing.detail_status = detail_status
            affected_listing.detail_error_message = error_message
            affected_listing.detail_completed_at = completed_at

        return OfferTodayRepairResult(
            action=result.classification.kind.value,
            description_repaired=False,
            company_reassigned=False,
            listing_attached=False,
        )

    def _persist_canonical_job(
        self,
        job: Job,
        canonical: CanonicalScrapedJob,
        listing: CrawlJobListing | Any | None,
    ) -> OfferTodayRepairResult:
        db = self._require_db()
        company_data = build_offertoday_company_data(canonical)
        company, _company_action = self.company_repository.upsert_company(
            db,
            company_data,
            auto_commit=False,
        )

        before_description = str(job.description or "").strip()
        before_company_id = job.company_id
        job_data = build_offertoday_job_data(canonical, company.id)
        job_data["raw_data"] = {**job_data["raw_data"], "canonical_job_url": canonical.source_url}
        if not job_data.get("description") and before_description:
            job_data["description"] = before_description
        if not job_data.get("posted_date") and job.posted_date:
            job_data["posted_date"] = job.posted_date

        repaired_job, action = self.job_repository.upsert_source_job(
            db,
            job_data,
            skip_existing=False,
            auto_commit=False,
        )
        assert isinstance(repaired_job.id, UUID)
        if canonical.source_attribute_evidence is None:
            raise ValueError(
                "OfferToday canonical repair has no Source Job Attribute evidence"
            )
        SourceJobAttributes(db).project(
            repaired_job.id,
            SourceJobAttributeEvidence.from_payload(
                canonical.source_attribute_evidence
            ),
            load_view=False,
        )

        listing_attached = False
        if listing is not None and listing.published_job_id != repaired_job.id:
            listing.published_job_id = repaired_job.id
            listing_attached = True

        schedule_post_commit_job_sync(db, repaired_job.id)

        return OfferTodayRepairResult(
            action=action,
            description_repaired=not before_description
            and bool(str(repaired_job.description or "").strip()),
            company_reassigned=before_company_id != repaired_job.company_id,
            listing_attached=listing_attached,
        )

    def get_latest_listing(self, source_job_id: str) -> CrawlJobListing | None:
        if self.db is None:
            return None

        key = str(source_job_id or "").strip()
        if key in self._latest:
            return self._latest[key]

        return (
            self.db.query(CrawlJobListing)
            .filter(
                CrawlJobListing.source_site == "offertoday",
                CrawlJobListing.source_job_id == str(source_job_id or "").strip(),
            )
            .order_by(
                CrawlJobListing.updated_at.desc(),
                CrawlJobListing.created_at.desc(),
                CrawlJobListing.id.desc(),
            )
            .first()
        )

    def get_listings_for_canonical_id(
        self, source_job_id: str
    ) -> list[CrawlJobListing]:
        if self.db is None:
            return []

        return (
            self.db.query(CrawlJobListing)
            .filter(
                CrawlJobListing.source_site == "offertoday",
                CrawlJobListing.source_job_id == str(source_job_id or "").strip(),
            )
            .order_by(
                CrawlJobListing.created_at.asc(),
                CrawlJobListing.id.asc(),
            )
            .all()
        )

    def get_latest_completed_listing(
        self, source_job_id: str
    ) -> CrawlJobListing | None:
        if self.db is None:
            return None

        key = str(source_job_id or "").strip()
        if key in self._completed:
            return self._completed[key]

        return (
            self.db.query(CrawlJobListing)
            .filter(
                CrawlJobListing.source_site == "offertoday",
                CrawlJobListing.source_job_id == str(source_job_id or "").strip(),
                CrawlJobListing.detail_status == "completed",
                CrawlJobListing.detail_payload.isnot(None),
            )
            .order_by(
                CrawlJobListing.detail_completed_at.desc().nullslast(),
                CrawlJobListing.updated_at.desc(),
                CrawlJobListing.created_at.desc(),
                CrawlJobListing.id.desc(),
            )
            .first()
        )

    def _identity_authority_index(self) -> OfferTodayIdentityAuthorityIndex:
        if self._cached_identity_authority_index is not None:
            return self._cached_identity_authority_index
        if self.db is None:
            raise ValueError(
                "identity authority audit requires an active database session"
            )
        if (
            self.crawl_job_listing_repository is None
            or self.crawl_job_repository is None
        ):
            raise RuntimeError("identity authority repositories are unavailable")

        identities: list[OfferTodayDetailIdentity] = []
        identity_error_by_job: dict[str, OfferTodayIdentityError] = {}

        def add_evidence(
            source_job_id: Any,
            payload: Mapping[str, Any],
        ) -> None:
            canonical_source_job_id = str(source_job_id or "").strip()
            try:
                identities.append(
                    resolve_offertoday_detail_identity(
                        source_job_id=canonical_source_job_id,
                        listing_payload=payload,
                    )
                )
            except OfferTodayIdentityError as exc:
                if canonical_source_job_id:
                    identity_error_by_job.setdefault(canonical_source_job_id, exc)

        if self._identity_scope is not None and self.db.get_bind().dialect.name == "postgresql":
            history, observations = related_offertoday_identity_evidence(self.db, self._identity_scope)
        else:
            history = self.crawl_job_listing_repository.list_offertoday_identity_history(self.db)
            observations = self.crawl_job_repository.list_offertoday_listing_identity_observations(self.db)
        for row in history:
            listing_payload = getattr(row, "listing_payload", None)
            add_evidence(
                getattr(row, "source_job_id", None),
                dict(listing_payload) if isinstance(listing_payload, Mapping) else {},
            )
        for observation in observations:
            if not isinstance(observation, Mapping):
                continue
            add_evidence(
                observation.get("source_job_id"),
                observation,
            )

        self._cached_identity_error_by_job = MappingProxyType(
            dict(identity_error_by_job)
        )
        self._cached_identity_authority_index = (
            build_offertoday_identity_authority_index(tuple(identities))
        )
        return self._cached_identity_authority_index

    def resolve_detail_identity(
        self,
        job: Job | Any,
        listing: CrawlJobListing | Any | None = None,
    ) -> OfferTodayDetailIdentity:
        listing_payload = getattr(listing, "listing_payload", None)
        listing_identity = resolve_offertoday_detail_identity(
            source_job_id=getattr(job, "source_job_id", None),
            listing_payload=(
                dict(listing_payload) if isinstance(listing_payload, Mapping) else {}
            ),
        )
        if self.db is None:
            return listing_identity

        index = self._identity_authority_index()
        identity_error = self._cached_identity_error_by_job.get(listing_identity.job_id)
        if identity_error is not None:
            raise identity_error
        conflict_reason = index.conflict_reason_by_job.get(listing_identity.job_id)
        if conflict_reason is not None:
            raise OfferTodayIdentityError(
                f"OfferToday repair identity conflict: {conflict_reason}",
                classification=conflict_reason,
            )
        return index.authoritative_identity_by_job.get(
            listing_identity.job_id,
            listing_identity,
        )

    def resolve_detail_identifiers(
        self,
        job: Job | Any,
        listing: CrawlJobListing | Any | None = None,
    ) -> tuple[str, str]:
        identity = self.resolve_detail_identity(job, listing)
        return identity.job_id, identity.encrypted_job_id

    def build_canonical_job_snapshot(
        self,
        job: Job | Any,
        listing: CrawlJobListing | Any | None = None,
        *,
        detail_payload_override: dict[str, Any] | None = None,
        identity: OfferTodayDetailIdentity | None = None,
    ) -> CanonicalScrapedJob:
        # Canonical raw_data is already a normalized snapshot with a nested
        # upstream payload. Flatten only the snapshot layer on repeat repairs.
        existing = dict(getattr(job, "raw_data", None) or {})
        posted_date = getattr(job, "posted_date", None)
        payload = {
            **existing,
            "source_site": "offertoday",
            "job_id": getattr(job, "source_job_id", None),
            "title": getattr(job, "title", "") or "",
            "description_html": str(getattr(job, "description", "") or "").strip() or existing.get("description_html"),
            "location": getattr(job, "location", "") or "",
            "salary_range": getattr(job, "salary_range", "") or "",
            "employment_type": getattr(job, "employment_type", "") or "",
            "posted_at": (
                posted_date.isoformat()
                if posted_date is not None
                else ""
            ),
            "company_name": getattr(getattr(job, "company", None), "name", None),

        }

        listing_payload = getattr(listing, "listing_payload", None)
        if isinstance(listing_payload, dict):
            payload.update(dict(listing_payload))

        detail_payload = detail_payload_override
        if detail_payload is None:
            detail_payload = getattr(listing, "detail_payload", None)
        if isinstance(detail_payload, dict):
            payload.update(dict(detail_payload))

        return build_offertoday_canonical_job(payload, identity=identity)
