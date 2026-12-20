from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Any
from uuid import UUID

from app.utils.run_metrics import timed
from app.crawl_phases import DEFAULT_DETAIL_RETRY_STATUSES
from app.repositories.crawl_job_listing_repository import CrawlJobListingRepository
from app.repositories.crawl_job_repository import CrawlJobRepository
from app.repositories.job_repository import JobRepository
from app.services.crawl_runtime.progress_reporter import CrawlProgressReporter
from app.sources.offertoday.completeness import identity_fields
from app.sources.offertoday.detail_identity import (
    OfferTodayDetailIdentity,
    OfferTodayIdentityError,
    build_offertoday_identity_authority_index,
    resolve_offertoday_detail_identity,
)


class OfferTodayListingIdentityConflictError(RuntimeError):
    """Historical/current listing identity evidence conflicts during staging."""

    def __init__(self, evidence: tuple[dict[str, Any], ...]) -> None:
        self.evidence = tuple(dict(item) for item in evidence)
        self.source_job_ids = tuple(
            str(item["source_job_id"]) for item in self.evidence
        )
        super().__init__(
            "OfferToday listing identity conflict: " + ", ".join(self.source_job_ids)
        )


@dataclass
class _OfferTodayHistory:
    """Reduce each historical row as it is read, preserving conflicting routes."""

    current: set[str] = field(default_factory=set)
    historical: set[str] = field(default_factory=set)
    unavailable: set[str] = field(default_factory=set)
    conflicts: set[str] = field(default_factory=set)
    invalid: set[str] = field(default_factory=set)
    identities: dict[OfferTodayDetailIdentity, None] = field(default_factory=dict)
    last_fields: dict[str, dict[str, Any]] = field(default_factory=dict)

    def observe(self, key: str, payload: Any) -> None:
        fields = identity_fields(payload)
        if self.last_fields.get(key) == fields:
            return
        self.last_fields[key] = fields
        try:
            identity = resolve_offertoday_detail_identity(source_job_id=key, listing_payload=fields)
        except OfferTodayIdentityError:
            self.invalid.add(key)
        else:
            self.identities[identity] = None

    def add_listing(self, row, crawl_job_id) -> None:
        key = row.source_job_id.strip()
        if str(row.crawl_job_id) == str(crawl_job_id):
            self.current.add(key)
        else:
            self.historical.add(key)
        if row.detail_status == "identity_conflict":
            self.conflicts.add(key)
        elif row.detail_status == "terminal_unavailable":
            self.unavailable.add(key)
        self.observe(key, row.listing_payload)

    def validate(self, ordered_ids: list[str]) -> None:
        authority = build_offertoday_identity_authority_index(tuple(self.identities))
        reasons = dict.fromkeys(self.invalid, "unusable_historical_identity_evidence")
        reasons.update(authority.conflict_reason_by_job)
        reasons.update(dict.fromkeys(self.conflicts, "historical_identity_conflict"))
        if reasons:
            raise OfferTodayListingIdentityConflictError(tuple(
                {
                    "source_job_id": key,
                    "encrypted_job_ids": list(authority.explicit_ids_by_job.get(key, ())),
                    "reason": reasons[key],
                }
                for key in ordered_ids if key in reasons
            ))


@dataclass(frozen=True)
class ListingBatchPersistResult:
    rows_created: int
    created_source_job_ids: tuple[str, ...]
    preexisting_staged_source_job_ids: tuple[str, ...]
    published_source_job_ids: tuple[str, ...]
    job_ids_seen: int
    skipped_existing: int
    historical_source_job_ids: tuple[str, ...] = ()
    complete_existing_source_job_ids: tuple[str, ...] = ()
    terminal_unavailable_source_job_ids: tuple[str, ...] = ()
    new_source_job_ids: tuple[str, ...] = ()
    repair_source_job_ids: tuple[str, ...] = ()
    duplicate_source_job_ids: tuple[str, ...] = ()
    raw_job_ids_seen: int = 0

    @property
    def rows_staged(self) -> int:
        """Compatibility alias for callers that still use the staging-era name."""

        return self.rows_created


def ordered_distinct_values(
    values,
    *,
    max_length: int | None = None,
) -> list[str]:
    ordered: list[str] = []
    seen: set[str] = set()
    for value in values:
        normalized = str(value or "").strip()
        if max_length is not None:
            normalized = normalized[:max_length]
        if not normalized or normalized in seen:
            continue
        seen.add(normalized)
        ordered.append(normalized)
    return ordered


def ordered_distinct_source_job_ids(payloads: list[dict[str, Any]]) -> list[str]:
    return ordered_distinct_values(payload.get("source_job_id") for payload in payloads)


def distinct_source_job_ids(payloads: list[dict[str, Any]]) -> set[str]:
    return set(ordered_distinct_source_job_ids(payloads))


def optional_int(value: Any) -> int | None:
    if value is None or value == "":
        return None
    return int(value)


def optional_str(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def listing_observation_payload(
    *,
    source_job_id: str,
    classification: str,
    payload: dict[str, Any],
) -> dict[str, Any]:
    listing_payload = payload.get("listing_payload")
    identity = resolve_offertoday_detail_identity(
        source_job_id=source_job_id,
        listing_payload=(
            dict(listing_payload) if isinstance(listing_payload, Mapping) else {}
        ),
    )
    return {
        "source_job_id": source_job_id,
        "job_id": identity.job_id,
        "encrypted_job_id": identity.encrypted_job_id,
        "encrypted_job_id_source": identity.encrypted_job_id_source,
        "classification": classification,
        "search_family": optional_str(payload.get("search_family")),
        "category_id": optional_str(
            payload.get("category_id") or payload.get("source_classification_id")
        ),
        "category_name": optional_str(
            payload.get("category_name") or payload.get("source_classification_name")
        ),
        "keyword": optional_str(payload.get("keyword")),
        "page": optional_int(
            payload.get("page")
            if payload.get("page") is not None
            else payload.get("listing_page")
        ),
    }


class CrawlListingExecutor:
    """Handles listing-batch staging, deduplication, and OfferToday identity conflict guards."""

    def __init__(
        self,
        session_factory,
        *,
        crawl_job_repository: CrawlJobRepository,
        crawl_job_listing_repository: CrawlJobListingRepository,
        job_repository: JobRepository,
        progress_reporter: CrawlProgressReporter,
    ) -> None:
        self.session_factory = session_factory
        self.crawl_job_repository = crawl_job_repository
        self.crawl_job_listing_repository = crawl_job_listing_repository
        self.job_repository = job_repository
        self.progress_reporter = progress_reporter

    @timed("stage")
    def stage_listing_batch(
        self,
        *,
        crawl_job_id,
        source_site: str,
        payloads: list[dict[str, Any]],
        skip_existing: bool,
        page_event: Callable[[ListingBatchPersistResult], dict[str, Any]] | None = None,
    ) -> ListingBatchPersistResult:
        db = self.session_factory()
        try:
            normalized_source = str(source_site).strip().lower()
            batch_payloads = [dict(payload or {}) for payload in payloads]
            inputs_by_id: dict[str, list[dict[str, Any]]] = {}
            for payload in batch_payloads:
                key = str(payload.get("source_job_id") or "").strip()
                if key:
                    inputs_by_id.setdefault(key, []).append(payload)
            raw_job_ids_seen = sum(map(len, inputs_by_id.values()))
            ordered_job_ids = list(inputs_by_id)
            is_offertoday = normalized_source == "offertoday"
            self.crawl_job_listing_repository.acquire_staging_lock(
                db, crawl_job_id=crawl_job_id, source_site=normalized_source
            )

            trigger = self.crawl_job_repository.get_active_listing_trigger(
                db, crawl_job_id, source_site=normalized_source,
            )
            skip_historical_listings = str(trigger).strip().lower() == "manual"

            # OfferToday needs historical identity evidence. On the other
            # Sources only membership matters, so omit job text and raw JSON.
            existing_jobs_by_source_id = {}
            if is_offertoday and ordered_job_ids:
                existing_jobs_by_source_id = self.job_repository.offertoday_listing_evidence(
                    db, ordered_job_ids,
                )
                published_source_job_id_set = set(existing_jobs_by_source_id)
            elif ordered_job_ids:
                published_source_job_id_set = self.job_repository.published_source_ids(
                    db, source_site=normalized_source, source_job_ids=ordered_job_ids
                )
            else:
                published_source_job_id_set = set()
            published_source_job_ids = tuple(
                key for key in ordered_job_ids if key in published_source_job_id_set
            )
            historical_source_job_id_set = (
                self.crawl_job_listing_repository.list_existing_source_job_ids(
                    db,
                    source_site=normalized_source,
                    source_job_ids=ordered_job_ids,
                    exclude_crawl_job_id=crawl_job_id,
                )
                if skip_historical_listings and ordered_job_ids
                else set()
            )
            historical_source_job_ids = tuple(
                source_job_id
                for source_job_id in ordered_job_ids
                if source_job_id in historical_source_job_id_set
            )
            excluded_existing_source_job_id_set = (
                published_source_job_id_set | historical_source_job_id_set
            )

            current_staged_source_job_ids: tuple[str, ...] = ()
            classification_by_source_job_id: dict[str, str] = {}
            complete_existing_source_job_ids: tuple[str, ...] = ()
            terminal_unavailable_source_job_ids: tuple[str, ...] = ()
            new_source_job_ids: tuple[str, ...] = ()
            repair_source_job_ids: tuple[str, ...] = ()
            duplicate_source_job_ids: tuple[str, ...] = ()

            if is_offertoday and ordered_job_ids:
                history = _OfferTodayHistory()
                for key in ordered_job_ids:
                    for card in inputs_by_id[key]:
                        history.observe(key, card.get("listing_payload"))
                    if key in existing_jobs_by_source_id:
                        history.observe(key, existing_jobs_by_source_id[key].identity)
                for row in self.crawl_job_listing_repository.iter_listing_history(
                    db, source_site=normalized_source, source_job_ids=ordered_job_ids,
                ):
                    history.add_listing(row, crawl_job_id)
                history.validate(ordered_job_ids)
                current_staged_source_job_ids = tuple(key for key in ordered_job_ids if key in history.current)
                terminal_unavailable_source_job_ids = tuple(
                    key for key in ordered_job_ids if key in history.unavailable
                )
                terminal_unavailable_source_job_id_set = history.unavailable
                complete_existing_source_job_ids = tuple(
                    source_job_id
                    for source_job_id in ordered_job_ids
                    if source_job_id not in terminal_unavailable_source_job_id_set
                    and (
                        existing_job := existing_jobs_by_source_id.get(source_job_id)
                    )
                    is not None
                    and existing_job.complete
                )
                complete_existing_source_job_id_set = set(
                    complete_existing_source_job_ids
                )
                duplicate_source_job_ids = tuple(
                    source_job_id
                    for source_job_id in ordered_job_ids
                    if source_job_id not in terminal_unavailable_source_job_id_set
                    and source_job_id not in published_source_job_id_set
                    and source_job_id in history.current
                )
                duplicate_source_job_id_set = set(duplicate_source_job_ids)
                repair_source_job_ids = tuple(
                    source_job_id
                    for source_job_id in ordered_job_ids
                    if source_job_id not in terminal_unavailable_source_job_id_set
                    and source_job_id not in published_source_job_id_set
                    and source_job_id not in historical_source_job_id_set
                    and source_job_id not in duplicate_source_job_id_set
                    and source_job_id in history.historical
                )
                repair_source_job_id_set = set(repair_source_job_ids)
                new_source_job_ids = tuple(
                    source_job_id
                    for source_job_id in ordered_job_ids
                    if source_job_id not in terminal_unavailable_source_job_id_set
                    and source_job_id not in published_source_job_id_set
                    and source_job_id not in historical_source_job_id_set
                    and source_job_id not in duplicate_source_job_id_set
                    and source_job_id not in repair_source_job_id_set
                )
                for source_job_id in ordered_job_ids:
                    classification_by_source_job_id[source_job_id] = (
                        "terminal_unavailable"
                        if source_job_id in terminal_unavailable_source_job_id_set
                        else "complete_existing"
                        if source_job_id in complete_existing_source_job_id_set
                        else "published_existing"
                        if source_job_id in published_source_job_id_set
                        else "historical_existing"
                        if source_job_id in historical_source_job_id_set
                        else "duplicate"
                        if source_job_id in duplicate_source_job_id_set
                        else "repair"
                        if source_job_id in repair_source_job_id_set
                        else "new"
                    )

            skipped_existing = 0
            cards: list[dict[str, Any]] = []
            previous_max_rank = None

            # Keep the first observation for OfferToday after validating all
            # duplicates. Other Sources retain the latest content for a key.
            payloads_to_stage = (
                [inputs[0] for inputs in inputs_by_id.values()] if is_offertoday else batch_payloads
            )
            for payload in payloads_to_stage:
                source_job_id = str(payload.get("source_job_id") or "").strip()
                if not source_job_id:
                    continue
                detail_target_kind: str | None = None
                if source_job_id in excluded_existing_source_job_id_set:
                    skipped_existing += 1
                    continue
                if is_offertoday:
                    classification = classification_by_source_job_id[source_job_id]
                    if classification not in {"new", "repair"}:
                        continue
                    detail_target_kind = classification

                listing_rank = None if is_offertoday else optional_int(payload.get("listing_rank"))
                if not listing_rank:
                    # Entirely skipped pages and sources with explicit ranks
                    # need no lookup. Preserve the position within mixed pages.
                    if previous_max_rank is None:
                        previous_max_rank = self.crawl_job_listing_repository.get_max_listing_rank_for_crawl_job(
                            db, crawl_job_id=crawl_job_id, source_site=normalized_source,
                        )
                    listing_rank = previous_max_rank + len(cards) + 1
                listing_payload = dict(payload.get("listing_payload") or {})
                if detail_target_kind is not None:
                    listing_payload["detail_target_kind"] = detail_target_kind
                cards.append({
                    "source_job_id": source_job_id,
                    "source_url": str(payload.get("source_url") or "").strip(),
                    "source_classification_id": optional_str(payload.get("source_classification_id")),
                    "source_classification_name": optional_str(payload.get("source_classification_name")),
                    "listing_page": optional_int(payload.get("listing_page")),
                    "listing_rank": listing_rank,
                    "listing_payload": listing_payload,
                })

            staged = self.crawl_job_listing_repository.upsert_listing_page(
                db, crawl_job_id=crawl_job_id, source_site=normalized_source, cards=cards,
            )
            created_source_job_ids = [
                key for key in ordered_job_ids if key in staged.created_source_ids
            ]
            rows_created = len(created_source_job_ids)

            result = ListingBatchPersistResult(
                rows_created=rows_created,
                created_source_job_ids=tuple(created_source_job_ids),
                preexisting_staged_source_job_ids=current_staged_source_job_ids,
                published_source_job_ids=published_source_job_ids,
                historical_source_job_ids=historical_source_job_ids,
                job_ids_seen=len(ordered_job_ids),
                skipped_existing=skipped_existing,
                complete_existing_source_job_ids=complete_existing_source_job_ids,
                terminal_unavailable_source_job_ids=terminal_unavailable_source_job_ids,
                new_source_job_ids=new_source_job_ids,
                repair_source_job_ids=repair_source_job_ids,
                duplicate_source_job_ids=duplicate_source_job_ids,
                raw_job_ids_seen=raw_job_ids_seen,
            )
            progress = page_event(result) if page_event is not None else None
            self.progress_reporter.sync_listing_metrics(
                db,
                crawl_job_id=crawl_job_id,
                source_site=normalized_source,
                skipped_existing_delta=skipped_existing,
                raw_job_ids_delta=raw_job_ids_seen,
                page_progress=progress,
                staging_page=True,
            )
            if progress is not None:
                self.crawl_job_repository.append_event(
                    db, crawl_job_id=crawl_job_id, event_type="crawl.page_processed",
                    emitted_by=f"{normalized_source}-crawl", payload=progress, auto_commit=False,
                )
            if is_offertoday:
                self.crawl_job_repository.append_event(
                    db,
                    crawl_job_id=crawl_job_id,
                    event_type="crawl.listing_observed",
                    payload={
                        "source_site": normalized_source,
                        "source_job_ids": ordered_job_ids,
                        "observations": [
                            listing_observation_payload(
                                source_job_id=source_job_id,
                                classification=classification_by_source_job_id[
                                    source_job_id
                                ],
                                payload=input_payload,
                            )
                            for input_payload in batch_payloads
                            if (
                                source_job_id := str(
                                    input_payload.get("source_job_id") or ""
                                ).strip()
                            )
                        ],
                        "published_source_job_ids": list(published_source_job_ids),
                        "historical_source_job_ids": list(historical_source_job_ids),
                        "preexisting_staged_source_job_ids": list(
                            current_staged_source_job_ids
                        ),
                        "complete_existing_source_job_ids": list(
                            complete_existing_source_job_ids
                        ),
                        "terminal_unavailable_source_job_ids": list(
                            terminal_unavailable_source_job_ids
                        ),
                        "new_source_job_ids": list(new_source_job_ids),
                        "repair_source_job_ids": list(repair_source_job_ids),
                        "duplicate_source_job_ids": list(duplicate_source_job_ids),
                        "created_source_job_ids": created_source_job_ids,
                        "rows_created": rows_created,
                        "job_ids_seen": len(ordered_job_ids),
                        "raw_job_ids_seen": raw_job_ids_seen,
                        "skipped_existing": skipped_existing,
                    },
                    emitted_by="offertoday-crawl",
                    auto_commit=False,
                )
            db.commit()
            return result
        except Exception:
            db.rollback()
            raise
        finally:
            db.close()

    def defer_listing_identity_conflict(
        self,
        *,
        crawl_job_id,
        source_job_ids: list[str] | tuple[str, ...],
        encrypted_job_ids: list[str] | tuple[str, ...],
        reason: str,
    ) -> int:
        db = self.session_factory()
        try:
            normalized_source_job_ids = ordered_distinct_values(
                source_job_ids,
                max_length=255,
            )
            normalized_encrypted_job_ids = ordered_distinct_values(
                encrypted_job_ids,
                max_length=255,
            )
            normalized_reason = str(reason or "").strip()[:500] or "identity_conflict"
            self.crawl_job_listing_repository.acquire_staging_lock(
                db, crawl_job_id=crawl_job_id, source_site="offertoday"
            )
            self.crawl_job_repository.get_active_listing_trigger(
                db, crawl_job_id, source_site="offertoday",
            )
            affected_batches: set[UUID] = set()
            rows_deferred = self.crawl_job_listing_repository.defer_identity_conflicts(
                db,
                source_site="offertoday",
                source_job_ids=normalized_source_job_ids,
                statuses=DEFAULT_DETAIL_RETRY_STATUSES,
                error_message=normalized_reason,
                affected_batches=affected_batches,
                auto_commit=False,
            )
            self.progress_reporter.sync_listing_batches(
                db, source_site="offertoday", crawl_job_ids=affected_batches,
            )
            self.crawl_job_repository.append_event(
                db,
                crawl_job_id=crawl_job_id,
                event_type="crawl.listing_identity_conflict",
                payload={
                    "source_site": "offertoday",
                    "source_job_ids": normalized_source_job_ids,
                    "encrypted_job_ids": normalized_encrypted_job_ids,
                    "reason": normalized_reason,
                    "rows_deferred": rows_deferred,
                },
                emitted_by="offertoday-crawl",
                worker_update=True,
                auto_commit=False,
            )
            db.commit()
            return rows_deferred
        except Exception:
            db.rollback()
            raise
        finally:
            db.close()
