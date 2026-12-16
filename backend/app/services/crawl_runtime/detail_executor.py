from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from app.crawl_control.detail_runtime import (
    DetailRuntimePlan,
    DetailRuntimeTarget,
    detail_row_eligibility_fingerprint,
    detail_row_runtime_identity_fingerprint,
)
from app.crawl_control.errors import DispatchPlanStaleError
from app.repositories.crawl_job_listing_repository import CrawlJobListingRepository
from app.repositories.crawl_job_repository import CrawlJobRepository
from app.repositories.job_repository import JobRepository
from app.services.crawl_runtime.listing_executor import ordered_distinct_values
from app.services.crawl_runtime.progress_reporter import (
    CrawlProgressReporter,
    count_live_future_eligible,
    count_runtime_plan_remaining,
)
from app.sources.offertoday.detail_identity import (
    OfferTodayDetailIdentity,
    OfferTodayIdentityError,
    build_offertoday_identity_authority_index,
    resolve_offertoday_detail_identity,
)
from app.sources.offertoday.search_space import (
    resolve_offertoday_detail_category_ids,
)


@dataclass(frozen=True)
class DetailTargetLoadResult:
    target_rows: int
    selected_rows: int
    skipped_existing_rows: int
    distinct_selected_ids: int
    reconciled_rows: int
    duplicate_rows: int
    fetch_cohort_source_job_ids: tuple[str, ...]
    fetch_cohort_hash: str
    reconciled_source_job_ids: tuple[str, ...]
    identity_conflict_ids: tuple[str, ...]
    identity_conflict_evidence: tuple[dict[str, Any], ...]
    reconciliation_records: tuple[dict[str, Any], ...]
    targets: list[dict[str, Any]]
    new_detail_targets: int = 0
    repair_detail_targets: int = 0
    eligible_distinct_target_rows: int = 0
    detail_scope: str | None = None
    eligible_pending_rows: int = 0
    eligible_failed_rows: int = 0
    eligible_manual_action_rows: int = 0
    snapshot_target_count: int = 0
    snapshot_remaining_target_count: int = 0
    live_future_eligible_target_count: int = 0
    snapshot_cutoff_at: str | None = None


def canonical_id_hash(source_job_ids: tuple[str, ...]) -> str:
    canonical_json = json.dumps(
        source_job_ids,
        ensure_ascii=False,
        separators=(",", ":"),
    )
    return hashlib.sha256(canonical_json.encode("utf-8")).hexdigest()


def group_detail_rows(selected_rows: list[Any]) -> dict[str, list[Any]]:
    groups: dict[str, list[Any]] = {}
    for row in selected_rows:
        source_job_id = str(getattr(row, "source_job_id", "") or "").strip()
        if source_job_id:
            groups.setdefault(source_job_id, []).append(row)
    return groups


def audit_offertoday_detail_identities(
    *,
    identity_history: list[Any],
    identity_observations: list[dict[str, Any]],
    selected_rows: list[Any],
    groups: dict[str, list[Any]],
) -> tuple[
    dict[Any, OfferTodayDetailIdentity],
    dict[str, OfferTodayDetailIdentity],
    dict[str, set[str]],
    dict[str, set[str]],
    dict[str, str],
    tuple[dict[str, str], ...],
]:
    selected_row_ids = {row.id for row in selected_rows}
    resolved_identity_by_row_id: dict[Any, OfferTodayDetailIdentity] = {}
    all_identities: list[OfferTodayDetailIdentity] = []
    unusable_job_ids: set[str] = set()

    def add_identity(identity: OfferTodayDetailIdentity) -> None:
        all_identities.append(identity)

    for history_row in identity_history:
        source_job_id = str(getattr(history_row, "source_job_id", "") or "").strip()
        history_payload = getattr(history_row, "listing_payload", None)
        try:
            identity = resolve_offertoday_detail_identity(
                source_job_id=source_job_id,
                listing_payload=(
                    dict(history_payload)
                    if isinstance(history_payload, Mapping)
                    else {}
                ),
            )
        except OfferTodayIdentityError:
            if source_job_id:
                unusable_job_ids.add(source_job_id)
            continue
        add_identity(identity)
        if history_row.id in selected_row_ids:
            resolved_identity_by_row_id[history_row.id] = identity

    for observation in identity_observations:
        source_job_id = str(observation.get("source_job_id") or "").strip()
        try:
            identity = resolve_offertoday_detail_identity(
                source_job_id=source_job_id,
                listing_payload=observation,
            )
        except OfferTodayIdentityError:
            if source_job_id:
                unusable_job_ids.add(source_job_id)
            continue
        add_identity(identity)

    authority_index = build_offertoday_identity_authority_index(tuple(all_identities))
    authoritative_identity_by_job = dict(authority_index.authoritative_identity_by_job)
    explicit_ids_by_job = {
        job_id: set(route_ids)
        for job_id, route_ids in authority_index.explicit_ids_by_job.items()
    }
    route_to_job_ids = {
        route_id: set(job_ids)
        for route_id, job_ids in authority_index.route_to_job_ids.items()
    }

    conflict_reason_by_job: dict[str, str] = {}
    for source_job_id, rows in groups.items():
        selected_identities = [resolved_identity_by_row_id.get(row.id) for row in rows]
        if source_job_id in authority_index.conflict_reason_by_job:
            conflict_reason_by_job[source_job_id] = (
                authority_index.conflict_reason_by_job[source_job_id]
            )
            continue
        if (
            source_job_id in unusable_job_ids
            or any(identity is None for identity in selected_identities)
            or source_job_id not in authoritative_identity_by_job
        ):
            conflict_reason_by_job[source_job_id] = "unusable_identity_evidence"
            continue
        authority = authoritative_identity_by_job[source_job_id]
        if len(route_to_job_ids.get(authority.encrypted_job_id, set())) > 1:
            conflict_reason_by_job[source_job_id] = "reverse_collision"

    provenance_upgrades = tuple(
        {
            "source_job_id": source_job_id,
            "encrypted_job_id": authoritative_identity_by_job[
                source_job_id
            ].encrypted_job_id,
            "from_source": "jobId_fallback",
            "to_source": "encryptJobId",
        }
        for source_job_id in groups
        if source_job_id not in conflict_reason_by_job
        and source_job_id in authority_index.fallback_job_ids
        and authoritative_identity_by_job[source_job_id].encrypted_job_id_source
        == "encryptJobId"
    )

    return (
        resolved_identity_by_row_id,
        authoritative_identity_by_job,
        explicit_ids_by_job,
        route_to_job_ids,
        conflict_reason_by_job,
        provenance_upgrades,
    )


def build_identity_conflict_evidence(
    *,
    conflict_reason_by_job: dict[str, str],
    explicit_ids_by_job: dict[str, set[str]],
    authoritative_identity_by_job: dict[str, OfferTodayDetailIdentity],
    route_to_job_ids: dict[str, set[str]],
) -> list[dict[str, Any]]:
    evidence_records: list[dict[str, Any]] = []
    for source_job_id in sorted(conflict_reason_by_job):
        authority = authoritative_identity_by_job.get(source_job_id)
        reverse_peer_job_ids = (
            sorted(
                route_to_job_ids.get(authority.encrypted_job_id, set())
                - {source_job_id}
            )
            if authority is not None
            else []
        )
        evidence_records.append(
            {
                "source_job_id": source_job_id,
                "encrypted_job_ids": sorted(
                    explicit_ids_by_job.get(source_job_id, set())
                ),
                "reverse_peer_job_ids": reverse_peer_job_ids,
                "reason": conflict_reason_by_job[source_job_id],
            }
        )
    return evidence_records


def normalize_transition_listing_ids(
    *,
    listing_id=None,
    listing_ids=None,
) -> tuple[Any, ...]:
    if listing_id is not None and listing_ids is not None:
        raise ValueError("Supply listing_id or listing_ids, not both")
    values = (listing_id,) if listing_ids is None else tuple(listing_ids)
    normalized = tuple(dict.fromkeys(value for value in values if value is not None))
    if not normalized:
        raise ValueError("At least one detail staging-row ID is required")
    return normalized


def validated_runtime_target_subset(
    detail_runtime_plan: DetailRuntimePlan,
    runtime_targets: tuple[DetailRuntimeTarget, ...],
) -> tuple[DetailRuntimeTarget, ...]:
    expected = {
        target.selection_order: target for target in detail_runtime_plan.targets
    }
    validated: list[DetailRuntimeTarget] = []
    seen_orders: set[int] = set()
    for target in runtime_targets:
        if (
            target.selection_order in seen_orders
            or expected.get(target.selection_order) != target
        ):
            raise DispatchPlanStaleError(
                "Recovery Segment is not a subset of frozen membership",
                plan_id=detail_runtime_plan.dispatch_plan_id,
                reason="detail_recovery_segment_expanded",
            )
        seen_orders.add(target.selection_order)
        validated.append(target)
    if tuple(target.selection_order for target in validated) != tuple(
        sorted(seen_orders)
    ):
        raise DispatchPlanStaleError(
            "Recovery Segment changed frozen target order",
            plan_id=detail_runtime_plan.dispatch_plan_id,
            reason="detail_recovery_segment_reordered",
        )
    return tuple(validated)


class CrawlDetailExecutor:
    """Loads frozen/backlog detail cohorts and executes detail staging-row state transitions."""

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

    def load_detail_targets(
        self,
        *,
        source_site: str,
        request_payload: dict[str, Any],
        detail_crawl_job_id,
        detail_runtime_plan: DetailRuntimePlan | None = None,
        runtime_targets: tuple[DetailRuntimeTarget, ...] | None = None,
    ) -> DetailTargetLoadResult:
        db = self.session_factory()
        try:
            normalized_source = str(source_site).strip().lower()
            payload = (
                {}
                if detail_runtime_plan is not None
                else dict(request_payload or {})
            )
            if detail_runtime_plan is not None:
                if (
                    detail_runtime_plan.source_site != normalized_source
                    or str(detail_runtime_plan.crawl_job_id) != str(detail_crawl_job_id)
                ):
                    raise DispatchPlanStaleError(
                        "Detail runtime authority does not match this worker",
                        plan_id=detail_runtime_plan.dispatch_plan_id,
                        reason="detail_runtime_authority_mismatch",
                    )
                selected_runtime_targets = (
                    detail_runtime_plan.targets
                    if runtime_targets is None
                    else validated_runtime_target_subset(
                        detail_runtime_plan,
                        runtime_targets,
                    )
                )
                selected_rows = self.load_runtime_plan_rows(
                    db,
                    detail_runtime_plan=detail_runtime_plan,
                    runtime_targets=selected_runtime_targets,
                    detail_crawl_job_id=detail_crawl_job_id,
                )
                source_job_ids_present = False
                source_job_ids = None
                source_listing_crawl_job_id = (
                    detail_runtime_plan.source_listing_crawl_job_id
                )
                detail_scope = detail_runtime_plan.backlog_scope_kind
                detail_limit = None
                category_ids = detail_runtime_plan.classification_ids
            else:
                selected_rows = None
                source_job_ids_present = "source_job_ids" in payload
                source_job_ids = (
                    ordered_distinct_values(payload.get("source_job_ids") or [])
                    if source_job_ids_present
                    else None
                )
                source_listing_crawl_job_id = (
                    None
                    if source_job_ids_present
                    else payload.get("source_listing_crawl_job_id")
                )
                detail_scope = str(payload.get("detail_scope") or "").strip().lower()
                if normalized_source == "offertoday":
                    if detail_scope not in {"global", "listing_batch"}:
                        detail_scope = (
                            "listing_batch"
                            if source_listing_crawl_job_id is not None
                            else "global"
                        )
                    if (
                        detail_scope == "global"
                        and source_listing_crawl_job_id is not None
                    ):
                        raise ValueError(
                            "OfferToday global detail scope cannot carry a "
                            "listing batch ID"
                        )
                    if (
                        detail_scope == "listing_batch"
                        and source_listing_crawl_job_id is None
                    ):
                        raise ValueError(
                            "OfferToday listing_batch detail scope requires a "
                            "listing batch ID"
                        )
                detail_limit = (
                    None
                    if "detail_limit" in payload
                    and payload.get("detail_limit") is None
                    else max(int(payload.get("detail_limit") or 100), 1)
                )
                category_ids = (
                    resolve_offertoday_detail_category_ids(
                        payload.get("category_ids") or [],
                        source_listing_crawl_job_id=source_listing_crawl_job_id,
                        detail_scope=detail_scope,
                    )
                    if normalized_source == "offertoday"
                    else payload.get("category_ids") or []
                )
            if detail_runtime_plan is None:
                candidate_statuses = (
                    None
                    if payload.get("is_resume")
                    else payload.get("detail_statuses")
                )
                selected_rows = (
                    self.crawl_job_listing_repository.list_detail_candidates(
                        db,
                        source_site=normalized_source,
                        source_listing_crawl_job_id=source_listing_crawl_job_id,
                        detail_scope=detail_scope or None,
                        category_ids=category_ids,
                        statuses=candidate_statuses,
                        source_job_ids=source_job_ids,
                        detail_crawl_job_id=(
                            detail_crawl_job_id if payload.get("is_resume") else None
                        ),
                        limit=None,
                    )
                    if source_job_ids is None or source_job_ids
                    else []
                )
            assert selected_rows is not None
            groups = group_detail_rows(selected_rows)

            authoritative_identity_by_job: dict[str, OfferTodayDetailIdentity] = {}
            explicit_ids_by_job: dict[str, set[str]] = {}
            route_to_job_ids: dict[str, set[str]] = {}
            conflict_reason_by_job: dict[str, str] = {}
            provenance_upgrades: tuple[dict[str, str], ...] = ()
            if normalized_source == "offertoday" and selected_rows:
                (
                    _resolved_identity_by_row_id,
                    authoritative_identity_by_job,
                    explicit_ids_by_job,
                    route_to_job_ids,
                    conflict_reason_by_job,
                    provenance_upgrades,
                ) = audit_offertoday_detail_identities(
                    identity_history=self.crawl_job_listing_repository.list_offertoday_identity_history(
                        db
                    ),
                    identity_observations=self.crawl_job_repository.list_offertoday_listing_identity_observations(
                        db
                    ),
                    selected_rows=selected_rows,
                    groups=groups,
                )

            identity_conflict_ids = set(conflict_reason_by_job)
            conflict_evidence: list[dict[str, Any]] = []
            if identity_conflict_ids:
                conflict_evidence = build_identity_conflict_evidence(
                    conflict_reason_by_job=conflict_reason_by_job,
                    explicit_ids_by_job=explicit_ids_by_job,
                    authoritative_identity_by_job=authoritative_identity_by_job,
                    route_to_job_ids=route_to_job_ids,
                )
                evidence_by_source_job_id = {
                    evidence["source_job_id"]: evidence
                    for evidence in conflict_evidence
                }
                for source_job_id in sorted(identity_conflict_ids):
                    evidence = evidence_by_source_job_id[source_job_id]
                    for row in groups[source_job_id]:
                        self.crawl_job_listing_repository.mark_detail_identity_conflict(
                            db,
                            listing_id=row.id,
                            detail_crawl_job_id=detail_crawl_job_id,
                            error_message=(
                                "OfferToday jobId/encryptJobId mapping conflict: "
                                f"{evidence['reason']}"
                            ),
                            auto_commit=False,
                        )

                self.crawl_job_repository.append_event(
                    db,
                    crawl_job_id=detail_crawl_job_id,
                    event_type="crawl.detail_identity_conflict",
                    payload={"conflicts": conflict_evidence},
                    emitted_by="crawl-runtime",
                    auto_commit=False,
                )

            eligible_groups = {
                source_job_id: rows
                for source_job_id, rows in groups.items()
                if source_job_id not in identity_conflict_ids
            }

            if provenance_upgrades:
                self.crawl_job_repository.append_event(
                    db,
                    crawl_job_id=detail_crawl_job_id,
                    event_type="crawl.detail_identity_provenance_upgraded",
                    payload={
                        "upgrades": [dict(item) for item in provenance_upgrades]
                    },
                    emitted_by="crawl-runtime",
                    auto_commit=False,
                )

            existing_jobs_by_source_id = (
                self.job_repository.list_existing_jobs_by_source_ids(
                    db,
                    source_site=normalized_source,
                    source_job_ids=list(eligible_groups),
                    raise_on_error=True,
                )
                if eligible_groups
                else {}
            )
            targets: list[dict[str, Any]] = []
            reconciled_rows = 0
            reconciled_source_job_ids: list[str] = []
            reconciliation_records: list[dict[str, Any]] = []

            for source_job_id, rows in eligible_groups.items():
                existing_job = existing_jobs_by_source_id.get(source_job_id)
                if existing_job is not None:
                    for row in rows:
                        before_status = str(getattr(row, "detail_status", "") or "")
                        self.crawl_job_listing_repository.mark_detail_completed(
                            db,
                            listing_id=row.id,
                            detail_crawl_job_id=detail_crawl_job_id,
                            detail_payload=dict(
                                getattr(existing_job, "raw_data", None) or {}
                            ),
                            published_job_id=getattr(existing_job, "id", None),
                            auto_commit=False,
                        )
                        reconciled_rows += 1
                        reconciliation_records.append(
                            {
                                "listing_id": str(row.id),
                                "source_job_id": source_job_id,
                                "before_status": before_status,
                                "after_status": "completed",
                                "published_job_id": str(existing_job.id),
                            }
                        )
                    reconciled_source_job_ids.append(source_job_id)
                    continue

                authoritative = rows[0]
                authoritative_listing_payload = dict(
                    getattr(authoritative, "listing_payload", None) or {}
                )
                detail_target_kind = str(
                    authoritative_listing_payload.get("detail_target_kind") or ""
                ).strip()
                if detail_target_kind not in {"new", "repair"}:
                    detail_target_kind = "new"
                targets.append(
                    {
                        "listing_id": authoritative.id,
                        "duplicate_listing_ids": tuple(row.id for row in rows[1:]),
                        "listing_ids": tuple(row.id for row in rows),
                        "crawl_job_id": authoritative.crawl_job_id,
                        "source_site": authoritative.source_site,
                        "source_job_id": source_job_id,
                        "source_url": authoritative.source_url,
                        "source_classification_id": authoritative.source_classification_id,
                        "source_classification_name": authoritative.source_classification_name,
                        "listing_payload": authoritative_listing_payload,
                        "detail_payload": dict(
                            getattr(authoritative, "detail_payload", None) or {}
                        ),
                        "identity": (
                            authoritative_identity_by_job[source_job_id]
                            if normalized_source == "offertoday"
                            else None
                        ),
                        "detail_target_kind": detail_target_kind,
                        "detail_status": str(
                            getattr(authoritative, "detail_status", "") or ""
                        ),
                    }
                )

            eligible_distinct_target_rows = len(targets)
            eligible_pending_rows = sum(
                target["detail_status"] == "pending" for target in targets
            )
            eligible_failed_rows = sum(
                target["detail_status"] == "failed" for target in targets
            )
            eligible_manual_action_rows = sum(
                target["detail_status"] == "manual_action_required"
                for target in targets
            )
            if detail_limit is not None:
                targets = targets[:detail_limit]
            new_detail_targets = sum(
                target["detail_target_kind"] == "new" for target in targets
            )
            repair_detail_targets = sum(
                target["detail_target_kind"] == "repair" for target in targets
            )
            if reconciliation_records:
                self.crawl_job_repository.append_event(
                    db,
                    crawl_job_id=detail_crawl_job_id,
                    event_type="crawl.detail_reconciled",
                    payload={"records": reconciliation_records},
                    emitted_by="crawl-runtime",
                    auto_commit=False,
                )

            if source_listing_crawl_job_id is not None:
                self.progress_reporter.sync_listing_metrics(
                    db,
                    crawl_job_id=source_listing_crawl_job_id,
                    source_site=normalized_source,
                    skipped_existing_delta=0,
                )
            snapshot_target_count_value = (
                detail_runtime_plan.selected_target_count
                if detail_runtime_plan is not None
                else len(targets)
            )
            snapshot_remaining_target_count_value = (
                count_runtime_plan_remaining(
                    self.crawl_job_listing_repository,
                    db,
                    detail_runtime_plan=detail_runtime_plan,
                    detail_crawl_job_id=detail_crawl_job_id,
                )
                if detail_runtime_plan is not None
                else len(targets)
            )
            live_future_eligible_target_count_value = (
                count_live_future_eligible(
                    self.crawl_job_listing_repository,
                    db,
                    detail_runtime_plan=detail_runtime_plan,
                )
                if detail_runtime_plan is not None
                else 0
            )
            snapshot_cutoff_at_value = (
                detail_runtime_plan.snapshot_cutoff_at.isoformat()
                if detail_runtime_plan is not None
                else None
            )
            self.progress_reporter.sync_detail_run_metrics(
                db,
                detail_crawl_job_id=detail_crawl_job_id,
                source_site=normalized_source,
                selected_rows=len(selected_rows),
                skipped_existing_rows=reconciled_rows,
                target_rows=len(targets),
                distinct_selected_ids=len(groups),
                reconciled_rows=reconciled_rows,
                duplicate_rows=len(selected_rows) - len(groups),
                snapshot_target_count=(
                    snapshot_target_count_value
                    if detail_runtime_plan is not None
                    else None
                ),
                snapshot_remaining_target_count=(
                    snapshot_remaining_target_count_value
                    if detail_runtime_plan is not None
                    else None
                ),
                live_future_eligible_target_count=(
                    live_future_eligible_target_count_value
                    if detail_runtime_plan is not None
                    else None
                ),
                snapshot_cutoff_at=snapshot_cutoff_at_value,
            )
            fetch_cohort_source_job_ids = tuple(
                target["source_job_id"] for target in targets
            )
            db.commit()
            return DetailTargetLoadResult(
                target_rows=len(targets),
                selected_rows=len(selected_rows),
                skipped_existing_rows=reconciled_rows,
                distinct_selected_ids=len(groups),
                reconciled_rows=reconciled_rows,
                duplicate_rows=len(selected_rows) - len(groups),
                fetch_cohort_source_job_ids=fetch_cohort_source_job_ids,
                fetch_cohort_hash=canonical_id_hash(fetch_cohort_source_job_ids),
                reconciled_source_job_ids=tuple(reconciled_source_job_ids),
                identity_conflict_ids=tuple(sorted(identity_conflict_ids)),
                identity_conflict_evidence=tuple(conflict_evidence),
                reconciliation_records=tuple(reconciliation_records),
                targets=targets,
                new_detail_targets=new_detail_targets,
                repair_detail_targets=repair_detail_targets,
                eligible_distinct_target_rows=eligible_distinct_target_rows,
                detail_scope=detail_scope or None,
                eligible_pending_rows=eligible_pending_rows,
                eligible_failed_rows=eligible_failed_rows,
                eligible_manual_action_rows=eligible_manual_action_rows,
                snapshot_target_count=snapshot_target_count_value,
                snapshot_remaining_target_count=snapshot_remaining_target_count_value,
                live_future_eligible_target_count=(
                    live_future_eligible_target_count_value
                ),
                snapshot_cutoff_at=snapshot_cutoff_at_value,
            )
        except Exception:
            db.rollback()
            raise
        finally:
            db.close()

    def load_runtime_plan_rows(
        self,
        db,
        *,
        detail_runtime_plan: DetailRuntimePlan,
        runtime_targets: tuple[DetailRuntimeTarget, ...],
        detail_crawl_job_id,
    ) -> list[Any]:
        requested_listing_ids = tuple(
            listing_id
            for target in runtime_targets
            for listing_id in target.listing_ids
        )
        rows_by_id = {
            row.id: row
            for row in self.crawl_job_listing_repository.list_by_ids(
                db,
                listing_ids=requested_listing_ids,
            )
        }
        if len(rows_by_id) != len(requested_listing_ids):
            raise DispatchPlanStaleError(
                "Frozen detail staging-row membership is no longer complete",
                plan_id=detail_runtime_plan.dispatch_plan_id,
                reason="detail_target_row_missing",
            )

        selected_rows: list[Any] = []
        current_owner = str(detail_crawl_job_id)
        resume_statuses = set(detail_runtime_plan.resume_statuses)
        for target in runtime_targets:
            target_rows = [rows_by_id[listing_id] for listing_id in target.listing_ids]
            for (
                row,
                _original_status,
                eligibility_fingerprint,
                runtime_identity_fingerprint,
            ) in zip(
                target_rows,
                target.eligibility_statuses,
                target.eligibility_fingerprints,
                target.runtime_identity_fingerprints,
                strict=True,
            ):
                if (
                    str(row.source_site).strip().lower()
                    != detail_runtime_plan.source_site
                    or str(row.source_job_id).strip() != target.source_job_id
                ):
                    raise DispatchPlanStaleError(
                        "Frozen detail target identity changed before execution",
                        plan_id=detail_runtime_plan.dispatch_plan_id,
                        reason="detail_target_identity_changed",
                    )
                if (
                    detail_row_runtime_identity_fingerprint(row)
                    != runtime_identity_fingerprint
                ):
                    raise DispatchPlanStaleError(
                        "Frozen detail target source inputs changed before execution",
                        plan_id=detail_runtime_plan.dispatch_plan_id,
                        reason="detail_target_inputs_changed",
                    )
                row_owner = (
                    str(row.last_detail_crawl_job_id)
                    if row.last_detail_crawl_job_id is not None
                    else None
                )
                if (
                    detail_row_eligibility_fingerprint(row) != eligibility_fingerprint
                    and row_owner != current_owner
                ):
                    raise DispatchPlanStaleError(
                        "Frozen detail target eligibility changed before execution",
                        plan_id=detail_runtime_plan.dispatch_plan_id,
                        reason="detail_target_eligibility_changed",
                    )

            authoritative = target_rows[0]
            authoritative_status = str(authoritative.detail_status)
            authoritative_owner = (
                str(authoritative.last_detail_crawl_job_id)
                if authoritative.last_detail_crawl_job_id is not None
                else None
            )
            if resume_statuses:
                should_fetch = authoritative_status in resume_statuses or (
                    authoritative_status == "running"
                    and authoritative_owner == current_owner
                )
            else:
                should_fetch = authoritative_status in {
                    "pending",
                    "failed",
                    "manual_action_required",
                } or (
                    authoritative_status == "running"
                    and authoritative_owner == current_owner
                )
            if should_fetch:
                selected_rows.extend(target_rows)
        return selected_rows

    def transition_detail_running(
        self,
        db,
        *,
        listing_id=None,
        listing_ids=None,
        detail_crawl_job_id,
    ):
        normalized_listing_ids = normalize_transition_listing_ids(
            listing_id=listing_id,
            listing_ids=listing_ids,
        )
        listings = tuple(
            self.crawl_job_listing_repository.mark_detail_running(
                db,
                listing_id=current_listing_id,
                detail_crawl_job_id=detail_crawl_job_id,
                auto_commit=False,
            )
            for current_listing_id in normalized_listing_ids
        )
        self.progress_reporter.sync_detail_group_transition_metrics(
            db,
            listings=listings,
            detail_crawl_job_id=detail_crawl_job_id,
        )
        return listings[0] if len(listings) == 1 else listings

    def transition_detail_completed(
        self,
        db,
        *,
        listing_ids,
        detail_crawl_job_id,
        detail_payload: dict[str, Any],
        published_job_id=None,
    ):
        listings = tuple(
            self.crawl_job_listing_repository.mark_detail_completed(
                db,
                listing_id=listing_id,
                detail_crawl_job_id=detail_crawl_job_id,
                detail_payload=detail_payload,
                published_job_id=published_job_id,
                auto_commit=False,
            )
            for listing_id in listing_ids
        )
        self.progress_reporter.sync_detail_group_transition_metrics(
            db,
            listings=listings,
            detail_crawl_job_id=detail_crawl_job_id,
        )
        return listings

    def transition_detail_outcome(
        self,
        db,
        *,
        listing_ids,
        detail_crawl_job_id,
        status: str | None = None,
        error_message: str,
        detail_payload: dict[str, Any] | None = None,
        detail_status: str | None = None,
    ):
        if status is not None and detail_status is not None and status != detail_status:
            raise ValueError("Conflicting detail outcome status values")
        requested_status = status if status is not None else detail_status
        listings = tuple(
            self.crawl_job_listing_repository.mark_detail_outcome(
                db,
                listing_id=listing_id,
                detail_crawl_job_id=detail_crawl_job_id,
                status=requested_status,
                error_message=error_message,
                detail_payload=detail_payload,
                auto_commit=False,
            )
            for listing_id in listing_ids
        )
        self.progress_reporter.sync_detail_group_transition_metrics(
            db,
            listings=listings,
            detail_crawl_job_id=detail_crawl_job_id,
        )
        return listings

    def mark_detail_running(
        self,
        *,
        listing_id=None,
        listing_ids=None,
        detail_crawl_job_id,
    ) -> None:
        db = self.session_factory()
        try:
            self.transition_detail_running(
                db,
                listing_id=listing_id,
                listing_ids=listing_ids,
                detail_crawl_job_id=detail_crawl_job_id,
            )
            db.commit()
        except Exception:
            db.rollback()
            raise
        finally:
            db.close()

    def mark_detail_completed(
        self,
        *,
        listing_id=None,
        listing_ids=None,
        detail_crawl_job_id,
        detail_payload: dict[str, Any],
        published_job_id=None,
    ) -> None:
        db = self.session_factory()
        try:
            self.transition_detail_completed(
                db,
                listing_ids=normalize_transition_listing_ids(
                    listing_id=listing_id,
                    listing_ids=listing_ids,
                ),
                detail_crawl_job_id=detail_crawl_job_id,
                detail_payload=detail_payload,
                published_job_id=published_job_id,
            )
            db.commit()
        except Exception:
            db.rollback()
            raise
        finally:
            db.close()

    def mark_detail_failed(
        self,
        *,
        listing_id=None,
        listing_ids=None,
        detail_crawl_job_id,
        error_message: str,
    ) -> None:
        db = self.session_factory()
        try:
            self.transition_detail_outcome(
                db,
                listing_ids=normalize_transition_listing_ids(
                    listing_id=listing_id,
                    listing_ids=listing_ids,
                ),
                detail_crawl_job_id=detail_crawl_job_id,
                status="failed",
                error_message=error_message,
            )
            db.commit()
        except Exception:
            db.rollback()
            raise
        finally:
            db.close()

    def mark_detail_manual_action_required(
        self,
        *,
        listing_id=None,
        listing_ids=None,
        detail_crawl_job_id,
        error_message: str,
    ) -> None:
        db = self.session_factory()
        try:
            self.transition_detail_outcome(
                db,
                listing_ids=normalize_transition_listing_ids(
                    listing_id=listing_id,
                    listing_ids=listing_ids,
                ),
                detail_crawl_job_id=detail_crawl_job_id,
                status="manual_action_required",
                error_message=error_message,
            )
            db.commit()
        except Exception:
            db.rollback()
            raise
        finally:
            db.close()

    def mark_detail_terminal_unavailable(
        self,
        *,
        listing_id=None,
        listing_ids=None,
        detail_crawl_job_id,
        error_message: str,
    ) -> None:
        db = self.session_factory()
        try:
            self.transition_detail_outcome(
                db,
                listing_ids=normalize_transition_listing_ids(
                    listing_id=listing_id,
                    listing_ids=listing_ids,
                ),
                detail_crawl_job_id=detail_crawl_job_id,
                status="terminal_unavailable",
                error_message=error_message,
            )
            db.commit()
        except Exception:
            db.rollback()
            raise
        finally:
            db.close()

    def revert_detail_running_to_pending(
        self,
        *,
        listing_id=None,
        listing_ids=None,
        detail_crawl_job_id=None,
    ) -> None:
        normalized_ids = normalize_transition_listing_ids(
            listing_id=listing_id,
            listing_ids=listing_ids,
        )
        if not normalized_ids:
            return
        db = self.session_factory()
        try:
            for item_id in normalized_ids:
                self.crawl_job_listing_repository.revert_detail_running_to_pending(
                    db,
                    listing_id=item_id,
                    detail_crawl_job_id=detail_crawl_job_id,
                    auto_commit=False,
                )
            db.commit()
        except Exception:
            db.rollback()
            raise
        finally:
            db.close()
