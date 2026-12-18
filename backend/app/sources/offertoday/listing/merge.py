"""Merge settled and concurrent listing evidence in reviewed condition order."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field, replace
from datetime import datetime

from app.sources.offertoday.detail_identity import (
    OfferTodayDetailIdentity,
    build_offertoday_identity_authority_index,
)
from app.sources.offertoday.listing.condition_executor import build_listing_run_result
from app.sources.offertoday.listing.models import (
    ListingConditionOutcome,
    ListingIdentityConflict,
    ListingPageSummary,
    ListingRunResult,
    ListingRunState,
    OfferTodayListingCondition,
)


@dataclass(slots=True)
class ListingHistory:
    """Compact evidence needed to resume, without retaining prior page bodies."""

    settled: dict[str, ListingConditionOutcome] = field(default_factory=dict)
    settled_at: dict[str, datetime] = field(default_factory=dict)
    identities: dict[OfferTodayDetailIdentity, None] = field(default_factory=dict)
    result_ids: dict[str, dict[str, None]] = field(default_factory=dict)
    supplemental_ids: dict[str, None] = field(default_factory=dict)
    supplemental_rows: int = 0
    supplemental_issues: int = 0
    non_job_cards: int = 0
    attempts: int = 0
    successful_pages: int = 0
    exhausted: bool = False

    @property
    def has_progress(self) -> bool:
        return bool(self.attempts or self.identities or self.settled or self.exhausted)


def _resolve_identities(state: ListingRunState, identities: dict[OfferTodayDetailIdentity, None]) -> None:
    # Each worker reconciles its own pages. A route can still collide with
    # another worker's result or a batch staged before the process restarted.
    authority = build_offertoday_identity_authority_index(tuple(identities))
    conflicts = dict.fromkeys(state.identity_conflicts)
    for job_id, reason in authority.conflict_reason_by_job.items():
        if reason == "multiple_explicit_encrypted_ids":
            conflicts[ListingIdentityConflict(
                job_ids=(job_id,),
                encrypted_job_ids=authority.explicit_ids_by_job[job_id],
                reason=reason,
            )] = None
    for route, owners in authority.route_to_job_ids.items():
        if len(owners) > 1:
            conflicts[ListingIdentityConflict(
                job_ids=owners, encrypted_job_ids=(route,),
                reason="one_encrypted_id_to_multiple_job_ids",
            )] = None
    state.identity_conflicts = list(conflicts)
    for conflict in state.identity_conflicts:
        state.deferred_job_ids.update(conflict.job_ids)
    state.accepted_job_ids.difference_update(state.deferred_job_ids)
    state.job_to_identity.update(authority.authoritative_identity_by_job)


def _order_evidence(
    state: ListingRunState,
    conditions: Sequence[OfferTodayListingCondition],
    ids_by_condition: dict[str, dict[str, None]],
) -> None:
    # Queue completion order must not determine which keyword gets credit for
    # an overlapping result. Use the first occurrence in the dispatch plan.
    order = {condition.condition_id: i for i, condition in enumerate(conditions)}
    if len(order) != len(conditions):
        raise ValueError("Duplicate OfferToday listing condition")
    by_id = {outcome.condition.condition_id: outcome for outcome in state.outcomes}
    if len(by_id) != len(state.outcomes) or not by_id.keys() <= order.keys():
        raise ValueError("Unexpected OfferToday condition outcomes")
    state.outcomes = []
    ordered: dict[str, None] = {}
    for condition_id in order:
        before = len(ordered)
        ids = ids_by_condition.get(condition_id, {})
        ordered.update((key, None) for key in ids if key in state.ordered_job_id_set)
        outcome = by_id.get(condition_id)
        if outcome is None:
            continue
        if ids and (outcome.is_complete or outcome.is_partial):
            contributed = len(ordered) - before
            outcome = replace(
                outcome,
                newly_contributed_job_id_count=contributed,
                duplicate_rate=1.0 - contributed / len(ids),
            )
        state.outcomes.append(outcome)
    ordered.update(dict.fromkeys(state.ordered_job_ids))
    state.ordered_job_ids = list(ordered)
    state.capped_condition_ids.sort(key=order.__getitem__)


def merge_listing_results(
    *,
    conditions_count: int,
    worker_results: Sequence[ListingRunResult],
    conditions: Sequence[OfferTodayListingCondition] = (),
    history: ListingHistory | None = None,
) -> ListingRunResult:
    prior = history or ListingHistory()
    state = ListingRunState(outcomes=list(prior.settled.values()))
    state.capped_condition_ids = [
        key for key, outcome in prior.settled.items() if outcome.stop_reason == "page_cap"
    ]
    state.supplemental_rows_observed = prior.supplemental_rows
    state.supplemental_identity_issue_count = prior.supplemental_issues
    supplemental_ids = prior.supplemental_ids.copy()
    identities = prior.identities.copy()
    ordered = dict.fromkeys(identity.job_id for identity in identities)
    state.accepted_job_ids.update(ordered)
    ids_by_condition = {key: ids.copy() for key, ids in prior.result_ids.items()}
    run_stop_reason = "run_page_cap" if prior.exhausted else None
    for part in worker_results:
        state.observations.extend(part.observations)
        state.outcomes.extend(part.condition_outcomes)
        state.gaps.extend(part.gaps)
        ordered.update(dict.fromkeys(part.ordered_job_ids))
        state.accepted_job_ids.update(part.accepted_job_ids)
        state.deferred_job_ids.update(getattr(part, "deferred_job_ids", ()))
        state.identity_conflicts.extend(part.identity_conflicts)
        state.identity_issues.extend(part.identity_issues)
        for pair in getattr(part, "id_pairs", ()):
            identities[OfferTodayDetailIdentity(
                pair.job_id, pair.encrypted_job_id, pair.encrypted_job_id_source,
            )] = None
        if conditions:
            for observation in part.observations:
                ids = ids_by_condition.setdefault(observation.condition_id, {})
                job_ids = (
                    observation.result_job_ids if isinstance(observation, ListingPageSummary)
                    else (pair.job_id for pair in observation.id_pairs)
                )
                ids.update(dict.fromkeys(job_ids))
        state.supplemental_rows_observed += part.supplemental_rows_observed
        supplemental_ids.update(dict.fromkeys(part.supplemental_job_ids))
        state.supplemental_identity_issue_count += part.supplemental_identity_issue_count
        state.capped_condition_ids.extend(part.capped_condition_ids)
        if not part.is_complete and not part.is_partial and run_stop_reason is None:
            run_stop_reason = part.stop_reason

    state.supplemental_job_ids = list(supplemental_ids)
    state.ordered_job_ids = list(ordered)
    state.ordered_job_id_set = set(ordered)
    if conditions:
        _order_evidence(state, conditions, ids_by_condition)
    _resolve_identities(state, identities)
    if state.identity_conflicts:
        run_stop_reason = "identity_conflict"
    result = build_listing_run_result(
        conditions_count=conditions_count, state=state, run_stop_reason=run_stop_reason,
    )
    return replace(result, non_job_cards_observed=result.non_job_cards_observed + prior.non_job_cards)
