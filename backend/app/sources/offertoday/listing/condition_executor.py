"""Per-condition pagination executor and Prefect condition task."""

from __future__ import annotations

import asyncio
import random
import time
from collections.abc import Awaitable, Callable
from dataclasses import replace
from typing import Any

from prefect import task

from app.sources.offertoday.listing.models import (
    _MAX_BROWSER_CONTEXT_RESTARTS_PER_CONDITION,
    ENVELOPE_TERMINAL_POLICY_ID,
    ListingConditionCheckpoint,
    ListingConditionOutcome,
    ListingGap,
    ListingObservationSink,
    ListingPageObservation,
    ListingRetryPolicy,
    ListingRunResult,
    ListingRunState,
    ListingStagingSink,
    ListingStopPolicy,
    ListingTerminalPolicy,
    OfferTodayIdentityPair,
    OfferTodayListingCondition,
    OfferTodayListingTransport,
    build_empty_observation,
)
from app.sources.offertoday.listing.page_evaluator import (
    evaluate_page_transition,
    parse_listing_page_response,
)
from app.sources.offertoday.listing.page_fetcher import (
    _retry_delay,
    build_listing_page_request,
    fetch_listing_page_attempt,
)
from app.sources.offertoday.listing.row_analysis import (
    _v2_page_evidence,
    reconcile_page_rows,
)
from app.sources.offertoday.listing_contract import (
    OfferTodayListingCursor,
    OfferTodayListingRequestPolicy,
)
from app.sources.offertoday.response_policy import OfferTodayResponseKind


async def execute_listing_condition(
    *,
    condition: OfferTodayListingCondition,
    transport: OfferTodayListingTransport,
    stop_policy: ListingStopPolicy,
    retry_policy: ListingRetryPolicy,
    observation_sink: ListingObservationSink,
    staging_sink: ListingStagingSink,
    session_mode: str,
    run_state: ListingRunState,
    request_policy: OfferTodayListingRequestPolicy | None = None,
    terminal_policy: ListingTerminalPolicy = ENVELOPE_TERMINAL_POLICY_ID,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    clock: Callable[[], float] = time.perf_counter,
    uniform: Callable[[float, float], float] = random.uniform,
) -> ListingConditionOutcome:
    """Run the full pagination, retry, restart, and staging loop for one condition."""
    condition_ordered_job_count = len(run_state.ordered_job_ids)
    checkpoint = ListingConditionCheckpoint(run_state) if request_policy is not None else None

    page = 1
    pages_observed = 0
    awaiting_empty_confirmation = False
    condition_stop_reason: str | None = None
    condition_is_complete = False
    condition_is_partial = False
    cursor: OfferTodayListingCursor | None = None
    initial_session_id: str | None = None
    effective_page_size: int | None = None
    v2_seen_job_ids: set[str] = set()
    pending_v2_stage_pages: list[tuple[int, list[dict[str, Any]]]] = []
    active_request_policy = request_policy
    active_endpoint_contract = (
        active_request_policy.endpoint_contract
        if active_request_policy is not None
        else None
    )
    if (
        active_endpoint_contract is not None
        and active_endpoint_contract.endpoint != condition.endpoint
    ):
        raise ValueError(
            "endpoint contract does not match listing condition endpoint"
        )

    condition_restart_count = 0
    stall_restart_count = 0
    session_restart_index = 0
    logical_pages_started = 0
    result_empty_confirmation_count = 0
    consecutive_no_growth_pages = 0
    condition_seen_result_job_ids: set[str] = set()
    condition_observed_job_id_count = 0
    result_recommendation_mode = False
    previous_page_contributed_result_ids = False
    previous_page_was_non_terminal = False

    while condition_stop_reason is None:
        if active_request_policy is not None:
            if logical_pages_started >= stop_policy.max_pages_per_condition:
                condition_stop_reason = "page_cap"
                condition_is_partial = (
                    stop_policy.page_cap_behavior == "retain-and-continue"
                )
                break
            logical_pages_started += 1
        elif page > stop_policy.max_pages_per_condition:
            condition_stop_reason = "page_cap"
            condition_is_partial = (
                stop_policy.page_cap_behavior == "retain-and-continue"
            )
            break

        request_spec = build_listing_page_request(
            condition=condition,
            page=page,
            active_request_policy=active_request_policy,
            active_endpoint_contract=active_endpoint_contract,
            cursor=cursor,
        )
        page_succeeded = False
        restart_condition = False

        for attempt in range(1, retry_policy.max_attempts_per_page + 1):
            if (
                stop_policy.run_page_cap is not None
                and run_state.requests_started >= stop_policy.run_page_cap
            ):
                condition_stop_reason = "run_page_cap"
                break
            record_page_start = getattr(observation_sink, "record_page_start", None)
            if callable(record_page_start):
                admitted = await record_page_start(
                    condition=condition,
                    page=page,
                    attempt=attempt,
                    max_attempts=retry_policy.max_attempts_per_page,
                )

                if admitted is False:
                    condition_stop_reason = "run_page_cap"
                    break
            run_state.requests_started += 1
            fetch_outcome = await fetch_listing_page_attempt(
                transport=transport,
                payload=request_spec.payload,
                listing_url=request_spec.listing_url,
                use_typed_fetch=active_request_policy is not None,
                clock=clock,
            )
            classification = fetch_outcome.classification

            if fetch_outcome.browser_context_lost and active_request_policy is not None:
                restart_transport = getattr(
                    transport,
                    "restart_after_browser_loss",
                    None,
                )
                can_restart = (
                    callable(restart_transport)
                    and condition_restart_count
                    < _MAX_BROWSER_CONTEXT_RESTARTS_PER_CONDITION
                )
                observation = build_empty_observation(
                    condition=condition,
                    page=page,
                    attempt=attempt,
                    request_fingerprint=request_spec.fingerprint,
                    classification=classification,
                    latency_ms=fetch_outcome.latency_ms,
                    session_mode=session_mode,
                    retry_reason=(
                        "browser_context_lost_restart" if can_restart else None
                    ),
                    stop_reason=(None if can_restart else "unresolved_gap"),
                    response_url=fetch_outcome.current_url,
                    cursor_evidence=_v2_page_evidence(
                        policy=active_request_policy,
                        condition=condition,
                        page=page,
                        attempt=attempt,
                        browser_context_hash=fetch_outcome.browser_context_hash,
                        cursor_input=cursor,
                        cursor_output=None,
                        response_page_size=None,
                        previously_seen_job_ids=v2_seen_job_ids,
                        awaiting_empty_confirmation=awaiting_empty_confirmation,
                    ),
                )
                await run_state.record_attempt(observation_sink, observation)
                if can_restart and callable(restart_transport):
                    await restart_transport()
                    condition_restart_count += 1
                    session_restart_index += 1
                    active_request_policy = replace(
                        active_request_policy,
                        condition_restart_index=session_restart_index,
                    )
                    page = 1
                    cursor = None
                    initial_session_id = None
                    effective_page_size = None
                    awaiting_empty_confirmation = False
                    result_empty_confirmation_count = 0
                    consecutive_no_growth_pages = 0
                    result_recommendation_mode = False
                    restart_condition = True
                    break
                run_state.gaps.append(
                    ListingGap(
                        condition_id=condition.condition_id,
                        page=page,
                        attempts=attempt,
                        last_kind=classification.kind,
                    )
                )
                condition_stop_reason = "unresolved_gap"
                break

            if classification.kind is not OfferTodayResponseKind.SUCCESS:
                will_retry = (
                    classification.retryable
                    and attempt < retry_policy.max_attempts_per_page
                )
                if classification.stop_batch:
                    attempt_stop_reason = classification.kind.value
                elif will_retry:
                    attempt_stop_reason = None
                else:
                    attempt_stop_reason = "unresolved_gap"

                observation = build_empty_observation(
                    condition=condition,
                    page=page,
                    attempt=attempt,
                    request_fingerprint=request_spec.fingerprint,
                    classification=classification,
                    latency_ms=fetch_outcome.latency_ms,
                    session_mode=session_mode,
                    retry_reason=(classification.kind.value if will_retry else None),
                    stop_reason=attempt_stop_reason,
                    response_url=fetch_outcome.current_url,
                    cursor_evidence=(
                        _v2_page_evidence(
                            policy=active_request_policy,
                            condition=condition,
                            page=page,
                            attempt=attempt,
                            browser_context_hash=fetch_outcome.browser_context_hash,
                            cursor_input=cursor,
                            cursor_output=None,
                            response_page_size=None,
                            previously_seen_job_ids=v2_seen_job_ids,
                            awaiting_empty_confirmation=awaiting_empty_confirmation,
                            contract_error=(
                                classification.kind.value if not will_retry else None
                            ),
                        )
                        if active_request_policy is not None
                        else None
                    ),
                )
                await run_state.record_attempt(observation_sink, observation)

                if classification.stop_batch:
                    condition_stop_reason = classification.kind.value
                    break
                if will_retry:
                    delay = _retry_delay(retry_policy, attempt)
                    if delay > 0:
                        await sleep(delay)
                    continue

                run_state.gaps.append(
                    ListingGap(
                        condition_id=condition.condition_id,
                        page=page,
                        attempts=attempt,
                        last_kind=classification.kind,
                    )
                )
                condition_stop_reason = "unresolved_gap"
                break

            if fetch_outcome.response is None:  # pragma: no cover - classifier invariant
                raise AssertionError("success classification requires a response")

            parsed_page = parse_listing_page_response(
                response=fetch_outcome.response,
                condition=condition,
                page=page,
                attempt=attempt,
                fingerprint=request_spec.fingerprint,
                classification=classification,
                latency_ms=fetch_outcome.latency_ms,
                session_mode=session_mode,
                current_url=fetch_outcome.current_url,
                browser_context_hash=fetch_outcome.browser_context_hash,
                active_request_policy=active_request_policy,
                active_endpoint_contract=active_endpoint_contract,
                terminal_policy=terminal_policy,
                cursor=cursor,
                initial_session_id=initial_session_id,
                effective_page_size=effective_page_size,
                awaiting_empty_confirmation=awaiting_empty_confirmation,
                v2_seen_job_ids=v2_seen_job_ids,
                previous_page_contributed_result_ids=(
                    previous_page_contributed_result_ids
                ),
                previous_page_was_non_terminal=previous_page_was_non_terminal,
                result_recommendation_mode=result_recommendation_mode,
            )
            result_recommendation_mode = parsed_page.result_recommendation_mode
            if parsed_page.violation_observation is not None:
                await run_state.record_attempt(observation_sink, parsed_page.violation_observation)
                condition_stop_reason = parsed_page.violation_stop_reason
                condition_is_partial = parsed_page.violation_is_partial
                break

            raw_rows = parsed_page.raw_rows or []
            raw_supplemental_rows = parsed_page.raw_supplemental_rows or []
            parsed_rows = parsed_page.parsed_rows or []
            parsed_supplemental_rows = parsed_page.parsed_supplemental_rows or []
            page_succeeded = True
            pages_observed += 1

            reconciliation = reconcile_page_rows(
                parsed_rows=parsed_rows,
                parsed_supplemental_rows=parsed_supplemental_rows,
                raw_supplemental_row_count=len(raw_supplemental_rows),
                run_state=run_state,
                condition_seen_result_job_ids=condition_seen_result_job_ids,
            )
            condition_observed_job_id_count += len(
                reconciliation.result_evidence_job_ids
            )

            evaluation = evaluate_page_transition(
                parsed_page=parsed_page,
                reconciliation=reconciliation,
                classification=classification,
                stop_policy=stop_policy,
                active_request_policy=active_request_policy,
                active_endpoint_contract=active_endpoint_contract,
                terminal_policy=terminal_policy,
                transport=transport,
                page=page,
                cursor=cursor,
                awaiting_empty_confirmation=awaiting_empty_confirmation,
                result_empty_confirmation_count=result_empty_confirmation_count,
                consecutive_no_growth_pages=consecutive_no_growth_pages,
                stall_restart_count=stall_restart_count,
            )
            awaiting_empty_confirmation = evaluation.awaiting_empty_confirmation
            result_empty_confirmation_count = (
                evaluation.result_empty_confirmation_count
            )
            consecutive_no_growth_pages = evaluation.consecutive_no_growth_pages
            if evaluation.condition_stop_reason is not None:
                condition_stop_reason = evaluation.condition_stop_reason
            if evaluation.condition_is_complete:
                condition_is_complete = True
            if evaluation.condition_is_partial:
                condition_is_partial = True

            observation = ListingPageObservation(
                condition_id=condition.condition_id,
                search_family=condition.search_family,
                category_id=condition.category_id,
                keyword=condition.keyword,
                endpoint=condition.endpoint,
                rcd_type=condition.rcd_type,
                page=page,
                attempt=attempt,
                request_fingerprint=request_spec.fingerprint,
                classification=evaluation.observation_classification,
                api_code=classification.code,
                reported_total=parsed_page.reported_total,
                has_more=parsed_page.has_more,
                row_count=parsed_page.raw_result_row_count,
                missing_job_id_count=sum(
                    analysis.job_id_issue_reason == "missing_job_id"
                    for analysis in reconciliation.row_analyses
                ),
                missing_encrypted_job_id_count=sum(
                    analysis.encrypted_job_id_issue_reason
                    == "missing_encrypted_job_id"
                    for analysis in reconciliation.row_analyses
                ),
                job_id_fallback_count=sum(
                    analysis.identity is not None
                    and analysis.identity.encrypted_job_id_source
                    == "jobId_fallback"
                    for analysis in reconciliation.row_analyses
                ),
                id_pairs=tuple(reconciliation.page_pairs),
                rows=reconciliation.row_evidence,
                identity_issues=tuple(reconciliation.page_issues),
                identity_conflicts=tuple(reconciliation.page_conflicts),
                latency_ms=fetch_outcome.latency_ms,
                session_mode=session_mode,
                retry_reason=None,
                stop_reason=evaluation.attempt_stop_reason,
                distinct_job_id_count=len(reconciliation.page_result_job_ids),
                new_job_id_count=len(reconciliation.page_new_result_job_ids),
                duplicate_rate=(
                    0.0
                    if not reconciliation.result_evidence_job_ids
                    else 1.0
                    - (
                        len(reconciliation.page_new_result_job_ids)
                        / len(reconciliation.result_evidence_job_ids)
                    )
                ),
                consecutive_no_growth_pages=consecutive_no_growth_pages,
                terminal_empty_count=result_empty_confirmation_count,
                stall_recovery_count=stall_restart_count,
                browser_loss_recovery_count=condition_restart_count,
                transition_reason=evaluation.attempt_stop_reason,
                response_url=fetch_outcome.current_url,
                non_job_cards_observed=parsed_page.non_job_cards_observed,
                supplemental_identity_issues=tuple(
                    reconciliation.supplemental_page_issues
                ),
                supplemental_identity_conflicts=tuple(
                    reconciliation.supplemental_page_conflicts
                ),
                cursor_evidence=(
                    _v2_page_evidence(
                        policy=active_request_policy,
                        condition=condition,
                        page=page,
                        attempt=attempt,
                        browser_context_hash=fetch_outcome.browser_context_hash,
                        cursor_input=cursor,
                        cursor_output=parsed_page.next_cursor,
                        response_page_size=(
                            parsed_page.page_contract.response_page_size
                            if parsed_page.page_contract is not None
                            else None
                        ),
                        response_cursor_fields=(
                            parsed_page.page_contract.cursor_field_presence
                            if parsed_page.page_contract is not None
                            else None
                        ),
                        result_job_ids=reconciliation.result_evidence_job_ids,
                        supplemental_job_ids=(
                            reconciliation.supplemental_evidence_job_ids
                        ),
                        result_identity_pairs=reconciliation.result_identity_evidence,
                        supplemental_identity_pairs=(
                            reconciliation.supplemental_identity_evidence
                        ),
                        result_row_count=len(raw_rows),
                        supplemental_row_count=len(raw_supplemental_rows),
                        previously_seen_job_ids=v2_seen_job_ids,
                        terminal_signal=evaluation.terminal_signal,
                        awaiting_empty_confirmation=awaiting_empty_confirmation,
                        contract_error=(
                            "nonempty_confirmation"
                            if evaluation.page_contract_violation
                            else None
                        ),
                    )
                    if active_request_policy is not None
                    else None
                ),
            )
            await run_state.record_attempt(observation_sink, observation)
            for job_ids, encrypted_job_ids, reason in reconciliation.page_deferrals:
                await staging_sink.defer_identity_conflict(
                    job_ids=job_ids,
                    encrypted_job_ids=encrypted_job_ids,
                    reason=reason,
                )
            if (
                reconciliation.page_issues
                or reconciliation.page_conflicts
                or evaluation.page_contract_violation
            ):
                if checkpoint is not None:
                    checkpoint.remember(reconciliation.page_rejected_job_ids)
                run_state.deferred_job_ids.update(reconciliation.page_rejected_job_ids)
                run_state.accepted_job_ids.difference_update(
                    reconciliation.page_rejected_job_ids
                )
            else:
                if reconciliation.stage_rows:
                    if (
                        active_request_policy is not None
                        and stop_policy.page_cap_behavior == "reject"
                    ):
                        pending_v2_stage_pages.append((page, reconciliation.stage_rows))
                    else:
                        await staging_sink.stage_page(
                            condition=condition,
                            page=page,
                            rows=reconciliation.stage_rows,
                        )
                if checkpoint is not None:
                    checkpoint.remember(reconciliation.identity_updates)
                    # Staging emits only values absent from staged_identity_values.
                    checkpoint.staged.extend(reconciliation.stage_identity_values)
                run_state.apply_identities(reconciliation.identity_updates)
                run_state.accepted_job_ids.update(reconciliation.accepted_updates)
                run_state.staged_identity_values.update(
                    reconciliation.stage_identity_values
                )
                condition_seen_result_job_ids.update(
                    reconciliation.result_evidence_job_ids
                )
                previous_page_contributed_result_ids = bool(
                    reconciliation.page_new_result_job_ids
                )
                previous_page_was_non_terminal = parsed_page.has_more is True
                if active_request_policy is not None:
                    v2_seen_job_ids.update(reconciliation.result_evidence_job_ids)
                    v2_seen_job_ids.update(reconciliation.supplemental_evidence_job_ids)
                    if active_request_policy.requires_cursor:
                        if (
                            parsed_page.next_cursor is None
                            and not parsed_page.terminal_empty_cursor_reuse
                        ):  # pragma: no cover
                            raise AssertionError(
                                "cursor mode success requires cursor output"
                            )
                        if parsed_page.next_cursor is not None:
                            if initial_session_id is None:
                                initial_session_id = parsed_page.next_cursor.session_id
                            if effective_page_size is None:
                                effective_page_size = (
                                    parsed_page.next_cursor.effective_page_size
                                )
                            cursor = parsed_page.next_cursor

            if evaluation.stall_restart_requested:
                assert evaluation.restart_transport is not None
                await evaluation.restart_transport()
                stall_restart_count += 1
                session_restart_index += 1
                if active_request_policy is not None:
                    active_request_policy = replace(
                        active_request_policy,
                        condition_restart_index=session_restart_index,
                    )
                page = 1
                cursor = None
                initial_session_id = None
                effective_page_size = None
                awaiting_empty_confirmation = False
                result_empty_confirmation_count = 0
                consecutive_no_growth_pages = 0
                result_recommendation_mode = False
                restart_condition = True
            break

        if restart_condition:
            continue
        if condition_stop_reason is not None:
            break
        if not page_succeeded:  # pragma: no cover - retry loop invariant
            raise AssertionError("page loop ended without an outcome")
        page += 1
        page_delay = retry_policy.page_delay_seconds
        if (
            retry_policy.burst_size > 0
            and retry_policy.burst_pause_seconds > 0
            and page > 1
            and (page - 1) % retry_policy.burst_size == 0
        ):
            page_delay = retry_policy.burst_pause_seconds
        elif retry_policy.page_delay_range_seconds is not None:
            lower, upper = retry_policy.page_delay_range_seconds
            page_delay = uniform(lower, upper)
        if page_delay > 0:
            await sleep(page_delay)

    if not condition_is_complete and not condition_is_partial and checkpoint is not None:
        checkpoint.rollback()

    if (
        (condition_is_complete or condition_is_partial)
        and active_request_policy is not None
    ):
        for staged_page, staged_rows in pending_v2_stage_pages:
            await staging_sink.stage_page(
                condition=condition,
                page=staged_page,
                rows=staged_rows,
            )

    distinct_job_id_count = len(condition_seen_result_job_ids)
    newly_contributed_job_id_count = (
        len(run_state.ordered_job_ids) - condition_ordered_job_count
    )
    outcome = ListingConditionOutcome(
        condition=condition,
        pages_observed=pages_observed,
        stop_reason=condition_stop_reason or "condition_incomplete",
        is_complete=condition_is_complete,
        is_partial=condition_is_partial,
        observed_job_id_count=condition_observed_job_id_count,
        distinct_job_id_count=distinct_job_id_count,
        newly_contributed_job_id_count=newly_contributed_job_id_count,
        duplicate_rate=(
            0.0
            if distinct_job_id_count == 0
            else max(
                0.0,
                min(
                    1.0,
                    1.0 - (newly_contributed_job_id_count / distinct_job_id_count),
                ),
            )
        ),
        stall_recovery_count=stall_restart_count,
        browser_loss_recovery_count=condition_restart_count,
        terminal_empty_count=result_empty_confirmation_count,
    )
    run_state.outcomes.append(outcome)
    await observation_sink.record_condition_outcome(outcome)
    return outcome


@task(name="run-offertoday-listing-condition-task", retries=0)
async def run_offertoday_listing_condition_task(
    *,
    condition: OfferTodayListingCondition,
    transport: OfferTodayListingTransport,
    stop_policy: ListingStopPolicy,
    retry_policy: ListingRetryPolicy,
    observation_sink: ListingObservationSink,
    staging_sink: ListingStagingSink,
    session_mode: str,
    run_state: ListingRunState | None = None,
    request_policy: OfferTodayListingRequestPolicy | None = None,
    terminal_policy: ListingTerminalPolicy = ENVELOPE_TERMINAL_POLICY_ID,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    clock: Callable[[], float] = time.perf_counter,
    uniform: Callable[[float, float], float] = random.uniform,
) -> ListingConditionOutcome:
    """Prefect task wrapper around executing one OfferToday listing condition."""
    return await execute_listing_condition(
        condition=condition,
        transport=transport,
        stop_policy=stop_policy,
        retry_policy=retry_policy,
        observation_sink=observation_sink,
        staging_sink=staging_sink,
        session_mode=session_mode,
        run_state=run_state if run_state is not None else ListingRunState(),
        request_policy=request_policy,
        terminal_policy=terminal_policy,
        sleep=sleep,
        clock=clock,
        uniform=uniform,
    )


def build_listing_run_result(
    *,
    conditions_count: int,
    state: ListingRunState,
    run_stop_reason: str | None,
) -> ListingRunResult:
    """Finalize ListingRunResult from accumulated per-condition outcomes."""
    is_complete = (
        len(state.outcomes) == conditions_count
        and all(outcome.is_complete for outcome in state.outcomes)
        and not state.gaps
        and not state.identity_conflicts
        and not state.identity_issues
    )
    is_partial = (
        len(state.outcomes) == conditions_count
        and any(outcome.is_partial for outcome in state.outcomes)
        and all(
            outcome.is_complete or outcome.is_partial for outcome in state.outcomes
        )
        and not state.gaps
        and not state.identity_conflicts
        and not state.identity_issues
    )
    if is_complete:
        resolved_stop_reason = "natural_exhaustion"
    elif is_partial:
        resolved_stop_reason = (
            "page_cap"
            if all(
                not outcome.is_partial or outcome.stop_reason == "page_cap"
                for outcome in state.outcomes
            )
            else "partial_coverage"
        )
    else:
        resolved_stop_reason = run_stop_reason or "condition_incomplete"

    return ListingRunResult(
        ordered_job_ids=tuple(state.ordered_job_ids),
        accepted_job_ids=tuple(
            job_id
            for job_id in state.ordered_job_ids
            if job_id in state.accepted_job_ids
        ),
        id_pairs=tuple(
            OfferTodayIdentityPair(
                job_id=identity.job_id,
                encrypted_job_id=identity.encrypted_job_id,
                encrypted_job_id_source=identity.encrypted_job_id_source,
            )
            for job_id in state.ordered_job_ids
            if job_id in state.accepted_job_ids
            and (identity := state.job_to_identity.get(job_id)) is not None
        ),
        observations=tuple(state.observations),
        condition_outcomes=tuple(state.outcomes),
        identity_conflicts=tuple(state.identity_conflicts),
        identity_issues=tuple(state.identity_issues),
        gaps=tuple(state.gaps),
        stop_reason=resolved_stop_reason,
        is_complete=is_complete,
        is_partial=is_partial,
        capped_condition_ids=tuple(state.capped_condition_ids),
        supplemental_rows_observed=state.supplemental_rows_observed,
        supplemental_job_ids=tuple(state.supplemental_job_ids),
        supplemental_identity_issue_count=state.supplemental_identity_issue_count,
        non_job_cards_observed=sum(
            observation.non_job_cards_observed for observation in state.observations
        ),
    )
