"""Cursor contract parsing and exhaustion/stall transition evaluation."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

from app.sources.offertoday.listing.models import (
    OFFERTODAY_SOURCE_COLLECTION_WINDOW_PAGE,
    RESULT_TERMINAL_CONFIRMATION_PAGE_COUNT,
    RESULT_TERMINAL_POLICY_ID,
    ListingPageObservation,
    ListingStopPolicy,
    ListingTerminalPolicy,
    OfferTodayListingCondition,
    build_empty_observation,
)
from app.sources.offertoday.listing.row_analysis import (
    PageReconciliationResult,
    _is_offertoday_recommendation_separator,
    _v2_page_evidence,
    is_offertoday_non_job_listing_card,
)
from app.sources.offertoday.listing_contract import (
    OfferTodayCursorContractError,
    OfferTodayListingCursor,
    OfferTodayListingRequestPolicy,
    offertoday_listing_cursor_field_presence,
    parse_offertoday_listing_page_result,
    validate_offertoday_endpoint_response_url,
)
from app.sources.offertoday.parsers import (
    parse_offertoday_listing_response,
    parse_offertoday_listing_rows,
)
from app.sources.offertoday.response_policy import OfferTodayResponseClassification


@dataclass(slots=True)
class ParsedListingPage:
    violation_observation: ListingPageObservation | None = None
    violation_stop_reason: str | None = None
    violation_is_partial: bool = False
    page_contract: Any = None
    next_cursor: OfferTodayListingCursor | None = None
    terminal_empty_cursor_reuse: bool = False
    raw_rows: list[dict[str, Any]] | None = None
    raw_supplemental_rows: list[dict[str, Any]] | None = None
    parsed_rows: list[dict[str, Any]] | None = None
    parsed_supplemental_rows: list[dict[str, Any]] | None = None
    has_more: bool | None = None
    reported_total: int | None = None
    raw_result_row_count: int = 0
    non_job_cards_observed: int = 0
    recommendation_separator_seen: bool = False
    result_recommendation_mode: bool = False


def parse_listing_page_response(
    *,
    response: dict[str, Any],
    condition: OfferTodayListingCondition,
    page: int,
    attempt: int,
    fingerprint: str,
    classification: OfferTodayResponseClassification,
    latency_ms: int,
    session_mode: str,
    current_url: str,
    browser_context_hash: str | None,
    active_request_policy: OfferTodayListingRequestPolicy | None,
    active_endpoint_contract: Any,
    terminal_policy: ListingTerminalPolicy,
    cursor: OfferTodayListingCursor | None,
    initial_session_id: str | None,
    effective_page_size: int | None,
    awaiting_empty_confirmation: bool,
    v2_seen_job_ids: set[str],
    previous_page_contributed_result_ids: bool,
    previous_page_was_non_terminal: bool,
    result_recommendation_mode: bool,
) -> ParsedListingPage:
    """Validate response URL + cursor contract, split recommendation rows, and parse cards."""
    if active_endpoint_contract is not None:
        try:
            validate_offertoday_endpoint_response_url(
                active_endpoint_contract,
                current_url,
            )
        except OfferTodayCursorContractError as exc:
            observation = build_empty_observation(
                condition=condition,
                page=page,
                attempt=attempt,
                request_fingerprint=fingerprint,
                classification=classification,
                latency_ms=latency_ms,
                session_mode=session_mode,
                retry_reason=None,
                stop_reason="endpoint_contract_violation",
                response_url=current_url,
                cursor_evidence=(
                    _v2_page_evidence(
                        policy=active_request_policy,
                        condition=condition,
                        page=page,
                        attempt=attempt,
                        browser_context_hash=browser_context_hash,
                        cursor_input=cursor,
                        cursor_output=None,
                        response_page_size=None,
                        previously_seen_job_ids=v2_seen_job_ids,
                        awaiting_empty_confirmation=awaiting_empty_confirmation,
                        contract_error=exc.reason,
                    )
                    if active_request_policy is not None
                    else None
                ),
            )
            return ParsedListingPage(
                violation_observation=observation,
                violation_stop_reason="endpoint_contract_violation",
                result_recommendation_mode=result_recommendation_mode,
            )

    page_contract = None
    next_cursor: OfferTodayListingCursor | None = None
    terminal_empty_cursor_reuse = False
    raw_supplemental_rows: list[dict[str, Any]] = []
    if active_request_policy is not None:
        raw_response_data = response.get("data")
        allow_absent_terminal_cursor = (
            active_request_policy.requires_cursor
            and terminal_policy == RESULT_TERMINAL_POLICY_ID
            and awaiting_empty_confirmation
            and cursor is not None
            and isinstance(raw_response_data, Mapping)
            and raw_response_data.get("resultList") == []
        )
        try:
            page_contract = parse_offertoday_listing_page_result(
                response,
                require_cursor=active_request_policy.requires_cursor,
                allow_absent_cursor=allow_absent_terminal_cursor,
                expected_session_id=(
                    initial_session_id
                    if active_request_policy.requires_cursor
                    else None
                ),
                expected_effective_page_size=(
                    effective_page_size
                    if active_request_policy.requires_cursor
                    else None
                ),
                endpoint_contract_id=active_request_policy.endpoint_contract_id,
            )
        except OfferTodayCursorContractError as exc:
            raw_data = response.get("data")
            raw_page_size = (
                raw_data.get("pageSize") if isinstance(raw_data, Mapping) else None
            )
            response_page_size = (
                raw_page_size
                if isinstance(raw_page_size, int)
                and not isinstance(raw_page_size, bool)
                and raw_page_size > 0
                else None
            )
            cursor_fields = offertoday_listing_cursor_field_presence(response)
            source_collection_window = (
                exc.reason == "incomplete_cursor"
                and active_request_policy.requires_cursor
                and active_request_policy.variant_id == "production-it-cursor"
                and page == OFFERTODAY_SOURCE_COLLECTION_WINDOW_PAGE
                and previous_page_contributed_result_ids
                and previous_page_was_non_terminal
                and isinstance(raw_data, Mapping)
                and raw_data.get("resultList") == []
                and raw_data.get("suppleRcdList") in (None, [])
                and raw_data.get("hasMore") is True
                and response_page_size == effective_page_size
                and not cursor_fields.session_id
                and not cursor_fields.supple_page
                and not cursor_fields.supple_amount
                and not cursor_fields.supple_type
            )
            endpoint_violation = (
                active_endpoint_contract is not None
                and exc.reason
                in {
                    "unverified_cursor_contract",
                    "unexpected_search_cursor_fields",
                    "unexpected_search_supplemental_rows",
                }
            )
            violation_stop_reason = (
                "source_collection_window"
                if source_collection_window
                else (
                    "endpoint_contract_violation"
                    if endpoint_violation
                    else "cursor_contract_violation"
                )
            )
            observation = ListingPageObservation(
                condition_id=condition.condition_id,
                search_family=condition.search_family,
                category_id=condition.category_id,
                keyword=condition.keyword,
                endpoint=condition.endpoint,
                rcd_type=condition.rcd_type,
                page=page,
                attempt=attempt,
                request_fingerprint=fingerprint,
                classification=violation_stop_reason,
                api_code=classification.code,
                reported_total=None,
                has_more=None,
                row_count=0,
                missing_job_id_count=0,
                missing_encrypted_job_id_count=0,
                job_id_fallback_count=0,
                id_pairs=(),
                rows=(),
                identity_issues=(),
                identity_conflicts=(),
                latency_ms=latency_ms,
                session_mode=session_mode,
                retry_reason=None,
                stop_reason=violation_stop_reason,
                response_url=current_url,
                cursor_evidence=_v2_page_evidence(
                    policy=active_request_policy,
                    condition=condition,
                    page=page,
                    attempt=attempt,
                    browser_context_hash=browser_context_hash,
                    cursor_input=cursor,
                    cursor_output=None,
                    response_page_size=response_page_size,
                    response_cursor_fields=cursor_fields,
                    previously_seen_job_ids=v2_seen_job_ids,
                    awaiting_empty_confirmation=awaiting_empty_confirmation,
                    contract_error=exc.reason,
                ),
            )
            return ParsedListingPage(
                violation_observation=observation,
                violation_stop_reason=violation_stop_reason,
                violation_is_partial=source_collection_window,
                result_recommendation_mode=result_recommendation_mode,
            )
        raw_rows = list(page_contract.result_rows)
        raw_supplemental_rows = list(page_contract.supplemental_rows)
        has_more = page_contract.has_more
        reported_total = page_contract.reported_total
        next_cursor = page_contract.cursor
        terminal_empty_cursor_reuse = (
            allow_absent_terminal_cursor and next_cursor is None
        )
    else:
        parse_offertoday_listing_response(response)
        raw_data = response.get("data")
        if not isinstance(raw_data, Mapping):  # pragma: no cover
            raise AssertionError("success listing response requires data")
        raw_rows_value = raw_data.get("resultList")
        if not isinstance(raw_rows_value, list):  # pragma: no cover
            raise AssertionError("success listing response requires resultList")
        raw_rows = raw_rows_value
        raw_has_more = raw_data.get("hasMore")
        has_more = raw_has_more if isinstance(raw_has_more, bool) else None
        raw_total = raw_data.get("total")
        reported_total = (
            raw_total
            if isinstance(raw_total, int) and not isinstance(raw_total, bool)
            else None
        )

    raw_result_row_count = len(raw_rows)
    non_job_cards_observed = sum(
        is_offertoday_non_job_listing_card(row) for row in raw_rows
    )
    recommendation_separator_seen = False
    next_recommendation_mode = result_recommendation_mode
    if next_recommendation_mode:
        raw_supplemental_rows.extend(
            row for row in raw_rows if not is_offertoday_non_job_listing_card(row)
        )
        raw_rows = []
    else:
        separator_index = next(
            (
                index
                for index, row in enumerate(raw_rows)
                if _is_offertoday_recommendation_separator(row)
            ),
            None,
        )
        if separator_index is not None:
            recommendation_separator_seen = True
            next_recommendation_mode = True
            raw_supplemental_rows.extend(
                row
                for row in raw_rows[separator_index + 1 :]
                if not is_offertoday_non_job_listing_card(row)
            )
            raw_rows = raw_rows[:separator_index]

    parsed_supplemental_rows = parse_offertoday_listing_rows(raw_supplemental_rows)
    parsed_rows = parse_offertoday_listing_rows(
        [row for row in raw_rows if not is_offertoday_non_job_listing_card(row)]
    )

    return ParsedListingPage(
        page_contract=page_contract,
        next_cursor=next_cursor,
        terminal_empty_cursor_reuse=terminal_empty_cursor_reuse,
        raw_rows=raw_rows,
        raw_supplemental_rows=raw_supplemental_rows,
        parsed_rows=parsed_rows,
        parsed_supplemental_rows=parsed_supplemental_rows,
        has_more=has_more,
        reported_total=reported_total,
        raw_result_row_count=raw_result_row_count,
        non_job_cards_observed=non_job_cards_observed,
        recommendation_separator_seen=recommendation_separator_seen,
        result_recommendation_mode=next_recommendation_mode,
    )


@dataclass(slots=True)
class PageEvaluationResult:
    attempt_stop_reason: str | None
    condition_stop_reason: str | None
    condition_is_complete: bool
    condition_is_partial: bool
    awaiting_empty_confirmation: bool
    result_empty_confirmation_count: int
    consecutive_no_growth_pages: int
    terminal_signal: bool
    page_contract_violation: bool
    stall_restart_requested: bool
    restart_transport: Callable[[], Any] | None
    observation_classification: str


def evaluate_page_transition(
    *,
    parsed_page: ParsedListingPage,
    reconciliation: PageReconciliationResult,
    classification: OfferTodayResponseClassification,
    stop_policy: ListingStopPolicy,
    active_request_policy: OfferTodayListingRequestPolicy | None,
    active_endpoint_contract: Any,
    terminal_policy: ListingTerminalPolicy,
    transport: Any,
    page: int,
    cursor: OfferTodayListingCursor | None,
    awaiting_empty_confirmation: bool,
    result_empty_confirmation_count: int,
    consecutive_no_growth_pages: int,
    stall_restart_count: int,
) -> PageEvaluationResult:
    """Evaluate exhaustion, stall recovery, page-cap, and contract violation transitions."""
    raw_rows = parsed_page.raw_rows or []
    raw_supplemental_rows = parsed_page.raw_supplemental_rows or []
    has_more = parsed_page.has_more
    next_cursor = parsed_page.next_cursor

    has_any_rows = bool(raw_rows or raw_supplemental_rows)
    is_nonempty_confirmation = (
        terminal_policy != RESULT_TERMINAL_POLICY_ID
        and awaiting_empty_confirmation
        and has_any_rows
    )
    terminal_contract_verified = (
        active_endpoint_contract is None or active_endpoint_contract.terminal_verified
    )
    terminal_signal = terminal_contract_verified and (
        (
            not raw_rows
            if terminal_policy == RESULT_TERMINAL_POLICY_ID
            else not has_any_rows
        )
        or has_more is False
        or parsed_page.recommendation_separator_seen
    )
    next_empty_count = result_empty_confirmation_count
    result_cohort_exhaustion = False
    if terminal_policy == RESULT_TERMINAL_POLICY_ID:
        if raw_rows:
            next_empty_count = 0
        else:
            cursor_continues = parsed_page.terminal_empty_cursor_reuse or (
                next_cursor is not None
                and (
                    (cursor is None and page == 1)
                    or (
                        cursor is not None
                        and next_cursor.session_id == cursor.session_id
                        and next_cursor.cursor_hash != cursor.cursor_hash
                    )
                )
            )
            next_empty_count = next_empty_count + 1 if cursor_continues else 0
        result_cohort_exhaustion = (
            next_empty_count >= RESULT_TERMINAL_CONFIRMATION_PAGE_COUNT
        )

    if reconciliation.page_new_result_job_ids:
        next_no_growth = 0
    elif has_more is True:
        next_no_growth = consecutive_no_growth_pages + 1
    else:
        next_no_growth = 0

    natural_exhaustion = (
        terminal_policy != RESULT_TERMINAL_POLICY_ID
        and awaiting_empty_confirmation
        and not has_any_rows
    ) or (not stop_policy.require_empty_confirmation and terminal_signal)
    page_contract_violation = (
        active_request_policy is not None and is_nonempty_confirmation
    )
    stall_detected = (
        stop_policy.stall_no_growth_page_count is not None
        and has_more is True
        and next_no_growth >= stop_policy.stall_no_growth_page_count
        and not result_cohort_exhaustion
        and not natural_exhaustion
    )

    stall_restart_requested = False
    restart_transport = None
    attempt_stop_reason: str | None = None
    condition_stop_reason: str | None = None
    condition_is_complete = False
    condition_is_partial = False
    next_awaiting_empty = awaiting_empty_confirmation

    if reconciliation.page_conflicts:
        attempt_stop_reason = "identity_conflict"
        condition_stop_reason = "identity_conflict"
    elif reconciliation.page_issues:
        attempt_stop_reason = "identity_issue"
        condition_stop_reason = "identity_issue"
    elif page_contract_violation:
        attempt_stop_reason = "cursor_contract_violation"
        condition_stop_reason = "cursor_contract_violation"
    elif (
        stop_policy.unique_job_cap is not None
        and reconciliation.candidate_accepted_job_count >= stop_policy.unique_job_cap
    ):
        attempt_stop_reason = "target_cap"
        condition_stop_reason = "target_cap"
    elif result_cohort_exhaustion:
        attempt_stop_reason = "result_cohort_exhaustion"
        condition_stop_reason = "result_cohort_exhaustion"
        condition_is_complete = True
    elif natural_exhaustion:
        attempt_stop_reason = "natural_exhaustion"
        condition_stop_reason = "natural_exhaustion"
        condition_is_complete = True
    elif stall_detected:
        restart_transport = getattr(transport, "restart_after_stalled_query", None)
        if not callable(restart_transport):
            restart_transport = getattr(transport, "restart_after_browser_loss", None)
        if (
            callable(restart_transport)
            and stall_restart_count < stop_policy.max_stall_restarts_per_condition
        ):
            attempt_stop_reason = "stalled_query_restart"
            stall_restart_requested = True
        else:
            attempt_stop_reason = "stalled_after_session_recovery"
            condition_stop_reason = "stalled_after_session_recovery"
            condition_is_partial = True
    else:
        if next_awaiting_empty:
            next_awaiting_empty = False
        if terminal_signal:
            next_awaiting_empty = True

        if page >= stop_policy.max_pages_per_condition:
            attempt_stop_reason = "page_cap"
            condition_stop_reason = "page_cap"
            condition_is_partial = (
                stop_policy.page_cap_behavior == "retain-and-continue"
            )
        else:
            attempt_stop_reason = None

    if reconciliation.page_conflicts:
        observation_classification = "identity_conflict"
    elif reconciliation.page_issues:
        observation_classification = "identity_issue"
    elif is_nonempty_confirmation:
        observation_classification = "contract_anomaly"
    else:
        observation_classification = classification.kind.value

    return PageEvaluationResult(
        attempt_stop_reason=attempt_stop_reason,
        condition_stop_reason=condition_stop_reason,
        condition_is_complete=condition_is_complete,
        condition_is_partial=condition_is_partial,
        awaiting_empty_confirmation=next_awaiting_empty,
        result_empty_confirmation_count=next_empty_count,
        consecutive_no_growth_pages=next_no_growth,
        terminal_signal=terminal_signal,
        page_contract_violation=page_contract_violation,
        stall_restart_requested=stall_restart_requested,
        restart_transport=restart_transport,
        observation_classification=observation_classification,
    )
