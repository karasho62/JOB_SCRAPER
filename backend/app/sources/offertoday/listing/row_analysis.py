"""Row classifiers, identity conflict reconciliation, and v2 cursor evidence."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Literal

from app.sources.offertoday.detail_identity import (
    OfferTodayDetailIdentity,
    OfferTodayEncryptedJobIdSource,
    OfferTodayIdentityError,
    build_offertoday_identity_authority_index,
    resolve_offertoday_listing_identity,
)
from app.sources.offertoday.listing.models import (
    ListingIdentityConflict,
    ListingIdentityIssue,
    ListingRowEvidence,
    ListingRunState,
    OfferTodayIdentityPair,
    OfferTodayListingCondition,
    _ListingRowIdentityAnalysis,
)
from app.sources.offertoday.listing_contract import (
    OfferTodayListingCursor,
    OfferTodayListingCursorFieldPresence,
    OfferTodayListingIdentityEvidenceV2,
    OfferTodayListingPageEvidenceV2,
    OfferTodayListingRequestPolicy,
)


def _classify_title_language(
    title: str,
) -> Literal["zh", "en", "mixed", "other"]:
    has_english = any("a" <= character.lower() <= "z" for character in title)
    has_chinese = any(
        "\u3400" <= character <= "\u4dbf"
        or "\u4e00" <= character <= "\u9fff"
        or "\uf900" <= character <= "\ufaff"
        for character in title
    )
    if has_english and has_chinese:
        return "mixed"
    if has_chinese:
        return "zh"
    if has_english:
        return "en"
    return "other"


def _analyze_raw_identity_value(
    value: Any,
    *,
    missing_reason: str,
    invalid_reason: str,
) -> tuple[str | None, str | None]:
    if value is None:
        return None, missing_reason
    if not isinstance(value, str):
        return None, invalid_reason
    normalized = value.strip()
    if not normalized:
        return None, missing_reason
    return normalized, None


def _job_function_codes(job_functions: Any) -> tuple[str, ...]:
    codes: list[str] = []
    seen: set[str] = set()

    def add_code(value: Any) -> None:
        code = str(value or "").strip()
        if not code or code in seen:
            return
        seen.add(code)
        codes.append(code)

    if not isinstance(job_functions, list):
        return ()
    for job_function in job_functions:
        if not isinstance(job_function, Mapping):
            continue
        add_code(job_function.get("code"))
        children = job_function.get("children")
        if not isinstance(children, list):
            continue
        for child in children:
            if isinstance(child, Mapping):
                add_code(child.get("code"))
    return tuple(codes)


def _is_offertoday_recommendation_separator(row: Any) -> bool:
    if not isinstance(row, Mapping):
        return False

    def is_exact_int(value: Any) -> bool:
        return isinstance(value, int) and not isinstance(value, bool)

    return (
        is_exact_int(row.get("cardType"))
        and row.get("cardType") == 3
        and is_exact_int(row.get("separateLineCode"))
        and isinstance(row.get("separateDesc"), str)
        and bool(row["separateDesc"].strip())
        and isinstance(row.get("actionList"), list)
    )


def _is_offertoday_empty_state_card(row: Any) -> bool:
    if not isinstance(row, Mapping):
        return False

    def is_exact_int(value: Any) -> bool:
        return isinstance(value, int) and not isinstance(value, bool)

    return (
        is_exact_int(row.get("cardType"))
        and row.get("cardType") == 2
        and is_exact_int(row.get("emptyCardType"))
        and isinstance(row.get("imageUrl"), str)
        and bool(row["imageUrl"].strip())
    )


def is_offertoday_non_job_listing_card(row: Any) -> bool:
    """Recognize explicit source UI-card envelopes, not missing IDs alone."""
    if not isinstance(row, Mapping):
        return False

    def is_exact_int(value: Any) -> bool:
        return isinstance(value, int) and not isinstance(value, bool)

    is_banner_card = (
        is_exact_int(row.get("cardType"))
        and row.get("cardType") == 1
        and is_exact_int(row.get("bannerType"))
        and is_exact_int(row.get("bannerCode"))
    )
    return (
        is_banner_card
        or _is_offertoday_empty_state_card(row)
        or _is_offertoday_recommendation_separator(row)
    )


def _analyze_listing_row(
    parsed_row: dict[str, Any],
) -> _ListingRowIdentityAnalysis:
    raw_data = parsed_row.get("raw_data")
    raw_data = raw_data if isinstance(raw_data, Mapping) else {}
    raw_job_id, job_issue_reason = _analyze_raw_identity_value(
        raw_data.get("jobId"),
        missing_reason="missing_job_id",
        invalid_reason="invalid_job_id",
    )
    observed_encrypted_job_id, encrypted_issue_reason = _analyze_raw_identity_value(
        raw_data.get("encryptJobId"),
        missing_reason="missing_encrypted_job_id",
        invalid_reason="invalid_encrypted_job_id",
    )
    identity: OfferTodayDetailIdentity | None = None
    resolver_issue: ListingIdentityIssue | None = None
    try:
        identity = resolve_offertoday_listing_identity(raw_data)
    except OfferTodayIdentityError as exc:
        resolver_issue = ListingIdentityIssue(
            job_id=raw_job_id,
            encrypted_job_id=observed_encrypted_job_id,
            reason=exc.classification,
        )
    title = str(parsed_row.get("title") or "").strip()
    evidence = ListingRowEvidence(
        job_id=identity.job_id if identity is not None else raw_job_id,
        encrypted_job_id=(
            identity.encrypted_job_id
            if identity is not None
            else observed_encrypted_job_id
        ),
        encrypted_job_id_source=(
            identity.encrypted_job_id_source if identity is not None else None
        ),
        observed_encrypted_job_id=observed_encrypted_job_id,
        title=title,
        job_function_codes=_job_function_codes(parsed_row.get("job_functions")),
        title_language=_classify_title_language(title),
        api_language="zh_HK",
    )
    return _ListingRowIdentityAnalysis(
        identity=identity,
        evidence=evidence,
        issue=resolver_issue,
        job_id_issue_reason=job_issue_reason,
        encrypted_job_id_issue_reason=encrypted_issue_reason,
    )


def _v2_page_evidence(
    *,
    policy: OfferTodayListingRequestPolicy,
    condition: OfferTodayListingCondition,
    page: int,
    attempt: int,
    browser_context_hash: str | None,
    cursor_input: OfferTodayListingCursor | None,
    cursor_output: OfferTodayListingCursor | None,
    response_page_size: int | None,
    response_cursor_fields: OfferTodayListingCursorFieldPresence | None = None,
    result_job_ids: Sequence[str] = (),
    supplemental_job_ids: Sequence[str] = (),
    result_identity_pairs: Sequence[OfferTodayListingIdentityEvidenceV2] = (),
    supplemental_identity_pairs: Sequence[
        OfferTodayListingIdentityEvidenceV2
    ] = (),
    result_row_count: int | None = None,
    supplemental_row_count: int | None = None,
    previously_seen_job_ids: set[str] | None = None,
    terminal_signal: bool = False,
    awaiting_empty_confirmation: bool = False,
    contract_error: str | None = None,
) -> OfferTodayListingPageEvidenceV2:
    result_ids = tuple(str(value) for value in result_job_ids if str(value))
    supplemental_ids = tuple(
        str(value) for value in supplemental_job_ids if str(value)
    )
    all_ids = (*result_ids, *supplemental_ids)
    seen = set(previously_seen_job_ids or ())
    page_ids = set(all_ids)
    new_ids = page_ids - seen
    effective_page_size = (
        cursor_output.effective_page_size
        if cursor_output is not None
        else response_page_size
    )
    session_continuity: Literal[
        "not_applicable",
        "initial",
        "continued",
        "violation",
        "unavailable",
    ]
    if policy.pagination_mode == "stateless-control":
        session_continuity = "not_applicable"
    elif contract_error is not None:
        session_continuity = (
            "violation"
            if contract_error in {"session_rollover", "page_size_drift"}
            else "unavailable"
        )
    elif cursor_output is None:
        session_continuity = "unavailable"
    elif cursor_input is None:
        session_continuity = "initial"
    elif cursor_input.session_id == cursor_output.session_id:
        session_continuity = "continued"
    else:  # pragma: no cover - parser rejects rollover first
        session_continuity = "violation"
    resolved_result_row_count = (
        len(result_ids) if result_row_count is None else result_row_count
    )
    resolved_supplemental_row_count = (
        len(supplemental_ids)
        if supplemental_row_count is None
        else supplemental_row_count
    )
    full_row_count = resolved_result_row_count + resolved_supplemental_row_count
    return OfferTodayListingPageEvidenceV2(
        protocol_version=policy.protocol_version,
        variant_id=policy.variant_id,
        repeat_index=policy.repeat_index,
        condition_restart_index=policy.condition_restart_index,
        condition_execution_id=policy.condition_execution_id(condition.condition_id),
        logical_request_id=policy.logical_request_id(condition.condition_id, page),
        physical_attempt_id=policy.physical_attempt_id(
            condition.condition_id,
            page,
            attempt,
        ),
        browser_context_hash=browser_context_hash,
        pagination_mode=policy.pagination_mode,
        browser_lifecycle=policy.browser_lifecycle,
        requested_page_size=policy.requested_page_size,
        response_page_size=response_page_size,
        effective_page_size=effective_page_size,
        cursor_input=cursor_input.to_evidence() if cursor_input is not None else None,
        cursor_output=(
            cursor_output.to_evidence() if cursor_output is not None else None
        ),
        response_cursor_fields=(
            response_cursor_fields
            if response_cursor_fields is not None
            else OfferTodayListingCursorFieldPresence(
                session_id=False,
                supple_page=False,
                supple_amount=False,
                supple_type=False,
                page_size=False,
            )
        ),
        session_continuity=session_continuity,
        result_row_count=resolved_result_row_count,
        supplemental_row_count=resolved_supplemental_row_count,
        result_job_ids=result_ids,
        supplemental_job_ids=supplemental_ids,
        result_identity_pairs=tuple(result_identity_pairs),
        supplemental_identity_pairs=tuple(supplemental_identity_pairs),
        cohort_overlap_job_ids=tuple(sorted(set(result_ids) & set(supplemental_ids))),
        new_job_id_count=len(new_ids),
        duplicate_job_id_count=max(0, len(all_ids) - len(new_ids)),
        zero_new_full_page=(
            effective_page_size is not None
            and full_row_count >= effective_page_size
            and not new_ids
        ),
        terminal_signal=terminal_signal,
        awaiting_empty_confirmation=awaiting_empty_confirmation,
        contract_error=contract_error,
    )


@dataclass(slots=True)
class PageReconciliationResult:
    row_analyses: tuple[_ListingRowIdentityAnalysis, ...]
    row_evidence: tuple[ListingRowEvidence, ...]
    page_issues: list[ListingIdentityIssue]
    page_conflicts: list[ListingIdentityConflict]
    supplemental_page_issues: list[ListingIdentityIssue]
    supplemental_page_conflicts: list[ListingIdentityConflict]
    page_deferrals: list[tuple[tuple[str, ...], tuple[str, ...], str]]
    identity_updates: dict[str, OfferTodayDetailIdentity]
    accepted_updates: set[str]
    candidate_accepted_job_count: int
    page_rejected_job_ids: set[str]
    page_pairs: list[OfferTodayIdentityPair]
    stage_rows: list[dict[str, Any]]
    stage_identity_values: list[tuple[str, str, OfferTodayEncryptedJobIdSource]]
    result_evidence_job_ids: tuple[str, ...]
    page_result_job_ids: set[str]
    page_new_result_job_ids: set[str]
    supplemental_evidence_job_ids: tuple[str, ...]
    result_identity_evidence: tuple[OfferTodayListingIdentityEvidenceV2, ...]
    supplemental_identity_evidence: tuple[OfferTodayListingIdentityEvidenceV2, ...]


def reconcile_page_rows(
    *,
    parsed_rows: list[dict[str, Any]],
    parsed_supplemental_rows: list[dict[str, Any]],
    raw_supplemental_row_count: int,
    run_state: ListingRunState,
    condition_seen_result_job_ids: set[str],
) -> PageReconciliationResult:
    """Analyze result & supplemental rows, detect identity conflicts, and collect stageable rows."""
    row_analyses = tuple(_analyze_listing_row(row) for row in parsed_rows)
    supplemental_row_analyses = tuple(
        _analyze_listing_row(row) for row in parsed_supplemental_rows
    )
    row_evidence = tuple(analysis.evidence for analysis in row_analyses)
    page_ordered_job_ids: list[str] = []
    page_ordered_job_id_set: set[str] = set()
    result_page_job_ids: set[str] = set()
    page_issues: list[ListingIdentityIssue] = []
    page_conflicts: list[ListingIdentityConflict] = []
    supplemental_page_issues: list[ListingIdentityIssue] = []
    supplemental_page_conflicts: list[ListingIdentityConflict] = []
    page_conflict_keys: set[tuple[tuple[str, ...], tuple[str, ...], str]] = set()
    page_deferrals: list[tuple[tuple[str, ...], tuple[str, ...], str]] = []
    page_deferral_keys: set[tuple[tuple[str, ...], tuple[str, ...], str]] = set()
    identity_updates: dict[str, OfferTodayDetailIdentity] = {}
    page_identities_by_job: dict[str, list[OfferTodayDetailIdentity]] = {}
    accepted_updates: set[str] = set()
    page_rejected_job_ids: set[str] = set()
    supplemental_identities_by_job: dict[str, list[OfferTodayDetailIdentity]] = {}

    def add_deferral(
        job_ids: tuple[str, ...],
        encrypted_job_ids: tuple[str, ...],
        reason: str,
    ) -> None:
        key = (job_ids, encrypted_job_ids, reason)
        if key in page_deferral_keys:
            return
        page_deferral_keys.add(key)
        page_deferrals.append(key)

    def add_conflict(conflict: ListingIdentityConflict) -> None:
        normalized_conflict = ListingIdentityConflict(
            job_ids=tuple(sorted(conflict.job_ids)),
            encrypted_job_ids=tuple(sorted(conflict.encrypted_job_ids)),
            reason=conflict.reason,
        )
        key = (
            normalized_conflict.job_ids,
            normalized_conflict.encrypted_job_ids,
            normalized_conflict.reason,
        )
        if key not in page_conflict_keys:
            page_conflict_keys.add(key)
            page_conflicts.append(normalized_conflict)
            add_deferral(*key)
        if key not in run_state.identity_conflict_keys:
            run_state.identity_conflict_keys.add(key)
            run_state.identity_conflicts.append(normalized_conflict)

    for analysis in row_analyses:
        evidence = analysis.evidence
        job_id = evidence.job_id
        if job_id is not None and job_id not in run_state.ordered_job_id_set:
            run_state.ordered_job_id_set.add(job_id)
            run_state.ordered_job_ids.append(job_id)
        if job_id is not None and job_id not in page_ordered_job_id_set:
            page_ordered_job_id_set.add(job_id)
            page_ordered_job_ids.append(job_id)
            result_page_job_ids.add(job_id)

        if analysis.issue is not None:
            issue = analysis.issue
            page_issues.append(issue)
            run_state.identity_issues.append(issue)
            if job_id is not None:
                page_rejected_job_ids.add(job_id)
                known_identity = run_state.job_to_identity.get(job_id)
                if known_identity is not None:
                    add_deferral(
                        (job_id,),
                        (known_identity.encrypted_job_id,),
                        issue.reason,
                    )
            continue

        identity = analysis.identity
        if identity is None:  # pragma: no cover - resolver invariant
            raise AssertionError("valid listing row requires resolved identity")
        page_identities_by_job.setdefault(identity.job_id, []).append(identity)

    for analysis in supplemental_row_analyses:
        if analysis.issue is not None:
            supplemental_page_issues.append(analysis.issue)
            continue
        identity = analysis.identity
        if identity is None:  # pragma: no cover - resolver invariant
            continue
        supplemental_identities_by_job.setdefault(identity.job_id, []).append(identity)

    supplemental_conflicted_job_ids: set[str] = set()
    supplemental_conflict_reason_by_job: dict[str, str] = {}
    for job_id, identities in supplemental_identities_by_job.items():
        route_ids = {identity.encrypted_job_id for identity in identities}
        current_identity = run_state.job_to_identity.get(job_id)
        if current_identity is not None:
            route_ids.add(current_identity.encrypted_job_id)
        route_ids.update(
            identity.encrypted_job_id
            for identity in page_identities_by_job.get(job_id, [])
        )
        if len(route_ids) > 1:
            supplemental_conflicted_job_ids.add(job_id)
            supplemental_conflict_reason_by_job[job_id] = (
                "supplemental_job_id_to_multiple_encrypted_ids"
            )

    # Supplemental evidence is checked against every observed route on the
    # current page, including a fallback superseded by an explicit identity.
    observed_routes: dict[str, set[str]] = {}
    if supplemental_identities_by_job:
        for result_job_id, result_identities in page_identities_by_job.items():
            for result_identity in result_identities:
                observed_routes.setdefault(result_identity.encrypted_job_id, set()).add(
                    result_job_id
                )
    supplemental_route_to_jobs: dict[str, set[str]] = {}
    for job_id, identities in supplemental_identities_by_job.items():
        for identity in identities:
            supplemental_route_to_jobs.setdefault(
                identity.encrypted_job_id, set()
            ).add(job_id)
            route = identity.encrypted_job_id
            owner = run_state.job_by_route.get(route)
            if (owner is not None and owner != job_id) or any(
                other != job_id for other in observed_routes.get(route, ())
            ):
                supplemental_conflicted_job_ids.add(job_id)
                supplemental_conflict_reason_by_job[job_id] = (
                    "supplemental_one_encrypted_id_to_multiple_job_ids"
                )
    for job_ids in supplemental_route_to_jobs.values():
        if len(job_ids) > 1:
            for job_id in job_ids:
                supplemental_conflicted_job_ids.add(job_id)
                supplemental_conflict_reason_by_job.setdefault(
                    job_id,
                    "supplemental_one_encrypted_id_to_multiple_job_ids",
                )
    for job_id in sorted(supplemental_conflicted_job_ids):
        identities = supplemental_identities_by_job[job_id]
        supplemental_page_conflicts.append(
            ListingIdentityConflict(
                job_ids=(job_id,),
                encrypted_job_ids=tuple(
                    sorted({identity.encrypted_job_id for identity in identities})
                ),
                reason=supplemental_conflict_reason_by_job[job_id],
            )
        )

    valid_supplemental_job_ids = tuple(
        job_id
        for job_id in supplemental_identities_by_job
        if job_id not in supplemental_conflicted_job_ids
    )
    for job_id in valid_supplemental_job_ids:
        if job_id not in run_state.supplemental_job_id_set:
            run_state.supplemental_job_id_set.add(job_id)
            run_state.supplemental_job_ids.append(job_id)
    run_state.supplemental_rows_observed += raw_supplemental_row_count
    run_state.supplemental_identity_issue_count += (
        len(supplemental_page_issues) + len(supplemental_page_conflicts)
    )

    for job_id in page_ordered_job_ids:
        page_identities = page_identities_by_job.get(job_id)
        if not page_identities:
            continue
        current = run_state.job_to_identity.get(job_id)
        authority_inputs = tuple(
            ([current] if current is not None else []) + page_identities
        )
        authority_index = build_offertoday_identity_authority_index(authority_inputs)
        reason = authority_index.conflict_reason_by_job.get(job_id)
        if reason is not None:
            add_conflict(
                ListingIdentityConflict(
                    job_ids=(job_id,),
                    encrypted_job_ids=authority_index.explicit_ids_by_job[job_id],
                    reason=reason,
                )
            )
            page_rejected_job_ids.add(job_id)
            continue
        identity_updates[job_id] = (
            authority_index.authoritative_identity_by_job[job_id]
        )
        if (
            job_id in result_page_job_ids
            and job_id not in run_state.deferred_job_ids
        ):
            accepted_updates.add(job_id)

    # Prior accepted routes are unique. Only a changed route can introduce a
    # collision. Account for the old owner moving away in this same batch.
    changed_routes: dict[str, set[str]] = {}
    for job_id, identity in identity_updates.items():
        changed_routes.setdefault(identity.encrypted_job_id, set()).add(job_id)
    for encrypted_job_id, job_ids in sorted(changed_routes.items()):
        owner = run_state.job_by_route.get(encrypted_job_id)
        if owner is not None and owner not in identity_updates:
            job_ids.add(owner)
        if len(job_ids) > 1:
            add_conflict(
                ListingIdentityConflict(
                    job_ids=tuple(sorted(job_ids)),
                    encrypted_job_ids=(encrypted_job_id,),
                    reason="one_encrypted_id_to_multiple_job_ids",
                )
            )

    for conflict in page_conflicts:
        for conflicted_job_id in conflict.job_ids:
            page_rejected_job_ids.add(conflicted_job_id)
            accepted_updates.discard(conflicted_job_id)

    page_pairs = [
        OfferTodayIdentityPair(
            job_id=identity.job_id,
            encrypted_job_id=identity.encrypted_job_id,
            encrypted_job_id_source=identity.encrypted_job_id_source,
        )
        for job_id in page_ordered_job_ids
        if job_id not in page_rejected_job_ids
        and (identity := identity_updates.get(job_id)) is not None
    ]

    stage_rows: list[dict[str, Any]] = []
    stage_identity_values: list[
        tuple[str, str, OfferTodayEncryptedJobIdSource]
    ] = []
    page_stage_identity_values: set[
        tuple[str, str, OfferTodayEncryptedJobIdSource]
    ] = set()
    if not page_issues and not page_conflicts:
        for parsed_row, analysis in zip(parsed_rows, row_analyses, strict=False):
            identity = analysis.identity
            if identity is None:
                continue
            identity_key = (
                identity.job_id,
                identity.encrypted_job_id,
                identity.encrypted_job_id_source,
            )
            if (
                identity_key in run_state.staged_identity_values
                or identity_key in page_stage_identity_values
            ):
                continue
            page_stage_identity_values.add(identity_key)
            stage_identity_values.append(identity_key)
            stage_rows.append(parsed_row)

    result_evidence_job_ids = tuple(
        analysis.evidence.job_id
        for analysis in row_analyses
        if analysis.evidence.job_id is not None
    )
    page_result_job_ids = set(result_evidence_job_ids)
    page_new_result_job_ids = page_result_job_ids - condition_seen_result_job_ids
    supplemental_evidence_job_ids = tuple(
        job_id for job_id in valid_supplemental_job_ids
    )
    result_identity_evidence = tuple(
        OfferTodayListingIdentityEvidenceV2(
            job_id=analysis.identity.job_id,
            encrypted_job_id=analysis.identity.encrypted_job_id,
            encrypted_job_id_source=analysis.identity.encrypted_job_id_source,
        )
        for analysis in row_analyses
        if analysis.identity is not None
    )
    supplemental_identity_evidence = tuple(
        OfferTodayListingIdentityEvidenceV2(
            job_id=identity.job_id,
            encrypted_job_id=identity.encrypted_job_id,
            encrypted_job_id_source=identity.encrypted_job_id_source,
        )
        for job_id in valid_supplemental_job_ids
        for identity in supplemental_identities_by_job[job_id][:1]
    )

    return PageReconciliationResult(
        row_analyses=row_analyses,
        row_evidence=row_evidence,
        page_issues=page_issues,
        page_conflicts=page_conflicts,
        supplemental_page_issues=supplemental_page_issues,
        supplemental_page_conflicts=supplemental_page_conflicts,
        page_deferrals=page_deferrals,
        identity_updates=identity_updates,
        accepted_updates=accepted_updates,
        candidate_accepted_job_count=(
            len(run_state.accepted_job_ids)
            + len(accepted_updates - run_state.accepted_job_ids)
        ),
        page_rejected_job_ids=page_rejected_job_ids,
        page_pairs=page_pairs,
        stage_rows=stage_rows,
        stage_identity_values=stage_identity_values,
        result_evidence_job_ids=result_evidence_job_ids,
        page_result_job_ids=page_result_job_ids,
        page_new_result_job_ids=page_new_result_job_ids,
        supplemental_evidence_job_ids=supplemental_evidence_job_ids,
        result_identity_evidence=result_identity_evidence,
        supplemental_identity_evidence=supplemental_identity_evidence,
    )
