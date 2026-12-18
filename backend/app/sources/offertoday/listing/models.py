"""DTOs, policies, protocols, and shared state for OfferToday listing runs."""

from __future__ import annotations

import hashlib
import json
import math
from collections.abc import Iterable, Mapping
from dataclasses import asdict, dataclass, field, is_dataclass
from enum import StrEnum
from typing import Any, Literal, Protocol
from uuid import UUID

from pydantic import TypeAdapter

from app.sources.offertoday.constants import _validate_offertoday_rcd_type
from app.sources.offertoday.detail_identity import (
    OfferTodayDetailIdentity,
    OfferTodayEncryptedJobIdSource,
)
from app.sources.offertoday.listing_contract import (
    OfferTodayListingPageEvidenceV2,
    OfferTodayListingTransportResult,
)
from app.sources.offertoday.response_policy import (
    OfferTodayResponseClassification,
    OfferTodayResponseKind,
)

_MAX_BROWSER_CONTEXT_RESTARTS_PER_CONDITION = 1
ENVELOPE_TERMINAL_POLICY_ID: Literal["cursor-terminal-empty-confirmation-v1"] = (
    "cursor-terminal-empty-confirmation-v1"
)
RESULT_TERMINAL_POLICY_ID: Literal["result-transition-confirmation-v1"] = (
    "result-transition-confirmation-v1"
)
RESULT_TERMINAL_CONFIRMATION_PAGE_COUNT = 2
OFFERTODAY_SOURCE_COLLECTION_WINDOW_PAGE = 46
ListingTerminalPolicy = Literal[
    "cursor-terminal-empty-confirmation-v1",
    "result-transition-confirmation-v1",
]
ListingPageCapBehavior = Literal["reject", "retain-and-continue"]


@dataclass(frozen=True, slots=True)
class OfferTodayListingCondition:
    search_family: str
    category_id: int | None
    keyword: str
    endpoint: Literal["search", "browse"]
    rcd_type: int | None = 7

    def __post_init__(self) -> None:
        if self.endpoint not in ("search", "browse"):
            raise ValueError("endpoint must be 'search' or 'browse'")
        _validate_offertoday_rcd_type(self.rcd_type)

    @property
    def condition_id(self) -> str:
        canonical_json = json.dumps(
            {
                "category_id": self.category_id,
                "endpoint": self.endpoint,
                "keyword": self.keyword,
                "rcd_type": self.rcd_type,
                "search_family": self.search_family,
            },
            ensure_ascii=True,
            separators=(",", ":"),
            sort_keys=True,
        )
        return hashlib.sha256(canonical_json.encode()).hexdigest()


@dataclass(frozen=True, slots=True)
class ListingStopPolicy:
    max_pages_per_condition: int
    run_page_cap: int | None = None
    unique_job_cap: int | None = None
    require_empty_confirmation: bool = True
    page_cap_behavior: ListingPageCapBehavior = "reject"
    stall_no_growth_page_count: int | None = None
    max_stall_restarts_per_condition: int = 1

    def __post_init__(self) -> None:
        if self.max_pages_per_condition < 1:
            raise ValueError("max_pages_per_condition must be >= 1")
        if self.run_page_cap is not None and self.run_page_cap < 1:
            raise ValueError("run_page_cap must be >= 1")
        if self.page_cap_behavior not in {"reject", "retain-and-continue"}:
            raise ValueError(
                "page_cap_behavior must be 'reject' or 'retain-and-continue'"
            )
        if (
            self.stall_no_growth_page_count is not None
            and self.stall_no_growth_page_count < 1
        ):
            raise ValueError("stall_no_growth_page_count must be positive")
        if self.max_stall_restarts_per_condition < 0:
            raise ValueError("max_stall_restarts_per_condition cannot be negative")


@dataclass(frozen=True, slots=True)
class ListingRetryPolicy:
    max_attempts_per_page: int = 3
    retry_delays_seconds: tuple[float, ...] = (1.0, 2.0)
    page_delay_seconds: float = 0.0
    page_delay_range_seconds: tuple[float, float] | None = None
    burst_size: int = 0
    burst_pause_seconds: float = 0.0

    def __post_init__(self) -> None:
        if self.max_attempts_per_page < 1:
            raise ValueError("max_attempts_per_page must be >= 1")
        if self.page_delay_range_seconds is not None:
            lower, upper = self.page_delay_range_seconds
            if (
                type(lower) not in (int, float)
                or type(upper) not in (int, float)
                or not math.isfinite(lower)
                or not math.isfinite(upper)
                or lower < 0
                or upper < 0
                or lower > upper
            ):
                raise ValueError(
                    "page_delay_range_seconds must contain finite non-negative "
                    "values with lower <= upper"
                )


@dataclass(frozen=True, slots=True)
class OfferTodayIdentityPair:
    job_id: str
    encrypted_job_id: str
    encrypted_job_id_source: OfferTodayEncryptedJobIdSource = "encryptJobId"


@dataclass(frozen=True, slots=True)
class ListingIdentityIssue:
    job_id: str | None
    encrypted_job_id: str | None
    reason: str


@dataclass(frozen=True, slots=True)
class ListingRowEvidence:
    job_id: str | None
    encrypted_job_id: str | None
    encrypted_job_id_source: OfferTodayEncryptedJobIdSource | None
    observed_encrypted_job_id: str | None
    title: str
    job_function_codes: tuple[str, ...]
    title_language: Literal["zh", "en", "mixed", "other"]
    api_language: str


@dataclass(frozen=True, slots=True)
class ListingIdentityConflict:
    job_ids: tuple[str, ...]
    encrypted_job_ids: tuple[str, ...]
    reason: str


@dataclass(frozen=True, slots=True)
class ListingGap:
    condition_id: str
    page: int
    attempts: int
    last_kind: OfferTodayResponseKind


@dataclass(frozen=True, slots=True)
class ListingPageObservation:
    condition_id: str
    search_family: str
    category_id: int | None
    keyword: str
    endpoint: str
    rcd_type: int | None
    page: int
    attempt: int
    request_fingerprint: str
    classification: str
    api_code: int | None
    reported_total: int | None
    has_more: bool | None
    row_count: int
    missing_job_id_count: int
    missing_encrypted_job_id_count: int
    job_id_fallback_count: int
    id_pairs: tuple[OfferTodayIdentityPair, ...]
    rows: tuple[ListingRowEvidence, ...]
    identity_issues: tuple[ListingIdentityIssue, ...]
    identity_conflicts: tuple[ListingIdentityConflict, ...]
    latency_ms: int
    session_mode: str
    retry_reason: str | None
    stop_reason: str | None
    supplemental_identity_issues: tuple[ListingIdentityIssue, ...] = ()
    supplemental_identity_conflicts: tuple[ListingIdentityConflict, ...] = ()
    cursor_evidence: OfferTodayListingPageEvidenceV2 | None = None
    response_url: str | None = None
    non_job_cards_observed: int = 0
    distinct_job_id_count: int = 0
    new_job_id_count: int = 0
    duplicate_rate: float = 0.0
    consecutive_no_growth_pages: int = 0
    terminal_empty_count: int = 0
    stall_recovery_count: int = 0
    browser_loss_recovery_count: int = 0
    transition_reason: str | None = None


@dataclass(frozen=True, slots=True)
class ListingPageSummary:
    """The merge and stop evidence retained after the full audit is durable."""

    condition_id: str
    page: int
    attempt: int
    classification: str
    stop_reason: str | None
    api_code: int | None
    response_url: str | None
    non_job_cards_observed: int
    result_job_ids: tuple[str, ...]

    @classmethod
    def from_observation(cls, observation: ListingPageObservation) -> ListingPageSummary:
        return cls(
            condition_id=observation.condition_id,
            page=observation.page,
            attempt=observation.attempt,
            classification=observation.classification,
            stop_reason=observation.stop_reason,
            api_code=observation.api_code,
            response_url=observation.response_url,
            non_job_cards_observed=observation.non_job_cards_observed,
            result_job_ids=tuple(pair.job_id for pair in observation.id_pairs),
        )


@dataclass(frozen=True, slots=True)
class ListingConditionOutcome:
    condition: OfferTodayListingCondition
    pages_observed: int
    stop_reason: str
    is_complete: bool
    is_partial: bool = False
    observed_job_id_count: int = 0
    distinct_job_id_count: int = 0
    newly_contributed_job_id_count: int = 0
    duplicate_rate: float = 0.0
    stall_recovery_count: int = 0
    browser_loss_recovery_count: int = 0
    terminal_empty_count: int = 0


@dataclass(frozen=True, slots=True)
class ListingRunResult:
    ordered_job_ids: tuple[str, ...]
    accepted_job_ids: tuple[str, ...]
    id_pairs: tuple[OfferTodayIdentityPair, ...]
    observations: tuple[ListingPageObservation | ListingPageSummary, ...]
    condition_outcomes: tuple[ListingConditionOutcome, ...]
    identity_conflicts: tuple[ListingIdentityConflict, ...]
    identity_issues: tuple[ListingIdentityIssue, ...]
    gaps: tuple[ListingGap, ...]
    stop_reason: str
    is_complete: bool
    is_partial: bool = False
    capped_condition_ids: tuple[str, ...] = ()
    supplemental_rows_observed: int = 0
    supplemental_job_ids: tuple[str, ...] = ()
    supplemental_identity_issue_count: int = 0
    non_job_cards_observed: int = 0

    @property
    def is_partial_success(self) -> bool:
        return (
            self.is_partial
            and len(self.condition_outcomes) > 0
            and all(
                outcome.is_complete or outcome.is_partial
                for outcome in self.condition_outcomes
            )
            and not self.gaps
            and not self.identity_conflicts
            and not self.identity_issues
        )

    @property
    def can_proceed_to_detail(self) -> bool:
        return self.is_complete or self.is_partial_success


@dataclass(frozen=True, slots=True)
class _ListingRowIdentityAnalysis:
    identity: OfferTodayDetailIdentity | None
    evidence: ListingRowEvidence
    issue: ListingIdentityIssue | None
    job_id_issue_reason: str | None
    encrypted_job_id_issue_reason: str | None


@dataclass(slots=True)
class ListingRunState:
    """Mutable cross-condition accumulator owned by one ListingRun execution."""

    observations: list[ListingPageObservation | ListingPageSummary] = field(default_factory=list)
    outcomes: list[ListingConditionOutcome] = field(default_factory=list)
    gaps: list[ListingGap] = field(default_factory=list)
    ordered_job_ids: list[str] = field(default_factory=list)
    ordered_job_id_set: set[str] = field(default_factory=set)
    accepted_job_ids: set[str] = field(default_factory=set)
    job_to_identity: dict[str, OfferTodayDetailIdentity] = field(default_factory=dict)
    job_by_route: dict[str, str] = field(default_factory=dict, init=False)
    staged_identity_values: set[
        tuple[str, str, OfferTodayEncryptedJobIdSource]
    ] = field(default_factory=set)
    deferred_job_ids: set[str] = field(default_factory=set)
    identity_conflicts: list[ListingIdentityConflict] = field(default_factory=list)
    identity_conflict_keys: set[
        tuple[tuple[str, ...], tuple[str, ...], str]
    ] = field(default_factory=set)
    identity_issues: list[ListingIdentityIssue] = field(default_factory=list)
    supplemental_rows_observed: int = 0
    supplemental_job_ids: list[str] = field(default_factory=list)
    supplemental_job_id_set: set[str] = field(default_factory=set)
    supplemental_identity_issue_count: int = 0
    capped_condition_ids: list[str] = field(default_factory=list)
    requests_started: int = 0

    def __post_init__(self) -> None:
        self.rebuild_route_index()

    async def record_attempt(
        self, sink: ListingObservationSink, observation: ListingPageObservation,
    ) -> None:
        summary = await sink.record_page_attempt(observation)
        self.observations.append(summary if summary is not None else observation)

    def rebuild_route_index(self) -> None:
        self.job_by_route = {
            identity.encrypted_job_id: job_id
            for job_id, identity in self.job_to_identity.items()
        }

    def apply_identities(self, updates: dict[str, OfferTodayDetailIdentity]) -> None:
        # An explicit route may replace a fallback and free it for a different
        # job on this same page. Release all previous routes before assigning.
        for job_id in updates:
            if (prior := self.job_to_identity.get(job_id)) is not None:
                self.job_by_route.pop(prior.encrypted_job_id, None)
        self.job_to_identity.update(updates)
        for job_id, identity in updates.items():
            self.job_by_route[identity.encrypted_job_id] = job_id


class ListingConditionCheckpoint:
    """Remember only identities touched by the current cursor condition."""

    def __init__(self, state: ListingRunState) -> None:
        self.state = state
        self.ordered_count = len(state.ordered_job_ids)
        self.previous: dict[str, tuple[OfferTodayDetailIdentity | None, bool]] = {}
        self.staged: list[tuple[str, str, OfferTodayEncryptedJobIdSource]] = []

    def remember(self, job_ids: Iterable[str]) -> None:
        for job_id in job_ids:
            if job_id not in self.previous:
                self.previous[job_id] = (
                    self.state.job_to_identity.get(job_id),
                    job_id in self.state.accepted_job_ids,
                )

    def rollback(self) -> None:
        state = self.state
        state.ordered_job_id_set.difference_update(state.ordered_job_ids[self.ordered_count:])
        del state.ordered_job_ids[self.ordered_count:]
        state.staged_identity_values.difference_update(self.staged)
        for job_id, (identity, accepted) in self.previous.items():
            if identity is None:
                state.job_to_identity.pop(job_id, None)
            else:
                state.job_to_identity[job_id] = identity
            if accepted:
                state.accepted_job_ids.add(job_id)
            else:
                state.accepted_job_ids.discard(job_id)
        state.rebuild_route_index()


class OfferTodayListingTransport(Protocol):
    async def fetch_listing_json(
        self,
        payload: dict[str, Any],
        *,
        listing_url: str | None = None,
    ) -> dict[str, Any] | OfferTodayListingTransportResult | None: ...


class ListingObservationSink(Protocol):
    async def record_page_attempt(
        self,
        observation: ListingPageObservation,
    ) -> ListingPageSummary | None:
        """Return a summary only if the full audit can be read from storage."""
        ...

    async def record_condition_outcome(
        self,
        outcome: ListingConditionOutcome,
    ) -> None: ...


class ListingStagingSink(Protocol):
    async def stage_page(
        self,
        *,
        condition: OfferTodayListingCondition,
        page: int,
        rows: list[dict[str, Any]],
    ) -> None: ...

    async def defer_identity_conflict(
        self,
        *,
        job_ids: tuple[str, ...],
        encrypted_job_ids: tuple[str, ...],
        reason: str,
    ) -> None: ...


# Compile the two hot serializers once. Their JSON mode handles nested
# cursor evidence, tuples, UUIDs and enums without a deep-copy pass per row.
_PAGE_PAYLOAD = TypeAdapter(ListingPageObservation)
_OUTCOME_PAYLOAD = TypeAdapter(ListingConditionOutcome)


_RUNTIME_PAGE_FIELDS = {
    "non_job_cards_observed", "response_url", "supplemental_identity_issues",
    "supplemental_identity_conflicts", "distinct_job_id_count", "new_job_id_count",
    "duplicate_rate", "consecutive_no_growth_pages", "terminal_empty_count",
    "stall_recovery_count", "browser_loss_recovery_count", "transition_reason",
}
_RUNTIME_OUTCOME_FIELDS = {
    "observed_job_id_count", "distinct_job_id_count", "newly_contributed_job_id_count",
    "duplicate_rate", "stall_recovery_count", "browser_loss_recovery_count", "terminal_empty_count",
}


def listing_observation_to_payload(value: Any, *, runtime: bool = False) -> Any:
    """Serialize listing evidence while keeping the research export contract stable."""
    if isinstance(value, ListingPageObservation):
        payload = _PAGE_PAYLOAD.dump_python(
            value, mode="json", exclude=None if runtime else _RUNTIME_PAGE_FIELDS,
        )
        if value.cursor_evidence is None:
            payload.pop("cursor_evidence", None)
        if runtime:
            url = str(value.response_url or "").strip()
            if url:
                payload["response_url"] = url
            else:
                payload.pop("response_url", None)
            for name in ("supplemental_identity_issues", "supplemental_identity_conflicts"):
                if not payload.get(name):
                    payload.pop(name, None)
        return payload
    if isinstance(value, ListingConditionOutcome):
        payload = _OUTCOME_PAYLOAD.dump_python(
            value, mode="json", exclude=None if runtime else _RUNTIME_OUTCOME_FIELDS,
        )
        if not value.is_partial:
            payload.pop("is_partial", None)
        return payload
    if is_dataclass(value) and not isinstance(value, type):
        return listing_observation_to_payload(asdict(value))
    if isinstance(value, StrEnum):
        return value.value
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, Mapping):
        return {
            str(key): listing_observation_to_payload(item)
            for key, item in value.items()
        }
    if isinstance(value, (list, tuple)):
        return [listing_observation_to_payload(item) for item in value]
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    raise TypeError(f"Unsupported listing observation value: {type(value).__name__}")


def build_empty_observation(
    *,
    condition: OfferTodayListingCondition,
    page: int,
    attempt: int,
    request_fingerprint: str,
    classification: OfferTodayResponseClassification,
    latency_ms: int,
    session_mode: str,
    retry_reason: str | None,
    stop_reason: str | None,
    response_url: str | None = None,
    cursor_evidence: OfferTodayListingPageEvidenceV2 | None = None,
) -> ListingPageObservation:
    """Create a zero-row observation for failed, retried, or contract-violated attempts."""
    return ListingPageObservation(
        condition_id=condition.condition_id,
        search_family=condition.search_family,
        category_id=condition.category_id,
        keyword=condition.keyword,
        endpoint=condition.endpoint,
        rcd_type=condition.rcd_type,
        page=page,
        attempt=attempt,
        request_fingerprint=request_fingerprint,
        classification=classification.kind.value,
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
        retry_reason=retry_reason,
        stop_reason=stop_reason,
        response_url=response_url,
        cursor_evidence=cursor_evidence,
    )
