from __future__ import annotations

import asyncio
import math
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Annotated, Literal

import httpx
from pydantic import BaseModel, ConfigDict, Field, JsonValue, ValidationError, field_validator

DEFAULT_SYSTEM_ONE_RETRY_DELAYS_SECONDS: tuple[float, ...] = (0.25,)
_SYSTEM_ONE_RETRYABLE_STATUS_CODES = frozenset({408, 429, 500, 502, 503, 504})


class ChoiceQuestion(BaseModel):
    model_config = ConfigDict(extra="forbid")

    type: Literal["choice"] = "choice"
    instructions: JsonValue | None = None
    criteria: dict[str, JsonValue | None]


class NoulQuestion(BaseModel):
    model_config = ConfigDict(extra="forbid")

    type: Literal["noul"] = "noul"
    instructions: JsonValue | None = None
    criteria: dict[Literal["true", "false"], JsonValue] | None = None


class ScoreQuestion(BaseModel):
    model_config = ConfigDict(extra="forbid")

    type: Literal["score"] = "score"
    instructions: JsonValue | None = None
    criteria: list[JsonValue] = Field(min_length=1)


SystemOneQuestion = Annotated[
    ChoiceQuestion | NoulQuestion | ScoreQuestion,
    Field(discriminator="type"),
]


class SystemOneRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    state: JsonValue
    model: str = Field(min_length=1)
    questions: dict[str, SystemOneQuestion] = Field(min_length=1)


class ChoiceAnswer(BaseModel):
    model_config = ConfigDict(extra="forbid")

    type: Literal["choice"]
    choice: str
    confidence: float = Field(ge=0, le=1, allow_inf_nan=False)
    probabilities: dict[str, Annotated[float, Field(ge=0, le=1, allow_inf_nan=False)]]


class NoulAnswer(BaseModel):
    model_config = ConfigDict(extra="forbid")

    type: Literal["noul"]
    noul: float = Field(ge=0, le=1, allow_inf_nan=False)


class ScoreAnswer(BaseModel):
    model_config = ConfigDict(extra="forbid")

    type: Literal["score"]
    score: float = Field(ge=0, allow_inf_nan=False)
    confidence: float = Field(ge=0, le=1, allow_inf_nan=False)
    legend: dict[int, JsonValue]
    probabilities: dict[int, Annotated[float, Field(ge=0, le=1, allow_inf_nan=False)]]


SystemOneAnswer = Annotated[
    ChoiceAnswer | NoulAnswer | ScoreAnswer,
    Field(discriminator="type"),
]


class SystemOneUsage(BaseModel):
    model_config = ConfigDict(extra="forbid")

    input_tokens: int = Field(ge=0)
    output_tokens: int = Field(ge=0)
    cost: float | None = Field(default=None, ge=0, allow_inf_nan=False)

    @field_validator("input_tokens", "output_tokens", "cost", mode="before")
    @classmethod
    def _reject_boolean_usage(cls, value: object) -> object:
        if isinstance(value, bool):
            raise ValueError("usage metrics must not be boolean")
        return value


class _SystemOneResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: str | None = None
    model: str
    provider: str | None = None
    answers: dict[str, SystemOneAnswer]
    usage: SystemOneUsage


@dataclass(frozen=True)
class SystemOneResult:
    status: Literal["answered", "abstained", "unavailable", "invalid"]
    request_id: str | None = None
    model: str | None = None
    provider: str | None = None
    answers: dict[str, SystemOneAnswer] = field(default_factory=dict)
    usage: SystemOneUsage | None = None
    latency_ms: int | None = None
    error_code: str | None = None
    error_message: str | None = None


def _validate_positive_timeout(timeout_seconds: float | None) -> float | None:
    if timeout_seconds is None:
        return None
    if isinstance(timeout_seconds, bool) or not isinstance(timeout_seconds, (int, float)):
        raise ValueError("timeout_seconds must be a positive finite number")
    resolved = float(timeout_seconds)
    if not math.isfinite(resolved) or resolved <= 0:
        raise ValueError("timeout_seconds must be a positive finite number")
    return resolved


def _extract_retry_after(response: httpx.Response) -> float | None:
    raw_value = response.headers.get("retry-after") or response.headers.get("Retry-After")
    if raw_value is None:
        return None
    try:
        parsed = float(str(raw_value).strip())
    except (TypeError, ValueError):
        return None
    if not math.isfinite(parsed) or parsed <= 0:
        return None
    return max(0.05, min(30.0, parsed))


class NativeSystemOneClient:
    def __init__(
        self,
        *,
        endpoint: str,
        api_key: str,
        http_client: httpx.AsyncClient,
        clock: Callable[[], float] = time.perf_counter,
        timeout_seconds: float | None = None,
        retry_delays: tuple[float, ...] = DEFAULT_SYSTEM_ONE_RETRY_DELAYS_SECONDS,
    ) -> None:
        self._endpoint = endpoint.strip()
        self._api_key = api_key
        self._http_client = http_client
        self._clock = clock
        self._timeout_seconds = _validate_positive_timeout(timeout_seconds)
        self._retry_delays = tuple(max(0.0, float(delay)) for delay in retry_delays)

    async def __aenter__(self) -> NativeSystemOneClient:
        return self

    async def __aexit__(self, *_exc_info: object) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        await self._http_client.aclose()

    async def evaluate(self, request: SystemOneRequest) -> SystemOneResult:
        started_at = self._clock()
        request_payload = request.model_dump(exclude_none=True)
        headers = {
            "Authorization": f"Bearer {self._api_key}",
            "Accept": "application/json",
            "Content-Type": "application/json",
        }
        timeout = (
            self._timeout_seconds
            if self._timeout_seconds is not None
            else httpx.USE_CLIENT_DEFAULT
        )

        max_attempts = len(self._retry_delays) + 1
        response: httpx.Response | None = None
        for attempt in range(1, max_attempts + 1):
            try:
                response = await self._http_client.post(
                    self._endpoint,
                    headers=headers,
                    json=request_payload,
                    timeout=timeout,
                )
            except httpx.TimeoutException:
                if attempt < max_attempts:
                    await asyncio.sleep(self._retry_delays[attempt - 1])
                    continue
                return SystemOneResult(
                    status="unavailable",
                    latency_ms=self._latency_ms(started_at),
                    error_code="timeout",
                    error_message="System One request timed out",
                )
            except httpx.InvalidURL:
                return SystemOneResult(
                    status="unavailable",
                    latency_ms=self._latency_ms(started_at),
                    error_code="transport_error",
                    error_message="System One request could not be completed",
                )
            except httpx.RequestError:
                if attempt < max_attempts:
                    await asyncio.sleep(self._retry_delays[attempt - 1])
                    continue
                return SystemOneResult(
                    status="unavailable",
                    latency_ms=self._latency_ms(started_at),
                    error_code="transport_error",
                    error_message="System One request could not be completed",
                )
            if not response.is_success:
                if (
                    response.status_code in _SYSTEM_ONE_RETRYABLE_STATUS_CODES
                    and attempt < max_attempts
                ):
                    delay = self._retry_delays[attempt - 1]
                    if response.status_code == 429:
                        retry_after = _extract_retry_after(response)
                        if retry_after is not None:
                            delay = max(delay, retry_after)
                    await asyncio.sleep(delay)
                    continue
                return SystemOneResult(
                    status="unavailable",
                    latency_ms=self._latency_ms(started_at),
                    error_code=f"http_{response.status_code}",
                    error_message=f"System One returned HTTP {response.status_code}",
                )
            break

        assert response is not None
        try:
            response_data = response.json()
        except ValueError:
            return SystemOneResult(
                status="invalid",
                latency_ms=self._latency_ms(started_at),
                error_code="invalid_json",
                error_message="System One returned a non-JSON response",
            )
        try:
            payload = _SystemOneResponse.model_validate(response_data)
        except ValidationError:
            return SystemOneResult(
                status="invalid",
                latency_ms=self._latency_ms(started_at),
                error_code="invalid_response",
                error_message="System One returned an invalid response",
            )
        if set(payload.answers) != set(request.questions) or any(
            payload.answers[name].type != question.type
            for name, question in request.questions.items()
        ):
            return SystemOneResult(
                status="invalid",
                latency_ms=self._latency_ms(started_at),
                error_code="answer_mismatch",
                error_message="System One answers did not match the requested questions",
            )
        return SystemOneResult(
            status="answered",
            request_id=payload.id,
            model=payload.model,
            provider=payload.provider,
            answers=payload.answers,
            usage=payload.usage,
            latency_ms=self._latency_ms(started_at),
        )

    def _latency_ms(self, started_at: float) -> int:
        return max(0, int((self._clock() - started_at) * 1000))
