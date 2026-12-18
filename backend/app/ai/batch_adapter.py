"""Asynchronous Batch API adapters for 50% cheaper bulk AI enrichment.

Supports:
- Gemini Batch API (JSONL file upload -> batchGenerateContent -> poll -> download JSONL)
- Anthropic Message Batches API with System Prompt Caching (``cache_control={"type": "ephemeral"}``)
- Deterministic ``MockBatchAdapter`` for unit/integration testing
"""

from __future__ import annotations

import json
import math
import uuid
from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable, Sequence
from typing import Any, ClassVar, Literal, TypeVar

import httpx
from pydantic import BaseModel, Field, field_validator

from app.ai.gateway import (
    DEFAULT_ANTHROPIC_MODEL,
    DEFAULT_GEMINI_MODEL,
    LLMCapabilityError,
    LLMResponseShapeError,
    LLMUpstreamError,
    MAX_OUTPUT_TOKEN_BUDGET,
    RETRY_DELAYS_SECONDS,
    _call_with_retry,
    _extract_json_payload,
    _strip_markdown_code_fence,
    sanitize_prompt_text,
)
from app.services.ai_runtime_settings_service import EffectiveAIRuntimeSettings

T = TypeVar("T", bound=BaseModel)

DEFAULT_GEMINI_API_BASE = "https://generativelanguage.googleapis.com"
DEFAULT_ANTHROPIC_API_BASE = "https://api.anthropic.com"
ANTHROPIC_API_VERSION = "2023-06-01"
ANTHROPIC_PROMPT_CACHING_BETA = "prompt-caching-2024-07-31"
_RETRYABLE_BATCH_STATUS_CODES = frozenset({408, 429, 500, 502, 503, 504})


def _safe_optional_non_negative_int(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, float) and not math.isfinite(value):
        return None
    try:
        parsed = int(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return max(0, parsed)


def _safe_non_negative_int(value: Any) -> int:
    resolved = _safe_optional_non_negative_int(value)
    return resolved if resolved is not None else 0


def _extract_response_retry_after(resp: httpx.Response) -> float | None:
    raw_value = resp.headers.get("retry-after") or resp.headers.get("Retry-After")
    if raw_value is None:
        return None
    try:
        parsed = float(str(raw_value).strip())
    except (TypeError, ValueError):
        return None
    if not math.isfinite(parsed) or parsed <= 0:
        return None
    return max(0.5, min(30.0, parsed))


def _decode_json_object(
    resp: httpx.Response,
    *,
    provider_name: str,
    action: str,
) -> dict[str, Any]:
    try:
        data = resp.json()
    except ValueError as exc:
        raise LLMResponseShapeError(
            provider_name=provider_name,
            detail=f"{provider_name} {action} returned invalid JSON",
            raw_response=resp.text,
        ) from exc
    if not isinstance(data, dict):
        raise LLMResponseShapeError(
            provider_name=provider_name,
            detail=f"{provider_name} {action} response was not a JSON object",
            raw_response=resp.text,
        )
    return data


async def _send_batch_request(
    *,
    provider_name: str,
    action: str,
    request_fn: Callable[[], Awaitable[httpx.Response]],
) -> httpx.Response:
    async def _attempt() -> httpx.Response:
        resp = await request_fn()
        if resp.status_code >= 400:
            error = LLMUpstreamError(
                f"{provider_name} {action} failed with status {resp.status_code}",
                provider_name=provider_name,
                retryable=resp.status_code in _RETRYABLE_BATCH_STATUS_CODES,
                status_code=resp.status_code,
                abort_run=resp.status_code in {401, 403},
            )
            if resp.status_code == 429:
                retry_after = _extract_response_retry_after(resp)
                if retry_after is not None:
                    error.retry_after_seconds = retry_after  # type: ignore[attr-defined]
            raise error
        return resp

    return await _call_with_retry(
        provider_name,
        _attempt,
        retry_delays=RETRY_DELAYS_SECONDS,
    )


class BatchRequestItem(BaseModel):
    """One item queued inside a provider batch enrichment request."""

    custom_id: str = Field(min_length=1)
    user_prompt: str = Field(min_length=1)
    system_prompt: str | None = None
    max_tokens: int = Field(default=4096, ge=1)
    metadata: dict[str, Any] = Field(default_factory=dict)

    @field_validator("custom_id", mode="before")
    @classmethod
    def _sanitize_custom_id(cls, value: Any) -> str:
        if not isinstance(value, str):
            raise ValueError("custom_id must be a non-empty string")
        cleaned = sanitize_prompt_text(value, preserve_whitespace=False)
        if not cleaned:
            raise ValueError("custom_id must not be blank")
        return cleaned

    @field_validator("user_prompt", mode="before")
    @classmethod
    def _sanitize_user_prompt(cls, value: Any) -> str:
        if not isinstance(value, str):
            raise ValueError("user_prompt must be a non-empty string")
        cleaned = sanitize_prompt_text(value, preserve_whitespace=True)
        if not cleaned.strip():
            raise ValueError("user_prompt must not be blank")
        return cleaned

    @field_validator("system_prompt", mode="before")
    @classmethod
    def _sanitize_system_prompt(cls, value: Any) -> str | None:
        if value is None:
            return None
        if not isinstance(value, str):
            raise ValueError("system_prompt must be a string")
        cleaned = sanitize_prompt_text(value, preserve_whitespace=True)
        return cleaned if cleaned.strip() else None

    @field_validator("max_tokens", mode="before")
    @classmethod
    def _validate_max_tokens_budget(cls, value: Any) -> int:
        if isinstance(value, bool) or not isinstance(value, int):
            raise ValueError("max_tokens must be a positive integer")
        if value <= 0:
            raise ValueError("max_tokens must be a positive integer")
        return min(value, MAX_OUTPUT_TOKEN_BUDGET)


class BatchSubmissionResult(BaseModel):
    """Provider batch job handle returned after batch submission."""

    provider: str
    provider_batch_id: str
    status: Literal["submitted", "in_progress", "completed", "failed", "cancelled"] = "submitted"
    request_count: int = Field(ge=0)
    raw_metadata: dict[str, Any] = Field(default_factory=dict)


class BatchPollStatus(BaseModel):
    """Normalized provider batch status snapshot."""

    provider: str
    provider_batch_id: str
    status: Literal["in_progress", "completed", "failed", "cancelled", "expired"]
    completed_count: int = 0
    failed_count: int = 0
    total_count: int = 0
    results_uri: str | None = None
    raw_metadata: dict[str, Any] = Field(default_factory=dict)

    @property
    def is_terminal(self) -> bool:
        return self.status in {"completed", "failed", "cancelled", "expired"}


class BatchItemResult(BaseModel):
    """Settled per-item outcome decoded from a completed provider batch."""

    custom_id: str
    ok: bool
    raw_text: str | None = None
    parsed_output: Any = None
    error_message: str | None = None
    cache_read_input_tokens: int | None = None
    cache_creation_input_tokens: int | None = None


class BatchEnrichmentAdapter(ABC):
    """Abstract base class for asynchronous provider batch enrichment APIs."""

    provider_name: str

    @abstractmethod
    def build_payload(
        self,
        items: Sequence[BatchRequestItem],
        *,
        shared_system_prompt: str | None = None,
    ) -> Any:
        """Build the provider-specific batch request payload or JSONL body."""

    @abstractmethod
    async def submit_batch(
        self,
        items: Sequence[BatchRequestItem],
        *,
        shared_system_prompt: str | None = None,
        display_name: str | None = None,
    ) -> BatchSubmissionResult:
        """Upload and submit a batch job to the provider."""

    @abstractmethod
    async def poll_batch(self, provider_batch_id: str) -> BatchPollStatus:
        """Poll current status of a previously submitted batch job."""

    @abstractmethod
    async def fetch_results(
        self,
        provider_batch_id: str,
        *,
        output_type: type[T] | None = None,
        results_uri: str | None = None,
    ) -> list[BatchItemResult]:
        """Download, parse, and validate settled batch results."""

    def settle_item_text(
        self,
        custom_id: str,
        raw_text: str,
        *,
        output_type: type[T] | None = None,
        cache_read_input_tokens: int | None = None,
        cache_creation_input_tokens: int | None = None,
    ) -> BatchItemResult:
        """Parse and validate one returned batch response against ``output_type``."""
        cleaned = _strip_markdown_code_fence(raw_text)
        if output_type is None:
            return BatchItemResult(
                custom_id=custom_id,
                ok=True,
                raw_text=cleaned,
                parsed_output=cleaned,
                cache_read_input_tokens=cache_read_input_tokens,
                cache_creation_input_tokens=cache_creation_input_tokens,
            )
        try:
            payload = _extract_json_payload(
                cleaned,
                provider_name=self.provider_name,
                raw_response=raw_text,
                output_type=output_type,
            )
            parsed = output_type.model_validate(payload)
            return BatchItemResult(
                custom_id=custom_id,
                ok=True,
                raw_text=cleaned,
                parsed_output=parsed,
                cache_read_input_tokens=cache_read_input_tokens,
                cache_creation_input_tokens=cache_creation_input_tokens,
            )
        except (LLMUpstreamError, ValueError, TypeError) as exc:
            return BatchItemResult(
                custom_id=custom_id,
                ok=False,
                raw_text=cleaned,
                error_message=str(exc),
                cache_read_input_tokens=cache_read_input_tokens,
                cache_creation_input_tokens=cache_creation_input_tokens,
            )


class GeminiBatchAdapter(BatchEnrichmentAdapter):
    """Gemini Batch API adapter (JSONL upload -> batchGenerateContent -> poll -> parse)."""

    provider_name = "gemini"

    _STATE_MAP: ClassVar[
        dict[str, Literal["in_progress", "completed", "failed", "cancelled", "expired"]]
    ] = {
        "JOB_STATE_UNSPECIFIED": "in_progress",
        "JOB_STATE_PENDING": "in_progress",
        "JOB_STATE_RUNNING": "in_progress",
        "JOB_STATE_SUCCEEDED": "completed",
        "JOB_STATE_FAILED": "failed",
        "JOB_STATE_CANCELLED": "cancelled",
        "JOB_STATE_EXPIRED": "expired",
        "BATCH_STATE_UNSPECIFIED": "in_progress",
        "BATCH_STATE_PENDING": "in_progress",
        "BATCH_STATE_RUNNING": "in_progress",
        "BATCH_STATE_SUCCEEDED": "completed",
        "BATCH_STATE_FAILED": "failed",
        "BATCH_STATE_CANCELLED": "cancelled",
        "BATCH_STATE_EXPIRED": "expired",
    }

    def __init__(
        self,
        *,
        api_key: str,
        model: str = DEFAULT_GEMINI_MODEL,
        api_base: str = DEFAULT_GEMINI_API_BASE,
        http_client_factory: Callable[[], httpx.AsyncClient] | None = None,
    ):
        self.api_key = api_key
        self.model = model.removeprefix("gemini/")
        self.api_base = api_base.rstrip("/")
        self._http_client_factory = http_client_factory

    def _client(self) -> httpx.AsyncClient:
        if self._http_client_factory is not None:
            return self._http_client_factory()
        return httpx.AsyncClient(timeout=120.0)

    def build_payload(
        self,
        items: Sequence[BatchRequestItem],
        *,
        shared_system_prompt: str | None = None,
    ) -> str:
        """Build a Gemini Batch API JSONL document."""
        lines: list[str] = []
        safe_shared = sanitize_prompt_text(shared_system_prompt, preserve_whitespace=False)
        for item in items:
            safe_item_system = sanitize_prompt_text(
                item.system_prompt, preserve_whitespace=False
            )
            system_parts = [part for part in (safe_shared, safe_item_system) if part]
            safe_user_prompt = sanitize_prompt_text(
                item.user_prompt, preserve_whitespace=True
            )
            safe_custom_id = sanitize_prompt_text(
                item.custom_id, preserve_whitespace=False
            )
            request_body: dict[str, Any] = {
                "contents": [
                    {"role": "user", "parts": [{"text": safe_user_prompt}]}
                ],
                "generationConfig": {
                    "responseMimeType": "application/json",
                    "maxOutputTokens": min(max(1, int(item.max_tokens)), MAX_OUTPUT_TOKEN_BUDGET),
                },
            }
            if system_parts:
                request_body["system_instruction"] = {
                    "parts": [{"text": "\n\n".join(system_parts)}]
                }
            lines.append(
                json.dumps(
                    {"key": safe_custom_id, "request": request_body},
                    ensure_ascii=False,
                )
            )
        return "\n".join(lines)

    async def submit_batch(
        self,
        items: Sequence[BatchRequestItem],
        *,
        shared_system_prompt: str | None = None,
        display_name: str | None = None,
    ) -> BatchSubmissionResult:
        if not items:
            raise ValueError("Cannot submit an empty Gemini batch")
        jsonl_body = self.build_payload(
            items, shared_system_prompt=shared_system_prompt
        )
        batch_label = display_name or f"job-scraper-batch-{uuid.uuid4().hex[:8]}"

        async with self._client() as client:
            upload_resp = await _send_batch_request(
                provider_name="gemini",
                action="batch file upload",
                request_fn=lambda: client.post(
                    f"{self.api_base}/upload/v1beta/files",
                    params={"key": self.api_key},
                    headers={
                        "Content-Type": "application/jsonl",
                        "X-Goog-Upload-Protocol": "raw",
                        "X-Goog-Upload-Command": "upload, finalize",
                    },
                    content=jsonl_body.encode("utf-8"),
                ),
            )
            upload_data = _decode_json_object(
                upload_resp,
                provider_name="gemini",
                action="batch file upload",
            )
            file_info = upload_data.get("file")
            file_name = (
                file_info.get("name")
                if isinstance(file_info, dict)
                else upload_data.get("name")
            )
            if not file_name:
                raise LLMUpstreamError(
                    "gemini batch file upload response missing file name",
                    provider_name="gemini",
                    retryable=False,
                )

            submit_resp = await _send_batch_request(
                provider_name="gemini",
                action="batch submission",
                request_fn=lambda: client.post(
                    f"{self.api_base}/v1beta/models/{self.model}:batchGenerateContent",
                    params={"key": self.api_key},
                    json={
                        "batch": {
                            "display_name": batch_label,
                            "input_config": {"file_name": file_name},
                        }
                    },
                ),
            )
            data = _decode_json_object(
                submit_resp,
                provider_name="gemini",
                action="batch submission",
            )

        batch_id = str(data.get("name") or "")
        if not batch_id:
            raise LLMUpstreamError(
                "gemini batch submission response missing batch name",
                provider_name="gemini",
                retryable=False,
            )
        return BatchSubmissionResult(
            provider="gemini",
            provider_batch_id=batch_id,
            status="submitted",
            request_count=len(items),
            raw_metadata={"input_file_name": file_name, "response": data},
        )

    async def poll_batch(self, provider_batch_id: str) -> BatchPollStatus:
        resource = provider_batch_id.lstrip("/")
        async with self._client() as client:
            resp = await _send_batch_request(
                provider_name="gemini",
                action="batch poll",
                request_fn=lambda: client.get(
                    f"{self.api_base}/v1beta/{resource}",
                    params={"key": self.api_key},
                ),
            )
            data = _decode_json_object(
                resp,
                provider_name="gemini",
                action="batch poll",
            )

        raw_metadata = data.get("metadata")
        metadata: dict[str, Any] = (
            raw_metadata if isinstance(raw_metadata, dict) else {}
        )
        raw_state = str(metadata.get("state") or data.get("state") or "").strip()
        normalized_status = self._STATE_MAP.get(raw_state, "in_progress")
        if data.get("done") is True and normalized_status == "in_progress":
            normalized_status = "failed" if data.get("error") else "completed"

        raw_stats = metadata.get("batchStats")
        stats: dict[str, Any] = raw_stats if isinstance(raw_stats, dict) else {}
        raw_response = data.get("response")
        response_block: dict[str, Any] = (
            raw_response if isinstance(raw_response, dict) else {}
        )
        raw_dest = data.get("dest")
        dest_block: dict[str, Any] = raw_dest if isinstance(raw_dest, dict) else {}
        raw_output = metadata.get("output")
        output_block: dict[str, Any] = (
            raw_output if isinstance(raw_output, dict) else {}
        )
        results_uri = (
            response_block.get("responsesFile")
            or dest_block.get("fileName")
            or output_block.get("responsesFile")
        )

        return BatchPollStatus(
            provider="gemini",
            provider_batch_id=provider_batch_id,
            status=normalized_status,
            completed_count=_safe_non_negative_int(stats.get("successfulRequestCount")),
            failed_count=_safe_non_negative_int(stats.get("failedRequestCount")),
            total_count=_safe_non_negative_int(stats.get("requestCount")),
            results_uri=str(results_uri) if results_uri else None,
            raw_metadata=data,
        )

    def parse_jsonl_results(
        self,
        jsonl_text: str,
        *,
        output_type: type[T] | None = None,
    ) -> list[BatchItemResult]:
        results: list[BatchItemResult] = []
        for line_no, raw_line in enumerate(jsonl_text.splitlines(), start=1):
            line = raw_line.strip()
            if not line:
                continue
            try:
                entry = json.loads(line)
            except json.JSONDecodeError:
                results.append(
                    BatchItemResult(
                        custom_id="",
                        ok=False,
                        error_message=f"Gemini batch JSONL line {line_no} was not valid JSON",
                    )
                )
                continue
            if not isinstance(entry, dict):
                results.append(
                    BatchItemResult(
                        custom_id="",
                        ok=False,
                        error_message=f"Gemini batch JSONL line {line_no} was not a JSON object",
                    )
                )
                continue
            custom_id = str(entry.get("key") or entry.get("custom_id") or "")
            if entry.get("error"):
                err = entry["error"]
                message = (
                    err.get("message") if isinstance(err, dict) else str(err)
                ) or "Gemini batch item failed"
                results.append(
                    BatchItemResult(
                        custom_id=custom_id,
                        ok=False,
                        error_message=message,
                    )
                )
                continue

            raw_response = entry.get("response")
            response_obj = raw_response if isinstance(raw_response, dict) else {}
            raw_candidates = response_obj.get("candidates")
            candidates = raw_candidates if isinstance(raw_candidates, list) else []
            first_candidate = (
                candidates[0] if candidates and isinstance(candidates[0], dict) else {}
            )
            content_obj = first_candidate.get("content")
            raw_parts = (
                content_obj.get("parts") if isinstance(content_obj, dict) else None
            )
            parts = raw_parts if isinstance(raw_parts, list) else []
            text = "\n".join(
                str(part.get("text") or "")
                for part in parts
                if isinstance(part, dict) and part.get("text")
            ).strip()
            if not text:
                results.append(
                    BatchItemResult(
                        custom_id=custom_id,
                        ok=False,
                        error_message="Gemini batch item returned empty content",
                    )
                )
                continue
            results.append(
                self.settle_item_text(custom_id, text, output_type=output_type)
            )
        return results

    async def fetch_results(
        self,
        provider_batch_id: str,
        *,
        output_type: type[T] | None = None,
        results_uri: str | None = None,
    ) -> list[BatchItemResult]:
        resolved_uri = results_uri
        if not resolved_uri:
            status = await self.poll_batch(provider_batch_id)
            resolved_uri = status.results_uri
            if not resolved_uri:
                return []

        file_resource = resolved_uri.lstrip("/")
        async with self._client() as client:
            resp = await _send_batch_request(
                provider_name="gemini",
                action="batch results download",
                request_fn=lambda: client.get(
                    f"{self.api_base}/download/v1beta/{file_resource}:download",
                    params={"alt": "media", "key": self.api_key},
                ),
            )
            jsonl_text = resp.text
        return self.parse_jsonl_results(jsonl_text, output_type=output_type)


class AnthropicBatchAdapter(BatchEnrichmentAdapter):
    """Anthropic Message Batches adapter with System Prompt Caching."""

    provider_name = "anthropic"

    def __init__(
        self,
        *,
        api_key: str,
        model: str = DEFAULT_ANTHROPIC_MODEL,
        api_base: str = DEFAULT_ANTHROPIC_API_BASE,
        http_client_factory: Callable[[], httpx.AsyncClient] | None = None,
    ):
        self.api_key = api_key
        self.model = model.removeprefix("anthropic/")
        self.api_base = api_base.rstrip("/")
        self._http_client_factory = http_client_factory

    def _headers(self) -> dict[str, str]:
        return {
            "x-api-key": self.api_key,
            "anthropic-version": ANTHROPIC_API_VERSION,
            "anthropic-beta": ANTHROPIC_PROMPT_CACHING_BETA,
            "content-type": "application/json",
        }

    def _client(self) -> httpx.AsyncClient:
        if self._http_client_factory is not None:
            return self._http_client_factory()
        return httpx.AsyncClient(timeout=120.0)

    def build_payload(
        self,
        items: Sequence[BatchRequestItem],
        *,
        shared_system_prompt: str | None = None,
    ) -> dict[str, Any]:
        """Build Anthropic Message Batches payload with ephemeral system prompt caching."""
        requests_payload: list[dict[str, Any]] = []
        safe_shared = sanitize_prompt_text(shared_system_prompt, preserve_whitespace=False)
        for item in items:
            system_blocks: list[dict[str, Any]] = []
            if safe_shared:
                system_blocks.append(
                    {
                        "type": "text",
                        "text": safe_shared,
                        "cache_control": {"type": "ephemeral"},
                    }
                )
            safe_item_system = sanitize_prompt_text(
                item.system_prompt, preserve_whitespace=False
            )
            if safe_item_system:
                block: dict[str, Any] = {
                    "type": "text",
                    "text": safe_item_system,
                }
                if not system_blocks:
                    block["cache_control"] = {"type": "ephemeral"}
                system_blocks.append(block)

            params: dict[str, Any] = {
                "model": self.model,
                "max_tokens": min(max(1, int(item.max_tokens)), MAX_OUTPUT_TOKEN_BUDGET),
                "messages": [
                    {
                        "role": "user",
                        "content": sanitize_prompt_text(
                            item.user_prompt, preserve_whitespace=True
                        ),
                    }
                ],
            }
            if system_blocks:
                params["system"] = system_blocks

            requests_payload.append(
                {
                    "custom_id": sanitize_prompt_text(
                        item.custom_id, preserve_whitespace=False
                    ),
                    "params": params,
                }
            )
        return {"requests": requests_payload}

    async def submit_batch(
        self,
        items: Sequence[BatchRequestItem],
        *,
        shared_system_prompt: str | None = None,
        display_name: str | None = None,
    ) -> BatchSubmissionResult:
        if not items:
            raise ValueError("Cannot submit an empty Anthropic batch")
        payload = self.build_payload(
            items, shared_system_prompt=shared_system_prompt
        )
        async with self._client() as client:
            resp = await _send_batch_request(
                provider_name="anthropic",
                action="batch submission",
                request_fn=lambda: client.post(
                    f"{self.api_base}/v1/messages/batches",
                    headers=self._headers(),
                    json=payload,
                ),
            )
            data = _decode_json_object(
                resp,
                provider_name="anthropic",
                action="batch submission",
            )

        batch_id = str(data.get("id") or "")
        if not batch_id:
            raise LLMUpstreamError(
                "anthropic batch submission response missing batch id",
                provider_name="anthropic",
                retryable=False,
            )
        return BatchSubmissionResult(
            provider="anthropic",
            provider_batch_id=batch_id,
            status="in_progress"
            if data.get("processing_status") == "in_progress"
            else "submitted",
            request_count=len(items),
            raw_metadata=data,
        )

    async def poll_batch(self, provider_batch_id: str) -> BatchPollStatus:
        async with self._client() as client:
            resp = await _send_batch_request(
                provider_name="anthropic",
                action="batch poll",
                request_fn=lambda: client.get(
                    f"{self.api_base}/v1/messages/batches/{provider_batch_id}",
                    headers=self._headers(),
                ),
            )
            data = _decode_json_object(
                resp,
                provider_name="anthropic",
                action="batch poll",
            )

        raw_counts = data.get("request_counts")
        counts: dict[str, Any] = raw_counts if isinstance(raw_counts, dict) else {}
        succeeded = _safe_non_negative_int(counts.get("succeeded"))
        errored = _safe_non_negative_int(counts.get("errored"))
        canceled = _safe_non_negative_int(counts.get("canceled"))
        expired = _safe_non_negative_int(counts.get("expired"))
        processing = _safe_non_negative_int(counts.get("processing"))
        total = succeeded + errored + canceled + expired + processing

        proc_status = str(data.get("processing_status") or "in_progress")
        status: Literal["in_progress", "completed", "failed", "cancelled", "expired"]
        if proc_status in {"in_progress", "canceling"}:
            status = "in_progress"
        elif succeeded > 0 or total == 0:
            status = "completed"
        elif canceled > 0 and errored == 0:
            status = "cancelled"
        elif expired > 0 and errored == 0:
            status = "expired"
        else:
            status = "failed"

        return BatchPollStatus(
            provider="anthropic",
            provider_batch_id=provider_batch_id,
            status=status,
            completed_count=succeeded,
            failed_count=errored + canceled + expired,
            total_count=total,
            results_uri=data.get("results_url"),
            raw_metadata=data,
        )

    def parse_jsonl_results(
        self,
        jsonl_text: str,
        *,
        output_type: type[T] | None = None,
    ) -> list[BatchItemResult]:
        results: list[BatchItemResult] = []
        for line_no, raw_line in enumerate(jsonl_text.splitlines(), start=1):
            line = raw_line.strip()
            if not line:
                continue
            try:
                entry = json.loads(line)
            except json.JSONDecodeError:
                results.append(
                    BatchItemResult(
                        custom_id="",
                        ok=False,
                        error_message=f"Anthropic batch JSONL line {line_no} was not valid JSON",
                    )
                )
                continue
            if not isinstance(entry, dict):
                results.append(
                    BatchItemResult(
                        custom_id="",
                        ok=False,
                        error_message=f"Anthropic batch JSONL line {line_no} was not a JSON object",
                    )
                )
                continue
            custom_id = str(entry.get("custom_id") or "")
            raw_result_block = entry.get("result")
            result_block = raw_result_block if isinstance(raw_result_block, dict) else {}
            result_type = str(result_block.get("type") or "")

            if result_type != "succeeded":
                error_obj = result_block.get("error") or {}
                if isinstance(error_obj, dict):
                    nested_err = error_obj.get("error")
                    error_msg = (
                        (nested_err.get("message") if isinstance(nested_err, dict) else None)
                        or error_obj.get("message")
                    )
                else:
                    error_msg = str(error_obj) if error_obj else None
                error_msg = error_msg or (
                    f"Anthropic batch item status={result_type or 'errored'}"
                )
                results.append(
                    BatchItemResult(
                        custom_id=custom_id,
                        ok=False,
                        error_message=error_msg,
                    )
                )
                continue

            raw_message = result_block.get("message")
            message = raw_message if isinstance(raw_message, dict) else {}
            raw_content = message.get("content")
            content_blocks = raw_content if isinstance(raw_content, list) else []
            text = "\n".join(
                str(block.get("text") or "")
                for block in content_blocks
                if isinstance(block, dict) and block.get("type") == "text"
            ).strip()
            raw_usage = message.get("usage")
            usage: dict[str, Any] = raw_usage if isinstance(raw_usage, dict) else {}
            if not text:
                results.append(
                    BatchItemResult(
                        custom_id=custom_id,
                        ok=False,
                        error_message="Anthropic batch item returned empty content",
                        cache_read_input_tokens=_safe_optional_non_negative_int(
                            usage.get("cache_read_input_tokens")
                        ),
                        cache_creation_input_tokens=_safe_optional_non_negative_int(
                            usage.get("cache_creation_input_tokens")
                        ),
                    )
                )
                continue
            results.append(
                self.settle_item_text(
                    custom_id,
                    text,
                    output_type=output_type,
                    cache_read_input_tokens=_safe_optional_non_negative_int(
                        usage.get("cache_read_input_tokens")
                    ),
                    cache_creation_input_tokens=_safe_optional_non_negative_int(
                        usage.get("cache_creation_input_tokens")
                    ),
                )
            )
        return results

    async def fetch_results(
        self,
        provider_batch_id: str,
        *,
        output_type: type[T] | None = None,
        results_uri: str | None = None,
    ) -> list[BatchItemResult]:
        url = results_uri or f"{self.api_base}/v1/messages/batches/{provider_batch_id}/results"
        async with self._client() as client:
            resp = await _send_batch_request(
                provider_name="anthropic",
                action="batch results download",
                request_fn=lambda: client.get(url, headers=self._headers()),
            )
            jsonl_text = resp.text
        return self.parse_jsonl_results(jsonl_text, output_type=output_type)


class MockBatchAdapter(BatchEnrichmentAdapter):
    """Deterministic in-memory batch adapter for unit and integration tests."""

    provider_name = "mock"

    def __init__(
        self,
        *,
        responses: dict[str, Any] | None = None,
        responder: Callable[[BatchRequestItem], Any] | None = None,
        polls_until_complete: int = 0,
    ):
        self._responses = dict(responses or {})
        self._responder = responder
        self._polls_until_complete = max(0, int(polls_until_complete))
        self._batches: dict[str, dict[str, Any]] = {}

    def build_payload(
        self,
        items: Sequence[BatchRequestItem],
        *,
        shared_system_prompt: str | None = None,
    ) -> list[dict[str, Any]]:
        return [
            {
                "custom_id": item.custom_id,
                "system_prompt": shared_system_prompt or item.system_prompt,
                "user_prompt": item.user_prompt,
            }
            for item in items
        ]

    async def submit_batch(
        self,
        items: Sequence[BatchRequestItem],
        *,
        shared_system_prompt: str | None = None,
        display_name: str | None = None,
    ) -> BatchSubmissionResult:
        if not items:
            raise ValueError("Cannot submit an empty mock batch")
        batch_id = f"mockbatch_{uuid.uuid4().hex[:12]}"
        self._batches[batch_id] = {
            "items": list(items),
            "shared_system_prompt": shared_system_prompt,
            "polls": 0,
            "display_name": display_name,
        }
        return BatchSubmissionResult(
            provider="mock",
            provider_batch_id=batch_id,
            status="submitted",
            request_count=len(items),
        )

    async def poll_batch(self, provider_batch_id: str) -> BatchPollStatus:
        batch = self._batches.get(provider_batch_id)
        if batch is None:
            raise LookupError(f"Unknown mock batch id: {provider_batch_id}")
        batch["polls"] += 1
        total = len(batch["items"])
        if batch["polls"] <= self._polls_until_complete:
            return BatchPollStatus(
                provider="mock",
                provider_batch_id=provider_batch_id,
                status="in_progress",
                completed_count=0,
                failed_count=0,
                total_count=total,
            )
        return BatchPollStatus(
            provider="mock",
            provider_batch_id=provider_batch_id,
            status="completed",
            completed_count=total,
            failed_count=0,
            total_count=total,
            results_uri=f"mock://{provider_batch_id}/results",
        )

    async def fetch_results(
        self,
        provider_batch_id: str,
        *,
        output_type: type[T] | None = None,
        results_uri: str | None = None,
    ) -> list[BatchItemResult]:
        batch = self._batches.get(provider_batch_id)
        if batch is None:
            raise LookupError(f"Unknown mock batch id: {provider_batch_id}")
        settled: list[BatchItemResult] = []
        for item in batch["items"]:
            if item.custom_id in self._responses:
                raw_value = self._responses[item.custom_id]
            elif self._responder is not None:
                raw_value = self._responder(item)
            else:
                raw_value = {"status": "ok"}

            if isinstance(raw_value, BaseModel):
                raw_text = raw_value.model_dump_json()
            elif isinstance(raw_value, dict):
                raw_text = json.dumps(raw_value)
            else:
                raw_text = str(raw_value)

            settled.append(
                self.settle_item_text(
                    item.custom_id,
                    raw_text,
                    output_type=output_type,
                )
            )
        return settled


def build_batch_adapter(
    provider: str,
    *,
    api_key: str | None = None,
    model: str | None = None,
    api_base: str | None = None,
    runtime_settings: EffectiveAIRuntimeSettings | None = None,
    http_client_factory: Callable[[], httpx.AsyncClient] | None = None,
) -> BatchEnrichmentAdapter:
    """Factory resolving a provider name / runtime settings into a Batch API adapter."""
    normalized = (
        provider or (runtime_settings.llm_provider if runtime_settings else "") or ""
    ).strip().lower()

    if normalized == "mock":
        return MockBatchAdapter()

    if normalized == "gemini":
        resolved_key = api_key or (
            runtime_settings.gemini_api_key if runtime_settings else None
        )
        resolved_model = (
            model
            or (runtime_settings.gemini_model if runtime_settings else None)
            or DEFAULT_GEMINI_MODEL
        )
        if not resolved_key:
            raise ValueError("Missing required gemini_api_key for GeminiBatchAdapter")
        return GeminiBatchAdapter(
            api_key=resolved_key,
            model=resolved_model,
            api_base=api_base or DEFAULT_GEMINI_API_BASE,
            http_client_factory=http_client_factory,
        )

    if normalized in {"anthropic", "claude"}:
        resolved_key = api_key or (
            runtime_settings.anthropic_api_key if runtime_settings else None
        )
        resolved_model = (
            model
            or (runtime_settings.anthropic_model if runtime_settings else None)
            or DEFAULT_ANTHROPIC_MODEL
        )
        resolved_base = (
            api_base
            or (runtime_settings.anthropic_base_url if runtime_settings else None)
            or DEFAULT_ANTHROPIC_API_BASE
        )
        if not resolved_key:
            raise ValueError(
                "Missing required anthropic_api_key for AnthropicBatchAdapter"
            )
        return AnthropicBatchAdapter(
            api_key=resolved_key,
            model=resolved_model,
            api_base=resolved_base,
            http_client_factory=http_client_factory,
        )

    raise LLMCapabilityError(
        f"Provider '{normalized}' does not support asynchronous Batch API execution"
    )


__all__ = [
    "ANTHROPIC_API_VERSION",
    "ANTHROPIC_PROMPT_CACHING_BETA",
    "DEFAULT_ANTHROPIC_API_BASE",
    "DEFAULT_GEMINI_API_BASE",
    "AnthropicBatchAdapter",
    "BatchEnrichmentAdapter",
    "BatchItemResult",
    "BatchPollStatus",
    "BatchRequestItem",
    "BatchSubmissionResult",
    "GeminiBatchAdapter",
    "MockBatchAdapter",
    "build_batch_adapter",
]
