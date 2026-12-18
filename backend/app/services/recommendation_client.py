from __future__ import annotations

import math
from typing import Any, cast

import httpx


class RecommendationClientError(RuntimeError):
    """Base recommendation proxy error."""


class RecommendationClientUnavailableError(RecommendationClientError):
    """Raised when the recommendation API cannot be reached."""


class RecommendationClientResponseError(RecommendationClientError):
    """Raised when the recommendation API returns an application error."""

    def __init__(self, *, status_code: int, detail: Any):
        super().__init__(f"recommendation-api returned HTTP {status_code}")
        self.status_code = status_code
        self.detail = detail


class RecommendationClient:
    def __init__(
        self,
        *,
        base_url: str | None,
        timeout_s: float = 30.0,
        transport: httpx.AsyncBaseTransport | None = None,
    ):
        if isinstance(timeout_s, bool):
            raise ValueError("timeout_s must be a positive finite number")
        try:
            parsed_timeout = float(timeout_s)
        except (TypeError, ValueError) as exc:
            raise ValueError("timeout_s must be a positive finite number") from exc
        if not math.isfinite(parsed_timeout) or parsed_timeout <= 0:
            raise ValueError("timeout_s must be a positive finite number")
        self.base_url = base_url
        self.timeout_s = parsed_timeout
        self.transport = transport

    async def get_job_recommendations(self, job_id, *, limit: int = 5) -> dict[str, Any]:
        if not self.base_url:
            raise RecommendationClientUnavailableError("recommendation_api_url is not configured")
        if isinstance(limit, bool) or not isinstance(limit, int) or not (1 <= limit <= 20):
            raise ValueError("limit must be an integer between 1 and 20")
        raw_job_id = str(job_id).strip() if job_id is not None else ""
        if not raw_job_id:
            raise ValueError("job_id must not be empty")

        try:
            async with httpx.AsyncClient(
                base_url=self.base_url,
                timeout=self.timeout_s,
                transport=self.transport,
                trust_env=False,
            ) as client:
                response = await client.get(
                    "/api/internal/recommendations/jobs",
                    params={"job_id": raw_job_id, "limit": limit},
                )
        except httpx.RequestError as exc:
            raise RecommendationClientUnavailableError(
                f"recommendation-api request failed: {exc.__class__.__name__}"
            ) from exc

        if response.is_error:
            detail: Any
            try:
                detail = response.json()
            except ValueError:
                detail = {
                    "code": "recommendation_api_error",
                    "message": response.text,
                }
            raise RecommendationClientResponseError(status_code=response.status_code, detail=detail)

        try:
            payload = response.json()
        except ValueError as exc:
            raise RecommendationClientResponseError(
                status_code=502,
                detail={
                    "code": "recommendation_api_invalid_response",
                    "message": "Recommendation API returned an invalid JSON response",
                },
            ) from exc
        if not isinstance(payload, dict):
            raise RecommendationClientResponseError(
                status_code=502,
                detail={
                    "code": "recommendation_api_invalid_response",
                    "message": "Recommendation API returned a non-object JSON payload",
                },
            )
        return cast(dict[str, Any], payload)
