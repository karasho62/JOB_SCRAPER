"""Regression tests verifying internal/local HTTP clients disable ambient proxy env (#378)."""

from __future__ import annotations

import httpx
import pytest

from app.services.recommendation_client import RecommendationClient
from app.services.retrieval_client import RetrievalClient
from app.workflows.prefect_runtime import PrefectOrchestrator


def test_prefect_orchestrator_client_disables_trust_env_under_socks_proxy(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ALL_PROXY", "socks5h://127.0.0.1:7890")
    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:7890")
    monkeypatch.setenv("HTTPS_PROXY", "http://127.0.0.1:7890")

    runtime = PrefectOrchestrator(api_url="http://127.0.0.1:4200/api", enabled=True)
    client = runtime._client()
    try:
        assert client.trust_env is False
    finally:
        client.close()


@pytest.mark.asyncio
async def test_retrieval_and_recommendation_clients_disable_trust_env_under_socks_proxy(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ALL_PROXY", "socks5h://127.0.0.1:7890")
    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:7890")
    monkeypatch.setenv("HTTPS_PROXY", "http://127.0.0.1:7890")

    observed_trust_env: list[bool] = []

    async def fake_post(self: httpx.AsyncClient, url: str, **kwargs):
        observed_trust_env.append(self.trust_env)
        request = httpx.Request("POST", f"http://retrieval.local{url}")
        if url.endswith("/export"):
            return httpx.Response(
                200,
                request=request,
                headers={"content-type": "text/csv; charset=utf-8"},
                content=b"job_id\n",
            )
        return httpx.Response(200, request=request, json={"items": [], "total": 0})

    async def fake_get(self: httpx.AsyncClient, url: str, **kwargs):
        observed_trust_env.append(self.trust_env)
        request = httpx.Request("GET", f"http://recommendation.local{url}")
        return httpx.Response(200, request=request, json={"items": []})

    monkeypatch.setattr(httpx.AsyncClient, "post", fake_post)
    monkeypatch.setattr(httpx.AsyncClient, "get", fake_get)

    retrieval = RetrievalClient(base_url="http://127.0.0.1:8000")
    assert await retrieval.search_jobs({"query": "python"}) == {"items": [], "total": 0}
    export_result = await retrieval.export_jobs_csv({"query": "python"})
    assert export_result.content == b"job_id\n"

    recommendation = RecommendationClient(base_url="http://127.0.0.1:8000")
    assert await recommendation.get_job_recommendations("job-1", limit=3) == {"items": []}

    assert observed_trust_env == [False, False, False]
