from __future__ import annotations

import inspect
import logging
from typing import Any

import httpx

from app.scraper.access_block import classify_public_access_evidence
from app.scraper.ctgoodjobs.category_registry import CTGOODJOBS_BASE_URL
from app.scraper.ctgoodjobs.page_state import is_valid_ctgoodjobs_page
from app.scraper.log_events import build_scrape_log_event
from app.scraper.manual_action import (
    RESUMABLE_SESSION_CLASSIFICATIONS,
    ManualActionRequiredError,
    build_session_recovery_manual_action,
)
from app.scraper.proxy_rotation import (
    ProxyLease,
    SourceProxyRuntime,
    build_source_proxy_runtime,
    get_active_ctgoodjobs_proxy_runtime,
    get_active_source_proxy_runtime,
)
from app.utils.anti_detection import ExponentialBackoff, get_document_headers

logger = logging.getLogger(__name__)

_TRANSIENT_STATUS_CODES = {502, 503, 504}
_TRANSIENT_EXCEPTIONS = (
    httpx.ConnectError,
    httpx.ReadTimeout,
    httpx.RemoteProtocolError,
)
_INTERSTITIAL_MARKERS = (
    "just a moment",
    "cf-challenge",
    "challenges.cloudflare.com",
    "verify you are human",
    "let's confirm you are human",
    "lets confirm you are human",
    "complete the security check before continuing",
)


class CTGoodJobsFetchError(RuntimeError):
    def __init__(
        self,
        *,
        stage: str,
        url: str,
        attempts: int,
        status_code: int | None = None,
        exception_type: str | None = None,
        challenge_detected: bool = False,
    ) -> None:
        details = (
            f"status_code={status_code}"
            if status_code is not None
            else f"exception_type={exception_type or 'unknown'}"
        )
        super().__init__(
            f"CTGoodJobs {stage} fetch failed after {attempts} attempts ({details}) url={url}"
        )
        self.stage = stage
        self.url = url
        self.attempts = attempts
        self.status_code = status_code
        self.exception_type = exception_type
        self.challenge_detected = bool(challenge_detected)


def looks_like_interstitial_html(html: str) -> bool:
    lowered = (html or "").lower()
    return any(marker in lowered for marker in _INTERSTITIAL_MARKERS)


def build_document_headers(*, referer: str | None = None) -> dict[str, str]:
    return get_document_headers(referer=referer or f"{CTGOODJOBS_BASE_URL}/")


def _create_http_client(
    *,
    timeout_s: float,
    proxy_runtime: SourceProxyRuntime,
    lease: ProxyLease | None,
) -> httpx.AsyncClient:
    return httpx.AsyncClient(
        timeout=timeout_s,
        follow_redirects=True,
        trust_env=False,
        **proxy_runtime.build_httpx_client_kwargs(lease),
    )


async def _close_http_client(http_client: Any) -> None:
    aclose = getattr(http_client, "aclose", None)
    if callable(aclose):
        await aclose()
        return
    close = getattr(http_client, "close", None)
    if callable(close):
        result = close()
        if inspect.isawaitable(result):
            await result


def _extract_http_status_error(exc: Exception) -> tuple[bool, int | None]:
    if isinstance(exc, httpx.HTTPStatusError):
        status_code = exc.response.status_code if exc.response is not None else None
        return True, status_code
    return False, None


def _is_transient_network_exception(exc: Exception) -> bool:
    return isinstance(exc, _TRANSIENT_EXCEPTIONS)


def _build_access_manual_action(
    *,
    classification: str,
    stage: str,
    blocked_url: str,
    referer: str | None,
    evidence: dict[str, Any],
) -> ManualActionRequiredError:
    normalized = str(classification or "").strip().lower()
    if normalized in RESUMABLE_SESSION_CLASSIFICATIONS:
        return build_session_recovery_manual_action(
            source_site="ctgoodjobs",
            stage=stage,
            blocked_url=blocked_url,
            referer=referer,
            classification=normalized,
            evidence=evidence,
        )
    if normalized == "source_blocked":
        return ManualActionRequiredError(
            source_site="ctgoodjobs",
            stage=stage,
            blocked_url=blocked_url,
            referer=referer,
            classification="source_blocked",
            message=(
                "CTGoodJobs explicitly blocked access to this page. "
                "Inspect the source block details or rotate network/proxy before retrying."
            ),
            instructions=[
                "Inspect the CTGoodJobs block notice and verify whether the route is restricted.",
                "Rotate to a clean residential IP or verify access in a browser, then resume.",
            ],
            evidence=evidence,
        )
    if normalized == "access_denied":
        return ManualActionRequiredError(
            source_site="ctgoodjobs",
            stage=stage,
            blocked_url=blocked_url,
            referer=referer,
            classification="access_denied",
            action_type="session_recovery",
            message=(
                "CTGoodJobs denied access (HTTP 403) across available attempts. "
                "Rotate the proxy/network or verify access in a browser, then resume."
            ),
            instructions=[
                "Verify CTGoodJobs is reachable or switch to a healthy residential exit IP.",
                "Resume this crawl once access is restored; completed progress is preserved.",
            ],
            evidence=evidence,
        )
    return ManualActionRequiredError(
        source_site="ctgoodjobs",
        stage=stage,
        blocked_url=blocked_url,
        referer=referer,
        classification=normalized or None,
        message="CTGoodJobs requires operator intervention before this crawl can continue.",
        evidence=evidence,
    )


async def _report_proxy_access_failure(
    *,
    proxy_runtime: SourceProxyRuntime,
    stage: str,
    lease: ProxyLease | None,
    status_code: int | None,
) -> None:
    if not proxy_runtime.enabled:
        return
    if status_code in {403, 429}:
        await proxy_runtime.report_http_failure(
            stage=stage,
            lease=lease,
            status_code=status_code,
        )
    else:
        await proxy_runtime.report_challenge(
            stage=stage,
            lease=lease,
        )


async def fetch_html_document(
    url: str,
    *,
    stage: str,
    client: Any | None = None,
    timeout_s: float = 30.0,
    referer: str | None = None,
    max_attempts: int = 3,
    proxy_runtime: SourceProxyRuntime | None = None,
) -> str:
    active_proxy_runtime = (
        proxy_runtime
        or get_active_source_proxy_runtime("ctgoodjobs")
        or get_active_ctgoodjobs_proxy_runtime()
        or build_source_proxy_runtime("ctgoodjobs")
    )
    effective_timeout_s = (
        active_proxy_runtime.request_timeout_s
        if active_proxy_runtime.enabled
        else timeout_s
    )
    owned_client = client is None and not active_proxy_runtime.enabled
    if owned_client:
        client = _create_http_client(
            timeout_s=effective_timeout_s,
            proxy_runtime=active_proxy_runtime,
            lease=None,
        )

    backoff = ExponentialBackoff(
        base_delay=1.0,
        max_delay=8.0,
        max_retries=max_attempts,
        jitter=0.25,
    )

    try:
        for attempt in range(max_attempts):
            attempt_client = client
            attempt_proxy_lease: ProxyLease | None = None
            owns_attempt_client = False
            try:
                logger.debug(
                    build_scrape_log_event(
                        "SCRAPE_FETCH_START",
                        source="ctgoodjobs",
                        stage=stage,
                        url=url,
                        attempt=attempt + 1,
                    )
                )
                if active_proxy_runtime.enabled:
                    attempt_proxy_lease = await active_proxy_runtime.acquire_lease()
                    attempt_client = _create_http_client(
                        timeout_s=effective_timeout_s,
                        proxy_runtime=active_proxy_runtime,
                        lease=attempt_proxy_lease,
                    )
                    owns_attempt_client = True
                request_headers = active_proxy_runtime.merge_request_headers(
                    build_document_headers(referer=referer)
                )
                if attempt_client is None:
                    raise RuntimeError("HTTP client unavailable for ctgoodjobs fetch")
                response = await attempt_client.get(url, headers=request_headers)
                response_text = response.text or ""
                response_url = str(response.url or url)
                valid_page = (
                    200 <= response.status_code < 300
                ) and is_valid_ctgoodjobs_page(
                    stage=stage,
                    html=response_text,
                    url=response_url,
                )
                access_evidence = classify_public_access_evidence(
                    status_code=response.status_code,
                    final_url=response_url,
                    text=(
                        None
                        if valid_page
                        else (
                            response_text
                            if len(response_text) <= 65536
                            else response_text[:4096]
                        )
                    ),
                    headers=response.headers,
                )
                classification = (
                    access_evidence.classification if access_evidence is not None else None
                )
                if access_evidence is not None and classification == "ip_blocked":
                    await _report_proxy_access_failure(
                        proxy_runtime=active_proxy_runtime,
                        stage=stage,
                        lease=attempt_proxy_lease,
                        status_code=access_evidence.status_code,
                    )
                    logger.warning(
                        build_scrape_log_event(
                            "SCRAPE_FETCH_MANUAL_ACTION",
                            source="ctgoodjobs",
                            stage=stage,
                            classification="ip_blocked",
                            status_code=access_evidence.status_code,
                            reason=access_evidence.reason,
                            attempt=attempt + 1,
                        )
                    )
                    raise _build_access_manual_action(
                        classification="ip_blocked",
                        stage=stage,
                        blocked_url=access_evidence.final_url or url,
                        referer=referer,
                        evidence=access_evidence.to_payload(),
                    )
                if access_evidence is not None and classification == "source_blocked":
                    await _report_proxy_access_failure(
                        proxy_runtime=active_proxy_runtime,
                        stage=stage,
                        lease=attempt_proxy_lease,
                        status_code=access_evidence.status_code,
                    )
                    logger.warning(
                        build_scrape_log_event(
                            "SCRAPE_FETCH_MANUAL_ACTION",
                            source="ctgoodjobs",
                            stage=stage,
                            classification="source_blocked",
                            status_code=access_evidence.status_code,
                            reason=access_evidence.reason,
                            attempt=attempt + 1,
                        )
                    )
                    raise _build_access_manual_action(
                        classification="source_blocked",
                        stage=stage,
                        blocked_url=access_evidence.final_url or url,
                        referer=referer,
                        evidence=access_evidence.to_payload(),
                    )
                if access_evidence is not None and classification == "access_denied":
                    await _report_proxy_access_failure(
                        proxy_runtime=active_proxy_runtime,
                        stage=stage,
                        lease=attempt_proxy_lease,
                        status_code=access_evidence.status_code or response.status_code,
                    )
                    if active_proxy_runtime.enabled and attempt < max_attempts - 1:
                        logger.warning(
                            build_scrape_log_event(
                                "SCRAPE_FETCH_RETRY",
                                source="ctgoodjobs",
                                stage=stage,
                                classification="access_denied",
                                status_code=access_evidence.status_code or response.status_code,
                                attempt=attempt + 1,
                                max_attempts=max_attempts,
                            )
                        )
                        await backoff.wait(attempt)
                        continue
                    logger.warning(
                        build_scrape_log_event(
                            "SCRAPE_FETCH_MANUAL_ACTION",
                            source="ctgoodjobs",
                            stage=stage,
                            classification="access_denied",
                            status_code=access_evidence.status_code or response.status_code,
                            reason=access_evidence.reason,
                            attempt=attempt + 1,
                        )
                    )
                    raise _build_access_manual_action(
                        classification="access_denied",
                        stage=stage,
                        blocked_url=access_evidence.final_url or url,
                        referer=referer,
                        evidence=access_evidence.to_payload(),
                    )
                if classification == "waf_challenge" or (
                    not valid_page and looks_like_interstitial_html(response_text)
                ):
                    if active_proxy_runtime.enabled:
                        await active_proxy_runtime.report_challenge(
                            stage=stage,
                            lease=attempt_proxy_lease,
                        )
                    if attempt == max_attempts - 1:
                        challenge_evidence = (
                            access_evidence.to_payload()
                            if access_evidence is not None
                            else {
                                "final_url": response_url,
                                "status_code": response.status_code,
                                "reason": "interstitial_marker",
                            }
                        )
                        raise _build_access_manual_action(
                            classification="waf_challenge",
                            stage=stage,
                            blocked_url=response_url,
                            referer=referer,
                            evidence=challenge_evidence,
                        )
                    logger.warning(
                        build_scrape_log_event(
                            "SCRAPE_FETCH_RETRY",
                            source="ctgoodjobs",
                            stage=stage,
                            classification="waf_challenge",
                            attempt=attempt + 1,
                            max_attempts=max_attempts,
                        )
                    )
                    await backoff.wait(attempt)
                    continue
                response.raise_for_status()
                if active_proxy_runtime.enabled:
                    await active_proxy_runtime.report_success(
                        stage=stage,
                        lease=attempt_proxy_lease,
                    )
                logger.debug(
                    build_scrape_log_event(
                        "SCRAPE_FETCH_OK",
                        source="ctgoodjobs",
                        stage=stage,
                        url=url,
                        attempt=attempt + 1,
                    )
                )
                return response_text
            except ManualActionRequiredError:
                raise
            except Exception as exc:
                is_http_error, status_code = _extract_http_status_error(exc)
                if is_http_error:
                    if active_proxy_runtime.enabled:
                        await active_proxy_runtime.report_http_failure(
                            stage=stage,
                            lease=attempt_proxy_lease,
                            status_code=status_code,
                        )
                    is_retryable = status_code in _TRANSIENT_STATUS_CODES
                    if (not is_retryable) or attempt == max_attempts - 1:
                        raise CTGoodJobsFetchError(
                            stage=stage,
                            url=url,
                            attempts=attempt + 1,
                            status_code=status_code,
                            exception_type=type(exc).__name__,
                        ) from exc
                    logger.warning(
                        "Transient CTGoodJobs %s fetch failure: url=%s status_code=%s attempt=%s/%s",
                        stage,
                        url,
                        status_code,
                        attempt + 1,
                        max_attempts,
                    )
                elif _is_transient_network_exception(exc):
                    if active_proxy_runtime.enabled:
                        await active_proxy_runtime.report_network_failure(
                            stage=stage,
                            lease=attempt_proxy_lease,
                        )
                    if attempt == max_attempts - 1:
                        raise CTGoodJobsFetchError(
                            stage=stage,
                            url=url,
                            attempts=attempt + 1,
                            exception_type=type(exc).__name__,
                        ) from exc
                    logger.warning(
                        "Transient CTGoodJobs %s fetch exception: url=%s exception_type=%s attempt=%s/%s",
                        stage,
                        url,
                        type(exc).__name__,
                        attempt + 1,
                        max_attempts,
                    )
                else:
                    raise
            finally:
                if owns_attempt_client and attempt_client is not None:
                    await _close_http_client(attempt_client)

            await backoff.wait(attempt)
    finally:
        if owned_client and client is not None:
            await _close_http_client(client)

    raise AssertionError("unreachable")
