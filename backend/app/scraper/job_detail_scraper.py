"""
Job Detail Scraper

Fetches complete job details from JobsDB job pages.
Phase 2 of the two-phase scraping approach.

Extracts job data from window.SEEK_REDUX_DATA embedded in HTML.
"""

from __future__ import annotations

import asyncio
import logging
import random
from collections.abc import Callable
from typing import Any

import httpx

from app.utils.run_metrics import timed, timed_async
from app.config import settings
from app.scraper.access_block import classify_public_access_evidence
from app.scraper.log_events import build_scrape_log_event
from app.scraper.manual_action import (
    ManualActionRequiredError,
    build_session_recovery_manual_action,
)
from app.scraper.proxy_rotation import (
    ProxyLease,
    SourceProxyRuntime,
    build_source_proxy_runtime,
    get_active_source_proxy_runtime,
)
from app.sources.seek.config import SeekSiteConfig, get_seek_site_config
from app.sources.seek.parsers import parse_seek_detail_page
from app.sources.vacancy_url import same_vacancy
from app.utils.anti_detection import USER_AGENTS as STANDARD_USER_AGENTS
from app.utils.anti_detection import get_document_headers

logger = logging.getLogger(__name__)


class JobDetailScraper:
    """Scrapes detailed job information from SEEK APAC (JobsDB / JobStreet SG) pages."""

    BASE_URL = "https://hk.jobsdb.com/job"

    USER_AGENTS = STANDARD_USER_AGENTS

    def __init__(
        self,
        *,
        source_site: str | SeekSiteConfig = "jobsdb",
        proxy_runtime: SourceProxyRuntime | None = None,
    ):
        self.site_config: SeekSiteConfig = get_seek_site_config(source_site)
        self.source_site: str = self.site_config.source_site
        self.site_origin: str = (
            settings.jobsdb_base_url.rstrip("/")
            if self.source_site == "jobsdb"
            else self.site_config.base_url.rstrip("/")
        )
        self.BASE_URL = f"{self.site_origin}/job"
        self.min_delay = getattr(settings, "scraper_min_delay", 3.0)
        self.max_delay = getattr(settings, "scraper_max_delay", 6.0)
        self._proxy_runtime = proxy_runtime

    def _resolve_proxy_runtime(self) -> SourceProxyRuntime:
        if self._proxy_runtime is not None:
            return self._proxy_runtime
        active = get_active_source_proxy_runtime(self.source_site)
        if active is not None:
            return active
        return build_source_proxy_runtime(self.source_site, settings_obj=settings)

    def _get_headers(self, referer: str | None = None) -> dict[str, str]:
        """Get RFC-consistent standard browser navigation headers."""
        default_referer = f"{self.site_origin}/"
        return get_document_headers(
            user_agent=random.choice(self.USER_AGENTS),
            referer=referer or default_referer,
        )

    @timed_async("detail")
    async def fetch_job_detail(
        self,
        job_id: str,
        client: httpx.AsyncClient | None = None,
    ) -> dict[str, Any] | None:
        """Fetch and parse job details for a single job ID."""
        url = self.site_config.job_detail_url(job_id)
        referer = f"{self.site_origin}/jobs?classification={job_id[:4]}"
        logger.debug(
            build_scrape_log_event(
                "SCRAPE_DETAIL_START",
                source=self.source_site,
                source_job_id=job_id,
                url=url,
            )
        )

        proxy_runtime = self._resolve_proxy_runtime()
        lease: ProxyLease | None = None
        should_close = client is None
        if client is None:
            if proxy_runtime.enabled:
                lease = await proxy_runtime.acquire_lease()
                client = httpx.AsyncClient(
                    timeout=proxy_runtime.request_timeout_s,
                    trust_env=False,
                    **proxy_runtime.build_httpx_client_kwargs(lease),
                )
            else:
                client = httpx.AsyncClient(timeout=30.0, trust_env=False)
        else:
            lease = getattr(client, "_proxy_lease", None)

        try:
            headers = proxy_runtime.merge_request_headers(self._get_headers(referer))
            with timed("http"):
                response = await client.get(url, headers=headers, follow_redirects=True)
            is_non_error_status = 200 <= response.status_code < 300
            header_or_url_evidence = (
                classify_public_access_evidence(
                    status_code=response.status_code,
                    final_url=str(response.url),
                    text="",
                    headers=response.headers,
                )
                if is_non_error_status
                else None
            )
            detail: dict[str, Any] | None = None
            changed = not same_vacancy(url, str(response.url))
            if header_or_url_evidence is None and is_non_error_status and not changed:
                detail = parse_seek_detail_page(
                    response.text, job_id=job_id, site_config=self.site_config
                )

            if detail is not None:
                if proxy_runtime.enabled:
                    await proxy_runtime.report_success(stage="detail_page", lease=lease)
                logger.debug(
                    build_scrape_log_event(
                        "SCRAPE_DETAIL_OK",
                        source=self.source_site,
                        source_job_id=job_id,
                        url=url,
                    )
                )
                return detail

            access_evidence = header_or_url_evidence or classify_public_access_evidence(
                status_code=response.status_code,
                final_url=str(response.url),
                text=(
                    response.text
                    if len(response.text) <= 65536
                    else response.text[:4096]
                ),
                headers=response.headers,
            )
            if access_evidence is not None:
                if proxy_runtime.enabled:
                    blocked_status = access_evidence.status_code or response.status_code
                    if blocked_status in {403, 429}:
                        await proxy_runtime.report_http_failure(
                            stage="detail_page",
                            lease=lease,
                            status_code=blocked_status,
                        )
                    else:
                        await proxy_runtime.report_challenge(
                            stage="detail_page",
                            lease=lease,
                        )
                logger.warning(
                    build_scrape_log_event(
                        "SCRAPE_DETAIL_MANUAL_ACTION",
                        source=self.source_site,
                        source_job_id=job_id,
                        classification=access_evidence.classification,
                        status_code=access_evidence.status_code,
                        reason=access_evidence.reason,
                    )
                )
                raise build_session_recovery_manual_action(
                    source_site=self.source_site,
                    stage="detail_page",
                    blocked_url=access_evidence.final_url or url,
                    referer=referer,
                    classification=access_evidence.classification,
                    evidence=access_evidence.to_payload(),
                )
            try:
                response.raise_for_status()
            except httpx.HTTPStatusError:
                if proxy_runtime.enabled:
                    await proxy_runtime.report_http_failure(
                        stage="detail_page",
                        lease=lease,
                        status_code=response.status_code,
                    )
                raise

            if proxy_runtime.enabled:
                await proxy_runtime.report_success(stage="detail_page", lease=lease)

            logger.warning(
                build_scrape_log_event(
                    "SCRAPE_DETAIL_FAIL",
                    source=self.source_site,
                    source_job_id=job_id,
                    reason="redirect_identity_mismatch" if changed else "missing_detail_payload",
                )
            )
            return None

        except ManualActionRequiredError:
            raise
        except httpx.HTTPError as exc:
            if proxy_runtime.enabled and not isinstance(exc, httpx.HTTPStatusError):
                await proxy_runtime.report_network_failure(
                    stage="detail_page",
                    lease=lease,
                )
            logger.warning(
                build_scrape_log_event(
                    "SCRAPE_DETAIL_FAIL",
                    source=self.source_site,
                    source_job_id=job_id,
                    url=url,
                    error=type(exc).__name__,
                )
            )
            return None
        finally:
            if should_close:
                await client.aclose()

    async def fetch_multiple_jobs(
        self,
        job_ids: list[str],
        on_progress: Callable[..., Any] | None = None,
    ) -> list[dict[str, Any]]:
        """Fetch details for multiple jobs with rate limiting."""
        results = []
        total = len(job_ids)
        logger.info(
            build_scrape_log_event(
                "SCRAPE_DETAIL_BATCH_START",
                source=self.source_site,
                jobs=total,
            )
        )

        proxy_runtime = self._resolve_proxy_runtime()
        active_client: httpx.AsyncClient | None = None
        active_lease_id: str | None = None
        try:
            for i, job_id in enumerate(job_ids):
                if proxy_runtime.enabled:
                    lease = await proxy_runtime.acquire_lease()
                    lease_id = lease.lease_id if lease is not None else None
                    if active_client is None or active_lease_id != lease_id:
                        if active_client is not None:
                            old_client = active_client
                            active_client = None
                            active_lease_id = None
                            await old_client.aclose()
                        active_client = httpx.AsyncClient(
                            timeout=proxy_runtime.request_timeout_s,
                            trust_env=False,
                            **proxy_runtime.build_httpx_client_kwargs(lease),
                        )
                        active_client._proxy_lease = lease  # type: ignore[attr-defined]
                        active_lease_id = lease_id
                elif active_client is None:
                    active_client = httpx.AsyncClient(timeout=30.0, trust_env=False)

                detail = await self.fetch_job_detail(job_id, active_client)

                if detail:
                    results.append(detail)

                if on_progress:
                    on_progress(i + 1, total, len(results), detail)

                # Rate limiting between requests
                if i < total - 1:
                    delay = random.uniform(self.min_delay, self.max_delay)
                    with timed("retry_wait"):
                        await asyncio.sleep(delay)
        finally:
            if active_client is not None:
                await active_client.aclose()

        logger.info(
            build_scrape_log_event(
                "SCRAPE_DETAIL_BATCH_OK",
                source=self.source_site,
                jobs=total,
                completed=len(results),
            )
        )
        return results
