"""One-way Prefect 3 runtime client, work-pool status, and flow-run controls (ADR-0010)."""

from __future__ import annotations

import logging
import math
import re
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Literal
from uuid import UUID

import httpx

from app.config import settings
from app.services.source_sites import ACTIVE_CRAWL_SOURCE_SITES

logger = logging.getLogger(__name__)

CRAWL_DEPLOYMENT_NAME = "crawl-dispatch-flow/crawl-dispatch"
SCHEDULED_AUTOMATION_DEPLOYMENT_NAME = (
    "scheduled-automation-dispatch-flow/scheduled-automation-dispatch"
)
JOB_ENRICHMENT_DEPLOYMENT_NAME = "job-enrichment-run-flow/job-enrichment"
COMPANY_ENRICHMENT_DEPLOYMENT_NAME = (
    "canonical-employer-enrichment-flow/canonical-employer-enrichment"
)
LINKEDIN_POSTS_TRIAGE_DEPLOYMENT_NAME = (
    "linkedin-hiring-posts-triage-flow/linkedin-posts-triage"
)
LINKEDIN_SOCIAL_CAPTURE_DEPLOYMENT_NAME = (
    "linkedin-social-capture-flow/linkedin-social-capture"
)
PREFECT_TERMINAL_STATES = frozenset({"CANCELLED", "CRASHED", "COMPLETED", "FAILED"})
DEFAULT_WORK_POOL = "default"
CRAWLER_WORK_POOL = "crawler"
BROWSER_WORKERS_CONCURRENCY_LIMIT_NAME = "browser-workers"
DIRECT_SUPPORTED_HEADED_SOURCES = frozenset(ACTIVE_CRAWL_SOURCE_SITES)
_PREFECT_CLIENT_ERRORS = (
    httpx.HTTPError,
    httpx.InvalidURL,
    ValueError,
    RuntimeError,
    OSError,
)


class HeadedCrawlWorkerUnavailableError(RuntimeError):
    """Raised when a requested headed crawl runtime is unavailable."""


@dataclass(frozen=True)
class PrefectTriggerResult:
    """Structured outcome of a one-way FastAPI -> Prefect flow trigger."""

    triggered: bool
    flow_run_id: str | None = None
    deployment_name: str | None = None
    work_pool: str | None = None
    prefect_ui_url: str | None = None
    reason: str | None = None
    # Only a failed lookup proves that no run was submitted. An interrupted
    # create request can already have been accepted by Prefect.
    submission_attempted: bool | None = None


def _prefect_identifier(payload: Any) -> str | None:
    value = payload.get("id") if isinstance(payload, dict) else None
    if isinstance(value, str) and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}", value.strip()):
        return value.strip()
    return None


def build_prefect_flow_run_url(
    flow_run_id: str | UUID | None,
    *,
    ui_base_url: str | None = None,
) -> str | None:
    """Build a direct Prefect UI URL for a flow run."""
    normalized_id = str(flow_run_id or "").strip()
    if not normalized_id:
        return None
    base = (ui_base_url or settings.prefect_ui_base_url or "").strip().rstrip("/")
    if not base:
        return None
    return f"{base}/runs/flow-run/{normalized_id}"


def ensure_crawl_runtime_ready(
    *,
    crawl_mode: str | None,
    source_site: str | None = None,
) -> None:
    """Verify runtime readiness for the requested crawl mode and source."""
    if str(crawl_mode or "").strip().lower() != "headed":
        return

    normalized_source = str(source_site or "").strip().lower()
    if normalized_source in DIRECT_SUPPORTED_HEADED_SOURCES:
        return

    status = get_prefect_runtime_status()
    crawler_pool = (status.get("work_pools") or {}).get(CRAWLER_WORK_POOL) or {}
    if crawler_pool.get("available") is True:
        return

    raise HeadedCrawlWorkerUnavailableError(
        "Crawler work pool is unavailable for headed execution. "
        "Start prefect-worker-crawler (profile `crawler`) and retry."
    )


ensure_headed_crawl_worker_available = ensure_crawl_runtime_ready


class PrefectOrchestrator:
    """Thin one-way Prefect 3 REST orchestrator that degrades gracefully offline."""

    def __init__(
        self,
        *,
        api_url: str | None = None,
        ui_base_url: str | None = None,
        enabled: bool | None = None,
        timeout_seconds: float = 2.0,
        http_client: httpx.Client | None = None,
    ) -> None:
        self.api_url = (api_url or settings.prefect_api_url or "").rstrip("/")
        self.ui_base_url = (ui_base_url or settings.prefect_ui_base_url or "").rstrip("/")
        self.enabled = settings.prefect_enabled if enabled is None else bool(enabled)
        parsed_timeout = float(timeout_seconds)
        self.timeout_seconds = (
            parsed_timeout
            if math.isfinite(parsed_timeout) and parsed_timeout > 0
            else 2.0
        )
        self._http_client = http_client

    def _client(self) -> httpx.Client:
        if self._http_client is not None:
            return self._http_client
        # Prefect runs on the internal Docker/localhost network and must not use ambient proxy env vars.
        return httpx.Client(timeout=self.timeout_seconds, trust_env=False)

    def _close_if_owned(self, client: httpx.Client) -> None:
        if self._http_client is None:
            client.close()

    def _create_flow_run(
        self, client: httpx.Client, deployment_id: str, body: dict[str, Any], *, verify_crawl: bool,
    ) -> str | None:
        """Recover a lost crawl receipt with one read, never a second creation."""
        try:
            response = client.post(
                f"{self.api_url}/deployments/{deployment_id}/create_flow_run", json=body,
            )
            response.raise_for_status()
            run = response.json()
        except _PREFECT_CLIENT_ERRORS:
            if not verify_crawl:
                raise
            run = None
        if not verify_crawl:
            return _prefect_identifier(run)

        key = body["idempotency_key"]

        def matches(record: Any, *, strict: bool) -> str | None:
            identifier = _prefect_identifier(record)
            if not identifier:
                return None
            # A direct response may contain only the new run ID. A separate
            # lookup must prove the deployment, attempt, job and plan together.
            for field, expected in (("deployment_id", deployment_id), ("idempotency_key", key)):
                if (strict or field in record) and record.get(field) != expected:
                    return None
            if strict or "parameters" in record:
                params = record.get("parameters")
                if not isinstance(params, dict) or any(
                    params.get(name) != value for name, value in body["parameters"].items()
                ):
                    return None
            return identifier

        identifier = matches(run, strict=False)
        if identifier:
            return identifier
        lookup = client.post(
            f"{self.api_url}/flow_runs/filter",
            json={"flow_runs": {"idempotency_key": {"any_": [key]}}, "limit": 2},
        )
        lookup.raise_for_status()
        candidates = lookup.json()
        if not isinstance(candidates, list) or len(candidates) != 1:
            return None
        return matches(candidates[0], strict=True)

    def _trigger_deployment(
        self,
        *,
        deployment_name: str,
        work_pool: str,
        parameters: dict[str, Any],
        tags: list[str] | None = None,
        run_name: str | None = None,
        idempotency_key: str | None = None,
    ) -> PrefectTriggerResult:
        if not self.enabled:
            return PrefectTriggerResult(
                triggered=False,
                deployment_name=deployment_name,
                work_pool=work_pool,
                reason="prefect_disabled",
            )
        if not self.api_url:
            return PrefectTriggerResult(
                triggered=False,
                deployment_name=deployment_name,
                work_pool=work_pool,
                reason="prefect_api_url_unconfigured",
                submission_attempted=False,
            )

        client = None
        submission_attempted = False
        try:
            client = self._client()
            lookup = client.get(f"{self.api_url}/deployments/name/{deployment_name}")
            if lookup.status_code == 404:
                logger.warning(
                    "Prefect deployment %s is not registered yet; domain state remains persisted.",
                    deployment_name,
                )
                return PrefectTriggerResult(
                    triggered=False,
                    deployment_name=deployment_name,
                    work_pool=work_pool,
                    reason="deployment_not_found",
                    submission_attempted=False,
                )
            lookup.raise_for_status()
            deployment_id = _prefect_identifier(lookup.json())
            if not deployment_id:
                return PrefectTriggerResult(
                    triggered=False,
                    deployment_name=deployment_name,
                    work_pool=work_pool,
                    reason="deployment_id_missing",
                    submission_attempted=False,
                )

            body: dict[str, Any] = {
                "parameters": parameters,
                "tags": list(tags or []),
            }
            if run_name:
                body["name"] = run_name
            if idempotency_key:
                body["idempotency_key"] = idempotency_key

            submission_attempted = True
            flow_run_id = self._create_flow_run(
                client, deployment_id, body,
                verify_crawl=deployment_name == CRAWL_DEPLOYMENT_NAME and bool(idempotency_key),
            )
            return PrefectTriggerResult(
                triggered=flow_run_id is not None,
                flow_run_id=flow_run_id,
                deployment_name=deployment_name,
                work_pool=work_pool,
                prefect_ui_url=build_prefect_flow_run_url(
                    flow_run_id,
                    ui_base_url=self.ui_base_url,
                ),
                reason=None if flow_run_id else "flow_run_id_missing",
                submission_attempted=True,
            )
        except _PREFECT_CLIENT_ERRORS as exc:
            logger.warning(
                "Prefect one-way trigger failed for deployment=%s: %s",
                deployment_name,
                exc,
            )
            return PrefectTriggerResult(
                triggered=False,
                deployment_name=deployment_name,
                work_pool=work_pool,
                reason=f"prefect_unreachable:{type(exc).__name__}",
                submission_attempted=submission_attempted,
            )
        finally:
            if client is not None:
                self._close_if_owned(client)

    def trigger_crawl_flow(
        self,
        crawl_job_id: str | UUID,
        dispatch_plan_id: str | UUID | None = None,
        *,
        source_site: str | None = None,
        crawl_phase: str | None = None,
        crawl_mode: str | None = None,
        idempotency_suffix: str | None = None,
    ) -> PrefectTriggerResult:
        """Trigger Prefect crawl execution one-way for an authoritative CrawlJob."""
        tags = ["crawl"]
        if source_site:
            tags.append(f"source:{source_site}")
        if crawl_phase:
            tags.append(f"phase:{crawl_phase}")
        if crawl_mode:
            tags.append(f"mode:{crawl_mode}")
        normalized_suffix = str(idempotency_suffix or "").strip()
        idempotency_key = (
            f"crawl-job:{crawl_job_id}:{normalized_suffix}"
            if normalized_suffix
            else f"crawl-job:{crawl_job_id}"
        )
        return self._trigger_deployment(
            deployment_name=CRAWL_DEPLOYMENT_NAME,
            work_pool=CRAWLER_WORK_POOL,
            parameters={
                "crawl_job_id": str(crawl_job_id),
                "dispatch_plan_id": (
                    str(dispatch_plan_id) if dispatch_plan_id is not None else None
                ),
            },
            tags=tags,
            run_name=f"crawl-{source_site or 'job'}-{str(crawl_job_id)[:8]}",
            idempotency_key=idempotency_key,
        )

    def trigger_job_enrichment_flow(
        self,
        run_id: str,
        *,
        execution_mode: str = "interactive",
        recovery: int = 0,
    ) -> PrefectTriggerResult:
        """Trigger Prefect job enrichment one-way for a persisted EnrichmentRun."""
        normalized_mode = (
            "batch" if str(execution_mode or "").strip().lower() == "batch" else "interactive"
        )
        return self._trigger_deployment(
            deployment_name=JOB_ENRICHMENT_DEPLOYMENT_NAME,
            work_pool=DEFAULT_WORK_POOL,
            parameters={
                "run_id": str(run_id),
                "execution_mode": normalized_mode,
            },
            tags=["enrichment", "jobs", f"mode:{normalized_mode}"],
            run_name=f"job-enrichment-{str(run_id)[:8]}",
            idempotency_key=f"enrichment-run:{run_id}:{normalized_mode}" + (f":recovery-{recovery}" if recovery else ""),
        )

    def trigger_company_enrichment_flow(
        self,
        run_id: str,
        *,
        execution_mode: str = "interactive",
    ) -> PrefectTriggerResult:
        """Trigger Prefect Canonical Employer enrichment one-way."""
        normalized_mode = (
            "batch" if str(execution_mode or "").strip().lower() == "batch" else "interactive"
        )
        return self._trigger_deployment(
            deployment_name=COMPANY_ENRICHMENT_DEPLOYMENT_NAME,
            work_pool=DEFAULT_WORK_POOL,
            parameters={
                "run_id": str(run_id),
                "execution_mode": normalized_mode,
            },
            tags=["enrichment", "companies", f"mode:{normalized_mode}"],
            run_name=f"company-enrichment-{str(run_id)[:8]}",
            idempotency_key=f"company-enrichment-run:{run_id}:{normalized_mode}",
        )

    def trigger_linkedin_posts_triage_flow(
        self,
        *,
        queries: list[str] | None = None,
        provider: str | None = None,
        limit_per_query: int = 10,
        date_posted: str | None = None,
        include_pending: bool = True,
        retry_failed: bool = False,
    ) -> PrefectTriggerResult:
        """Trigger Prefect LinkedIn hiring posts discovery & triage flow one-way."""
        normalized_queries = [
            str(item).strip() for item in (queries or []) if str(item or "").strip()
        ]
        parameters: dict[str, Any] = {
            "queries": normalized_queries,
            "limit_per_query": int(limit_per_query),
            "include_pending": bool(include_pending),
        }
        if retry_failed:
            parameters["retry_failed"] = True
        normalized_provider = str(provider or "").strip()
        if normalized_provider:
            parameters["provider_name"] = normalized_provider
        normalized_date = str(date_posted or "").strip()
        if normalized_date:
            parameters["date_posted"] = normalized_date
        return self._trigger_deployment(
            deployment_name=LINKEDIN_POSTS_TRIAGE_DEPLOYMENT_NAME,
            work_pool=DEFAULT_WORK_POOL,
            parameters=parameters,
            tags=["leads", "source:linkedin", "triage"],
            run_name="linkedin-posts-triage",
        )

    def trigger_linkedin_social_capture_flow(
        self,
        run_id: str | UUID,
        *,
        provider: str = "linkedin_cdp",
        trigger_source: str = "manual",
    ) -> PrefectTriggerResult:
        """Trigger Prefect crawler-pool LinkedIn Social capture flow one-way."""
        return self._trigger_deployment(
            deployment_name=LINKEDIN_SOCIAL_CAPTURE_DEPLOYMENT_NAME,
            work_pool=CRAWLER_WORK_POOL,
            parameters={
                "run_id": str(run_id),
                "trigger_source": str(trigger_source or "manual"),
            },
            tags=["leads", "source:linkedin", "social-capture", f"provider:{provider}"],
            run_name=f"linkedin-social-capture-{str(run_id)[:8]}",
            idempotency_key=f"social-capture-run:{run_id}",
        )

    def cancel_flow_run(
        self,
        flow_run_id: str | UUID | None,
        *,
        message: str = "Cancelled by FastAPI control plane.",
    ) -> bool:
        """Request cancellation of a Prefect flow run one-way."""
        return self.request_flow_cancellation(flow_run_id, message=message) == "CANCELLING"

    def request_flow_cancellation(
        self, flow_run_id: str | UUID | None, *, message: str,
    ) -> str | None:
        """Return the accepted state. A refusal or timeout does not confirm a stop."""
        normalized_id = str(flow_run_id or "").strip()
        if not normalized_id or not self.enabled or not self.api_url:
            return None

        client = self._client()
        try:
            response = client.post(
                f"{self.api_url}/flow_runs/{normalized_id}/set_state",
                json={
                    "state": {
                        "type": "CANCELLING",
                        "name": "Cancelling",
                        "message": message,
                    },
                    "force": False,
                },
            )
            if response.status_code == 404:
                return "NOT_FOUND"
            response.raise_for_status()
            payload = response.json() if response.content else {}
            if not isinstance(payload, dict):
                return None
            accepted = str(payload.get("status") or "").upper() == "ACCEPT"
            state = payload.get("state")
            state_type = (
                str(state.get("type") or "").upper()
                if isinstance(state, dict)
                else ""
            )
            return state_type if accepted and state_type else None
        except _PREFECT_CLIENT_ERRORS as exc:
            logger.warning(
                "Prefect cancel_flow_run failed for flow_run_id=%s: %s",
                normalized_id,
                exc,
            )
            return None
        finally:
            self._close_if_owned(client)

    @staticmethod
    def confirmed_flow_state(run: Any, flow_run_id: str) -> str | None:
        """A stale or mismatched response cannot authorize replacement or cleanup."""
        if not isinstance(run, dict):
            return None
        if run.get("id") is not None and str(run["id"]) != flow_run_id:
            return None
        state = run.get("state")
        if state is not None and not isinstance(state, dict):
            return None
        outer = str(run.get("state_type") or "").strip().upper()
        inner = str((state or {}).get("type") or "").strip().upper()
        if outer and inner and outer != inner:
            return None
        return outer or inner or None

    @staticmethod
    def same_flow_snapshot(run: dict[str, Any], latest: Any) -> bool:
        """Compare the owner and state, ignoring estimates that change on every read."""
        return isinstance(latest, dict) and all(
            latest.get(key) == run.get(key)
            for key in ("id", "state_id", "state_type", "start_time", "work_pool_name", "state")
        )

    def get_flow_run_state_type(
        self,
        flow_run_id: str | UUID | None,
    ) -> str | None:
        """Fetch uppercase Prefect flow run state_type (or 'NOT_FOUND' / None if unreachable)."""
        normalized_id = str(flow_run_id or "").strip()
        if not normalized_id or not self.enabled or not self.api_url:
            return None

        client = self._client()
        try:
            response = client.get(f"{self.api_url}/flow_runs/{normalized_id}")
            if response.status_code == 404:
                return "NOT_FOUND"
            response.raise_for_status()
            payload = response.json() if response.content else {}
            return self.confirmed_flow_state(payload, normalized_id)
        except _PREFECT_CLIENT_ERRORS as exc:
            logger.debug(
                "Prefect get_flow_run_state_type failed for flow_run_id=%s: %s",
                normalized_id,
                exc,
            )
            return None
        finally:
            self._close_if_owned(client)

    def pause_crawl_flow_run(
        self,
        flow_run_id: str | UUID | None,
        *,
        reason: str = "Manual action required",
        timeout_seconds: int = 86_400,
    ) -> bool:
        """Transition a Prefect crawl flow run into PAUSED awaiting operator input."""
        normalized_id = str(flow_run_id or "").strip()
        if not normalized_id or not self.enabled or not self.api_url:
            return False

        clamped_timeout = min(max(int(timeout_seconds), 60), 30 * 86_400)
        pause_timeout = (
            datetime.now(UTC) + timedelta(seconds=clamped_timeout)
        ).isoformat()
        client = self._client()
        try:
            response = client.post(
                f"{self.api_url}/flow_runs/{normalized_id}/set_state",
                json={
                    "state": {
                        "type": "PAUSED",
                        "name": "Paused",
                        "message": reason,
                        "state_details": {
                            "pause_timeout": pause_timeout,
                            "pause_reschedule": True,
                        },
                    },
                    "force": False,
                },
            )
            response.raise_for_status()
            payload = response.json() if response.content else {}
            return (
                isinstance(payload, dict)
                and str(payload.get("status") or "").upper() == "ACCEPT"
            )
        except _PREFECT_CLIENT_ERRORS as exc:
            logger.warning(
                "Prefect pause_crawl_flow_run failed for flow_run_id=%s: %s",
                normalized_id,
                exc,
            )
            return False
        finally:
            self._close_if_owned(client)

    @staticmethod
    def _parse_prefect_timestamp(value: Any) -> datetime | None:
        raw = str(value or "").strip()
        if not raw:
            return None
        try:
            parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        except ValueError:
            return None
        if parsed.tzinfo is None:
            return parsed.replace(tzinfo=UTC)
        return parsed.astimezone(UTC)

    @classmethod
    def worker_pool_replaced(cls, workers: Any, start_time: datetime) -> bool | None:
        """True only for a healthy replacement pool with no possible surviving owner."""
        if not isinstance(workers, list):
            return None
        cutoff = start_time + timedelta(seconds=60)
        replacement = False
        for worker in workers:
            if not isinstance(worker, dict) or not worker.get("status"):
                return None
            status = str(worker["status"]).strip().upper()
            if status == "OFFLINE":
                continue
            if status != "ONLINE":
                return None
            created = cls._parse_prefect_timestamp(worker.get("created"))
            if created is None:
                return None
            if created <= cutoff:
                return False
            replacement = True
        return True if replacement else None

    @staticmethod
    def accepted_crash(outcome: Any) -> bool:
        if not isinstance(outcome, dict) or outcome.get("status") != "ACCEPT":
            return False
        state = outcome.get("state")
        return state is None or (isinstance(state, dict) and state.get("type") == "CRASHED")

    def _resume_target(
        self, client: httpx.Client, flow_run_id: str,
    ) -> Literal["resume", "replace", "missing", "unknown"]:
        """A paused in-process run must still have a live process to receive /resume."""
        url = f"{self.api_url}/flow_runs/{flow_run_id}"
        response = client.get(url)
        if response.status_code == 404:
            # Some older gateways expose the resume endpoint without a read route.
            return "missing"
        response.raise_for_status()
        run = response.json()
        if not isinstance(run, dict):
            return "unknown"
        state = run.get("state") or {}
        if not isinstance(state, dict):
            return "unknown"
        current = self.confirmed_flow_state(run, flow_run_id)
        if current in PREFECT_TERMINAL_STATES:
            return "replace"
        if current != "PAUSED":
            return "unknown"

        details = state.get("state_details") or {}
        if not isinstance(details, dict):
            return "unknown"
        if details.get("pause_reschedule"):
            return "resume"
        pool = str(run.get("work_pool_name") or "").strip()
        start_time = self._parse_prefect_timestamp(run.get("start_time"))
        if not pool or start_time is None:
            return "resume"
        workers = client.post(f"{self.api_url}/work_pools/{pool}/workers/filter", json={})
        workers.raise_for_status()
        replaced = self.worker_pool_replaced(workers.json(), start_time)
        if replaced is None:
            return "unknown"
        if not replaced:
            return "resume"

        # The owner may have resumed during the inventory read. Do not force
        # a transition or start another worker if Prefect rejects it.
        latest = client.get(url)
        latest.raise_for_status()
        if not self.same_flow_snapshot(run, latest.json()):
            return "unknown"
        result = client.post(
            f"{url}/set_state",
            json={
                "state": {
                    "type": "CRASHED",
                    "name": "Crashed",
                    "message": "Orphaned in-process pause after crawler worker restart",
                },
                "force": False,
            },
        )
        result.raise_for_status()
        return "replace" if self.accepted_crash(result.json()) else "unknown"

    def resume_crawl_flow_run(
        self,
        flow_run_id: str | UUID | None,
        *,
        run_input: dict[str, Any] | None = None,
    ) -> bool:
        """Compatibility API for callers only interested in an accepted resume."""
        return self.request_crawl_resume(flow_run_id, run_input=run_input) is True

    def request_crawl_resume(
        self,
        flow_run_id: str | UUID | None,
        *,
        run_input: dict[str, Any] | None = None,
    ) -> bool | None:
        """True resumes in place, False permits replacement, None requires a retry."""
        normalized_id = str(flow_run_id or "").strip()
        if not normalized_id or not self.enabled or not self.api_url:
            return False

        client = self._client()
        try:
            target = self._resume_target(client, normalized_id)
            if target == "unknown":
                return None
            if target == "replace":
                return False
            response = client.post(
                f"{self.api_url}/flow_runs/{normalized_id}/resume",
                json={"run_input": run_input or {}},
            )
            if response.status_code == 404 and target == "missing":
                return False
            response.raise_for_status()
            payload = response.json()
            if not isinstance(payload, dict):
                return None
            result = str(payload.get("status") or "").strip().upper()
            if result == "ACCEPT":
                state = payload.get("state")
                if state is None:
                    return True
                if isinstance(state, dict) and state.get("type") in {"RUNNING", "SCHEDULED"}:
                    return True
                return None
            if result in {"ABORT", "REJECT"}:
                # ABORT can mean the original run already resumed. A rejected
                # input can leave it paused. Neither confirms a dead owner.
                latest = client.get(f"{self.api_url}/flow_runs/{normalized_id}")
                if latest.status_code == 404:
                    return None
                latest.raise_for_status()
                if self.confirmed_flow_state(latest.json(), normalized_id) in PREFECT_TERMINAL_STATES:
                    return False
            return None
        except _PREFECT_CLIENT_ERRORS as exc:
            logger.warning(
                "Prefect resume unconfirmed for flow_run_id=%s: %s", normalized_id, exc,
            )
            return None
        finally:
            self._close_if_owned(client)

    def get_runtime_status(self) -> dict[str, Any]:
        """Inspect Prefect Server health and `default` / `crawler` work pools."""
        base_pools = {
            DEFAULT_WORK_POOL: {
                "name": DEFAULT_WORK_POOL,
                "available": False,
                "status": "unknown",
                "is_paused": None,
                "concurrency_limit": None,
            },
            CRAWLER_WORK_POOL: {
                "name": CRAWLER_WORK_POOL,
                "available": False,
                "status": "unknown",
                "is_paused": None,
                "concurrency_limit": None,
            },
        }
        if not self.enabled:
            return {
                "engine": "prefect",
                "enabled": False,
                "available": False,
                "running": False,
                "status": "disabled",
                "api_url": self.api_url,
                "ui_url": self.ui_base_url,
                "work_pools": base_pools,
                "reason": "prefect_disabled",
            }

        client = self._client()
        try:
            try:
                health_resp = client.get(f"{self.api_url}/health")
                health_resp.raise_for_status()
            except _PREFECT_CLIENT_ERRORS as exc:
                return {
                    "engine": "prefect",
                    "enabled": True,
                    "available": False,
                    "running": False,
                    "status": "unreachable",
                    "api_url": self.api_url,
                    "ui_url": self.ui_base_url,
                    "work_pools": base_pools,
                    "reason": f"prefect_server_unreachable:{type(exc).__name__}",
                }

            try:
                pools_resp = client.post(
                    f"{self.api_url}/work_pools/filter",
                    json={
                        "work_pools": {
                            "name": {"any_": [DEFAULT_WORK_POOL, CRAWLER_WORK_POOL]}
                        }
                    },
                )
                pools_resp.raise_for_status()
                pools_payload = pools_resp.json()
                if isinstance(pools_payload, list):
                    for item in pools_payload:
                        if not isinstance(item, dict):
                            continue
                        name = str(item.get("name") or "")
                        if name not in base_pools:
                            continue
                        pool_status = str(item.get("status") or "NOT_READY").upper()
                        is_paused = bool(item.get("is_paused", False))
                        base_pools[name] = {
                            "name": name,
                            "available": (pool_status == "READY") and not is_paused,
                            "status": pool_status.lower(),
                            "is_paused": is_paused,
                            "concurrency_limit": item.get("concurrency_limit"),
                        }
            except _PREFECT_CLIENT_ERRORS as exc:
                logger.debug("Prefect work_pools/filter inspection failed: %s", exc)
        finally:
            self._close_if_owned(client)

        return {
            "engine": "prefect",
            "enabled": True,
            "available": True,
            "running": True,
            "status": "running",
            "api_url": self.api_url,
            "ui_url": self.ui_base_url,
            "work_pools": base_pools,
            "reason": None,
        }

    def sync_browser_worker_concurrency_limit(self, limit: int) -> bool:
        """Best-effort mirror of Global Browser Worker Budget into Prefect 3 GCL."""
        if not self.enabled or not self.api_url:
            return False
        clamped = max(1, min(int(limit), 16))
        client = self._client()
        try:
            patch_resp = client.patch(
                f"{self.api_url}/v2/concurrency_limits/{BROWSER_WORKERS_CONCURRENCY_LIMIT_NAME}",
                json={"limit": clamped, "active": True},
            )
            if patch_resp.status_code in {200, 204}:
                return True
            if patch_resp.status_code == 404:
                create_resp = client.post(
                    f"{self.api_url}/v2/concurrency_limits/",
                    json={
                        "name": BROWSER_WORKERS_CONCURRENCY_LIMIT_NAME,
                        "limit": clamped,
                        "active": True,
                    },
                )
                if create_resp.status_code in {200, 201}:
                    return True
                if create_resp.status_code == 409:
                    retry_patch = client.patch(
                        f"{self.api_url}/v2/concurrency_limits/{BROWSER_WORKERS_CONCURRENCY_LIMIT_NAME}",
                        json={"limit": clamped, "active": True},
                    )
                    if retry_patch.status_code in {200, 204}:
                        return True
                    logger.warning(
                        "Prefect browser-workers concurrency limit retry PATCH failed status=%s",
                        retry_patch.status_code,
                    )
                    return False
                logger.warning(
                    "Prefect browser-workers concurrency limit POST failed status=%s",
                    create_resp.status_code,
                )
                return False
            logger.warning(
                "Prefect browser-workers concurrency limit PATCH failed status=%s",
                patch_resp.status_code,
            )
            return False
        except _PREFECT_CLIENT_ERRORS as exc:
            logger.debug(
                "Prefect browser-workers concurrency limit sync skipped: %s",
                exc,
            )
            return False
        finally:
            self._close_if_owned(client)


def get_prefect_orchestrator(
    *,
    timeout_seconds: float = 2.0,
) -> PrefectOrchestrator:
    return PrefectOrchestrator(timeout_seconds=timeout_seconds)


def get_prefect_runtime_status(
    *,
    orchestrator: PrefectOrchestrator | None = None,
) -> dict[str, Any]:
    """Convenience helper used by runtime capabilities and health endpoints."""
    runtime = orchestrator or PrefectOrchestrator(timeout_seconds=1.5)
    return runtime.get_runtime_status()
