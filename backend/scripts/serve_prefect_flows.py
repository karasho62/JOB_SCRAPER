#!/usr/bin/env python3
"""Lightweight Prefect 3 serve() runner for 1-command local host workflow execution."""

from __future__ import annotations

import argparse
import os
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any
from urllib.parse import quote, urlsplit, urlunsplit

BACKEND_DIR = Path(__file__).resolve().parents[1]
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

DEFAULT_PREFECT_API_URL = "http://127.0.0.1:4200/api"
DEFAULT_WORK_POOL = "default"
CRAWLER_WORK_POOL = "crawler"
_DOCKER_SERVICE_HOST_MAP: dict[str, tuple[str, int]] = {
    "postgres-db": ("127.0.0.1", 5433),
    "meilisearch": ("127.0.0.1", 7700),
    "prefect-server": ("127.0.0.1", 4200),
}


def _ensure_backend_pythonpath() -> str:
    backend_str = str(BACKEND_DIR)
    existing = os.environ.get("PYTHONPATH", "")
    parts = [part for part in existing.split(os.pathsep) if part]
    if backend_str not in parts:
        parts.insert(0, backend_str)
    joined = os.pathsep.join(parts)
    os.environ["PYTHONPATH"] = joined
    return joined


def _translate_docker_service_url(url: str) -> str:
    cleaned = str(url or "").strip()
    if not cleaned:
        return cleaned
    parsed = urlsplit(cleaned)
    hostname = (parsed.hostname or "").lower()
    mapping = _DOCKER_SERVICE_HOST_MAP.get(hostname)
    if mapping is None:
        return cleaned
    target_host, target_port = mapping
    user_info, separator, _host = parsed.netloc.rpartition("@")
    prefix = f"{user_info}{separator}" if separator else ""
    return urlunsplit(parsed._replace(netloc=f"{prefix}{target_host}:{target_port}"))


def _configure_host_environment(
    prefect_api_url: str | None = None,
    *,
    translate_docker_hosts: bool = True,
) -> str:
    _ensure_backend_pythonpath()
    raw_api_url = (
        str(prefect_api_url or "").strip()
        or os.environ.get("PREFECT_API_URL", "").strip()
        or DEFAULT_PREFECT_API_URL
    )
    resolved_api_url = (
        _translate_docker_service_url(raw_api_url)
        if translate_docker_hosts
        else raw_api_url
    )
    os.environ["PREFECT_API_URL"] = resolved_api_url

    from app.config import settings

    settings.prefect_api_url = resolved_api_url

    if translate_docker_hosts:
        raw_db_url = os.environ.get("DATABASE_URL", "").strip() or settings.database_url
        resolved_db_url = _translate_docker_service_url(raw_db_url)
        settings.database_url = resolved_db_url
        os.environ["DATABASE_URL"] = resolved_db_url

        raw_meili_url = (
            os.environ.get("MEILISEARCH_URL", "").strip() or settings.meilisearch_url
        )
        resolved_meili_url = _translate_docker_service_url(raw_meili_url)
        settings.meilisearch_url = resolved_meili_url
        os.environ["MEILISEARCH_URL"] = resolved_meili_url

    return resolved_api_url


def build_deployments(*, work_pools: bool = False) -> list[Any]:
    """Build all 9 Prefect 3 RunnerDeployments matching PrefectOrchestrator names."""
    from prefect.types.entrypoint import EntrypointType

    from app.leads.triage_service import (
        linkedin_hiring_posts_triage_flow,
        linkedin_social_capture_flow,
    )
    from app.workflows.crawl_flows import (
        crawl_dispatch_flow,
        scheduled_automation_dispatch_flow,
    )
    from app.workflows.enrichment_flows import (
        canonical_employer_enrichment_flow,
        job_enrichment_run_flow,
        poll_batch_enrichment_runs_flow,
    )
    from app.workflows.linkedin_flows import linkedin_jobs_crawl_flow
    from app.workflows.nas_control import nas_control_flow

    def _pool_kwargs(pool_name: str) -> dict[str, Any]:
        if not work_pools:
            return {}
        return {
            "work_pool_name": pool_name,
            "entrypoint_type": EntrypointType.MODULE_PATH,
        }

    runner_tag = "work-pool" if work_pools else "host-runner"
    return [
        crawl_dispatch_flow.to_deployment(
            name="crawl-dispatch",
            tags=["crawl", runner_tag],
            description="Authoritative one-way crawl dispatch execution flow (ADR-0010).",
            **_pool_kwargs(CRAWLER_WORK_POOL),
        ),
        scheduled_automation_dispatch_flow.to_deployment(
            name="scheduled-automation-dispatch",
            tags=["crawl", "schedule", runner_tag],
            description="Scheduled automation dispatch plan compilation flow (ADR-0010).",
            **_pool_kwargs(CRAWLER_WORK_POOL),
        ),
        nas_control_flow.to_deployment(
            name="nas-control",
            interval=120,
            tags=["control", runner_tag],
            description="Bounded checks for original work and eligible missed schedules.",
            **_pool_kwargs(CRAWLER_WORK_POOL),
        ),
        job_enrichment_run_flow.to_deployment(
            name="job-enrichment",
            tags=["enrichment", "jobs", runner_tag],
            description="Job AI enrichment run flow (interactive or batch).",
            **_pool_kwargs(DEFAULT_WORK_POOL),
        ),
        canonical_employer_enrichment_flow.to_deployment(
            name="canonical-employer-enrichment",
            tags=["enrichment", "companies", runner_tag],
            description="Canonical Employer AI enrichment run flow.",
            **_pool_kwargs(DEFAULT_WORK_POOL),
        ),
        poll_batch_enrichment_runs_flow.to_deployment(
            name="poll-batch-enrichment-runs",
            interval=300,
            tags=["enrichment", "batch-poll", runner_tag],
            description="Periodic 300s Batch API status poller and Meilisearch sync flow.",
            **_pool_kwargs(DEFAULT_WORK_POOL),
        ),
        linkedin_jobs_crawl_flow.to_deployment(
            name="linkedin-jobs-crawl",
            tags=["crawl", "source:linkedin", runner_tag],
            description="Cookieless LinkedIn Jobs collection flow for HK/SG.",
            **_pool_kwargs(CRAWLER_WORK_POOL),
        ),
        linkedin_hiring_posts_triage_flow.to_deployment(
            name="linkedin-posts-triage",
            tags=["leads", "source:linkedin", runner_tag],
            description="LinkedIn Hiring Posts discovery and 3-stage AI triage flow.",
            **_pool_kwargs(DEFAULT_WORK_POOL),
        ),
        linkedin_social_capture_flow.to_deployment(
            name="linkedin-social-capture",
            tags=["leads", "source:linkedin", "social-capture", runner_tag],
            description="Isolated local CDP LinkedIn Social capture (Content Search + Home Feed) and AI triage flow.",
            **_pool_kwargs(CRAWLER_WORK_POOL),
        ),
    ]


def ensure_work_pools(
    api_url: str,
    *,
    pool_names: Sequence[str] = (DEFAULT_WORK_POOL, CRAWLER_WORK_POOL),
) -> None:
    """Idempotently ensure process work pools exist on the target Prefect Server."""
    import httpx

    base = api_url.rstrip("/")
    with httpx.Client(timeout=10.0, trust_env=False) as client:
        for pool_name in pool_names:
            url = f"{base}/work_pools/{quote(pool_name, safe='')}"
            resp = client.get(url)
            if resp.status_code == 404:
                created = client.post(
                    f"{base}/work_pools/",
                    json={"name": pool_name, "type": "process"},
                )
                if created.status_code != 409:
                    created.raise_for_status()
                    continue
                # Another deployer may have created this name with a different type.
                resp = client.get(url)
            resp.raise_for_status()
            if resp.json().get("type") != "process":
                raise RuntimeError(f"Expected Prefect process work pool {pool_name!r}")


def deploy_work_pool_deployments(api_url: str) -> list[str]:
    """Ensure process work pools exist and register all 9 work-pool deployments."""
    ensure_work_pools(api_url)
    deployments = build_deployments(work_pools=True)
    import httpx

    registered: list[str] = []
    # Prefect otherwise re-enables a manually paused deployment on re-apply.
    # Preserve operator state for existing timers and unrelated deployments.
    with httpx.Client(timeout=10.0, trust_env=False) as client:
        for deployment in deployments:
            name = f"{deployment.flow_name}/{deployment.name}"
            response = client.get(f"{api_url.rstrip('/')}/deployments/name/{name}")
            if response.status_code != 404:
                response.raise_for_status()
                existing = response.json()
                if not isinstance(existing.get("paused"), bool):
                    raise ValueError(f"Cannot determine existing pause state for {name}")
                deployment.paused = existing["paused"]
                if deployment.schedules:
                    timers = existing.get("schedules")
                    if not isinstance(timers, list) or len(timers) > 1:
                        raise ValueError(f"Unexpected timer inventory for {name}")
                    if timers and timers[0].get("active") is not True:
                        deployment.schedules[0].active = False
            deployment.apply(work_pool_name=deployment.work_pool_name)
            registered.append(f"{name} -> {deployment.work_pool_name}")
    return registered


def _build_argument_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Serve or register JOB_SCRAPER Prefect 3 deployments."
    )
    parser.add_argument(
        "--prefect-api-url",
        type=str,
        default=None,
        help=f"Prefect API URL (defaults to PREFECT_API_URL or {DEFAULT_PREFECT_API_URL}).",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Optional concurrent flow-run limit for prefect.serve().",
    )
    parser.add_argument(
        "--deploy",
        action="store_true",
        default=False,
        help="Register all 9 flows into Prefect process work pools ('default' & 'crawler') and exit.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        default=False,
        help="Build deployments, print their names, and exit without starting serve().",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_argument_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    api_url = _configure_host_environment(
        args.prefect_api_url,
        translate_docker_hosts=not args.deploy,
    )
    deployments = build_deployments(work_pools=args.deploy)

    print(f"PREFECT_API_URL={api_url}")
    for deployment in deployments:
        suffix = f" [pool={deployment.work_pool_name}]" if args.deploy else ""
        print(f"DEPLOYMENT={deployment.flow_name}/{deployment.name}{suffix}")

    if args.dry_run:
        return 0

    if args.deploy:
        registered = deploy_work_pool_deployments(api_url)
        print(f"Registered {len(registered)} Prefect work-pool deployments.")
        return 0

    from prefect import serve

    serve(*deployments, limit=args.limit)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
