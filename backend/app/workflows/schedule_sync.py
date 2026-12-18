"""Cron validation (`croniter`) and one-way ScrapeSchedule -> Prefect schedule sync."""

from __future__ import annotations

import logging
from datetime import UTC, datetime
from typing import Any
from uuid import UUID
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from croniter import CroniterBadCronError, CroniterBadDateError, croniter
import httpx

from app.models.schedule import ScrapeSchedule
from app.workflows.prefect_runtime import (
    _PREFECT_CLIENT_ERRORS,
    LINKEDIN_SOCIAL_CAPTURE_DEPLOYMENT_NAME,
    SCHEDULED_AUTOMATION_DEPLOYMENT_NAME,
    PrefectOrchestrator,
)

logger = logging.getLogger(__name__)


def validate_cron_expression(
    cron_expression: str,
    timezone: str | None = "UTC",
) -> ZoneInfo:
    """Validate a 5-field standard cron expression and IANA timezone name."""
    if not isinstance(cron_expression, str):
        raise ValueError(
            f"Invalid cron expression: expected str, got {type(cron_expression).__name__}"
        )
    expr = cron_expression.strip()
    fields = expr.split()
    if len(fields) != 5:
        raise ValueError(
            f"Wrong number of fields in cron expression '{cron_expression}'; expected 5"
        )
    if timezone is not None and not isinstance(timezone, str):
        raise ValueError(f"Invalid timezone '{timezone}'")
    tz_name = ("UTC" if timezone is None else timezone).strip()
    if not tz_name:
        raise ValueError(f"Invalid timezone '{timezone}'")
    try:
        tz = ZoneInfo(tz_name)
    except (ZoneInfoNotFoundError, KeyError, ValueError) as exc:
        raise ValueError(f"Invalid timezone '{timezone}'") from exc

    if not croniter.is_valid(expr):
        raise ValueError(f"Invalid cron expression '{cron_expression}'")
    try:
        iterator = croniter(expr, datetime.now(tz))
        next_dt = iterator.get_next(datetime)
    except (CroniterBadCronError, CroniterBadDateError, ValueError, KeyError, OverflowError) as exc:
        raise ValueError(f"Invalid cron expression '{cron_expression}': {exc}") from exc
    if next_dt is None:
        raise ValueError(f"Cron expression '{cron_expression}' has no next fire time")
    return tz


def compute_next_run_at(
    cron_expression: str,
    timezone: str,
    now: datetime | None = None,
) -> datetime:
    """Compute the next timezone-aware execution timestamp using croniter."""
    tz = validate_cron_expression(cron_expression, timezone)
    if now is not None and not isinstance(now, datetime):
        raise ValueError("Reference timestamp must be a datetime")
    reference = now if now is not None else datetime.now(UTC)
    if reference.tzinfo is None or reference.utcoffset() is None:
        reference = reference.replace(tzinfo=UTC)
    localized_now = reference.astimezone(tz)
    try:
        next_run = croniter(cron_expression.strip(), localized_now).get_next(datetime)
    except (CroniterBadCronError, CroniterBadDateError, ValueError, KeyError, OverflowError) as exc:
        raise ValueError(f"Automation cron expression has no next run: {exc}") from exc
    if next_run is None:
        raise ValueError("Automation cron expression has no next run")
    if next_run.tzinfo is None or next_run.utcoffset() is None:
        return next_run.replace(tzinfo=tz)
    return next_run.astimezone(tz)


def build_schedule_deployment_name(automation_id: UUID | str) -> str:
    """Build deterministic Prefect deployment name for one authoritative ScrapeSchedule."""
    return f"crawl-schedule-{automation_id}"


def _patch_schedule_deployment(
    client: httpx.Client,
    api_url: str,
    deployment_id: str,
    automation_id: UUID | str,
    schedule_payload: dict[str, Any],
    active: bool,
) -> None:
    patch_resp = client.patch(
        f"{api_url}/deployments/{deployment_id}",
        json={
            "paused": not active,
            "parameters": {"automation_id": str(automation_id)},
            "schedules": [
                {
                    "schedule": schedule_payload,
                    "active": active,
                }
            ],
        },
    )
    patch_resp.raise_for_status()


def sync_schedule_deployment(
    automation: ScrapeSchedule,
    *,
    orchestrator: PrefectOrchestrator | None = None,
) -> dict[str, Any]:
    """Push PostgreSQL ScrapeSchedule state one-way to Prefect (ADR-0010)."""
    runtime = orchestrator or PrefectOrchestrator()
    if not isinstance(automation.id, (UUID, str)):
        raise ValueError("ScrapeSchedule must have an id before syncing deployment")
    deployment_slug = build_schedule_deployment_name(automation.id)
    active = (
        getattr(automation, "lifecycle_state", None) == "active"
        and bool(getattr(automation, "is_active", False))
    )
    schedule_payload = {
        "cron": str(automation.cron_expression or "").strip(),
        "timezone": str(automation.timezone or "UTC").strip() or "UTC",
        "day_or": True,
    }
    summary: dict[str, Any] = {
        "synced": False,
        "automation_id": str(automation.id),
        "deployment_name": deployment_slug,
        "active": active,
        "schedule": schedule_payload,
        "reason": None,
    }
    if not runtime.enabled or not runtime.api_url:
        summary["reason"] = "prefect_disabled"
        return summary

    client = runtime._client()
    try:
        target_name = f"scheduled-automation-dispatch-flow/{deployment_slug}"
        lookup = client.get(f"{runtime.api_url}/deployments/name/{target_name}")
        if lookup.status_code == 404:
            lookup = client.get(
                f"{runtime.api_url}/deployments/name/{SCHEDULED_AUTOMATION_DEPLOYMENT_NAME}"
            )
            if lookup.status_code == 404:
                logger.warning(
                    "Base Prefect deployment %s is not registered; skipping schedule sync for automation=%s.",
                    SCHEDULED_AUTOMATION_DEPLOYMENT_NAME,
                    automation.id,
                )
                summary["reason"] = "deployment_not_found"
                return summary
        lookup.raise_for_status()
        deployment = lookup.json()
        deployment_id = deployment.get("id") if isinstance(deployment, dict) else None
        if not deployment_id:
            summary["reason"] = "deployment_id_missing"
            return summary

        if deployment.get("name") == deployment_slug:
            _patch_schedule_deployment(
                client,
                runtime.api_url,
                str(deployment_id),
                automation.id,
                schedule_payload,
                active,
            )
            summary["synced"] = True
            return summary

        # Create/update a dedicated deployment sharing the flow_id one-way.
        flow_id = deployment.get("flow_id")
        if not flow_id:
            summary["reason"] = "flow_id_missing"
            return summary
        create_payload: dict[str, Any] = {
            "name": deployment_slug,
            "flow_id": flow_id,
            "paused": not active,
            "parameters": {"automation_id": str(automation.id)},
            "tags": [
                "automation",
                f"source:{automation.source_site}",
                f"automation:{automation.id}",
            ],
            "schedules": [
                {
                    "schedule": schedule_payload,
                    "active": active,
                }
            ],
        }
        for field in ("entrypoint", "path", "parameter_openapi_schema"):
            value = deployment.get(field)
            if value is not None:
                create_payload[field] = value
        work_pool_name = str(deployment.get("work_pool_name") or "").strip()
        if work_pool_name:
            create_payload["work_pool_name"] = work_pool_name

        create_resp = client.post(
            f"{runtime.api_url}/deployments/",
            json=create_payload,
        )
        if create_resp.status_code == 409:
            retry_lookup = client.get(
                f"{runtime.api_url}/deployments/name/{target_name}"
            )
            if retry_lookup.status_code == 404:
                summary["reason"] = "deployment_id_missing"
                return summary
            retry_lookup.raise_for_status()
            existing = retry_lookup.json()
            existing_id = existing.get("id") if isinstance(existing, dict) else None
            if not existing_id:
                summary["reason"] = "deployment_id_missing"
                return summary
            _patch_schedule_deployment(
                client,
                runtime.api_url,
                str(existing_id),
                automation.id,
                schedule_payload,
                active,
            )
            summary["synced"] = True
            return summary
        create_resp.raise_for_status()
        summary["synced"] = True
        return summary
    except _PREFECT_CLIENT_ERRORS as exc:
        logger.warning(
            "One-way Prefect schedule sync failed for automation=%s: %s",
            automation.id,
            exc,
        )
        summary["reason"] = f"prefect_sync_failed:{type(exc).__name__}"
        return summary
    finally:
        runtime._close_if_owned(client)


def remove_schedule_deployment(
    automation_id: UUID | str,
    *,
    orchestrator: PrefectOrchestrator | None = None,
) -> bool:
    """Remove a Prefect deployment schedule one-way after permanent deletion."""
    runtime = orchestrator or PrefectOrchestrator()
    if not runtime.enabled or not runtime.api_url:
        return False

    deployment_slug = build_schedule_deployment_name(automation_id)
    target_name = f"scheduled-automation-dispatch-flow/{deployment_slug}"
    client = runtime._client()
    try:
        lookup = client.get(f"{runtime.api_url}/deployments/name/{target_name}")
        if lookup.status_code == 404:
            return True
        lookup.raise_for_status()
        payload = lookup.json()
        deployment_id = payload.get("id") if isinstance(payload, dict) else None
        if not deployment_id:
            return False
        delete_resp = client.delete(f"{runtime.api_url}/deployments/{deployment_id}")
        if delete_resp.status_code == 404:
            return True
        delete_resp.raise_for_status()
        return True
    except _PREFECT_CLIENT_ERRORS as exc:
        logger.warning(
            "One-way Prefect schedule removal failed for automation=%s: %s",
            automation_id,
            exc,
        )
        return False
    finally:
        runtime._close_if_owned(client)


def sync_social_capture_schedule(
    config: Any,
    *,
    orchestrator: PrefectOrchestrator | None = None,
) -> dict[str, Any]:
    """Push singleton SocialCaptureConfig optional schedule one-way to Prefect."""
    runtime = orchestrator or PrefectOrchestrator()
    active = bool(getattr(config, "schedule_enabled", False)) and bool(
        str(getattr(config, "cron_expression", "") or "").strip()
    )
    cron_expression = str(getattr(config, "cron_expression", "") or "").strip() or None
    timezone = (
        str(getattr(config, "timezone", None) or "Asia/Hong_Kong").strip()
        or "Asia/Hong_Kong"
    )
    schedules_payload: list[dict[str, Any]] = []
    if cron_expression:
        schedules_payload.append(
            {
                "schedule": {
                    "cron": cron_expression,
                    "timezone": timezone,
                    "day_or": True,
                },
                "active": active,
            }
        )
    summary: dict[str, Any] = {
        "synced": False,
        "deployment_name": LINKEDIN_SOCIAL_CAPTURE_DEPLOYMENT_NAME,
        "active": active,
        "cron_expression": cron_expression,
        "timezone": timezone,
        "reason": None,
    }
    if not runtime.enabled or not runtime.api_url:
        summary["reason"] = "prefect_disabled"
        return summary

    client = runtime._client()
    try:
        lookup = client.get(
            f"{runtime.api_url}/deployments/name/{LINKEDIN_SOCIAL_CAPTURE_DEPLOYMENT_NAME}"
        )
        if lookup.status_code == 404:
            logger.warning(
                "Prefect deployment %s is not registered; skipping social capture schedule sync.",
                LINKEDIN_SOCIAL_CAPTURE_DEPLOYMENT_NAME,
            )
            summary["reason"] = "deployment_not_found"
            return summary
        lookup.raise_for_status()
        payload = lookup.json()
        deployment_id = payload.get("id") if isinstance(payload, dict) else None
        if not deployment_id:
            summary["reason"] = "deployment_id_missing"
            return summary

        patch_resp = client.patch(
            f"{runtime.api_url}/deployments/{deployment_id}",
            json={
                "paused": not active,
                "parameters": {"run_id": None, "trigger_source": "scheduled"},
                "schedules": schedules_payload,
            },
        )
        patch_resp.raise_for_status()
        summary["synced"] = True
        return summary
    except _PREFECT_CLIENT_ERRORS as exc:
        logger.warning("One-way Prefect social capture schedule sync failed: %s", exc)
        summary["reason"] = f"prefect_sync_failed:{type(exc).__name__}"
        return summary
    finally:
        runtime._close_if_owned(client)
