"""Publish committed enrichment runs without holding locks across Prefect I/O."""

from collections.abc import Callable

from sqlalchemy import ColumnElement, select, update
from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session

from app.models.company_enrichment_run import CompanyEnrichmentRun
from app.models.enrichment_run import RECOVERABLE_JOB_RUNS, EnrichmentRun
from app.utils.db_transactions import after_commit_once, release_implicit_read
from app.workflows.prefect_runtime import PrefectTriggerResult

RunModel = type[EnrichmentRun] | type[CompanyEnrichmentRun]
Trigger = Callable[..., PrefectTriggerResult]


def _pending_mode(model: RunModel, run_id: str):
    unclaimed: ColumnElement[bool] = model.started_at.is_(None)
    if model is EnrichmentRun:
        # A confirmed crash can leave work on the original run. Preserve
        # its admission time and its delivery generation across redelivery.
        unclaimed = unclaimed | EnrichmentRun.source_type.in_(RECOVERABLE_JOB_RUNS)
    return select(model.execution_mode).where(
        model.id == run_id,
        model.status == "pending",
        unclaimed,
        model.completed_at.is_(None),
        model.prefect_flow_run_id.is_(None),
    )


def _dispatch(engine: Engine, model: RunModel, run_id: str, trigger: Trigger) -> str | None:
    with engine.connect() as connection:
        mode = connection.scalar(_pending_mode(model, run_id))
        delivery = 0
        if mode and model is EnrichmentRun:
            snapshot = connection.scalar(select(EnrichmentRun.run_snapshot).where(
                EnrichmentRun.id == run_id, EnrichmentRun.source_type.in_(RECOVERABLE_JOB_RUNS),
            ))
            delivery = int((snapshot or {}).get("delivery", 0))
    if not mode:
        return None

    # Prefect deduplicates concurrent submissions by run ID and mode. The
    # worker also claims the committed pending row under a database lock.
    result = (
        trigger(run_id, execution_mode=mode, recovery=delivery)
        if delivery else trigger(run_id, execution_mode=mode)
    )
    if not result.triggered or not result.flow_run_id:
        return None
    with engine.begin() as connection:
        # A fast worker can already be done. Attach the ID for audit without
        # changing its status or replacing another owner.
        if model is EnrichmentRun:
            snapshot = connection.scalar(select(EnrichmentRun.run_snapshot).where(
                EnrichmentRun.id == run_id, EnrichmentRun.source_type.in_(RECOVERABLE_JOB_RUNS),
            ).with_for_update())
            if int((snapshot or {}).get("delivery", 0)) != delivery:
                return None
        recorded = connection.scalar(
            update(model)
            .where(
                model.id == run_id,
                model.execution_mode == mode,
                model.prefect_flow_run_id.is_(None) | (model.prefect_flow_run_id == result.flow_run_id),
            )
            .values(prefect_flow_run_id=result.flow_run_id)
            .returning(model.prefect_flow_run_id)
        )
    return recorded


def dispatch_committed_enrichment(
    db: Session, model: RunModel, run_id: str, trigger: Trigger,
) -> str | None:
    """Send an API request synchronously so the caller receives its real outcome."""
    if not release_implicit_read(db):
        return None
    bind = db.get_bind()
    if not isinstance(bind, Engine):
        return None
    return _dispatch(bind, model, run_id, trigger)


def request_job_enrichment(db: Session, run_id: str, trigger: Trigger) -> bool:
    """Dispatch now or queue a promotion in its owning transaction."""
    engine = db.get_bind()
    if not isinstance(engine, Engine):
        # A Session joined to a caller's connection cannot know when it commits.
        return False
    if release_implicit_read(db):
        return _dispatch(engine, EnrichmentRun, run_id, trigger) is not None
    if not db.scalar(_pending_mode(EnrichmentRun, run_id)):
        return False
    after_commit_once(
        db, ("dispatch", run_id),
        lambda: _dispatch(engine, EnrichmentRun, run_id, trigger),
    )
    return True
