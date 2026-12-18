from __future__ import annotations

from typing import Annotated, Literal, cast
from uuid import UUID

from fastapi import APIRouter, Depends, Header, HTTPException
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.database import get_db
from app.models import Job
from app.schemas import JobCreateSchema, JobDetailSchema, JobSchema, ManualJobCreateSchema
from app.search.meilisearch_service import sync_job_id_best_effort
from app.services.job_detail_read_service import (
    compose_current_job_detail,
    compose_current_job_detail_by_id,
)
from app.services.manual_job_intake import ManualJobIntakeError

router = APIRouter()


@router.post("", response_model=JobSchema, deprecated=True)
async def create_job(
    _job: JobCreateSchema,
    _db: Session = Depends(get_db),
):
    """Reject the retired collected-Job bypass; use source ingestion or manual."""
    raise HTTPException(
        status_code=410,
        detail={
            "code": "COLLECTED_JOB_CREATE_RETIRED",
            "message": (
                "Collected Jobs must be written through a source ingestion path; "
                "use POST /api/jobs/manual for manually entered Jobs."
            ),
        },
    )


@router.post("/manual", response_model=JobDetailSchema)
def create_manual_job(
    job_data: ManualJobCreateSchema,
    idempotency_key: Annotated[
        str,
        Header(alias="Idempotency-Key", min_length=1, max_length=255),
    ],
    db: Session = Depends(get_db),
):
    """Atomically persist one Manual Job without starting AI work."""
    return _execute_manual_job_mutation(
        db,
        job_data,
        idempotency_key=idempotency_key,
        command_kind="create",
    )


@router.patch("/manual/{job_id}", response_model=JobDetailSchema)
def update_manual_job(
    job_id: UUID,
    job_data: ManualJobCreateSchema,
    idempotency_key: Annotated[
        str,
        Header(alias="Idempotency-Key", min_length=1, max_length=255),
    ],
    db: Session = Depends(get_db),
):
    """Update operator-authored fields on one Manual Job."""
    return _execute_manual_job_mutation(
        db,
        job_data,
        idempotency_key=idempotency_key,
        command_kind="update",
        job_id=job_id,
    )


def _execute_manual_job_mutation(
    db: Session,
    job_data: ManualJobCreateSchema,
    *,
    idempotency_key: str,
    command_kind: Literal["create", "update"],
    job_id: UUID | None = None,
) -> JobDetailSchema:
    import app.api.jobs as jobs_api

    service = jobs_api.ManualJobIntake(db)
    try:
        result = (
            service.create(job_data, idempotency_key=idempotency_key)
            if command_kind == "create"
            else service.update(
                job_id,
                job_data,
                idempotency_key=idempotency_key,
            )
        )
        # Accessing an expired Job here would start a new transaction before HTTP.
        saved_id = result.job.id
        if saved_id is None:
            raise HTTPException(
                status_code=500, detail="Created Manual Job ID was missing"
            )
        db.commit()
        sync_job_id_best_effort(db, saved_id)
    except ManualJobIntakeError as exc:
        db.rollback()
        raise HTTPException(status_code=exc.status_code, detail=exc.detail) from exc
    except IntegrityError as exc:
        db.rollback()
        try:
            replayed = service.replay(
                job_data,
                idempotency_key=idempotency_key,
                command_kind=command_kind,
                job_id=str(job_id) if job_id is not None else None,
            )
        except ManualJobIntakeError as replay_exc:
            raise HTTPException(
                status_code=replay_exc.status_code,
                detail=replay_exc.detail,
            ) from replay_exc
        if replayed is None or replayed.job.id is None:
            raise HTTPException(
                status_code=409,
                detail={
                    "code": "manual_job_write_conflict",
                    "message": "Manual Job could not be persisted due to a conflict",
                },
            ) from exc
        saved_id = replayed.job.id

    if jobs_api.compose_current_job_detail is compose_current_job_detail:
        detail = compose_current_job_detail_by_id(db, cast(UUID, saved_id))
        if detail is None:
            raise HTTPException(status_code=500, detail="Created Manual Job was not found")
        return detail

    job = (
        db.query(Job).filter(Job.id == saved_id, Job.is_deleted.is_(False)).first()
    )
    if job is None:
        raise HTTPException(status_code=500, detail="Created Manual Job was not found")
    return jobs_api.compose_current_job_detail(db, job)
