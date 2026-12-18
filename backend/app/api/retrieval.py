from fastapi import APIRouter, Depends, Response
from sqlalchemy.orm import Session

from app.api.jobs import JobSearchResponse, _csv_export_response, _summarize_layer, _validate_scope_expressions
from app.database import get_db
from app.schemas.job_search import JobSearchRequestSchema
from app.services.retrieval_service import RetrievalService
from app.utils.async_work import run_sync_step

router = APIRouter(prefix="/internal/jobs", tags=["retrieval"])


@router.post("/search", response_model=JobSearchResponse)
async def search_jobs_internal(
    request: JobSearchRequestSchema,
    db: Session = Depends(get_db),
):
    return await run_sync_step(_search_jobs_internal, request, db)


def _search_jobs_internal(request: JobSearchRequestSchema, db: Session):
    _validate_scope_expressions(request)
    return RetrievalService(db).search(
        request,
        layer_summaries=[_summarize_layer(layer) for layer in request.scope.layers],
    )


@router.post(
    "/search/export",
    response_class=Response,
    responses={
        200: {
            "description": "CSV export of matching jobs",
            "content": {
                "text/csv": {
                    "schema": {"type": "string", "format": "binary"}
                }
            },
        }
    },
)
async def export_jobs_internal(
    request: JobSearchRequestSchema,
    db: Session = Depends(get_db),
):
    return await run_sync_step(_export_jobs_internal, request, db)


def _export_jobs_internal(request: JobSearchRequestSchema, db: Session):
    _validate_scope_expressions(request)
    return _csv_export_response(RetrievalService(db).export_csv(request))
