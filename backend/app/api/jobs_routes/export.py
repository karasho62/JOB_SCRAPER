from __future__ import annotations

import csv
import html
import re
from io import StringIO
from typing import Optional

from fastapi import APIRouter, Depends, HTTPException, Response
from sqlalchemy.orm import Session, object_session

from app.utils.company_descriptions import effective_company_description
from app.api.jobs_routes.search import _validate_scope_expressions
from app.config import settings
from app.database import get_db
from app.job_intelligence.product_read_model import JobIntelligenceProductReadModel
from app.schemas.job_search import JobSearchRequestSchema
from app.search.csv_export import (
    EXPORT_ROW_COUNT_HEADER,
    JOB_SEARCH_EXPORT_FILENAME,
    JOB_SEARCH_EXPORT_MAX_ROWS,
    JobSearchCsvExport,
    sanitize_csv_row,
    sanitize_utf8_text,
)
from app.search.deterministic_order import apply_deterministic_lexical_order
from app.search.export_query import prepare_csv_export_query
from app.services.retrieval_client import (
    RetrievalClient,
    RetrievalClientResponseError,
    RetrievalClientUnavailableError,
)
from app.services.retrieval_service import RetrievalService
from app.utils.async_work import run_sync_step
from app.utils.job_urls import resolve_original_job_url

router = APIRouter()

JOB_SEARCH_EXPORT_FIELDNAMES = [
    "job_id",
    "original_job_url",
    "title",
    "company_name",
    "location",
    "employment_type",
    "posted_date",
    "expiry_date",
    "is_expired",
    "salary_range",
    "salary_min",
    "salary_max",
    "salary_currency",
    "source_classification_name",
    "source_subclassification_name",
    "ai_summary",
    "experience_level",
    "experience_min_years",
    "experience_max_years",
    "experience_summary",
    "skills",
    "company_ai_description",
    "description_text",
]


def _build_original_job_url(job) -> str:
    source_site = str(getattr(job, "source_site", None) or "").strip().lower() or None
    resolved = resolve_original_job_url(
        job_id=job.job_id,
        source_site=source_site,
        raw_data=getattr(job, "raw_data", None),
    )
    if source_site == "jobstreet_sg" and (
        not resolved or "hk.jobsdb.com" in resolved
    ):
        from app.sources.seek.config import JOBSTREET_SG_CONFIG

        return JOBSTREET_SG_CONFIG.job_detail_url(job.job_id)
    return resolved or ""


def _strip_html_text(value: Optional[str]) -> str:
    if not value:
        return ""
    without_tags = re.sub(r"<[^>]+>", " ", value)
    return " ".join(html.unescape(without_tags).split())


def _build_export_rows(query, *, sort_by: str = "relevance"):
    results = apply_deterministic_lexical_order(
        prepare_csv_export_query(query),
        sort_by=sort_by,
    ).all()
    return _build_export_rows_from_results(results, db=query.session)


def _build_export_rows_from_results(results, *, db: Session | None = None):
    results = list(results)
    if results and db is None:
        db = object_session(results[0][0])
    if results and db is None:
        raise RuntimeError("Job export rows are detached from their Session")
    job_ids = [job.id for job, _company in results]
    product_reader = JobIntelligenceProductReadModel(db) if db is not None else None
    skill_states = (
        product_reader.get_governed_skill_name_states(job_ids)
        if product_reader is not None
        else {}
    )
    rows = []
    for job, company in results:
        governed_names = (skill_states.get(job.id) or {}).get("governed_skill_names")
        rows.append(
            {
                "job_id": job.job_id,
                "original_job_url": _build_original_job_url(job),
                "title": job.title or "",
                "company_name": company.name if company else "",
                "location": job.location or "",
                "employment_type": job.employment_type or "",
                "posted_date": job.posted_date.isoformat() if job.posted_date else "",
                "expiry_date": job.expiry_date or "",
                "is_expired": ""
                if job.is_expired is None
                else str(job.is_expired).lower(),
                "salary_range": job.salary_range or "",
                "salary_min": "" if job.salary_min is None else str(job.salary_min),
                "salary_max": "" if job.salary_max is None else str(job.salary_max),
                "salary_currency": job.salary_currency or "",
                "source_classification_name": job.source_classification_name or "",
                "source_subclassification_name": job.source_subclassification_name
                or "",
                "ai_summary": job.ai_summary or "",
                "experience_level": job.experience_level or "",
                "experience_min_years": ""
                if job.experience_min_years is None
                else str(job.experience_min_years),
                "experience_max_years": ""
                if job.experience_max_years is None
                else str(job.experience_max_years),
                "experience_summary": job.experience_summary or "",
                "skills": " | ".join(str(name) for name in governed_names)
                if isinstance(governed_names, (list, tuple))
                else "",
                "company_ai_description": effective_company_description(company) or "",
                "description_text": _strip_html_text(job.description),
            }
        )
    return rows


def _serialize_export_rows(rows) -> str:
    buffer = StringIO(newline="")
    writer = csv.DictWriter(buffer, fieldnames=JOB_SEARCH_EXPORT_FIELDNAMES)
    writer.writeheader()
    writer.writerows(sanitize_csv_row(row) for row in rows)
    return buffer.getvalue()


def _build_csv_export_response(rows) -> Response:
    # The earlier count and the materialized rows need not observe one snapshot.
    _validate_export_row_limit(len(rows))
    return _csv_export_response(
        JobSearchCsvExport(_serialize_export_rows(rows), len(rows))
    )


def _csv_export_response(export: JobSearchCsvExport) -> Response:
    headers = {
        "Content-Disposition": f'attachment; filename="{JOB_SEARCH_EXPORT_FILENAME}"'
    }
    if export.row_count is not None:
        _validate_export_row_limit(export.row_count)
        headers[EXPORT_ROW_COUNT_HEADER] = str(export.row_count)
    content: str | bytes = (
        sanitize_utf8_text(export.content)
        if isinstance(export.content, str)
        else export.content
    )
    return Response(
        content=content,
        media_type="text/csv",
        headers=headers,
    )


def _validate_export_row_limit(total: int) -> None:
    if isinstance(total, bool) or total < 0:
        raise HTTPException(
            status_code=422,
            detail={
                "code": "invalid_export_row_count",
                "message": "Export row count must be a non-negative integer.",
            },
        )
    if total > JOB_SEARCH_EXPORT_MAX_ROWS:
        raise HTTPException(
            status_code=422,
            detail={
                "code": "job_search_export_too_large",
                "message": (
                    f"Export scope contains {total} rows, exceeding the limit of "
                    f"{JOB_SEARCH_EXPORT_MAX_ROWS}. Narrow the scope before exporting."
                ),
                "details": {"max_rows": JOB_SEARCH_EXPORT_MAX_ROWS, "total": total},
            },
        )


async def _export_via_retrieval_api(request: JobSearchRequestSchema) -> Response:
    import app.api.jobs as jobs_api

    payload = request.model_dump(mode="json")

    client = jobs_api.RetrievalClient(base_url=settings.retrieval_api_url)
    try:
        export = await client.export_jobs_csv(payload)
    except RetrievalClientResponseError as exc:
        detail = exc.detail
        if isinstance(detail, dict) and "detail" in detail:
            detail = detail["detail"]
        raise HTTPException(status_code=exc.status_code, detail=detail) from exc
    except RetrievalClientUnavailableError as exc:
        raise HTTPException(
            status_code=503,
            detail={
                "code": "retrieval_api_unavailable",
                "message": str(exc),
            },
        ) from exc

    return _csv_export_response(export)


def _export_retrieval_scope(request: JobSearchRequestSchema, db: Session) -> Response:
    import app.api.jobs as jobs_api

    try:
        export = jobs_api.RetrievalService(db).export_csv(request)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    return _csv_export_response(export)


def _export_lexical_scope(request: JobSearchRequestSchema, db: Session) -> Response:
    return _export_retrieval_scope(request, db)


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
async def export_jobs_search_scope(
    request: JobSearchRequestSchema,
    db: Session = Depends(get_db),
):
    import app.api.jobs as jobs_api

    _validate_scope_expressions(request)
    if request.retrieval_mode != "lexical":
        if (
            jobs_api._export_via_retrieval_api is not _export_via_retrieval_api
            or jobs_api.RetrievalClient is not RetrievalClient
        ):
            return await jobs_api._export_via_retrieval_api(request)
        return await run_sync_step(_export_retrieval_scope, request, db)

    return await run_sync_step(_export_lexical_scope, request, db)


__all__ = [
    "JOB_SEARCH_EXPORT_FIELDNAMES",
    "RetrievalService",
    "_build_csv_export_response",
    "_build_export_rows",
    "_build_export_rows_from_results",
    "_build_original_job_url",
    "_csv_export_response",
    "_export_lexical_scope",
    "_export_retrieval_scope",
    "_export_via_retrieval_api",
    "_serialize_export_rows",
    "_strip_html_text",
    "_validate_export_row_limit",
    "export_jobs_search_scope",
    "router",
]
