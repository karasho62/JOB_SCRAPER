"""REST API endpoints for LinkedIn Source Classification Keyword Packs (ADR-0011)."""

from __future__ import annotations

from collections import Counter
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Response, status
from sqlalchemy.orm import Session

from app.database import get_db
from app.schemas.linkedin_keyword_pack import (
    LinkedInKeywordCsvConfirmRequestV1,
    LinkedInKeywordCsvConfirmV1,
    LinkedInKeywordCsvPreviewRequestV1,
    LinkedInKeywordCsvPreviewV1,
    LinkedInKeywordEntryCreateRequestV1,
    LinkedInKeywordEntryUpdateRequestV1,
    LinkedInKeywordEntryV1,
    LinkedInKeywordInlineMutationV1,
    LinkedInKeywordPackListV1,
)
from app.services.linkedin_keyword_catalog import (
    LinkedInKeywordCatalog,
    LinkedInKeywordCatalogError,
)

router = APIRouter(
    prefix="/linkedin-keyword-packs",
    tags=["linkedin-keyword-packs"],
)
KEYWORD_PACK_API_ACTOR = "local-operator"
DB_SESSION = Depends(get_db)


def _http_error(exc: LinkedInKeywordCatalogError) -> HTTPException:
    if exc.code == "KEYWORD_ENTRY_NOT_FOUND":
        status_code = status.HTTP_404_NOT_FOUND
    elif exc.code in {"KEYWORD_CSV_REVIEW_STALE", "KEYWORD_DUPLICATE"}:
        status_code = status.HTTP_409_CONFLICT
    else:
        status_code = status.HTTP_422_UNPROCESSABLE_CONTENT
    return HTTPException(
        status_code=status_code,
        detail=exc.to_detail(),
    )


@router.get("", response_model=LinkedInKeywordPackListV1)
def list_linkedin_keyword_packs(
    db: Session = DB_SESSION,
) -> LinkedInKeywordPackListV1:
    snapshot = LinkedInKeywordCatalog(db).snapshot(include_evidence=True)
    items = tuple(
        LinkedInKeywordEntryV1.model_validate(item) for item in snapshot.items
    )
    enabled_counts = Counter(item.classification_id for item in items if item.enabled)
    return LinkedInKeywordPackListV1(
        items=items,
        enabled_counts=dict(sorted(enabled_counts.items())),
        catalog_fingerprint=snapshot.fingerprint,
        catalog_updated_at=snapshot.updated_at,
    )


@router.get(
    "/csv",
    response_class=Response,
    responses={
        200: {
            "content": {
                "text/csv": {"schema": {"type": "string", "format": "binary"}}
            }
        }
    },
)
def export_linkedin_keyword_packs_csv(db: Session = DB_SESSION) -> Response:
    return Response(
        content=LinkedInKeywordCatalog(db).export_csv(),
        media_type="text/csv; charset=utf-8",
        headers={
            "Content-Disposition": (
                'attachment; filename="linkedin-keyword-packs.csv"'
            )
        },
    )


@router.post("/csv/preview", response_model=LinkedInKeywordCsvPreviewV1)
def preview_linkedin_keyword_packs_csv(
    request: LinkedInKeywordCsvPreviewRequestV1,
    db: Session = DB_SESSION,
) -> LinkedInKeywordCsvPreviewV1:
    try:
        preview = LinkedInKeywordCatalog(db).preview_csv(
            request.csv_content.encode("utf-8"),
            actor=KEYWORD_PACK_API_ACTOR,
        )
        return LinkedInKeywordCsvPreviewV1.model_validate(preview.to_payload())
    except LinkedInKeywordCatalogError as exc:
        raise _http_error(exc) from exc


@router.post("/csv/confirm", response_model=LinkedInKeywordCsvConfirmV1)
def confirm_linkedin_keyword_packs_csv(
    request: LinkedInKeywordCsvConfirmRequestV1,
    db: Session = DB_SESSION,
) -> LinkedInKeywordCsvConfirmV1:
    try:
        result = LinkedInKeywordCatalog(db).confirm_csv(
            confirmation_token=request.confirmation_token,
            csv_hash=request.csv_hash,
            actor=KEYWORD_PACK_API_ACTOR,
        )
        return LinkedInKeywordCsvConfirmV1.model_validate(result)
    except LinkedInKeywordCatalogError as exc:
        raise _http_error(exc) from exc


@router.post(
    "/entries",
    response_model=LinkedInKeywordInlineMutationV1,
    status_code=status.HTTP_201_CREATED,
)
def create_linkedin_keyword_pack_entry(
    request: LinkedInKeywordEntryCreateRequestV1,
    db: Session = DB_SESSION,
) -> LinkedInKeywordInlineMutationV1:
    try:
        result = LinkedInKeywordCatalog(db).create_entry(
            classification_id=request.classification_id,
            keyword=request.keyword,
            enabled=request.enabled,
            notes=request.notes,
            actor=KEYWORD_PACK_API_ACTOR,
        )
        return LinkedInKeywordInlineMutationV1.model_validate(result)
    except LinkedInKeywordCatalogError as exc:
        raise _http_error(exc) from exc


@router.patch(
    "/entries/{entry_id}",
    response_model=LinkedInKeywordInlineMutationV1,
)
def update_linkedin_keyword_pack_entry(
    entry_id: UUID,
    request: LinkedInKeywordEntryUpdateRequestV1,
    db: Session = DB_SESSION,
) -> LinkedInKeywordInlineMutationV1:
    try:
        result = LinkedInKeywordCatalog(db).update_entry(
            entry_id,
            keyword=request.keyword,
            enabled=request.enabled,
            notes=request.notes,
            actor=KEYWORD_PACK_API_ACTOR,
        )
        return LinkedInKeywordInlineMutationV1.model_validate(result)
    except LinkedInKeywordCatalogError as exc:
        raise _http_error(exc) from exc


@router.delete(
    "/entries/{entry_id}",
    response_model=LinkedInKeywordInlineMutationV1,
)
def delete_linkedin_keyword_pack_entry(
    entry_id: UUID,
    db: Session = DB_SESSION,
) -> LinkedInKeywordInlineMutationV1:
    try:
        result = LinkedInKeywordCatalog(db).delete_entry(
            entry_id,
            actor=KEYWORD_PACK_API_ACTOR,
        )
        return LinkedInKeywordInlineMutationV1.model_validate(result)
    except LinkedInKeywordCatalogError as exc:
        raise _http_error(exc) from exc


__all__ = ["router"]
