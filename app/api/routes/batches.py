"""Batch upload endpoints with bounded, non-blocking state operations."""

from __future__ import annotations

import asyncio
import logging
from typing import Literal
from typing import Any

from fastapi import APIRouter, File, Form, HTTPException, UploadFile, Query

from app.api.routes.upload import _accept_upload
from app.api.schemas.responses import IngestionBatchUploadResponse
from app.core.domains import require_supported_domain
from app.core.state import get, list_errors, now, put
from app.core.parquet_schema import SCHEMA_VERSION
from app.utils import new_id
from app.api.pagination import decode_cursor, page_response
from app.core.parquet_store import store

router = APIRouter(tags=["batches"])
logger = logging.getLogger(__name__)


async def _state_put(kind: str, identifier: str, value: dict[str, Any]) -> None:
    """Run synchronous Redis persistence without blocking FastAPI's loop."""
    await asyncio.to_thread(put, kind, identifier, value)


async def _state_get(kind: str, identifier: str) -> dict[str, Any] | None:
    return await asyncio.to_thread(get, kind, identifier)


def _validate_domain(domain_id: str) -> None:
    try:
        require_supported_domain(domain_id)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


def _filename(file: UploadFile) -> str:
    return file.filename or "unknown"


def _rejection(file: UploadFile, detail: object) -> dict[str, str]:
    return {"filename": _filename(file), "error": str(detail)}


async def _create_batch(domain_id: str, total_files: int) -> tuple[str, dict[str, Any]]:
    batch_id = new_id()
    batch = {
        "batch_id": batch_id,
        "domain_id": domain_id,
        "total_files": total_files,
        "total_documents": total_files,
        "completed_documents": 0,
        "failed_documents": 0,
        "accepted_documents": 0,
        "rejected_documents": 0,
        "rejected": [],
        "status": "processing",
        "storage_layout": "language-first",
        "storage_schema_version": SCHEMA_VERSION,
        "created_at": now(),
    }
    await _state_put("batch", batch_id, batch)
    return batch_id, batch


async def _accept_batch_files(
    files: list[UploadFile], *, domain_id: str, batch_id: str,
    reject_duplicates: bool, document_id: str | None = None,
    language: str | None = None, language_mode: str = "auto",
) -> tuple[list, list[dict[str, str]]]:
    """Accept files sequentially to retain bounded upload backpressure."""
    accepted = []
    rejected: list[dict[str, str]] = []
    for file in files:
        try:
            accepted.append(await _accept_upload(
                file,
                domain_id=domain_id,
                batch_id=batch_id,
                reject_duplicates=reject_duplicates,
                document_id=document_id if len(files) == 1 else None,
                language=language, language_mode=language_mode,
            ))
        except HTTPException as exc:
            rejected.append(_rejection(file, exc.detail))
        except Exception as exc:
            logger.error("Unexpected batch upload failure: %s", type(exc).__name__, extra={
                "batch_id": batch_id, "domain_id": domain_id,
                "filename": _filename(file),
            })
            rejected.append(_rejection(file, "Unexpected upload failure"))
    return accepted, rejected


async def _finalize_batch(batch_id: str, *, accepted: list,
                          rejected: list[dict[str, str]]) -> dict[str, Any]:
    batch = await _state_get("batch", batch_id) or {"batch_id": batch_id}
    batch.update({
        "total_documents": len(accepted),
        "accepted_documents": len(accepted),
        "rejected_documents": len(rejected),
        "rejected": rejected,
    })
    if not accepted:
        batch.update(status="failed", error="All files were rejected")
    await _state_put("batch", batch_id, batch)
    return batch


@router.post("/ingestion/batches", response_model=IngestionBatchUploadResponse, status_code=202)
async def upload_ingestion_batch(
    domain: str = Form(...),
    files: list[UploadFile] = File(...),
    document_id: str | None = Form(None),
    language: str | None = Form(None),
    language_mode: Literal["auto", "hint", "strict"] = Form("auto"),
) -> IngestionBatchUploadResponse:
    """Accept a mixed-format batch while isolating invalid files."""
    if not files:
        raise HTTPException(status_code=400, detail="At least one file is required")
    if document_id and len(files) != 1:
        raise HTTPException(status_code=400, detail="A custom document ID can only be used with one file")
    _validate_domain(domain)

    batch_id, _ = await _create_batch(domain, len(files))
    accepted, rejected = await _accept_batch_files(
        files, domain_id=domain, batch_id=batch_id, reject_duplicates=True,
        document_id=document_id, language=language, language_mode=language_mode,
    )
    await _finalize_batch(batch_id, accepted=accepted, rejected=rejected)

    return IngestionBatchUploadResponse(
        batch_id=batch_id, domain=domain, total_files=len(files),
        accepted_files=len(accepted), rejected_files=len(rejected),
        status="processing" if accepted else "failed",
        documents=accepted, rejected=rejected,
    )


@router.post("/batches/upload", status_code=202)
async def upload_batch(domain_id: str, files: list[UploadFile] = File(...),
                       language: str | None = Form(None),
                       language_mode: Literal["auto", "hint", "strict"] = Form("auto")) -> dict:
    """Legacy batch endpoint retained for API compatibility."""
    if not files:
        raise HTTPException(status_code=400, detail="Select at least one file.")
    _validate_domain(domain_id)

    batch_id, _ = await _create_batch(domain_id, len(files))
    documents, errors = await _accept_batch_files(
        files, domain_id=domain_id, batch_id=batch_id, reject_duplicates=False,
        language=language, language_mode=language_mode,
    )
    await _finalize_batch(batch_id, accepted=documents, rejected=errors)
    if not documents:
        raise HTTPException(status_code=422, detail=errors)
    return {"batch_id": batch_id, "domain_id": domain_id,
            "documents": documents, "errors": errors}


@router.get("/batches/{batch_id}")
def get_batch(batch_id: str) -> dict[str, Any]:
    batch = get("batch", batch_id)
    if not batch:
        raise HTTPException(status_code=404, detail="Batch not found")
    return batch


@router.get("/batches/{batch_id}/errors")
def get_batch_errors(batch_id: str) -> list[dict]:
    if not get("batch", batch_id):
        raise HTTPException(status_code=404, detail="Batch not found")
    return list_errors(batch_id)


@router.get("/batches/{batch_id}/documents")
def get_batch_documents(batch_id: str, limit: int = Query(100, ge=1, le=1000), cursor: str | None = None):
    if not get("batch", batch_id):
        raise HTTPException(status_code=404, detail="Batch not found")
    rows = []
    for document_id in sorted(__import__("app.core.state", fromlist=["identifiers"]).identifiers("document")):
        if cursor and document_id <= decode_cursor(cursor):
            continue
        document = get("document", document_id)
        if document and document.get("batch_id") == batch_id:
            rows.append(document)
            if len(rows) >= limit + 1:
                break
    return page_response(rows, limit, "document_id")


@router.get("/batches/{batch_id}/{dataset}")
def get_batch_dataset(batch_id: str, dataset: str, limit: int = Query(100, ge=1, le=1000),
                      cursor: str | None = None, language: str | None = None,
                      status: str | None = None):
    if not get("batch", batch_id):
        raise HTTPException(status_code=404, detail="Batch not found")
    allowed = {"sentences", "pages", "images", "tables", "crawl_pages", "duplicates", "near_duplicates"}
    if dataset not in allowed:
        raise HTTPException(status_code=404, detail="Dataset is not exposed")
    filters = {"status": status} if status else None
    rows = store.rows(dataset, batch_id=batch_id, language=language, limit=limit + 1,
                      cursor=decode_cursor(cursor), filters=filters)
    key = "record_id" if dataset not in {"images", "tables"} else dataset[:-1] + "_id"
    return page_response(rows, limit, key)
