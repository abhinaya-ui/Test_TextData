import asyncio
import tempfile
import logging
import time
from typing import Literal
from pathlib import Path
from fastapi import APIRouter, UploadFile, File, Form, HTTPException
from app.core.config import get_settings
from app.core.domains import DEFAULT_DOMAIN_ID, require_supported_domain
from app.core.state import count_jobs, get, now, update
from app.ingestion.store import IngestionStore
from app.api.schemas.responses import BatchUploadResponse, UploadResponse
from app.workers.celery_app import celery_app
from app.core.metrics import metrics
from app.ingestion.validation import FileValidationError
from app.workers.errors import classify_exception, safe_error_message

router = APIRouter(tags=["documents"])
logger = logging.getLogger(__name__)


def _queue_job(job_id: str | None) -> None:
    if job_id and get_settings().queue_backend == "celery":
        # Website crawl jobs must run the crawl task; sending them to
        # process_document means the crawler never starts.
        job = get("job", job_id) or {}
        is_crawl = job.get("task_type") == "website_crawl"
        task_name = "pdf_ingestion.crawl_website" if is_crawl else "pdf_ingestion.process_document"
        task_prefix = "crawl-website" if is_crawl else "process-document"
        try:
            celery_app.send_task(
                task_name,
                args=[job_id],
                task_id=f"{task_prefix}-{job_id}",
                queue="crawl" if is_crawl else "ingestion",
            )
        except Exception as exc:
            logger.error("Celery dispatch failed", extra={"job_id": job_id, "error_code": "queue_dispatch_failed"})
            update("job", job_id, status="processing", stage="dispatch", stage_status="retry_wait",
                   error="Queue dispatch failed", error_code="queue_dispatch_failed", worker_id=None,
                   heartbeat_at=now(), recovery_requested_at=now())
            raise HTTPException(status_code=503, detail={"code": "queue_dispatch_failed", "message": "Ingestion queue is unavailable"}) from exc


async def _accept_upload(
    file: UploadFile,
    *,
    domain_id=DEFAULT_DOMAIN_ID,
    batch_id=None,
    reject_duplicates: bool = False,
    document_id: str | None = None,
    source_metadata: dict | None = None,
    language: str | None = None,
    language_mode: Literal["auto", "hint", "strict"] = "auto",
) -> UploadResponse:
    if not file.filename:
        raise HTTPException(status_code=400, detail="Uploaded file has no filename.")
    try:
        require_supported_domain(domain_id)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    if language_mode == "strict" and not language:
        raise HTTPException(status_code=422, detail="strict language mode requires a language")
    max_pending_jobs = get_settings().max_pending_jobs
    pending_jobs = await asyncio.to_thread(count_jobs, {"queued", "processing"})
    if max_pending_jobs > 0 and pending_jobs >= max_pending_jobs:
        raise HTTPException(status_code=429,
                            detail="Ingestion capacity is full; retry after workers drain pending jobs.")
    temporary = None
    upload_started = time.perf_counter()
    upload_success = False
    upload_format = Path(file.filename).suffix.lower() or "unknown"
    bytes_written = 0
    try:
        suffix = upload_format if upload_format != "unknown" else ".bin"
        max_upload_bytes = get_settings().max_upload_bytes
        with tempfile.NamedTemporaryFile(prefix="document-upload-", suffix=suffix, delete=False) as target:
            temporary = Path(target.name)
            while chunk := await file.read(1024 * 1024):
                bytes_written += len(chunk)
                if max_upload_bytes and max_upload_bytes > 0 and bytes_written > max_upload_bytes:
                    raise HTTPException(
                        status_code=413,
                        detail=f"File exceeds the {max_upload_bytes} byte limit.",
                    )
                target.write(chunk)
        store = IngestionStore()
        # Hashing, Redis and PDF inspection block, so keep them off the event loop.
        document, job = await asyncio.to_thread(
            store.accept_document,
            file.filename, temporary, domain_id=domain_id, batch_id=batch_id,
            declared_mime_type=file.content_type, document_id=document_id,
            source_metadata={**(source_metadata or {}), "language": language,
                             "language_mode": language_mode},
        )
        if reject_duplicates and store.was_duplicate:
            raise HTTPException(status_code=409, detail="Duplicate upload")
        response = UploadResponse(
            document_id=document.document_id, job_id=job.job_id if job else None,
            status=document.status, filename=document.filename,
            domain_id=document.domain_id,
        )
        _queue_job(job.job_id if job and job.status == "queued" else None)
        upload_success = True
        return response
    except HTTPException:
        raise
    except FileValidationError as exc:
        if temporary:
            temporary.unlink(missing_ok=True)
        raise HTTPException(status_code=422, detail={"code": "invalid_upload", "message": str(exc)}) from exc
    except (ConnectionError, TimeoutError) as exc:
        if temporary:
            temporary.unlink(missing_ok=True)
        logger.error("Upload dependency unavailable", extra={"error_code": "storage_unavailable"})
        raise HTTPException(status_code=503, detail={"code": "storage_unavailable", "message": "Storage service unavailable"}) from exc
    except Exception as exc:
        if temporary:
            temporary.unlink(missing_ok=True)
        info = classify_exception(exc)
        logger.error("Upload failed: %s", safe_error_message(exc), extra={"error_code": info.code, "error_kind": info.kind})
        status = 422 if info.kind == "permanent" else 500
        raise HTTPException(status_code=status, detail={"code": info.code, "message": "Upload could not be processed"}) from exc
    finally:
        metrics.observe("upload_seconds", time.perf_counter() - upload_started,
                        success=upload_success, domain_id=domain_id,
                        file_format=upload_format)
        metrics.increment("uploaded_bytes", bytes_written, domain_id=domain_id)
        metrics.increment("uploads_completed" if upload_success else "uploads_failed",
                          domain_id=domain_id, file_format=upload_format)
        await file.close()
        if temporary and temporary.exists():
            temporary.unlink(missing_ok=True)


@router.post("/documents/upload", response_model=UploadResponse, status_code=202)
async def upload_document(
    file: UploadFile = File(...), domain_id: str = Form(DEFAULT_DOMAIN_ID),
    document_id: str | None = Form(None),
    language: str | None = Form(None),
    language_mode: Literal["auto", "hint", "strict"] = Form("auto"),
):
    return await _accept_upload(file, domain_id=domain_id, document_id=document_id,
                                language=language, language_mode=language_mode)


@router.post("/documents/upload-batch", response_model=BatchUploadResponse, status_code=202)
async def upload_documents(
    files: list[UploadFile] = File(...), domain_id: str = Form(DEFAULT_DOMAIN_ID),
    language: str | None = Form(None),
    language_mode: Literal["auto", "hint", "strict"] = Form("auto"),
):
    if not files:
        raise HTTPException(status_code=400, detail="Select at least one file.")

    documents, errors = [], []
    for file in files:
        try:
            documents.append(await _accept_upload(file, domain_id=domain_id,
                                                  language=language, language_mode=language_mode))
        except HTTPException as exc:
            errors.append({"filename": file.filename or "unknown", "error": str(exc.detail)})

    if not documents and errors:
        raise HTTPException(status_code=422, detail=errors)
    return BatchUploadResponse(documents=documents, errors=errors)
