from datetime import datetime, timezone
import time

from fastapi import APIRouter, HTTPException

from app.core.state import get, job_for_document, update, ordered_identifiers
from app.workers.celery_app import celery_app

router = APIRouter(tags=["processing"])


@router.get("/processing/jobs")
def list_jobs(limit: int = 50, offset: int = 0):
    job_ids = ordered_identifiers("job", start=offset, stop=offset + min(limit, 500) - 1)
    return [get("job", job_id) for job_id in job_ids]


@router.get("/processing/jobs/{job_id}")
def get_job(job_id: str):
    job = get("job", job_id)
    if not job:
        raise HTTPException(404, "Job not found")
    return job

@router.post("/processing/jobs/{job_id}/retry")
def retry_job(job_id: str):
    job = get("job", job_id)
    if not job:
        raise HTTPException(404, "Job not found")
    if job.get("status") not in {"failed", "dead_letter", "dispatch_failed"}:
        raise HTTPException(409, detail={"code": "job_not_retryable", "message": "Job is not in a retryable state"})
    update("job", job_id, status="queued", stage="retry_requested", stage_status="pending",
           attempts=0, retry_not_before=0, error=None, error_code=None, worker_id=None)
    try:
        celery_app.send_task("pdf_ingestion.process_document", args=[job_id],
                             task_id=f"manual-retry-{job_id}-{int(__import__('time').time())}")
    except Exception as exc:
        update("job", job_id, status="processing", stage="dispatch", stage_status="retry_wait",
               error="Queue dispatch failed", error_code="queue_dispatch_failed",
               heartbeat_at=datetime.now(timezone.utc).isoformat(), recovery_requested_at=time.time())
        raise HTTPException(503, detail={"code": "queue_dispatch_failed", "message": "Ingestion queue is unavailable"}) from exc
    return {"job_id": job_id, "status": "queued"}


@router.get("/documents/{document_id}/status")
def document_status(document_id: str):
    document = get("document", document_id)
    if not document:
        raise HTTPException(404, "Document not found")
    job_state = job_for_document(document_id) or {}
    current = document
    total = int(current.get("total_pages") or 0)
    completed = int(current.get("completed_pages") or 0)
    failed = int(current.get("failed_pages") or 0)
    percentage = round(((completed + failed) / total) * 100, 2) if total else 0
    return {"document_id": document_id, "job_id": job_state.get("job_id"),
            "status": current.get("status"), "stage": job_state.get("stage"),
            "total_pages": total, "completed_pages": completed,
            "failed_pages": failed, "processing_percentage": percentage,
            "started_at": job_state.get("started_at"),
            "completed_at": job_state.get("completed_at"),
            "latency_ms": _latency_ms(job_state), "error": job_state.get("error")}


def _latency_ms(job: dict):
    if not job or not job.get("started_at"):
        return None
    start = datetime.fromisoformat(job["started_at"])
    end = datetime.fromisoformat(job.get("completed_at") or datetime.now(timezone.utc).isoformat())
    return max(0, round((end - start).total_seconds() * 1000, 2))
