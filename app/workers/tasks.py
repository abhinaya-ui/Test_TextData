import asyncio
import logging

from app.core.state import documents_in_batch, get, update
from app.ingestion.export import export_batch, export_domain
from app.ingestion.processing import process_document
from app.workers.celery_app import celery_app
from app.core.config import get_settings
from app.workers.job_control import claim_job, finish_failed_job, recover_stale_jobs, run_with_heartbeat
from app.workers.errors import classify_exception

logger = logging.getLogger(__name__)


def update_batch_status(batch_id: str | None) -> None:
    if not batch_id:
        return
    batch = get("batch", batch_id)
    if not batch:
        return
    documents = documents_in_batch(batch_id)
    statuses = [(row or {}).get("status") for row in documents]
    unique = sum(int((row or {}).get("unique_sentences", 0)) for row in documents)
    duplicates = sum(int((row or {}).get("duplicate_sentences", 0)) for row in documents)
    near_duplicates = sum(int((row or {}).get("near_duplicate_sentences", 0)) for row in documents)
    completed = sum(status == "completed" for status in statuses)
    failed = sum(status in {"failed", "partially_completed", "dead_letter"} for status in statuses)
    status = "processing"
    if documents and completed + failed >= len(documents):
        status = "completed_with_errors" if failed else "completed"
    update("batch", batch_id, completed_documents=completed, failed_documents=failed,
           duplicate_documents=sum(status == "duplicate" for status in statuses),
           total_sentences=unique + duplicates, unique_sentences=unique,
           duplicate_sentences=duplicates, near_duplicate_sentences=near_duplicates,
           status=status)


@celery_app.task(bind=True, name="pdf_ingestion.process_document", max_retries=3, acks_late=True)
def process_document_task(self, job_id: str):
    if not claim_job(job_id):
        if (get("job", job_id) or {}).get("status") == "processing":
            # Another worker holds it, or it died: check again after the lock expires.
            raise self.retry(countdown=get_settings().worker_stale_seconds)
        return {"job_id": job_id, "status": "not_claimed"}
    try:
        result = asyncio.run(run_with_heartbeat(job_id, process_document(job_id)))
        job = get("job", job_id) or {}
        update_batch_status(job.get("batch_id"))
        return result
    except Exception as exc:
        logger.error("Celery processing failed for job %s: %s", job_id, type(exc).__name__)
        failed_job = get("job", job_id) or {}
        outcome = finish_failed_job(
            job_id, exc, stage=failed_job.get("stage"),
            failure=classify_exception(exc),
        )
        job = get("job", job_id) or {}
        update_batch_status(job.get("batch_id"))
        if outcome == "queued":
            settings = get_settings()
            countdown = min(settings.retry_max_delay_seconds,
                            settings.retry_base_delay_seconds * (2 ** max(0, self.request.retries)))
            raise self.retry(exc=exc, countdown=countdown)
        raise


@celery_app.task(name="pdf_ingestion.export_batch")
def export_batch_task(batch_id: str):
    result = export_batch(batch_id)
    return {"export_id": result["export_id"], "status": result["status"]}


@celery_app.task(name="pdf_ingestion.export_domain")
def export_domain_task(domain_id: str):
    result = export_domain(domain_id)
    return {"export_id": result["export_id"], "status": result["status"]}

@celery_app.task(name="pdf_ingestion.recover_stale_jobs")
def recover_stale_jobs_task():
    recovered = recover_stale_jobs()
    for job_id in recovered:
        celery_app.send_task("pdf_ingestion.process_document", args=[job_id],
                             task_id=f"recovery-process-document-{job_id}-{int(__import__('time').time())}")
    return {"recovered": len(recovered), "job_ids": recovered}
