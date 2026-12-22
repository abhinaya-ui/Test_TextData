import asyncio
import hashlib
import logging
import os
from collections import Counter

from app.core.state import documents_in_batch, get, update
from app.core.parquet_store import store
from app.core.config import get_settings
from app.ingestion.export import export_batch, export_domain
from app.ingestion.processing import process_document
from app.ingestion.web_sources import CrawledPage, crawl_website_async, SourceFetchError
from app.workers.celery_app import celery_app
from app.workers.job_control import (
    claim_job, finish_failed_job, recover_stale_jobs, run_with_heartbeat, update_checkpoint, update_stage,
)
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


async def _crawl_and_process(job_id: str):
    job = get("job", job_id) or {}
    document_id = job["document_id"]
    document = get("document", document_id) or {}
    options = dict(job.get("crawl") or {})
    settings = get_settings()
    target = settings.upload_dir / f"{document_id}.website.txt"
    temporary = target.with_suffix(target.suffix + ".tmp")
    settings.upload_dir.mkdir(parents=True, exist_ok=True)
    write_lock = asyncio.Lock()
    first_text = True

    async def on_page(page: CrawledPage) -> None:
        nonlocal first_text
        url_key = hashlib.sha1(page.url.encode("utf-8", "surrogatepass")).hexdigest()[:20]
        store.append("crawl_pages", [{
            "document_id": document_id, "domain_id": document["domain_id"],
            "url": page.url, "depth": page.depth, "status": page.status,
            "http_status": page.http_status, "text": page.text,
            "extracted_characters": page.extracted_characters,
            "discovered_urls": page.discovered_urls, "error": page.error,
        }], name=f"{document_id}-{url_key}")
        if page.text:
            async with write_lock:
                with temporary.open("a", encoding="utf-8") as output:
                    if not first_text:
                        output.write("\n\n")
                    output.write(f"Source: {page.url}\n{page.text}")
                    first_text = False

    async def on_discovered(url: str, depth: int) -> None:
        url_key = hashlib.sha1(url.encode("utf-8", "surrogatepass")).hexdigest()[:20]
        store.append("crawl_pages", [{
            "document_id": document_id, "domain_id": document["domain_id"],
            "url": url, "depth": depth, "status": "discovered",
            "http_status": None, "text": "", "extracted_characters": 0,
            "discovered_urls": 0, "error": None,
        }], name=f"{document_id}-{url_key}")

    async def on_progress(result) -> None:
        update_checkpoint(
            job_id,
            crawl={
                "seed_url": result.seed_url,
                "discovered_urls": result.discovered_urls,
                "scheduled_urls": result.scheduled_urls,
                "crawled_pages": result.crawled_pages,
                "successful_pages": result.successful_pages,
                "failed_urls": result.failed_urls,
                "extracted_characters": result.extracted_characters,
            },
        )
        update("document", document_id, total_pages=result.crawled_pages,
               completed_pages=result.successful_pages, failed_pages=result.failed_urls)

    update_stage(job_id, "crawl", "running")
    try:
        result = await crawl_website_async(
            options["seed_url"], language=options.get("language"),
            max_pages=int(options.get("max_pages", 100)),
            max_depth=int(options.get("max_depth", 3)),
            concurrency=int(options.get("concurrency", 5)),
            timeout=float(options.get("timeout", 20.0)),
            request_delay=float(options.get("request_delay", 0.25)),
            max_retries=int(options.get("max_retries", 2)),
            allowed_subdomains=tuple(options.get("allowed_subdomains") or ()),
            on_page=on_page, on_discovered=on_discovered, on_progress=on_progress,
        )
        if result.extracted_characters == 0 or not temporary.exists():
            statuses = Counter(page.status for page in result.pages)
            errors = [page.error for page in result.pages if page.error][:3]
            detail = (
                f"Website crawl found no {options.get('language') or 'supported Indian-language'} article text; "
                f"discovered={result.discovered_urls}, crawled={result.crawled_pages}, "
                f"successful={result.successful_pages}, failed={result.failed_urls}, "
                f"statuses={dict(statuses)}"
            )
            if errors:
                detail += f", errors={errors}"
            raise SourceFetchError(detail)
        os.replace(temporary, target)
        update("document", document_id, file_path=str(target.resolve()),
               file_size=target.stat().st_size, total_pages=result.crawled_pages,
               completed_pages=result.successful_pages, failed_pages=result.failed_urls,
               metadata={**(document.get("metadata") or {}), "crawl_stats": {
                   "discovered_urls": result.discovered_urls,
                   "crawled_pages": result.crawled_pages,
                   "successful_pages": result.successful_pages,
                   "failed_urls": result.failed_urls,
                   "extracted_characters": result.extracted_characters,
               }})
        update_stage(job_id, "crawl", "completed")
        return await process_document(job_id)
    finally:
        temporary.unlink(missing_ok=True)


@celery_app.task(bind=True, name="pdf_ingestion.crawl_website", max_retries=3, acks_late=True)
def crawl_website_task(self, job_id: str):
    if not claim_job(job_id):
        return {"job_id": job_id, "status": "not_claimed"}
    try:
        result = asyncio.run(run_with_heartbeat(job_id, _crawl_and_process(job_id)))
        return result
    except Exception as exc:
        logger.error("Celery website crawl failed for job %s: %s", job_id, type(exc).__name__)
        current = get("job", job_id) or {}
        outcome = finish_failed_job(
            job_id, exc, stage=current.get("stage"), failure=classify_exception(exc),
        )
        if outcome == "queued":
            settings = get_settings()
            countdown = min(settings.retry_max_delay_seconds,
                            settings.retry_base_delay_seconds * (2 ** max(0, self.request.retries)))
            raise self.retry(exc=exc, countdown=countdown)
        raise


@celery_app.task(bind=True, name="pdf_ingestion.process_document", max_retries=3, acks_late=True)
def process_document_task(self, job_id: str):
    if not claim_job(job_id):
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
        job = get("job", job_id) or {}
        task_name = ("pdf_ingestion.crawl_website" if job.get("task_type") == "website_crawl"
                     else "pdf_ingestion.process_document")
        celery_app.send_task(task_name, args=[job_id],
                             task_id=f"recovery-{task_name.rsplit('.', 1)[-1]}-{job_id}-{int(__import__('time').time())}")
    return {"recovered": len(recovered), "job_ids": recovered}
