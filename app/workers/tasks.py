import asyncio
import logging
import os
import random
from collections import Counter

from app.core.state import documents_in_batch, get, update
from app.core.parquet_store import store
from app.core.config import get_settings
from app.ingestion.export import export_batch, export_domain
from app.ingestion.processing import process_document
from app.ingestion.web_sources import CrawledPage, crawl_website_async, SourceFetchError
from app.ingestion.deduplication import stable_id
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


def _retry_delay(settings, retries: int) -> float:
    base = min(settings.retry_max_delay_seconds,
               settings.retry_base_delay_seconds * (2 ** max(0, retries)))
    return min(settings.retry_max_delay_seconds, base * random.uniform(0.8, 1.2))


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
    crawl_page_batch: list[dict] = []
    crawl_batch_size = max(1, int(getattr(settings, "crawl_persistence_batch_size", 100)))
    resume_pages: dict[str, dict] = {}
    for saved in store.rows("crawl_pages", document_id=document_id):
        if saved.get("url"):
            resume_pages[saved["url"]] = saved

    async def flush_crawl_page_batch() -> None:
        async with write_lock:
            if not crawl_page_batch:
                return
            batch = list(crawl_page_batch)
            crawl_page_batch.clear()
            # URL/status is the durable event identity. It remains stable when
            # the Celery task is retried and does not depend on process-local
            # batch numbering.
            store.append_unique("crawl_pages", batch, keys=("document_id", "url_id", "status"))

    async def on_page(page: CrawledPage) -> None:
        nonlocal first_text
        crawl_page_batch.append({
            "record_id": stable_id("crawl-page", document_id, page.url, page.status),
            "url_id": page.url_id or stable_id("url", page.url),
            "document_id": document_id, "domain_id": document["domain_id"],
            "language": options.get("language"),
            "language_mode": options.get("language_mode", "auto"),
            "_partition_scope": "documents",
            "url": page.url, "depth": page.depth, "status": page.status,
            "http_status": page.http_status, "text": page.text,
            "raw_text": page.raw_text, "raw_metadata": page.raw_metadata,
            "extraction_output": page.extraction_output,
            "processing_status": page.status, "discovered_links": page.discovered_links,
            "extracted_characters": page.extracted_characters,
            "excluded_characters": page.excluded_characters,
            "discovered_urls": page.discovered_urls, "error": page.error,
        })
        if page.text:
            async with write_lock:
                with temporary.open("a", encoding="utf-8") as output:
                    if not first_text:
                        output.write("\n\n")
                    # TextParser uses this stable boundary to process large
                    # website crawls page-by-page. Without it, a crawl is
                    # reassembled as one giant section and normalization can
                    # spend minutes scanning the entire website at once.
                    output.write(f"Source: {page.url}\n")
                    output.write(page.text)
                    first_text = False
        if len(crawl_page_batch) >= crawl_batch_size:
            await flush_crawl_page_batch()

    async def on_discovered(url: str, depth: int) -> None:
        crawl_page_batch.append({
            "record_id": stable_id("crawl-page", document_id, url, "discovered"),
            "url_id": stable_id("url", url),
            "document_id": document_id, "domain_id": document["domain_id"],
            "language": options.get("language"),
            "language_mode": options.get("language_mode", "auto"),
            "_partition_scope": "documents",
            "url": url, "depth": depth, "status": "discovered",
            "http_status": None, "text": "", "extracted_characters": 0,
            "discovered_urls": 0, "error": None, "processing_status": "discovered",
        })
        if len(crawl_page_batch) >= crawl_batch_size:
            await flush_crawl_page_batch()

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
        update("document", document_id, status="processing",
               total_pages=result.crawled_pages,
               completed_pages=result.successful_pages, failed_pages=result.failed_urls)

    update_stage(job_id, "crawl", "running")
    try:
        settings = get_settings()
        result = await crawl_website_async(
            options["seed_url"], language=options.get("language"),
            max_pages=min(int(options.get("max_pages", 100)),
                          int(getattr(settings, "crawl_max_pages", 100_000))),
            max_depth=min(int(options.get("max_depth", 3)),
                          int(getattr(settings, "crawl_max_depth", 10))),
            concurrency=int(options.get("concurrency", 10)),
            timeout=float(options.get("timeout", 20.0)),
            request_delay=float(options.get("request_delay", 0.1)),
            max_retries=int(options.get("max_retries", 2)),
            allowed_subdomains=tuple(options.get("allowed_subdomains") or ()),
            language_mode=options.get("language_mode", "auto"), resume_pages=resume_pages,
            on_page=on_page, on_discovered=on_discovered, on_progress=on_progress,
        )
        await flush_crawl_page_batch()
        if result.extracted_characters == 0 or not temporary.exists():
            statuses = Counter(page.status for page in result.pages)
            errors = [page.error for page in result.pages if page.error][:3]
            detail = (
                f"Website crawl found no content matching the requested language mode; "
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
            countdown = _retry_delay(settings, self.request.retries)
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
            countdown = _retry_delay(settings, self.request.retries)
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


@celery_app.task(bind=True, name="pdf_ingestion.compact_dataset", acks_late=True)
def compact_dataset_task(self, dataset: str, domain_id: str, language: str | None = None):
    """Run bounded, non-destructive manifest compaction on its own queue."""
    settings = get_settings()
    result = store.compact(
        dataset, domain_id, language=language,
        max_parts=settings.parquet_compaction_parts,
        target_rows=settings.parquet_compaction_target_rows,
    )
    return result

@celery_app.task(name="pdf_ingestion.recover_stale_jobs")
def recover_stale_jobs_task():
    recovered = recover_stale_jobs()
    for job_id in recovered:
        job = get("job", job_id) or {}
        task_name = ("pdf_ingestion.crawl_website" if job.get("task_type") == "website_crawl"
                     else "pdf_ingestion.process_document")
        celery_app.send_task(task_name, args=[job_id],
                             queue="crawl" if task_name.endswith("crawl_website") else "recovery",
                             task_id=f"recovery-{task_name.rsplit('.', 1)[-1]}-{job_id}-{int(__import__('time').time())}")
    return {"recovered": len(recovered), "job_ids": recovered}
