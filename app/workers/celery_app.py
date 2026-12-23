from celery import Celery
from kombu import Queue

from app.core.config import get_settings
from app.core.domains import refresh_domains


settings = get_settings()
# Ensure worker processes see custom domains persisted by the API before any
# task is accepted. get_domain_config also refreshes lazily for long-lived
# workers when the registry changes after startup.
refresh_domains()
celery_app = Celery(
    "pdf_ingestion",
    broker=settings.redis_url,
    backend=settings.celery_result_backend,
    include=["app.workers.tasks"],
)
celery_app.conf.update(
    task_acks_late=True,
    task_reject_on_worker_lost=True,
    worker_prefetch_multiplier=1,
    worker_concurrency=settings.celery_worker_concurrency,
    worker_max_tasks_per_child=settings.worker_max_tasks_per_child,
    worker_max_memory_per_child=settings.worker_max_memory_per_child_mb * 1024,
    worker_soft_shutdown_timeout=settings.worker_shutdown_timeout_seconds,
    task_track_started=True,
    task_default_queue="ingestion",
    task_queues=(
        Queue("ingestion"), Queue("crawl"), Queue("extraction"), Queue("ocr"),
        Queue("nlp"), Queue("persistence"), Queue("compaction"), Queue("export"),
        Queue("recovery"),
    ),
    task_routes={
        "pdf_ingestion.process_document": {"queue": "ingestion"},
        "pdf_ingestion.crawl_website": {"queue": "crawl"},
        "pdf_ingestion.extract_document": {"queue": "extraction"},
        "pdf_ingestion.ocr_document": {"queue": "ocr"},
        "pdf_ingestion.enrich_document": {"queue": "nlp"},
        "pdf_ingestion.persist_document": {"queue": "persistence"},
        "pdf_ingestion.compact_dataset": {"queue": "compaction"},
        "pdf_ingestion.export_batch": {"queue": "export"},
        "pdf_ingestion.export_domain": {"queue": "export"},
        "pdf_ingestion.recover_stale_jobs": {"queue": "recovery"},
    },
    task_annotations={
        "pdf_ingestion.process_document": {"soft_time_limit": settings.worker_soft_time_limit_seconds,
                                            "time_limit": settings.worker_hard_time_limit_seconds},
        # Website crawls are intentionally unbounded. Their progress is
        # controlled by max_pages/max_depth and worker heartbeat recovery;
        # Celery must not SIGKILL a valid long-running crawl.
        "pdf_ingestion.crawl_website": {},
        "pdf_ingestion.export_batch": {"soft_time_limit": settings.worker_soft_time_limit_seconds,
                                        "time_limit": settings.worker_hard_time_limit_seconds},
        "pdf_ingestion.export_domain": {"soft_time_limit": settings.worker_soft_time_limit_seconds,
                                         "time_limit": settings.worker_hard_time_limit_seconds},
    },
    broker_transport_options={"visibility_timeout": max(3600, settings.worker_stale_seconds * 4)},
    result_expires=86400,
    worker_send_task_events=True,
    beat_schedule={
        "recover-stale-ingestion-jobs": {
            "task": "pdf_ingestion.recover_stale_jobs",
            "schedule": max(30, settings.worker_stale_seconds // 2),
        },
    },
)
