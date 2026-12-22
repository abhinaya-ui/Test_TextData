from celery import Celery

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
    worker_max_tasks_per_child=100,
    task_track_started=True,
    task_default_queue="pdf-ingestion",
    task_routes={"pdf_ingestion.process_document": {"queue": "pdf-ingestion"}},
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
