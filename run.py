"""Single-command application launcher.

Dependencies are installed during deployment, never from the application
process. The runtime uses one Celery + Redis queue architecture.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
import threading
import time
from urllib.parse import urlparse
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parent
def prepare_runtime() -> None:
    """Create application directories and initialize all database tables."""
    from app.core.config import get_settings
    from app.core.database import initialize_database

    settings = get_settings()
    if settings.queue_backend != "celery":
        raise RuntimeError("Only QUEUE_BACKEND=celery is supported; Redis polling is deprecated")
    settings.data_dir.mkdir(parents=True, exist_ok=True)
    settings.upload_dir.mkdir(parents=True, exist_ok=True)
    settings.artifact_dir.mkdir(parents=True, exist_ok=True)
    settings.parquet_dir.mkdir(parents=True, exist_ok=True)
    initialize_database()


def report_worker_slots(expected: int) -> None:
    """Print how many documents the running worker can process at once."""
    from app.workers.celery_app import celery_app

    deadline = time.time() + 45
    while time.time() < deadline:
        try:
            stats = celery_app.control.inspect(timeout=1.5).stats() or {}
        except Exception:
            stats = {}

        if stats:
            for name, info in stats.items():
                slots = info.get("pool", {}).get("max-concurrency")
                print(
                    f"Celery worker {name} ready: {slots} document "
                    f"slot(s) (expected {expected}).",
                    flush=True,
                )
                if isinstance(slots, int) and slots < expected:
                    print(
                        "warning: fewer slots than CELERY_WORKER_CONCURRENCY; "
                        "documents will queue behind each other.",
                        flush=True,
                    )
            if len(stats) > 1:
                print(
                    f"warning: {len(stats)} Celery workers are consuming "
                    "the same queue.",
                    flush=True,
                )
            return

        time.sleep(1)

    print("warning: the Celery worker did not respond within 45s.", flush=True)


def start_queue_services():
    """Start Redis and a minimum-size worker; autoscale it as the queue grows."""
    from app.core.config import get_settings
    from app.workers.celery_app import celery_app
    import redis

    settings = get_settings()
    redis_processes = []
    celery_processes = []
    client = redis.Redis.from_url(settings.redis_url, socket_connect_timeout=1)
    try:
        client.ping()
    except redis.RedisError:
        parsed = urlparse(settings.redis_url)
        if parsed.hostname not in {"127.0.0.1", "localhost"} or not shutil.which("redis-server"):
            raise RuntimeError(
                f"Redis is not reachable at {settings.redis_url}. "
                "Start Redis or set REDIS_URL to a reachable Redis server."
            )
        port = str(parsed.port or 6379)
        redis_process = subprocess.Popen(
            ["redis-server", "--bind", "127.0.0.1", "--port", port,
             "--save", "", "--appendonly", "yes", "--appendfsync", "everysec"],
            cwd=PROJECT_ROOT,
        )
        redis_processes.append(redis_process)
        for _ in range(20):
            time.sleep(0.25)
            try:
                client.ping()
                break
            except redis.RedisError:
                if redis_process.poll() is not None:
                    raise RuntimeError("redis-server exited before becoming ready.")
        else:
            raise RuntimeError(f"Redis did not become ready at {settings.redis_url}.")

    from app.core.state import count_jobs
    queued_files = count_jobs({"queued", "processing"})
    # Start enough slots for the files already accepted. Celery will shrink
    # idle pools and grow them again as the queue receives more files.
    worker_count = (max(1, min(settings.celery_worker_concurrency, queued_files))
                    if queued_files else max(1, settings.min_worker_count))
    # Celery's native autoscaler runs inside the worker process, so scaling
    # still works when the worker is started independently of this launcher.
    # Celery's native autoscaler is the only supported worker scaling mechanism.
    from app.workers.autoscaler import resource_worker_limit
    worker_limit = resource_worker_limit(queued_files)
    celery_command = [
        sys.executable, "-m", "celery", "-A", "app.workers.celery_app:celery_app",
        "worker", "--loglevel=INFO",
        "--pool", "prefork",
        "--concurrency", str(worker_count),
        "--autoscale", f"{worker_limit},{worker_count}",
        "--prefetch-multiplier=1",
        "-n", "pdf-ingestion@%h",
    ]
    celery_processes.append(subprocess.Popen(celery_command, cwd=PROJECT_ROOT))

    # Recover jobs that were persisted before a worker or API restart. Redis
    # state is the source of truth for queued jobs.
    from app.core.state import get, identifiers
    for job_id in identifiers("job"):
        job = get("job", job_id) or {}
        if job.get("status") in {"queued", "processing"} and float(job.get("retry_not_before", 0) or 0) <= time.time():
            celery_app.send_task(
                "pdf_ingestion.process_document",
                args=[job_id],
                task_id=f"process-document-{job_id}",
            )

    threading.Thread(
        target=report_worker_slots,
        args=(worker_count,),
        daemon=True,
    ).start()

    recovery_stop = threading.Event()
    def recover_loop():
        from app.workers.job_control import recover_stale_jobs
        while not recovery_stop.wait(settings.worker_stale_seconds / 2):
            try:
                for job_id in recover_stale_jobs():
                    celery_app.send_task("pdf_ingestion.process_document", args=[job_id],
                                         task_id=f"recovery-process-document-{job_id}-{int(time.time())}")
            except Exception:
                # Recovery is retried on the next cycle; do not terminate the API.
                print("warning: stale-job recovery cycle failed", flush=True)
    recovery_thread = threading.Thread(target=recover_loop, name="stale-job-recovery", daemon=True)
    recovery_thread.start()
    return redis_processes + celery_processes + [recovery_stop, recovery_thread]


def main() -> None:
    os.chdir(PROJECT_ROOT)
    prepare_runtime()
    queue_processes = start_queue_services()

    import uvicorn

    print("PDF Ingestion API: http://127.0.0.1:8000", flush=True)
    print("Swagger UI: http://127.0.0.1:8000/docs", flush=True)
    try:
        uvicorn.run("app.main:app", host="0.0.0.0", port=8000, reload=False)
    finally:
        # Stop recovery before terminating Redis/Celery dependencies.
        for service in queue_processes:
            if isinstance(service, threading.Event):
                service.set()
        for process in reversed(queue_processes):
            if hasattr(process, "poll") and process.poll() is None:
                process.terminate()
        for process in reversed(queue_processes):
            if hasattr(process, "poll") and process.poll() is None:
                process.wait(timeout=10)
        for service in queue_processes:
            if isinstance(service, threading.Thread):
                service.join(timeout=5)


if __name__ == "__main__":
    main()
