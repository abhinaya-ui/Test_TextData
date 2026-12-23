"""Production launcher for the FastAPI/Celery ingestion services."""
from __future__ import annotations

import os
import shutil
import subprocess
import sys
import time
import socket
from urllib.parse import urlparse
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent


def _stop_processes(processes: list[object]) -> None:
    """Stop child services without masking the original startup failure."""
    for process in reversed(processes):
        if hasattr(process, "poll") and process.poll() is None:
            process.terminate()
    for process in reversed(processes):
        if hasattr(process, "poll") and process.poll() is None:
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()


def _task_dispatch(job: dict) -> tuple[str, str]:
    if job.get("task_type") == "website_crawl":
        return "pdf_ingestion.crawl_website", "crawl-website"
    return "pdf_ingestion.process_document", "process-document"


def prepare_runtime() -> None:
    from app.core.config import get_settings
    from app.core.database import initialize_database

    settings = get_settings()
    for directory in (settings.data_dir, settings.upload_dir,
                      settings.artifact_dir, settings.parquet_dir):
        directory.mkdir(parents=True, exist_ok=True)
    initialize_database()


def start_queue_services() -> list[object]:
    """Start the local worker/recovery services and dispatch queued jobs.

    Production deployments normally run these as separate services. The
    single-command launcher still starts one bounded worker so accepted jobs
    do not remain queued when developers run ``python run.py``.
    """
    import redis

    from app.core.config import get_settings
    from app.core.state import count_jobs, get, identifiers
    from app.workers.autoscaler import resource_worker_limit
    from app.workers.celery_app import celery_app

    settings = get_settings()
    client = redis.Redis.from_url(settings.redis_url, socket_connect_timeout=1)
    redis_process = None
    try:
        client.ping()
        print(f"Redis ready at {settings.redis_url}", flush=True)
    except redis.RedisError:
        parsed = urlparse(settings.redis_url)
        if parsed.hostname not in {"127.0.0.1", "localhost"} or not shutil.which("redis-server"):
            raise RuntimeError(f"Redis is not reachable at {settings.redis_url}")
        redis_process = subprocess.Popen([
            "redis-server", "--bind", "127.0.0.1", "--port", str(parsed.port or 6379),
            "--save", "", "--appendonly", "yes", "--appendfsync", "everysec",
        ], cwd=PROJECT_ROOT)
        for _ in range(40):
            time.sleep(0.25)
            try:
                client.ping()
                print(f"Redis started at {settings.redis_url}", flush=True)
                break
            except redis.RedisError:
                if redis_process.poll() is not None:
                    raise RuntimeError("redis-server exited before becoming ready")
        else:
            raise RuntimeError(f"Redis did not become ready at {settings.redis_url}")

    queued = count_jobs({"queued", "processing"})
    minimum = max(1, int(getattr(settings, "min_worker_count", 1)))
    concurrency = max(1, min(int(settings.celery_worker_concurrency),
                             max(queued, minimum)))
    worker_limit = max(concurrency, resource_worker_limit(queued, queue="ingestion"))
    worker_name = f"pdf-ingestion-{os.getpid()}@%h"
    command = [sys.executable, "-m", "celery", "-A",
               "app.workers.celery_app:celery_app", "worker", "--loglevel=INFO",
               "--pool", "prefork", "--concurrency", str(concurrency),
               "--autoscale", f"{worker_limit},{concurrency}",
               "--prefetch-multiplier=1", "--queues",
               "ingestion,crawl,extraction,ocr,nlp,persistence,compaction,export,recovery",
               "-n", worker_name]
    print("Starting Celery worker...", flush=True)
    worker_process = subprocess.Popen(command, cwd=PROJECT_ROOT)

    # A running subprocess is not proof that Celery connected to Redis.  Wait
    # for an actual worker response before dispatching jobs or starting the
    # API, otherwise accepted jobs can remain queued indefinitely.
    deadline = time.monotonic() + 45
    worker_ready = False
    while time.monotonic() < deadline:
        if worker_process.poll() is not None:
            break
        try:
            responses = celery_app.control.inspect(
                destination=[worker_name.replace("%h", socket.gethostname())],
                timeout=1,
            ).ping() or {}
        except Exception:
            responses = {}
        if responses:
            worker_ready = True
            break
        time.sleep(0.5)
    if not worker_ready:
        return_code = worker_process.poll()
        _stop_processes([item for item in (redis_process, worker_process)
                         if item is not None])
        raise RuntimeError(
            "Celery worker did not become ready within 45 seconds "
            f"(return code: {return_code}); Redis may be reachable but no "
            "worker is consuming the configured queues"
        )
    print("Celery worker ready", flush=True)

    # Redis state is durable; dispatch any accepted jobs left behind by an API
    # or worker restart. Celery task IDs are stable for normal queued jobs.
    redispatched = 0
    for job_id in identifiers("job"):
        job = get("job", job_id) or {}
        if job.get("status") not in {"queued", "processing"}:
            continue
        if float(job.get("retry_not_before", 0) or 0) > time.time():
            continue
        task_name, task_prefix = _task_dispatch(job)
        celery_app.send_task(task_name, args=[job_id],
                             task_id=f"{task_prefix}-{job_id}",
                             queue="crawl" if task_name.endswith("crawl_website") else "ingestion")
        redispatched += 1
    print(f"Redispatched {redispatched} queued job(s)", flush=True)
    return [item for item in (redis_process, worker_process) if item is not None]


def main() -> None:
    os.chdir(PROJECT_ROOT)
    prepare_runtime()
    queue_services = start_queue_services()
    import uvicorn
    try:
        uvicorn.run("app.main:app", host="0.0.0.0", port=8000, reload=False)
    finally:
        _stop_processes(queue_services)


if __name__ == "__main__":
    main()
