import os
import socket
import threading
import time
import uuid

from app.core.config import get_settings, resolve_storage_path
from app.core.state import client, get, now, update, ordered_identifiers, ensure_indexes, transition
from app.workers.errors import FailureInfo, classify_exception, safe_error_message

WORKER_ID = f"{socket.gethostname()}:{os.getpid()}:{uuid.uuid4().hex[:8]}"

PROCESSING_STAGES = (
    "ingestion", "extraction", "normalization", "segmentation",
    "deduplication", "persistence", "artifacts",
)
STAGE_STATUSES = {"pending", "running", "completed", "failed", "skipped", "retry_wait"}


def _lock(job_id: str) -> str:
    return f"pdf-ingestion:lock:{job_id}"

def _renew_lock(job_id: str, seconds: int) -> None:
    client().eval(
        "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('expire', KEYS[1], ARGV[2]) else return 0 end",
        1, _lock(job_id), WORKER_ID, seconds,
    )

def _release_lock(job_id: str) -> None:
    client().eval(
        "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) else return 0 end",
        1, _lock(job_id), WORKER_ID,
    )


def claim_job(job_id: str) -> bool:
    """Claim a queued job, or a processing job whose worker stopped heartbeating."""
    job = get("job", job_id)
    if not job or job.get("status") not in {"queued", "processing"}:
        return False
    settings = get_settings()
    retry_not_before = float(job.get("retry_not_before", 0) or 0)
    if retry_not_before > time.time():
        return False
    if not client().set(_lock(job_id), WORKER_ID, nx=True, ex=settings.worker_stale_seconds):
        return False
    job = get("job", job_id) or {}
    attempts = int(job.get("attempts", 0))
    document = get("document", job.get("document_id")) if job.get("document_id") else None
    if document and document.get("file_path"):
        source_path = resolve_storage_path(document["file_path"])
        if not source_path.is_file():
            finish_failed_job(
                job_id,
                "Stored source file is missing",
                failure=FailureInfo("permanent", "source_file_missing", "Stored source file is missing", False),
            )
            _release_lock(job_id)
            return False
    if job.get("status") not in {"queued", "processing"} or attempts >= settings.job_max_attempts:
        if job.get("status") == "processing":
            finish_failed_job(job_id, "Worker stopped repeatedly while processing")
        _release_lock(job_id)
        return False
    stages = dict(job.get("stages") or {})
    for stage_name in PROCESSING_STAGES:
        stages.setdefault(stage_name, {"status": "pending", "attempts": 0})
    claimed = transition("job", job_id, expected_statuses={"queued", "processing"},
                         status="processing", stage="starting", stage_status="running",
                         attempts=attempts + 1, worker_id=WORKER_ID, started_at=now(),
                         heartbeat_at=now(), error=None, error_code=None, error_kind=None,
                         last_error=job.get("error"), last_error_code=job.get("error_code"),
                         last_error_kind=job.get("error_kind"), retry_not_before=0, stages=stages)
    if not claimed:
        _release_lock(job_id)
    return claimed is not None


def heartbeat(job_id: str) -> None:
    timestamp = now()
    update("job", job_id, heartbeat_at=timestamp, worker_liveness=WORKER_ID)
    client().set(f"pdf-ingestion:workers:{WORKER_ID}", timestamp, ex=get_settings().worker_stale_seconds * 2)


def update_stage(job_id: str, stage: str, status: str, *, error: str | None = None,
                 error_code: str | None = None) -> dict | None:
    """Update a stage record without erasing previous stage history."""
    if stage not in PROCESSING_STAGES:
        raise ValueError(f"Unknown processing stage: {stage}")
    if status not in STAGE_STATUSES:
        raise ValueError(f"Unknown stage status: {status}")
    job = get("job", job_id) or {}
    stages = dict(job.get("stages") or {})
    current = dict(stages.get(stage) or {})
    current["status"] = status
    if status == "running":
        current["attempts"] = int(current.get("attempts", 0)) + 1
        current["started_at"] = now()
    elif status in {"completed", "failed", "skipped"}:
        current["completed_at"] = now()
    if error:
        current["error"] = error
    if error_code:
        current["error_code"] = error_code
    stages[stage] = current
    return update("job", job_id, stage=stage, stage_status=status, stages=stages,
                  stage_error=error if error else None)


def update_checkpoint(job_id: str, **values) -> dict | None:
    job = get("job", job_id) or {}
    checkpoint = dict(job.get("checkpoint") or {})
    checkpoint.update(values)
    return update("job", job_id, checkpoint=checkpoint)


def finish_failed_job(job_id: str, error: str | BaseException, *, stage: str | None = None,
                      failure: FailureInfo | None = None) -> str:
    job = get("job", job_id) or {}
    attempts = int(job.get("attempts", 0))
    info = failure or (classify_exception(error) if isinstance(error, BaseException)
                       else FailureInfo("unknown", "processing_error", str(error), True))
    settings = get_settings()
    retryable = info.retryable and attempts < settings.job_max_attempts
    safe_message = safe_error_message(error) if isinstance(error, BaseException) else str(error)[:2000]
    if retryable:
        delay = min(settings.retry_max_delay_seconds,
                    settings.retry_base_delay_seconds * (2 ** max(0, attempts - 1)))
        if stage in PROCESSING_STAGES:
            update_stage(job_id, stage, "retry_wait", error=safe_message, error_code=info.code)
        update("job", job_id, status="queued", stage=stage or "retry_wait",
               stage_status="retry_wait", error=safe_message, error_code=info.code,
               error_kind=info.kind, retry_not_before=time.time() + delay,
               worker_id=None)
        if job.get("document_id"):
            update("document", job["document_id"], status="queued")
        return "queued"
    if stage in PROCESSING_STAGES:
        update_stage(job_id, stage, "failed", error=safe_message, error_code=info.code)
    update("job", job_id, status="dead_letter", stage=stage or "failed", stage_status="failed",
           error=safe_message, error_code=info.code, error_kind=info.kind,
           retry_not_before=0, completed_at=now(), worker_id=None, heartbeat_at=None)
    document_id = job.get("document_id")
    if document_id:
        update("document", document_id, status="failed", error=safe_message,
               error_code=info.code, error_kind=info.kind)
    return "failed"

def recover_stale_jobs() -> list[str]:
    """Move jobs whose worker heartbeat expired back to the Celery queue."""
    settings = get_settings(); recovered = []
    ensure_indexes()
    cutoff = time.time() - settings.worker_stale_seconds
    for job_id in ordered_identifiers("job", start=0, stop=settings.processing_claim_scan_limit - 1):
        job = get("job", job_id) or {}
        if job.get("status") != "processing":
            continue
        try:
            heartbeat_time = __import__("datetime").datetime.fromisoformat(job.get("heartbeat_at", "")).timestamp()
        except (TypeError, ValueError, AttributeError):
            heartbeat_time = 0
        if heartbeat_time > cutoff or client().exists(_lock(job_id)):
            continue
        marker = f"pdf-ingestion:recovery:{job_id}"
        if not client().set(marker, WORKER_ID, nx=True, ex=settings.worker_stale_seconds):
            continue
        current = get("job", job_id) or {}
        if current.get("status") != "processing":
            client().delete(marker); continue
        attempts = int(current.get("attempts", 0))
        if attempts >= settings.job_max_attempts:
            finish_failed_job(job_id, "Worker heartbeat expired", stage=current.get("stage"),
                              failure=FailureInfo("permanent", "worker_lost_max_attempts", "Worker heartbeat expired", False))
            client().delete(marker); continue
        if client().exists(_lock(job_id)):
            client().delete(marker); continue
        # Keep the state as processing until Celery accepts the recovery task.
        # If dispatch fails, the next beat cycle will retry instead of leaving
        # an un-dispatchable queued record behind.
        update("job", job_id, stage="recovery", stage_status="retry_wait",
               error="Worker heartbeat expired; recovery dispatch pending",
               error_code="worker_stale", recovery_requested_at=now())
        recovered.append(job_id)
        client().delete(marker)
    return recovered


async def run_with_heartbeat(job_id: str, coroutine):
    """Keep the job lock alive while the job runs, then release it."""
    settings = get_settings()
    stop = threading.Event()

    def beat():
        while not stop.wait(settings.worker_heartbeat_seconds):
            try:
                heartbeat(job_id)
                _renew_lock(job_id, settings.worker_stale_seconds)
            except Exception:
                pass

    heartbeat(job_id)
    thread = threading.Thread(target=beat, daemon=True)
    thread.start()
    try:
        return await coroutine
    finally:
        stop.set()
        thread.join(timeout=2)
        _release_lock(job_id)
