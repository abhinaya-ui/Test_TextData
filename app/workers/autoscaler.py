"""Resource-aware Celery pool autoscaling for document-level tasks."""

from __future__ import annotations

import os

from app.core.config import get_settings


def resource_worker_limit(file_count: int = 0) -> int:
    """Return the Celery pool size required by the current file backlog.

    A zero ``MAX_WORKER_COUNT`` means that the number of accepted files is the
    scaling target.  An explicit positive value remains an operator-provided
    ceiling.  The old CPU/RAM calculation made every deployment with two
    available CPUs silently stop at two workers, even when ten files were
    queued.
    """
    settings = get_settings()
    cpu_limit = os.cpu_count() or 1
    try:
        import psutil
        available_mb = psutil.virtual_memory().available // (1024 * 1024)
    except ImportError:
        available_mb = max(0, os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES") // (1024 * 1024))
    memory_limit = max(1, available_mb // max(1, settings.worker_memory_mb))
    resource_limit = max(1, min(cpu_limit, memory_limit))
    backlog_limit = max(1, int(file_count or 0))
    if settings.max_worker_count > 0:
        return max(1, min(settings.max_worker_count, max(backlog_limit, settings.min_worker_count)))
    return max(resource_limit, backlog_limit, settings.min_worker_count)
