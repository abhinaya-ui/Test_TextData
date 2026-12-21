"""Resource-aware Celery pool autoscaling for document-level tasks."""

from __future__ import annotations

import os

from app.core.config import get_settings


def resource_worker_limit() -> int:
    """Return the safe upper bound from CPU and currently available RAM."""
    settings = get_settings()
    cpu_limit = os.cpu_count() or 1
    try:
        import psutil
        available_mb = psutil.virtual_memory().available // (1024 * 1024)
    except ImportError:
        available_mb = max(0, os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES") // (1024 * 1024))
    memory_limit = max(1, available_mb // max(1, settings.worker_memory_mb))
    configured_limit = settings.max_worker_count or max(cpu_limit, settings.min_worker_count)
    return max(settings.min_worker_count, min(configured_limit, cpu_limit, memory_limit))
