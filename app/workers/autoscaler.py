"""Bounded resource-aware worker sizing and queue scaling decisions."""
from __future__ import annotations

import os
from dataclasses import dataclass

from app.core.config import get_settings


@dataclass(frozen=True)
class QueueScaleDecision:
    queue: str
    desired_workers: int
    resource_limit: int
    backlog: int
    oldest_task_age_seconds: float
    reasons: tuple[str, ...]


QUEUE_PROFILES = {
    "crawl": {"memory_mb": 256, "cpu_weight": 0.5, "storage_mb_s": 5.0},
    "ingestion": {"memory_mb": 0, "cpu_weight": 1.0, "storage_mb_s": 20.0},
    "extraction": {"memory_mb": 0, "cpu_weight": 1.0, "storage_mb_s": 20.0},
    "ocr": {"memory_mb": 0, "cpu_weight": 1.0, "storage_mb_s": 10.0},
    "nlp": {"memory_mb": 0, "cpu_weight": 1.0, "storage_mb_s": 10.0},
    "persistence": {"memory_mb": 256, "cpu_weight": 0.5, "storage_mb_s": 50.0},
    "compaction": {"memory_mb": 768, "cpu_weight": 1.0, "storage_mb_s": 50.0},
    "export": {"memory_mb": 512, "cpu_weight": 0.75, "storage_mb_s": 50.0},
    "recovery": {"memory_mb": 128, "cpu_weight": 0.25, "storage_mb_s": 1.0},
}


def _available_memory_mb() -> int:
    try:
        import psutil
        return max(0, int(psutil.virtual_memory().available / (1024 * 1024)))
    except ImportError:
        return max(0, os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_AVPHYS_PAGES") // (1024 * 1024))


def safe_worker_concurrency(queue: str = "ingestion", *, vcpus: int | None = None,
                            available_ram_mb: int | None = None) -> int:
    settings = get_settings()
    profile = QUEUE_PROFILES.get(queue, QUEUE_PROFILES["ingestion"])
    cpu = max(1, int(vcpus or os.cpu_count() or 1))
    ram = max(1, int(available_ram_mb if available_ram_mb is not None else _available_memory_mb()))
    ocr_multiplier = max(1, int(getattr(settings, "ocr_max_workers", 1))) if queue in {"ingestion", "extraction", "ocr"} else 1
    task_memory = profile["memory_mb"] or int(getattr(
        settings, "measured_peak_task_memory_mb", getattr(settings, "worker_memory_mb", 1024)
    ))
    task_memory += int(getattr(settings, "worker_process_overhead_mb", 128))
    task_memory += int(getattr(settings, "ocr_task_memory_mb", 0)) * max(0, ocr_multiplier - 1)
    if queue in {"ingestion", "extraction", "nlp"}:
        task_memory += int(getattr(settings, "nlp_model_memory_mb", 0))
    memory_slots = max(1, ram // max(1, task_memory))
    cpu_slots = max(1, int(cpu * float(getattr(settings, "worker_cpu_utilization_target", 0.8)) / profile["cpu_weight"]))
    storage_slots = max(1, int(float(getattr(settings, "storage_write_mb_per_second", 50.0)) /
                            max(1.0, profile["storage_mb_s"])))
    hard = min(memory_slots, cpu_slots, storage_slots)
    if getattr(settings, "nlp_gpu_enabled", False) and queue in {"nlp", "ocr"}:
        gpu_count = max(0, int(getattr(settings, "gpu_count", 0)))
        gpu_memory = max(0, int(getattr(settings, "gpu_memory_mb", 0)))
        gpu_task_memory = max(0, int(getattr(settings, "gpu_task_memory_mb", 0)))
        if gpu_count:
            hard = min(hard, gpu_count)
        if gpu_memory and gpu_task_memory:
            hard = min(hard, max(1, gpu_memory // gpu_task_memory))
    if getattr(settings, "max_worker_count", 0) > 0:
        hard = min(hard, int(settings.max_worker_count))
    return max(1, hard)


def resource_worker_limit(file_count: int = 0, *, queue: str = "ingestion",
                          oldest_task_age_seconds: float = 0.0) -> int:
    """Return a bounded target; backlog never becomes an unbounded worker count."""
    settings = get_settings()
    ceiling = safe_worker_concurrency(queue)
    minimum = max(1, int(getattr(settings, "min_worker_count", 1)))
    if getattr(settings, "max_worker_count", 0) > 0:
        ceiling = min(ceiling, int(settings.max_worker_count))
    backlog = max(0, int(file_count))
    desired = minimum if backlog == 0 else min(ceiling, max(minimum, (backlog + 3) // 4))
    if oldest_task_age_seconds > int(getattr(settings, "worker_stale_seconds", 900)):
        desired = min(ceiling, desired + 1)
    return max(1, desired)


def scale_decision(queue: str, *, backlog: int, oldest_task_age_seconds: float = 0.0,
                   vcpus: int | None = None, available_ram_mb: int | None = None) -> QueueScaleDecision:
    limit = safe_worker_concurrency(queue, vcpus=vcpus, available_ram_mb=available_ram_mb)
    desired = min(limit, resource_worker_limit(backlog, queue=queue,
                                               oldest_task_age_seconds=oldest_task_age_seconds))
    reasons = (f"resource_limit={limit}", f"backlog={max(0, backlog)}",
               f"oldest_age_seconds={max(0.0, oldest_task_age_seconds):.1f}")
    return QueueScaleDecision(queue, desired, limit, max(0, backlog),
                              max(0.0, oldest_task_age_seconds), reasons)
