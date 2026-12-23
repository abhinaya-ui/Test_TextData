"""Low-overhead process metrics for ingestion benchmarks and operations."""

from __future__ import annotations

from collections import defaultdict, deque
from contextlib import contextmanager
import os
import threading
import time


class MetricsRegistry:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._counters: defaultdict[str, int] = defaultdict(int)
        self._timings: dict[str, dict] = {}
        self._gauges: dict[str, float] = {}

    def increment(self, name: str, amount: int = 1, **labels) -> None:
        with self._lock:
            self._counters[_key(name, labels)] += amount

    def observe(self, name: str, seconds: float, *, success: bool = True, **labels) -> None:
        key = _key(name, labels)
        with self._lock:
            item = self._timings.setdefault(key, {
                "count": 0, "successes": 0, "failures": 0, "sum_seconds": 0.0,
                "max_seconds": 0.0, "samples": deque(maxlen=256),
            })
            item["count"] += 1
            item["successes" if success else "failures"] += 1
            item["sum_seconds"] += seconds
            item["max_seconds"] = max(item["max_seconds"], seconds)
            item["samples"].append(seconds)

    def set_gauge(self, name: str, value: float, **labels) -> None:
        with self._lock:
            self._gauges[_key(name, labels)] = value

    @contextmanager
    def timed(self, name: str, **labels):
        started = time.perf_counter()
        try:
            yield
        except Exception:
            self.observe(name, time.perf_counter() - started, success=False, **labels)
            raise
        else:
            self.observe(name, time.perf_counter() - started, success=True, **labels)

    def snapshot(self) -> dict:
        with self._lock:
            timings = {}
            for key, item in self._timings.items():
                samples = sorted(item["samples"])
                p95 = samples[min(len(samples) - 1, int(len(samples) * 0.95))] if samples else 0.0
                timings[key] = {
                    field: value for field, value in item.items() if field != "samples"
                } | {"p95_seconds": p95, "avg_seconds": item["sum_seconds"] / item["count"]}
            return {"counters": dict(self._counters), "timings": timings,
                    "gauges": dict(self._gauges)}

    def system_snapshot(self) -> dict:
        result = {"pid": os.getpid(), "cpu_count": os.cpu_count() or 1}
        try:
            import resource
            result["max_rss_kb"] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        except Exception:
            pass
        try:
            import psutil
            process = psutil.Process()
            result.update({"cpu_percent": process.cpu_percent(interval=None),
                           "rss_bytes": process.memory_info().rss})
        except Exception:
            pass
        return result


def _key(name: str, labels: dict) -> str:
    # IDs belong in structured logs/traces, not metric label sets. This keeps
    # the in-process registry bounded when a corpus contains millions of jobs.
    high_cardinality = {"job_id", "document_id", "batch_id", "record_id", "url", "request_id", "correlation_id"}
    suffix = ",".join(f"{key}={labels[key]}" for key in sorted(labels)
                     if labels[key] is not None and key not in high_cardinality)
    return f"{name}|{suffix}" if suffix else name


metrics = MetricsRegistry()
