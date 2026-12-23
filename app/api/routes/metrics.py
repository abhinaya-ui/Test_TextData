from fastapi import APIRouter

from app.core.metrics import metrics
from app.core.state import count_jobs, queue_stats
from app.core.parquet_store import store

router = APIRouter(tags=["metrics"])


@router.get("/metrics")
def read_metrics():
    snapshot = metrics.snapshot()
    try:
        queue = queue_stats()
        snapshot["gauges"]["queue_size"] = queue["backlog"]
        snapshot["gauges"]["queue_oldest_age_seconds"] = queue["oldest_age_seconds"]
    except Exception:
        snapshot["gauges"]["queue_size"] = None
    snapshot["system"] = metrics.system_snapshot()
    return snapshot

@router.get("/statistics")
def read_statistics():
    """Stable aggregate view for operational dashboards."""
    snapshot = read_metrics()
    counters = snapshot.get("counters", {})
    def total(prefix: str) -> int:
        return sum(value for key, value in counters.items() if key == prefix or key.startswith(prefix + "|"))
    return {
        "documents": {"total": total("documents_started"), "completed": total("documents_completed"),
                      "partially_completed": total("partially_completed_documents"), "failed": total("documents_failed")},
        "pages": {"total": total("pages_processed"), "successful": total("successful_pages"), "failed": total("failed_pages")},
        "duplicates": {"documents": total("duplicate_documents"), "sentences": total("duplicate_sentences")},
        "ocr_pages": total("ocr_pages"), "unknown_language": total("unknown_language"),
        "extraction_failures": total("extraction_failures"),
        "garbled_text_rejections": total("garbled_text_rejections"),
        "language_distribution": {key.split("language=", 1)[1].split(",", 1)[0]: value for key, value in counters.items() if key.startswith("language_detected|") and "language=" in key},
        "script_distribution": {key.split("script=", 1)[1].split(",", 1)[0]: value for key, value in counters.items() if key.startswith("script_detected|") and "script=" in key},
        "timings": snapshot.get("timings", {}), "gauges": snapshot.get("gauges", {}),
        "committed_sentence_counts_by_language": store.committed_counts("sentences"),
    }
