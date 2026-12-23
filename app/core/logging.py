import logging
import json
from datetime import datetime, timezone
from app.core.config import get_settings


class StructuredFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "level": record.levelname, "logger": record.name,
            "message": record.getMessage(),
        }
        for key in ("job_id", "document_id", "stage", "error_code", "error_kind",
                    "domain_id", "language", "duration_ms", "correlation_id", "request_id"):
            if hasattr(record, key):
                payload[key] = getattr(record, key)
        if record.exc_info:
            payload["exception"] = record.exc_info[0].__name__
        return json.dumps(payload, ensure_ascii=False, default=str)


def configure_logging() -> None:
    settings = get_settings()
    logging.basicConfig(level=settings.log_level.upper(),
                        format="%(asctime)s %(levelname)s %(name)s %(message)s",
                        force=True)
    if settings.structured_logging:
        for handler in logging.getLogger().handlers:
            handler.setFormatter(StructuredFormatter())
