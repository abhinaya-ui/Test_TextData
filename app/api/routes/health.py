from fastapi import APIRouter, HTTPException
from pathlib import Path
import redis

from app.core.config import get_settings

router = APIRouter(tags=["health"])


@router.get("/health")
def health():
    return {"status": "alive"}


@router.get("/health/ready")
def readiness():
    checks = {}
    try:
        settings = get_settings()
        redis.Redis.from_url(settings.redis_url, socket_connect_timeout=1, socket_timeout=1).ping()
        checks["redis"] = "ok"
        if not Path(settings.parquet_dir).is_dir():
            raise RuntimeError("parquet directory is unavailable")
        checks["parquet"] = "ok"
        if settings.source_storage_backend.lower() == "s3" and not settings.source_s3_bucket:
            raise RuntimeError("S3 source bucket is not configured")
        checks["source_storage"] = "ok"
        return {"status": "ready", "checks": checks}
    except Exception as exc:
        checks.setdefault("error", type(exc).__name__)
        raise HTTPException(status_code=503, detail={"status": "not_ready", "checks": checks}) from exc
