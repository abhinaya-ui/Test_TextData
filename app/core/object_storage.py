"""Shared source-artifact storage for local development and S3 deployments."""
from __future__ import annotations

import os
import tempfile
from pathlib import Path
from urllib.parse import urlparse

from app.core.config import get_settings


def is_remote_uri(value: str | Path) -> bool:
    return str(value).startswith("s3://")


def put_source(local_path: Path, *, document_id: str, filename: str) -> str:
    settings = get_settings()
    if getattr(settings, "source_storage_backend", "local").lower() != "s3":
        return str(local_path.resolve())
    if not settings.source_s3_bucket:
        raise RuntimeError("source_storage_backend=s3 requires source_s3_bucket")
    try:
        import boto3
    except ImportError as exc:  # pragma: no cover
        raise RuntimeError("Install boto3 for S3 source storage") from exc
    suffix = Path(filename).suffix.lower() or ".bin"
    key = f"{settings.source_s3_prefix.strip('/')}/{document_id}{suffix}"
    client_kwargs = {"region_name": settings.source_s3_region} if settings.source_s3_region else {}
    boto3.client("s3", **client_kwargs).upload_file(str(local_path), settings.source_s3_bucket, key)
    return f"s3://{settings.source_s3_bucket}/{key}"


def materialize_source(value: str | Path) -> Path:
    """Return a local path for processing; remote sources are downloaded to a temp file."""
    if not is_remote_uri(value):
        return Path(value)
    parsed = urlparse(str(value))
    if parsed.scheme != "s3" or not parsed.netloc or not parsed.path.strip("/"):
        raise ValueError("Invalid source object URI")
    try:
        import boto3
    except ImportError as exc:  # pragma: no cover
        raise RuntimeError("Install boto3 for S3 source storage") from exc
    suffix = Path(parsed.path).suffix or ".bin"
    fd, path = tempfile.mkstemp(prefix="pdf-ingestion-source-", suffix=suffix)
    os.close(fd)
    try:
        client = boto3.client("s3")
        client.download_file(parsed.netloc, parsed.path.lstrip("/"), path)
    except Exception:
        Path(path).unlink(missing_ok=True)
        raise
    return Path(path)


def source_exists(value: str | Path) -> bool:
    if not is_remote_uri(value):
        return Path(value).is_file()
    parsed = urlparse(str(value))
    if parsed.scheme != "s3" or not parsed.netloc or not parsed.path.strip("/"):
        return False
    try:
        import boto3
        boto3.client("s3").head_object(Bucket=parsed.netloc, Key=parsed.path.lstrip("/"))
        return True
    except Exception:
        return False
