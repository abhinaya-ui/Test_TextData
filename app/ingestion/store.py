"""Upload persistence for the Redis + Parquet storage mode."""

from __future__ import annotations

import shutil
import re
from pathlib import Path
from types import SimpleNamespace

from app.core.config import get_settings
from app.core.domains import DEFAULT_DOMAIN_ID, domain_metadata, get_domain_config, require_supported_domain
from app.core.state import documents_with_hash, get, job_for_document, now, put
from app.ingestion.document import inspect_pdf
from app.ingestion.format_detection import detect_format
from app.ingestion.validation import validate_file
from app.utils import new_id, sha256_file
from app.ingestion.provenance import build_provenance, validate_license
from app.core.metrics import metrics

# Compatibility seam retained for callers/tests that replace the durable
# store during an isolated upload test.  New code uses the core store module
# directly, but this public attribute was part of the original module API.
from app.core.parquet_store import store
from app.core.object_storage import put_source, source_exists


class IngestionStore:
    """Write immutable document metadata and mutable state without SQL."""

    def __init__(self, _session=None):
        self.was_duplicate = False

    def accept_document(
        self,
        filename: str,
        source_path: Path,
        *,
        domain_id=DEFAULT_DOMAIN_ID,
        batch_id=None,
        declared_mime_type: str | None = None,
        document_id: str | None = None,
        source_metadata: dict | None = None,
    ):
        settings = get_settings()
        domain_id = require_supported_domain(domain_id)
        domain_config = get_domain_config(domain_id)
        settings.upload_dir.mkdir(parents=True, exist_ok=True)
        max_upload_bytes = getattr(settings, "max_upload_bytes", 0)
        mime_type = validate_file(
            source_path, filename, max_upload_bytes, declared_mime_type=declared_mime_type,
        )
        source_type = detect_format(filename, mime_type, path=source_path)
        source_metadata = dict(source_metadata or {})
        license_decision = validate_license(
            source_metadata.get("license"),
            allowlist=getattr(settings, "license_allowlist_values", set()),
            restricted=getattr(settings, "restricted_license_values", set()),
        )
        source_metadata.setdefault("license_verification_status", license_decision.status)
        source_metadata.setdefault("license_eligible", license_decision.eligible)
        if source_type == "pdf":
            # Inspect before moving so corrupt PDFs never enter durable storage.
            total_pages = inspect_pdf(str(source_path))
        else:
            total_pages = 0
        digest = sha256_file(source_path)
        duplicate = None
        for candidate in documents_with_hash(digest):
            # A file may legitimately be ingested into multiple domains. Do
            # not return a document/job from another domain, or the response
            # will silently report the wrong domain_id requested by the user.
            if candidate.get("domain_id", DEFAULT_DOMAIN_ID) != domain_id:
                continue
            # Redis metadata can outlive a manually deleted upload file. Do
            # not reject a new upload as a duplicate when the original source
            # file is no longer present.
            if source_exists(candidate.get("file_path", "")):
                duplicate = candidate
                break
        if duplicate:
            self.was_duplicate = True
            metrics.increment("duplicate_documents", domain_id=domain_id)
            from app.core.parquet_store import store as parquet_store
            occurrence_id = new_id()
            duplicate_dir = settings.upload_dir / "duplicate_occurrences"
            duplicate_dir.mkdir(parents=True, exist_ok=True)
            retained_source = (duplicate_dir / f"{occurrence_id}{Path(filename).suffix.lower() or '.bin'}").resolve()
            _move_without_overwrite(source_path, retained_source)
            retained_uri = put_source(retained_source, document_id=occurrence_id, filename=filename)
            parquet_store.append("document_duplicates", [{
                "document_id": occurrence_id, "batch_id": batch_id,
                "canonical_document_id": duplicate["document_id"], "source_file_path": retained_uri,
                "document_hash": digest, "filename": filename, "domain_id": domain_id,
                "language": (source_metadata.get("language") if source_metadata else None),
                "source_metadata": source_metadata, "duplicate_type": "exact",
                "created_at": now(), "processing_version": get_settings().processing_version,
            }], name=f"document-duplicate-{digest}")
            job = job_for_document(duplicate["document_id"])
            return SimpleNamespace(**duplicate), SimpleNamespace(**job) if job else None

        if document_id is not None:
            document_id = document_id.strip()
            if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", document_id):
                raise ValueError(
                    "document_id must be 1-128 characters and contain only letters, "
                    "numbers, '.', '_' or '-'."
                )
            if get("document", document_id):
                raise ValueError(f"Document ID '{document_id}' already exists")
        else:
            document_id = new_id()
        job_id = new_id()
        suffix = Path(filename).suffix.lower() or ".bin"
        # Store an absolute path: API and Celery workers may have different
        # current working directories.
        destination = (settings.upload_dir / f"{document_id}{suffix}").resolve()
        _move_without_overwrite(source_path, destination)
        if not destination.is_file():
            raise RuntimeError("Accepted upload was not durably stored")
        retained_uri = put_source(destination, document_id=document_id, filename=filename)
        quarantined = bool(getattr(settings, "quarantine_unknown_license", False) and not license_decision.eligible)
        initial_status = "quarantined" if quarantined else "queued"
        document = {
            "document_id": document_id, "batch_id": batch_id, "domain_id": domain_id,
            "filename": filename, "original_filename": filename,
            "sha256": digest, "file_path": retained_uri,
            "source_type": source_type, "mime_type": mime_type,
            "file_size": destination.stat().st_size, "total_pages": total_pages,
            "completed_pages": 0, "failed_pages": 0, "status": initial_status,
            "domain_metadata": domain_metadata(domain_id),
            "metadata": {"file_extension": suffix, "detected_format": source_type,
                         "detected_mime_type": mime_type, **source_metadata},
            "created_at": now(),
        }
        document["provenance"] = build_provenance(
            filename=filename, document_id=document_id, sha256=digest,
            domain_id=domain_id, source_metadata=source_metadata,
        )
        job = {
            "job_id": job_id, "document_id": document_id, "batch_id": batch_id,
            "domain_id": domain_id,
            "domain_metadata": domain_config.metadata(),
            "status": initial_status, "stage": "quarantined" if quarantined else "queued", "attempts": 0,
            "created_at": now(), "error": None,
        }
        put("document", document_id, document)
        put("job", job_id, job)
        return SimpleNamespace(**document), SimpleNamespace(**job)

    accept_pdf = accept_document

    def accept_website_crawl(
        self,
        seed_url: str,
        *,
        domain_id=DEFAULT_DOMAIN_ID,
        document_id: str | None = None,
        crawl_options: dict | None = None,
    ):
        """Create durable Redis state for a crawl handled by Celery."""
        domain_id = require_supported_domain(domain_id)
        domain_config = get_domain_config(domain_id)
        if document_id is not None:
            document_id = document_id.strip()
            if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", document_id):
                raise ValueError(
                    "document_id must be 1-128 characters and contain only letters, "
                    "numbers, '.', '_' or '-'."
                )
            if get("document", document_id):
                raise ValueError(f"Document ID '{document_id}' already exists")
        else:
            document_id = new_id()
        job_id = new_id()
        created_at = now()
        metadata = {
            "source_kind": "website_crawl", "source_url": seed_url,
            **(crawl_options or {}),
        }
        document = {
            "document_id": document_id, "batch_id": None, "domain_id": domain_id,
            "filename": "website-crawl.txt", "original_filename": "website-crawl.txt",
            "sha256": None, "file_path": "", "source_type": "txt", "mime_type": "text/plain",
            "file_size": 0, "total_pages": 0, "completed_pages": 0, "failed_pages": 0,
            "status": "queued", "domain_metadata": domain_metadata(domain_id),
            "metadata": metadata,
            "provenance": build_provenance(
                filename="website-crawl.txt", document_id=document_id, sha256="",
                domain_id=domain_id, source_metadata=metadata,
            ),
            "created_at": created_at,
        }
        job = {
            "job_id": job_id, "document_id": document_id, "batch_id": None,
            "domain_id": domain_id, "status": "queued", "stage": "queued",
            "stage_status": "pending", "attempts": 0, "created_at": created_at,
            "error": None, "task_type": "website_crawl",
            "crawl": {"seed_url": seed_url, **(crawl_options or {})},
        }
        put("document", document_id, document)
        put("job", job_id, job)
        return SimpleNamespace(**document), SimpleNamespace(**job)


def _move_without_overwrite(source: Path, destination: Path) -> None:
    """Copy to an exclusive destination, then remove the temporary source."""
    try:
        with destination.open("xb") as target, source.open("rb") as original:
            shutil.copyfileobj(original, target, length=1024 * 1024)
    except Exception:
        destination.unlink(missing_ok=True)
        raise
    source.unlink()
