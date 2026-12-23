"""Export canonical Parquet sentence records without a SQL database."""

from __future__ import annotations

import os
import uuid
import csv
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from app.core.config import get_settings
from app.core.domains import require_supported_domain
from app.core.parquet_store import store
from app.core.state import now, put
from app.core.parquet_schema import SCHEMA_VERSION


EXPORT_COLUMNS = ["record_id", "domain_id", "document_id", "sentence", "normalized_sentence",
                  "sentence_hash", "source_filename", "file_format", "page_id", "page_number",
                  "section_index", "processing_job_id", "extraction_method", "language", "script",
                  "language_confidence", "provenance", "quality_score", "processing_version",
                  "pii_redacted", "pii_redaction_counts", "deduplication_status", "split"]
EXPORT_SCHEMA = pa.schema([
    pa.field("record_id", pa.string()), pa.field("domain_id", pa.string()), pa.field("document_id", pa.string()),
    pa.field("sentence", pa.string()), pa.field("normalized_sentence", pa.string()), pa.field("sentence_hash", pa.string()),
    pa.field("source_filename", pa.string()), pa.field("file_format", pa.string()), pa.field("page_id", pa.string()),
    pa.field("page_number", pa.int64()), pa.field("section_index", pa.int64()), pa.field("processing_job_id", pa.string()),
    pa.field("extraction_method", pa.string()), pa.field("language", pa.string()), pa.field("script", pa.string()),
    pa.field("language_confidence", pa.float64()), pa.field("provenance", pa.string()), pa.field("quality_score", pa.string()),
    pa.field("processing_version", pa.string()), pa.field("pii_redacted", pa.bool_()), pa.field("pii_redaction_counts", pa.string()),
    pa.field("deduplication_status", pa.string()), pa.field("split", pa.string()),
])


def export_batch(batch_id: str) -> dict:
    from app.core.state import get
    batch = get("batch", batch_id) or {}
    if not batch:
        raise ValueError(f"Batch not found: {batch_id}")
    return _export("batch", batch_id, batch["domain_id"], batch_id)


def export_domain(domain_id: str) -> dict:
    require_supported_domain(domain_id)
    return _export("domain", domain_id, domain_id, None)


def _export(scope_type: str, scope_id: str, domain_id: str, batch_id: str | None) -> dict:
    export_id = uuid.uuid4().hex[:12]
    record = {"export_id": export_id, "scope_type": scope_type, "scope_id": scope_id,
              "domain_id": domain_id, "batch_id": batch_id, "status": "processing",
              "created_at": now()}
    put("export", export_id, record)
    # Exports are derived artifacts, never active dataset parts. Keep them in
    # a separate namespace so a retry cannot become a source partition.
    target_dir = get_settings().parquet_dir / "exports" / domain_id
    target_dir.mkdir(parents=True, exist_ok=True)
    temporary = target_dir / f".{export_id}.tmp.parquet"
    target = target_dir / f"{scope_type}-{scope_id}-{export_id}.parquet"
    try:
        rows = store.iter_rows("sentences", domain_id=domain_id)
        def records():
            for row in rows:
                if batch_id and row.get("batch_id") != batch_id:
                    continue
                if not _export_eligible(row):
                    continue
                yield {"record_id": row.get("record_id"), "domain_id": row.get("domain_id"),
                   "document_id": row.get("document_id"), "sentence": row.get("sentence"),
                   "normalized_sentence": row.get("normalized_sentence"),
                   "sentence_hash": row.get("content_hash"),
                   "source_filename": row.get("source_filename"),
                   "file_format": row.get("file_format"),
                   "page_id": row.get("page_id"),
                   "page_number": row.get("page_number"),
                   "section_index": row.get("section_index"),
                   "processing_job_id": row.get("processing_job_id"),
                   "extraction_method": row.get("extraction_method"), "language": row.get("language"),
                   "script": row.get("script"), "language_confidence": row.get("language_confidence"),
                   "provenance": json.dumps(row.get("provenance", {}), ensure_ascii=False),
                   "quality_score": json.dumps(row.get("quality_score"), ensure_ascii=False),
                   "processing_version": row.get("processing_version"),
                   "pii_redacted": row.get("pii_redacted", False),
                   "pii_redaction_counts": json.dumps(row.get("pii_redaction_counts", {}), ensure_ascii=False),
                   "deduplication_status": row.get("deduplication_status"),
                   "split": row.get("split")}
        row_count = 0
        writer = pq.ParquetWriter(temporary, EXPORT_SCHEMA, compression="zstd")
        try:
            batch = []
            for row in records():
                batch.append(row); row_count += 1
                if len(batch) >= int(getattr(get_settings(), "parquet_write_batch_rows", 5000)):
                    writer.write_table(pa.Table.from_pylist(batch, schema=EXPORT_SCHEMA)); batch.clear()
            if batch:
                writer.write_table(pa.Table.from_pylist(batch, schema=EXPORT_SCHEMA))
        finally:
            writer.close()
        # Read-back validation happens before the atomic replacement.
        if pq.read_metadata(temporary).num_rows != row_count:
            raise RuntimeError("Parquet read-back row count mismatch")
        os.replace(temporary, target)
        record.update(status="completed", file_path=str(target), row_count=row_count,
                      schema_version=SCHEMA_VERSION, completed_at=now())
        put("export", export_id, record)
        return record
    except Exception as exc:
        temporary.unlink(missing_ok=True)
        record.update(status="failed", error=str(exc)[:10000])
        put("export", export_id, record)
        raise

def export_stream(*, domain_id: str, target: str | Path, fmt: str = "jsonl",
                  batch_id: str | None = None, split: str | None = None,
                  dataset: str = "sentences", language: str | None = None) -> dict:
    """Stream sentence records to JSONL or CSV without accumulating the corpus."""
    if fmt not in {"jsonl", "csv"}:
        raise ValueError("stream format must be jsonl or csv")
    path = Path(target); path.parent.mkdir(parents=True, exist_ok=True)
    count = 0
    iterator = store.iter_rows(dataset, domain_id=require_supported_domain(domain_id), language=language)
    with path.open("w", encoding="utf-8", newline="") as output:
        writer = None
        for row in iterator:
            if batch_id and row.get("batch_id") != batch_id: continue
            if split and row.get("split") != split: continue
            if not _export_eligible(row): continue
            record = dict(row) if dataset != "sentences" else {key: row.get(key) for key in EXPORT_COLUMNS}
            for key in ("provenance", "quality_score", "pii_redaction_counts"):
                if isinstance(record.get(key), (dict, list)): record[key] = json.dumps(record[key], ensure_ascii=False)
            if fmt == "jsonl": output.write(json.dumps(record, ensure_ascii=False, default=str) + "\n")
            else:
                if writer is None:
                    fields = list(record) if dataset != "sentences" else EXPORT_COLUMNS
                    writer = csv.DictWriter(output, fieldnames=fields, extrasaction="ignore"); writer.writeheader()
                writer.writerow(record)
            count += 1
    manifest = {"format": fmt, "dataset": dataset, "domain_id": domain_id, "batch_id": batch_id,
                "split": split, "language": language, "row_count": count,
                "processing_version": get_settings().processing_version}
    path.with_suffix(path.suffix + ".manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    return {**manifest, "file_path": str(path)}

def _export_eligible(row: dict) -> bool:
    settings = get_settings()
    if not getattr(settings, "quarantine_unknown_license", False):
        return True
    provenance = row.get("provenance") or {}
    if isinstance(provenance, str):
        try: provenance = json.loads(provenance)
        except json.JSONDecodeError: return False
    return provenance.get("license_eligible") is True
