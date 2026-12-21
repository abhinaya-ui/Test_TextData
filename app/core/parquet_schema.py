"""Versioned explicit schemas for durable Parquet datasets."""
from __future__ import annotations

import json
from typing import Any
import pyarrow as pa

SCHEMA_VERSION = 1
_STRING = pa.string()

def _schema(fields: dict[str, pa.DataType]) -> pa.Schema:
    return pa.schema([pa.field("_write_key", pa.string(), nullable=True)] +
                     [pa.field(name, dtype, nullable=True) for name, dtype in fields.items()])

COMMON = {
    "domain_id": _STRING, "document_id": _STRING, "batch_id": _STRING,
    "processing_job_id": _STRING, "processing_version": _STRING,
}
DATASET_SCHEMAS: dict[str, pa.Schema] = {
    "sentences": _schema({
        **COMMON, "record_id": _STRING, "page_id": _STRING, "source_filename": _STRING,
        "file_format": _STRING, "sentence": _STRING, "normalized_sentence": _STRING,
        "content_hash": _STRING, "language": _STRING, "script": _STRING,
        "language_detection_method": _STRING, "language_confidence": pa.float64(),
        "page_number": pa.int64(), "section_index": pa.int64(), "paragraph_index": pa.int64(),
        "sentence_index": pa.int64(), "sentence_id": pa.int64(), "word_count": pa.int64(),
        "code_switching": pa.bool_(), "sentiment": _STRING, "sentiment_score": pa.float64(),
        "tone": _STRING, "gender": _STRING, "gender_representation": _STRING,
        "pos_tagging_method": _STRING, "extraction_method": _STRING,
        "provenance": _STRING, "detected_languages": _STRING, "pos_tags": _STRING,
        "entities": _STRING, "quality_score": _STRING, "pii_redacted": pa.bool_(),
        "pii_redaction_counts": _STRING, "deduplication_status": _STRING,
        "split": _STRING, "source_lineage": _STRING,
    }),
    "duplicates": _schema({
        **COMMON, "duplicate_id": _STRING, "canonical_record_id": _STRING,
        "original_record_id": _STRING, "duplicate_type": _STRING, "record_id": _STRING,
        "page_id": _STRING, "source_filename": _STRING, "sentence": _STRING,
        "normalized_sentence": _STRING, "sentence_hash": _STRING, "language": _STRING,
        "extraction_method": _STRING, "deduplication_status": _STRING, "source_lineage": _STRING,
        "page_number": pa.int64(), "sentence_index": pa.int64(),
    }),
    "near_duplicates": _schema({
        **COMMON, "duplicate_id": _STRING, "canonical_record_id": _STRING,
        "original_record_id": _STRING, "duplicate_type": _STRING, "record_id": _STRING,
        "page_id": _STRING, "source_filename": _STRING, "sentence": _STRING,
        "normalized_sentence": _STRING, "sentence_hash": _STRING, "language": _STRING,
        "extraction_method": _STRING, "deduplication_status": _STRING, "source_lineage": _STRING,
        "page_number": pa.int64(), "sentence_index": pa.int64(),
    }),
    "document_duplicates": _schema({
        "document_id": _STRING, "canonical_document_id": _STRING, "document_hash": _STRING,
        "filename": _STRING, "domain_id": _STRING, "source_metadata": _STRING,
        "duplicate_type": _STRING, "created_at": _STRING,
    }),
    "pages": _schema({
        **COMMON, "page_id": _STRING, "source_filename": _STRING, "status": _STRING,
        "domain_metadata": _STRING, "error": _STRING,
        "language": _STRING, "extracted_text": _STRING, "raw_extracted_text": _STRING,
        "normalized_text": _STRING, "extraction_source": _STRING, "extraction_method": _STRING,
        "error_reason": _STRING, "error_category": _STRING, "extraction_confidence": pa.float64(),
        "page_number": pa.int64(), "section_index": pa.int64(), "sentence_count": pa.int64(),
        "processing_duration_ms": pa.float64(), "retry_eligible": pa.bool_(),
        "pii_redacted": pa.bool_(), "quality_score": _STRING, "quality": _STRING,
        "quality_warnings": _STRING, "tables": _STRING, "provenance": _STRING,
        "pii_redaction_counts": _STRING,
    }),
    "tables": _schema({
        "document_id": _STRING, "domain_id": _STRING, "table_id": _STRING,
        "page_number": pa.int64(), "table_index": pa.int64(), "source": _STRING,
        "rows": _STRING, "columns": _STRING, "raw_text": _STRING,
        "markdown": _STRING, "confidence": pa.float64(),
        "continuation": pa.bool_(), "continues_from_page": pa.int64(),
    }),
    "images": _schema({
        "document_id": _STRING, "domain_id": _STRING, "page_number": pa.int64(),
        "image_index": pa.int64(), "file_path": _STRING, "ocr_text": _STRING,
    }),
}

def schema_for(dataset: str, rows: list[dict[str, Any]] | None = None) -> pa.Schema:
    """Return the fixed schema; unknown datasets get a stable string schema."""
    if dataset in DATASET_SCHEMAS:
        return DATASET_SCHEMAS[dataset]
    keys = sorted({key for row in (rows or []) for key in row})
    return _schema({key: _STRING for key in keys})

def json_safe_value(value: Any) -> Any:
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    return json.dumps(value, ensure_ascii=False, default=str)

def rows_for_schema(rows: list[dict[str, Any]], schema: pa.Schema) -> list[dict[str, Any]]:
    result = []
    names = set(schema.names)
    for row in rows:
        result.append({name: json_safe_value(row.get(name)) for name in schema.names if name in names})
    return result

def validate_schema(table: pa.Table, expected: pa.Schema) -> None:
    missing = set(expected.names) - set(table.schema.names)
    if missing:
        raise ValueError(f"Parquet schema missing required columns: {sorted(missing)}")
    for field in expected:
        actual = table.schema.field(field.name).type
        if actual != field.type:
            raise TypeError(f"Parquet column {field.name!r} has {actual}, expected {field.type}")
