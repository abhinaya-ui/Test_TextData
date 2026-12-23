"""Versioned schemas for the language-first durable Parquet datasets."""

from __future__ import annotations

import json
from typing import Any

import pyarrow as pa

SCHEMA_VERSION = 5
_STRING = pa.string()


def _schema(fields: dict[str, pa.DataType]) -> pa.Schema:
    return pa.schema([pa.field("_write_key", _STRING, nullable=True)] +
                     [pa.field(name, dtype, nullable=True) for name, dtype in fields.items()])


COMMON = {
    "language": _STRING, "domain_id": _STRING, "document_id": _STRING,
    "batch_id": _STRING, "processing_job_id": _STRING, "processing_version": _STRING,
}
DATASET_SCHEMAS: dict[str, pa.Schema] = {
    "sentences": _schema({
        **COMMON, "record_id": _STRING, "page_id": _STRING, "source_filename": _STRING,
        "file_format": _STRING, "sentence": _STRING, "normalized_sentence": _STRING,
        "content_hash": _STRING, "script": _STRING, "language_detection_method": _STRING,
        "language_confidence": pa.float64(), "language_model_version": _STRING,
        "language_status": _STRING, "script_confidence": pa.float64(),
        "script_method": _STRING, "script_model_version": _STRING, "script_status": _STRING,
        "page_number": pa.int64(),
        "section_index": pa.int64(), "paragraph_index": pa.int64(), "sentence_index": pa.int64(),
        "sentence_id": pa.int64(), "word_count": pa.int64(), "code_switching": pa.bool_(),
        "code_switching_confidence": pa.float64(), "code_switching_method": _STRING,
        "code_switching_model_version": _STRING, "code_switching_status": _STRING,
        "sentiment": _STRING, "sentiment_score": pa.float64(), "sentiment_confidence": pa.float64(),
        "sentiment_method": _STRING, "sentiment_model_version": _STRING, "sentiment_status": _STRING,
        "tone": _STRING, "tone_confidence": pa.float64(), "tone_method": _STRING,
        "tone_model_version": _STRING, "tone_status": _STRING,
        "gender": _STRING, "gender_representation": _STRING, "gender_confidence": pa.float64(),
        "gender_method": _STRING, "gender_model_version": _STRING, "gender_status": _STRING,
        "pos_tagging_method": _STRING, "pos_confidence": pa.float64(), "pos_model_version": _STRING,
        "pos_status": _STRING, "entity_confidence": pa.float64(), "entity_method": _STRING,
        "entity_model_version": _STRING, "entity_status": _STRING,
        "extraction_method": _STRING, "provenance": _STRING, "detected_languages": _STRING,
        "pos_tags": _STRING, "entities": _STRING, "quality_score": _STRING,
        "pii_redacted": pa.bool_(), "pii_redaction_counts": _STRING, "pii_detected": pa.bool_(),
        "pii_counts": _STRING, "pii_confidence": pa.float64(), "pii_method": _STRING,
        "pii_model_version": _STRING, "pii_status": _STRING,
        "token_count": pa.int64(), "word_count_method": _STRING, "word_count_confidence": pa.float64(),
        "word_count_status": _STRING,
        "quality_method": _STRING, "quality_model_version": _STRING, "quality_status": _STRING,
        "topic": _STRING, "topic_confidence": pa.float64(), "topic_method": _STRING,
        "topic_model_version": _STRING, "topic_status": _STRING, "toxicity": _STRING,
        "toxicity_confidence": pa.float64(), "toxicity_method": _STRING,
        "toxicity_model_version": _STRING, "toxicity_status": _STRING,
        "deduplication_status": _STRING, "split": _STRING, "source_lineage": _STRING,
        "dedup_scope": _STRING, "ownership_status": _STRING,
        "similarity_score": pa.float64(), "similarity_method": _STRING,
        "similarity_model_version": _STRING,
        "normalization_version": _STRING, "transformations_applied": _STRING,
        "removed_content_counts": _STRING, "validation_status": _STRING,
        "quality_reasons": _STRING,
        "processing_eligibility": _STRING,
    }),
    "pages": _schema({
        **COMMON, "record_id": _STRING, "page_id": _STRING, "page_number": pa.int64(),
        "section_index": pa.int64(), "status": _STRING, "text_source": _STRING,
        "raw_text": _STRING, "normalized_text": _STRING, "extracted_text": _STRING,
        "extraction_method": _STRING, "ocr_confidence": pa.float64(), "quality_score": _STRING,
        "error": _STRING, "excluded_sentence_count": pa.int64(),
        "provenance": _STRING, "source_lineage": _STRING,
        "normalization_version": _STRING, "transformations_applied": _STRING,
        "removed_content_counts": _STRING, "validation_status": _STRING,
        "normalization_quality_score": pa.float64(), "quality_reasons": _STRING,
        "processing_eligibility": _STRING,
    }),
    "duplicates": _schema({
        **COMMON, "duplicate_id": _STRING, "canonical_record_id": _STRING,
        "original_record_id": _STRING, "duplicate_type": _STRING, "record_id": _STRING,
        "page_id": _STRING, "source_filename": _STRING, "sentence": _STRING,
        "normalized_sentence": _STRING, "sentence_hash": _STRING, "script": _STRING,
        "extraction_method": _STRING, "deduplication_status": _STRING,
        "source_lineage": _STRING, "page_number": pa.int64(), "sentence_index": pa.int64(),
        "dedup_scope": _STRING, "ownership_status": _STRING, "similarity_score": pa.float64(),
        "similarity_method": _STRING, "similarity_model_version": _STRING,
    }),
    "near_duplicates": _schema({
        **COMMON, "duplicate_id": _STRING, "canonical_record_id": _STRING,
        "original_record_id": _STRING, "duplicate_type": _STRING, "record_id": _STRING,
        "page_id": _STRING, "source_filename": _STRING, "sentence": _STRING,
        "normalized_sentence": _STRING, "sentence_hash": _STRING, "script": _STRING,
        "extraction_method": _STRING, "deduplication_status": _STRING,
        "source_lineage": _STRING, "page_number": pa.int64(), "sentence_index": pa.int64(),
        "dedup_scope": _STRING, "ownership_status": _STRING, "similarity_score": pa.float64(),
        "similarity_method": _STRING, "similarity_model_version": _STRING,
    }),
    "document_duplicates": _schema({
        "language": _STRING, "document_id": _STRING, "batch_id": _STRING,
        "canonical_document_id": _STRING, "source_file_path": _STRING,
        "document_hash": _STRING, "filename": _STRING, "domain_id": _STRING,
        "source_metadata": _STRING, "duplicate_type": _STRING, "created_at": _STRING,
        "processing_version": _STRING,
    }),
    "tables": _schema({
        **COMMON, "record_id": _STRING, "table_id": _STRING, "page_id": _STRING,
        "page_number": pa.int64(), "table_index": pa.int64(), "source": _STRING,
        "rows": _STRING, "columns": _STRING, "raw_text": _STRING, "markdown": _STRING,
        "confidence": pa.float64(), "continuation": pa.bool_(), "continues_from_page": pa.int64(),
        "status": _STRING, "error": _STRING, "source_lineage": _STRING,
    }),
    "images": _schema({
        **COMMON, "record_id": _STRING, "page_id": _STRING, "page_number": pa.int64(),
        "image_index": pa.int64(), "file_path": _STRING, "ocr_text": _STRING,
        "ocr_confidence": pa.float64(), "width": pa.int64(), "height": pa.int64(),
        "format": _STRING, "mime_type": _STRING, "checksum": _STRING,
        "source_hash": _STRING, "artifact_uri": _STRING, "image_type": _STRING,
        "bounding_box": _STRING, "ocr_engine": _STRING, "ocr_language": _STRING,
        "ocr_status": _STRING, "ocr_error": _STRING, "caption": _STRING,
        "caption_provenance": _STRING, "extraction_version": _STRING,
        "status": _STRING, "error": _STRING, "disposition": _STRING,
        "duplicate_of": _STRING, "deduplication_status": _STRING, "dedup_scope": _STRING,
        "source_lineage": _STRING,
    }),
    "crawl_pages": _schema({
        **COMMON, "record_id": _STRING, "url": _STRING, "depth": pa.int64(),
        "url_id": _STRING, "language_mode": _STRING,
        "status": _STRING, "http_status": pa.int64(), "text": _STRING,
        "raw_text": _STRING, "raw_metadata": _STRING, "extraction_output": _STRING,
        "processing_status": _STRING, "discovered_links": _STRING,
        "extracted_characters": pa.int64(), "excluded_characters": pa.int64(),
        "discovered_urls": pa.int64(), "error": _STRING,
        "content_hash": _STRING, "fetched_at": _STRING, "redirect_url": _STRING,
        "robots_allowed": pa.bool_(), "source_lineage": _STRING,
    }),
}


def schema_for(dataset: str, rows: list[dict[str, Any]] | None = None) -> pa.Schema:
    if dataset in DATASET_SCHEMAS:
        return DATASET_SCHEMAS[dataset]
    keys = sorted({key for row in (rows or []) for key in row})
    return _schema({key: _STRING for key in keys})


def json_safe_value(value: Any) -> Any:
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    return json.dumps(value, ensure_ascii=False, default=str)


def rows_for_schema(rows: list[dict[str, Any]], schema: pa.Schema) -> list[dict[str, Any]]:
    result: list[dict[str, Any]] = []
    for row in rows:
        converted: dict[str, Any] = {}
        for field in schema:
            value = row.get(field.name)
            if value is None:
                converted[field.name] = None
            elif pa.types.is_string(field.type):
                converted[field.name] = value if isinstance(value, str) else json_safe_value(value)
                if not isinstance(converted[field.name], str):
                    converted[field.name] = str(converted[field.name])
            elif pa.types.is_integer(field.type):
                try:
                    converted[field.name] = int(value)
                except (TypeError, ValueError):
                    converted[field.name] = None
            elif pa.types.is_floating(field.type):
                try:
                    converted[field.name] = float(value)
                except (TypeError, ValueError):
                    converted[field.name] = None
            elif pa.types.is_boolean(field.type):
                converted[field.name] = value if isinstance(value, bool) else bool(value)
            else:
                converted[field.name] = json_safe_value(value)
        result.append(converted)
    return result


def validate_schema(table: pa.Table, expected: pa.Schema) -> None:
    missing = set(expected.names) - set(table.schema.names)
    if missing:
        raise ValueError(f"Parquet schema missing required columns: {sorted(missing)}")
    for field in expected:
        actual = table.schema.field(field.name).type
        if actual != field.type:
            raise TypeError(f"Parquet column {field.name!r} has {actual}, expected {field.type}")
