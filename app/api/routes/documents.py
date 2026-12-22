import json

from fastapi import APIRouter, HTTPException, Query

from app.core.parquet_store import store
from app.core.state import get, job_for_document, ordered_identifiers

router = APIRouter(tags=["documents"])


def _json_list(value: object) -> list:
    """Return list-valued NLP fields consistently across old Parquet parts."""
    if isinstance(value, list):
        return value
    if isinstance(value, str):
        try:
            decoded = json.loads(value)
        except (TypeError, ValueError):
            return []
        return decoded if isinstance(decoded, list) else []
    return []


@router.get("/documents")
def list_documents(limit: int = Query(50, ge=1, le=500), offset: int = Query(0, ge=0)):
    document_ids = ordered_identifiers("document", start=offset, stop=offset + limit - 1)
    return [_document(get("document", document_id)) for document_id in document_ids]


@router.get("/documents/{document_id}")
def get_document(document_id: str):
    return _require_document(document_id)


@router.get("/documents/{document_id}/pages")
def get_pages(document_id: str):
    _require_document(document_id)
    return store.filter("pages", document_id=document_id)


@router.get("/documents/{document_id}/content")
def get_content(document_id: str, offset: int = 0, limit: int = Query(500, ge=1, le=2000)):
    _require_document(document_id)
    rows = store.filter("sentences", document_id=document_id)
    rows = rows[offset:offset + limit]
    return [{"id": row["record_id"], "chunk_id": row["record_id"],
             "domain_id": row.get("domain_id"), "sentence_text": row.get("sentence"),
             "normalized_sentence": row.get("normalized_sentence"),
             "word_count": row.get("word_count"),
             "code_switching": row.get("code_switching", False),
             "detected_languages": _json_list(row.get("detected_languages", [])),
             "sentiment": row.get("sentiment", "neutral"),
             "sentiment_score": row.get("sentiment_score", 0.0),
             "tone": row.get("tone", "Calm"),
             "gender": row.get("gender", "none"),
             "gender_representation": row.get("gender_representation", "unknown"),
             "pos_tags": _json_list(row.get("pos_tags", [])),
             "pos_tagging_method": row.get("pos_tagging_method", "none"),
             "entities": _json_list(row.get("entities", [])),
             "page_number": row.get("page_number"),
             "page_id": row.get("page_id"),
             "processing_job_id": row.get("processing_job_id"),
             "extraction_method": row.get("extraction_method"),
             "paragraph_index": row.get("paragraph_index"),
             "sentence_index": row.get("sentence_index"),
             "language": row.get("language"),
             "language_confidence": row.get("language_confidence"),
             "language_detection_method": row.get("language_detection_method"),
             "content": row.get("sentence"),
             "source_filename": row.get("source_filename")} for row in rows]


@router.get("/documents/{document_id}/tables")
def get_tables(document_id: str):
    _require_document(document_id)
    return store.filter("tables", document_id=document_id)


@router.get("/documents/{document_id}/images")
def get_images(document_id: str):
    _require_document(document_id)
    return store.filter("images", document_id=document_id)


@router.get("/documents/{document_id}/crawl-pages")
def get_crawl_pages(document_id: str):
    """Return durable URL discovery/fetch records for website crawl jobs."""
    _require_document(document_id)
    return store.filter("crawl_pages", document_id=document_id)


@router.get("/documents/{document_id}/metadata")
def get_metadata(document_id: str):
    return _require_document(document_id).get("metadata", {})


def _require_document(document_id: str) -> dict:
    row = get("document", document_id)
    if not row:
        raise HTTPException(404, "Document not found")
    job = job_for_document(document_id) or {}
    return {
        **row, "job_id": job.get("job_id"), "job_status": job.get("status"),
        "job_stage": job.get("stage"), "job_stages": job.get("stages", {}),
        "crawl_progress": (job.get("checkpoint") or {}).get("crawl", {}),
    }


def _document(row: dict) -> dict:
    row = row or {}
    job = job_for_document(row.get("document_id", "")) or {}
    return {
        **row, "job_id": job.get("job_id"), "job_status": job.get("status"),
        "job_stage": job.get("stage"), "job_stages": job.get("stages", {}),
        "crawl_progress": (job.get("checkpoint") or {}).get("crawl", {}),
    }
