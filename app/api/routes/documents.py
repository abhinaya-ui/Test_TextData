import json
from pathlib import Path

from fastapi import APIRouter, HTTPException, Query
from fastapi.responses import FileResponse

from app.core.parquet_store import store
from app.core.state import get, job_for_document, ordered_identifiers
from app.core.config import get_settings
from app.api.pagination import decode_cursor, page_response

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
def list_documents(limit: int = Query(50, ge=1, le=500), cursor: str | None = None,
                   language: str | None = None, domain_id: str | None = None,
                   document_id: str | None = None, batch_id: str | None = None,
                   ingestion_type: str | None = None, job_status: str | None = None,
                   extraction_method: str | None = None, quality_min: float | None = Query(None, ge=0, le=1),
                   quality_max: float | None = Query(None, ge=0, le=1),
                   enrichment_status: str | None = None):
    after = decode_cursor(cursor)
    items = []
    # Redis sorted indexes provide bounded metadata lookup; no Parquet corpus
    # scan is used for document listing.
    for identifier in ordered_identifiers("document", start=0, stop=100000):
        if after and identifier <= after:
            continue
        row = get("document", identifier)
        if row and _matches_document(row, language=language, domain_id=domain_id,
                                     document_id=document_id, batch_id=batch_id,
                                     ingestion_type=ingestion_type, job_status=job_status,
                                     extraction_method=extraction_method,
                                     quality_min=quality_min, quality_max=quality_max,
                                     enrichment_status=enrichment_status):
            items.append(_document(row))
            if len(items) >= limit + 1:
                break
    return page_response(items, limit, "document_id")


@router.get("/documents/{document_id}")
def get_document(document_id: str):
    return _require_document(document_id)


@router.get("/documents/{document_id}/pages")
def get_pages(document_id: str, limit: int = Query(100, ge=1, le=1000), cursor: str | None = None,
              language: str | None = None, extraction_method: str | None = None,
              quality_score: str | None = None):
    document = _require_document(document_id)
    return page_response(store.rows("pages", domain_id=document.get("domain_id"),
                      document_id=document_id, language=language, limit=limit + 1,
                      cursor=decode_cursor(cursor), filters=_filters(extraction_method=extraction_method,
                                                                     quality_score=quality_score)), limit, "page_id")


@router.get("/documents/{document_id}/content")
def get_content(document_id: str, limit: int = Query(500, ge=1, le=2000), cursor: str | None = None,
                language: str | None = None, extraction_method: str | None = None,
                quality_score: str | None = None, enrichment_status: str | None = None):
    _require_document(document_id)
    document = _require_document(document_id)
    rows = store.rows("sentences", domain_id=document.get("domain_id"), language=language,
                      document_id=document_id, limit=limit + 1, cursor=decode_cursor(cursor),
                      filters=_filters(extraction_method=extraction_method, quality_score=quality_score,
                                       enrichment_status=enrichment_status))
    mapped = [{"id": row["record_id"], "chunk_id": row["record_id"],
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
    return page_response(mapped, limit, "chunk_id")


@router.get("/documents/{document_id}/tables")
def get_tables(document_id: str, limit: int = Query(100, ge=1, le=1000), cursor: str | None = None,
               language: str | None = None):
    document = _require_document(document_id)
    return page_response(store.rows("tables", domain_id=document.get("domain_id"), document_id=document_id,
                                    language=language, limit=limit + 1, cursor=decode_cursor(cursor)), limit, "table_id")


@router.get("/documents/{document_id}/images")
def get_images(document_id: str, limit: int = Query(100, ge=1, le=1000), cursor: str | None = None,
               language: str | None = None):
    document = _require_document(document_id)
    return page_response(store.rows("images", domain_id=document.get("domain_id"), document_id=document_id,
                                    language=language, limit=limit + 1, cursor=decode_cursor(cursor)), limit, "image_id")


@router.get("/documents/{document_id}/images/{image_id}/artifact")
def get_image_artifact(document_id: str, image_id: str):
    """Serve only an artifact owned by the requested document and artifact root."""
    document = _require_document(document_id)
    image = store.find("images", document_id=document_id, image_id=image_id,
                       domain_id=document.get("domain_id"))
    if not image or not image.get("artifact_uri"):
        raise HTTPException(status_code=404, detail="Image artifact not found")
    artifact = Path(str(image["artifact_uri"])).resolve()
    root = Path(get_settings().artifact_dir).resolve()
    try:
        artifact.relative_to(root)
    except ValueError as exc:
        raise HTTPException(status_code=403, detail="Artifact is outside the protected artifact store") from exc
    if not artifact.is_file():
        raise HTTPException(status_code=404, detail="Image artifact is unavailable")
    return FileResponse(artifact, media_type=image.get("mime_type") or "application/octet-stream")


@router.get("/documents/{document_id}/crawl-pages")
def get_crawl_pages(document_id: str, limit: int = Query(100, ge=1, le=1000), cursor: str | None = None,
                    language: str | None = None, status: str | None = None):
    """Return durable URL fetch records for website crawl jobs."""
    document = _require_document(document_id)
    return page_response(store.rows("crawl_pages", domain_id=document.get("domain_id"), document_id=document_id,
                                    language=language, limit=limit + 1, cursor=decode_cursor(cursor),
                                    filters=_filters(status=status)), limit, "record_id")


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


def _filters(**values) -> dict:
    return {key: value for key, value in values.items() if value is not None}


def _matches_document(row: dict, *, language, domain_id, document_id, batch_id,
                      ingestion_type, job_status, extraction_method,
                      quality_min, quality_max, enrichment_status) -> bool:
    job = job_for_document(row.get("document_id", "")) or {}
    metadata = row.get("metadata") or {}
    if language and metadata.get("language") != language and row.get("language") != language:
        return False
    if domain_id and row.get("domain_id") != domain_id:
        return False
    if document_id and row.get("document_id") != document_id:
        return False
    if batch_id and row.get("batch_id") != batch_id:
        return False
    if ingestion_type and metadata.get("source_kind", row.get("source_type")) != ingestion_type:
        return False
    if job_status and job.get("status") != job_status:
        return False
    if extraction_method and row.get("extraction_method") != extraction_method:
        return False
    score = row.get("quality_score")
    try:
        score = float(score) if score is not None else None
    except (TypeError, ValueError):
        score = None
    if quality_min is not None and (score is None or score < quality_min):
        return False
    if quality_max is not None and (score is None or score > quality_max):
        return False
    return not enrichment_status or row.get("enrichment_status") == enrichment_status
