from fastapi import APIRouter, HTTPException, Query

from app.core.config import get_settings
from app.core.parquet_store import store
from app.api.pagination import decode_cursor, page_response
from app.core.domains import require_supported_domain
from app.search.embeddings import get_embedder

router = APIRouter(tags=["search"])


@router.get("/search")
def semantic_search(query: str = Query(..., min_length=1), document_id: str | None = None,
                    domain_id: str | None = None, language: str | None = None,
                    batch_id: str | None = None, ingestion_type: str | None = None,
                    job_status: str | None = None, extraction_method: str | None = None,
                    quality_score: str | None = None, enrichment_status: str | None = None,
                    limit: int = Query(10, ge=1, le=100), cursor: str | None = None):
    if not get_settings().embedding_enabled:
        raise HTTPException(409, "Semantic embeddings are disabled; set EMBEDDING_ENABLED=true")
    if domain_id:
        try:
            require_supported_domain(domain_id)
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from exc
    rows = store.rows("sentences", domain_id=domain_id, language=language,
                      document_id=document_id, batch_id=batch_id, limit=10000,
                      filters={key: value for key, value in {
                          "file_format": ingestion_type, "extraction_method": extraction_method,
                          "quality_score": quality_score, "enrichment_status": enrichment_status,
                      }.items() if value is not None})
    try:
        # The embedder accepts row-like objects; attach the persisted vector if
        # one is present in a future embedding-enabled write path.
        ranked = get_embedder().rank(query, rows, limit)
    except RuntimeError as exc:
        raise HTTPException(503, str(exc)) from exc
    result = [{"record_id": row.get("record_id"), "document_id": row.get("document_id"),
             "page_number": row.get("page_number"), "language": row.get("language"),
             "content": row.get("sentence"), "score": round(score, 6)} for score, row in ranked]
    if cursor:
        marker = decode_cursor(cursor)
        result = [row for row in result if row["record_id"] > marker]
    return page_response(result, limit, "record_id")
