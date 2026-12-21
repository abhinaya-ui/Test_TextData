from fastapi import APIRouter, HTTPException, Query

from app.core.config import get_settings
from app.core.parquet_store import store
from app.search.embeddings import get_embedder

router = APIRouter(tags=["search"])


@router.get("/search")
def semantic_search(query: str = Query(..., min_length=1), document_id: str | None = None,
                    limit: int = Query(10, ge=1, le=100)):
    if not get_settings().embedding_enabled:
        raise HTTPException(409, "Semantic embeddings are disabled; set EMBEDDING_ENABLED=true")
    rows = store.rows("sentences")
    if document_id:
        rows = [row for row in rows if row.get("document_id") == document_id]
    try:
        # The embedder accepts row-like objects; attach the persisted vector if
        # one is present in a future embedding-enabled write path.
        ranked = get_embedder().rank(query, rows, limit)
    except RuntimeError as exc:
        raise HTTPException(503, str(exc)) from exc
    return [{"record_id": row.get("record_id"), "document_id": row.get("document_id"),
             "page_number": row.get("page_number"), "language": row.get("language"),
             "content": row.get("sentence"), "score": round(score, 6)} for score, row in ranked]
