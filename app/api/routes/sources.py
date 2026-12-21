"""Ingestion endpoints for remote URLs and bounded Wikipedia crawls."""

from __future__ import annotations

from io import BytesIO
from pathlib import Path

from fastapi import APIRouter, HTTPException, UploadFile
from pydantic import BaseModel, Field, HttpUrl
from starlette.datastructures import Headers

from app.api.routes.upload import _accept_upload
from app.api.schemas.responses import UploadResponse
from app.core.domains import DEFAULT_DOMAIN_ID, require_supported_domain
from app.ingestion.web_sources import SourceFetchError, crawl_wikipedia, fetch_url

router = APIRouter(prefix="/sources", tags=["sources"])


class UrlIngestionRequest(BaseModel):
    url: HttpUrl
    domain_id: str = DEFAULT_DOMAIN_ID
    document_id: str | None = Field(None, min_length=1, max_length=128)


class WikipediaIngestionRequest(BaseModel):
    title: str = Field(..., min_length=1, max_length=300)
    language: str = Field("en", min_length=2, max_length=12)
    depth: int = Field(0, ge=0, le=2)
    max_pages: int = Field(5, ge=1, le=25)
    domain_id: str = DEFAULT_DOMAIN_ID
    document_id: str | None = Field(None, min_length=1, max_length=128)


@router.post("/url", response_model=UploadResponse, status_code=202)
async def ingest_url(request: UrlIngestionRequest):
    """Fetch a public URL and send its content through the normal worker."""
    try:
        _validate_domain(request.domain_id)
        content, content_type, normalized_url = fetch_url(str(request.url))
        filename = _filename_for(content_type, normalized_url)
        upload = _upload_file(content, filename, content_type)
        return await _accept_upload(
            upload, domain_id=request.domain_id, document_id=request.document_id,
            source_metadata={"source_kind": "url", "source_url": normalized_url},
        )
    except SourceFetchError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


@router.post("/wikipedia", status_code=202)
async def ingest_wikipedia(request: WikipediaIngestionRequest):
    """Crawl Wikipedia articles and ingest the combined text as one document."""
    try:
        _validate_domain(request.domain_id)
        text, sources = crawl_wikipedia(
            request.title, language=request.language, depth=request.depth,
            max_pages=request.max_pages,
        )
        upload = _upload_file(
            text.encode("utf-8"), f"wikipedia-{request.language}.txt", "text/plain",
        )
        document = await _accept_upload(
            upload, domain_id=request.domain_id, document_id=request.document_id,
            source_metadata={
                "source_kind": "wikipedia", "wikipedia_title": request.title,
                "wikipedia_language": request.language, "wikipedia_depth": request.depth,
                "wikipedia_pages": sources,
            },
        )
        return {"document": document, "crawled_pages": sources, "status": "processing"}
    except SourceFetchError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


def _upload_file(content: bytes, filename: str, content_type: str) -> UploadFile:
    return UploadFile(
        file=BytesIO(content), filename=filename,
        headers=Headers({"content-type": content_type}),
    )


def _validate_domain(domain_id: str) -> None:
    try:
        require_supported_domain(domain_id)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


def _filename_for(content_type: str, url: str) -> str:
    suffix = Path(url.split("?", 1)[0]).suffix.lower()
    if suffix in {".pdf", ".html", ".htm", ".xml", ".txt", ".md", ".doc", ".docx"}:
        return f"remote-source{suffix}"
    return {
        "application/pdf": "remote-source.pdf",
        "application/xml": "remote-source.xml",
        "text/xml": "remote-source.xml",
        "text/plain": "remote-source.txt",
    }.get(content_type, "remote-source.html")
