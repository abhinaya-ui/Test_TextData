"""Ingestion endpoints for remote URLs and bounded website/Wikipedia crawls."""

from __future__ import annotations

import asyncio
from io import BytesIO
from pathlib import Path

from fastapi import APIRouter, HTTPException, UploadFile
from typing import Literal
from pydantic import BaseModel, Field, HttpUrl
from starlette.datastructures import Headers

from app.api.routes.upload import _accept_upload, _queue_job
from app.api.schemas.responses import UploadResponse
from app.core.config import get_settings
from app.core.domains import DEFAULT_DOMAIN_ID, require_supported_domain
from app.core.state import count_jobs
from app.ingestion.store import IngestionStore
from app.ingestion.web_sources import SourceFetchError, crawl_wikipedia, fetch_url, validate_crawl_language

router = APIRouter(prefix="/sources", tags=["sources"])


class UrlIngestionRequest(BaseModel):
    url: HttpUrl
    domain_id: str = DEFAULT_DOMAIN_ID
    document_id: str | None = Field(None, min_length=1, max_length=128)
    # crawl=True (default): also follow same-site inner links.
    # crawl=False: fetch only this single page.
    crawl: bool = True
    language: str | None = Field(None, min_length=2, max_length=16)
    language_mode: Literal["auto", "hint", "strict"] = "auto"
    max_pages: int = Field(100, ge=1, le=100000)
    max_depth: int = Field(10, ge=0, le=10)
    concurrency: int = Field(10, ge=1, le=20)
    timeout: float = Field(20.0, gt=0, le=120)
    request_delay: float = Field(0.1, ge=0, le=60)
    max_retries: int = Field(2, ge=0, le=5)
    allowed_subdomains: list[str] = Field(default_factory=list, max_length=50)


class WikipediaIngestionRequest(BaseModel):
    title: str = Field(..., min_length=1, max_length=300)
    language: str = Field("en", min_length=2, max_length=12)
    language_mode: Literal["auto", "hint", "strict"] = "hint"
    depth: int = Field(0, ge=0, le=2)
    max_pages: int = Field(5, ge=1, le=25)
    domain_id: str = DEFAULT_DOMAIN_ID
    document_id: str | None = Field(None, min_length=1, max_length=128)


class WebsiteIngestionRequest(BaseModel):
    url: HttpUrl
    # Optional registry language hint. Auto mode retains all languages.
    language: str | None = Field(None, min_length=2, max_length=16)
    language_mode: Literal["auto", "hint", "strict"] = "auto"
    max_pages: int = Field(100, ge=1, le=100000)
    max_depth: int = Field(10, ge=0, le=10)
    concurrency: int = Field(10, ge=1, le=20)
    timeout: float = Field(20.0, gt=0, le=120)
    request_delay: float = Field(0.1, ge=0, le=60)
    max_retries: int = Field(2, ge=0, le=5)
    allowed_subdomains: list[str] = Field(default_factory=list, max_length=50)
    domain_id: str = DEFAULT_DOMAIN_ID
    document_id: str | None = Field(None, min_length=1, max_length=128)


@router.post("/url", response_model=UploadResponse, status_code=202)
async def ingest_url(request: UrlIngestionRequest):
    """Ingest a URL. By default crawls inner same-site links too; send crawl=false for one page."""
    if request.crawl:
        return await ingest_website(WebsiteIngestionRequest(
            url=request.url, domain_id=request.domain_id, document_id=request.document_id,
            language=request.language, language_mode=request.language_mode,
            max_pages=request.max_pages, max_depth=request.max_depth,
            concurrency=request.concurrency, timeout=request.timeout,
            request_delay=request.request_delay, max_retries=request.max_retries,
            allowed_subdomains=request.allowed_subdomains,
        ))
    try:
        _validate_domain(request.domain_id)
        if request.language_mode == "strict" and not request.language:
            raise HTTPException(422, "strict language mode requires a language")
        language = validate_crawl_language(request.language)
        content, content_type, normalized_url = await asyncio.to_thread(
            fetch_url, str(request.url), language=language,
        )
        filename = _filename_for(content_type, normalized_url)
        upload = _upload_file(content, filename, content_type)
        return await _accept_upload(
            upload, domain_id=request.domain_id, document_id=request.document_id,
            source_metadata={"source_kind": "url", "source_url": normalized_url,
                             "language": language, "language_mode": request.language_mode},
        )
    except SourceFetchError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


@router.post("/wikipedia", status_code=202)
async def ingest_wikipedia(request: WikipediaIngestionRequest):
    """Crawl Wikipedia articles and ingest the combined text as one document."""
    try:
        _validate_domain(request.domain_id)
        if request.language_mode == "strict" and not request.language:
            raise HTTPException(422, "strict language mode requires a language")
        language = validate_crawl_language(request.language)
        if not language:
            raise SourceFetchError("Wikipedia language is required")
        text, sources = await asyncio.to_thread(
            crawl_wikipedia, request.title, language=language, depth=request.depth,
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
                "wikipedia_pages": sources, "language": language,
                "language_mode": request.language_mode,
            },
        )
        return {"document": document, "crawled_pages": sources, "status": "processing"}
    except SourceFetchError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


@router.post("/website", status_code=202)
async def ingest_website(request: WebsiteIngestionRequest):
    """Queue a recursive website crawl; crawling continues independently of the UI."""
    try:
        _validate_domain(request.domain_id)
        if request.language_mode == "strict" and not request.language:
            raise HTTPException(422, "strict language mode requires a language")
        language = validate_crawl_language(request.language)
        settings = get_settings()
        pending_jobs = await asyncio.to_thread(count_jobs, {"queued", "processing"})
        if settings.max_pending_jobs > 0 and pending_jobs >= settings.max_pending_jobs:
            raise HTTPException(status_code=429, detail="Ingestion capacity is full")
        seed_url = str(request.url)
        store = IngestionStore()
        document, job = await asyncio.to_thread(
            store.accept_website_crawl,
            seed_url,
            domain_id=request.domain_id,
            document_id=request.document_id,
            crawl_options={
                "seed_url": seed_url, "language": language, "language_mode": request.language_mode,
                "max_pages": request.max_pages, "max_depth": request.max_depth,
                "concurrency": request.concurrency,
                "timeout": request.timeout, "request_delay": request.request_delay,
                "max_retries": request.max_retries,
                "allowed_subdomains": request.allowed_subdomains,
            },
        )
        _queue_job(job.job_id)
        return UploadResponse(
            document_id=document.document_id, job_id=job.job_id, status=document.status,
            filename=document.filename, domain_id=document.domain_id,
        )
    except HTTPException:
        raise
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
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
