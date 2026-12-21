from pydantic import BaseModel, Field


class UploadResponse(BaseModel):
    document_id: str
    job_id: str | None
    status: str
    filename: str
    domain_id: str | None = None


class BatchUploadResponse(BaseModel):
    documents: list[UploadResponse]
    errors: list[dict[str, str]] = Field(default_factory=list)


class IngestionBatchUploadResponse(BaseModel):
    batch_id: str
    domain: str
    total_files: int
    accepted_files: int
    rejected_files: int
    status: str
    documents: list[UploadResponse] = Field(default_factory=list)
    rejected: list[dict[str, str]] = Field(default_factory=list)


class DomainResponse(BaseModel):
    domain_id: str
    name: str
    description: str | None
    default_language: str
    is_active: bool
    allowed_languages: list[str] = Field(default_factory=list)
    extraction_profile: str = "standard"
    quality_profile: str = "standard"
    version: str = "1"


class PageResponse(BaseModel):
    page_number: int
    status: str
    language: str | None
    text_source: str
    ocr_confidence: float | None
    error: str | None
