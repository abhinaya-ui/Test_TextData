from functools import lru_cache
from pathlib import Path
from pydantic import model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


PROJECT_ROOT = Path(__file__).resolve().parents[2]


def resolve_storage_path(value: str | Path) -> Path:
    """Resolve a persisted storage path independently of a worker cwd.

    Older records stored paths such as ``data/uploads/file.txt``.  Celery
    workers are often started from a supervisor with a different cwd, so a
    relative path must be anchored to the application root as a compatibility
    fallback.
    """
    path = Path(value).expanduser()
    if path.is_absolute():
        return path
    project_candidate = (PROJECT_ROOT / path).resolve()
    if project_candidate.exists():
        return project_candidate
    # Compatibility fallback for legacy records created before storage paths
    # were anchored to PROJECT_ROOT.
    return (Path.cwd() / path).resolve()


def resolve_config_path(value: str | Path) -> Path:
    """Anchor relative configuration directories to the application root."""
    path = Path(value).expanduser()
    return path if path.is_absolute() else (PROJECT_ROOT / path).resolve()


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    app_name: str = "PDF Ingestion"
    app_env: str = "development"
    api_prefix: str = "/api/v1"
    data_dir: Path = Path("./data")
    upload_dir: Path = Path("./data/uploads")
    artifact_dir: Path = Path("./data/artifacts")
    parquet_dir: Path = Path("./data/parquet")
    language_registry_path: Path = Path("./data/languages.json")
    language_registry_api_key: str = ""
    # Comma-separated secrets are supplied through the environment/secret
    # manager, never committed to repository files.
    api_auth_required: bool = False
    api_keys: str = ""
    admin_api_keys: str = ""
    # Zero means unlimited. Uploads are streamed in chunks for large-corpus ingestion.
    max_upload_bytes: int = 0
    log_level: str = "INFO"
    structured_logging: bool = True
    max_page_workers: int = 4
    max_document_workers: int = 3
    # Zero disables admission limiting. In production this should be sized to
    # the available worker, Redis and Parquet capacity.
    max_pending_jobs: int = 0
    # Redis queue claims are bounded; stale-job recovery is deliberately less
    # frequent than normal queue polling so healthy queues do not scan all jobs.
    processing_claim_scan_limit: int = 128
    queue_backend: str = "celery"
    redis_url: str = "redis://127.0.0.1:6379/0"
    celery_result_backend: str = "redis://127.0.0.1:6379/1"
    celery_worker_concurrency: int = 2
    min_worker_count: int = 2
    max_worker_count: int = 0
    worker_memory_mb: int = 1024
    worker_process_overhead_mb: int = 128
    measured_peak_task_memory_mb: int = 512
    ocr_task_memory_mb: int = 1024
    nlp_model_memory_mb: int = 512
    storage_write_mb_per_second: float = 50.0
    worker_cpu_utilization_target: float = 0.80
    worker_soft_time_limit_seconds: int = 1800
    worker_hard_time_limit_seconds: int = 2100
    worker_max_tasks_per_child: int = 100
    worker_max_memory_per_child_mb: int = 2048
    worker_shutdown_timeout_seconds: int = 30
    gpu_count: int = 0
    gpu_memory_mb: int = 0
    gpu_task_memory_mb: int = 0
    job_max_attempts: int = 3
    retry_base_delay_seconds: float = 2.0
    retry_max_delay_seconds: float = 60.0
    worker_heartbeat_seconds: int = 15
    worker_stale_seconds: int = 180
    # Website crawl pages are persisted in batches to avoid one Parquet write
    # (and compaction scan) per URL.
    crawl_persistence_batch_size: int = 100
    crawl_max_depth: int = 10
    crawl_max_pages: int = 100_000
    extract_tables: bool = True
    extract_images: bool = True
    ocr_enabled: bool = True
    ocr_engine: str = "auto"
    # Tesseract silently falls back to the installed subset in
    # ``_extract_tesseract``.  Listing every supported language here means an
    # image-only upload works for every Indic language when its traineddata is
    # installed, while environments with only English still continue to work.
    ocr_languages: str = "eng+hin+mar+tel+tam+ben+asm+pan+ori+urd+kan+mal+guj"
    ocr_dpi: int = 220
    ocr_max_workers: int = 2
    min_native_text_chars: int = 30
    # A page with more embedded images than this (and usable native text) is a
    # vector figure split into slices; OCR on the slices is skipped because the
    # text is already in the native text layer.
    ocr_max_images_per_page: int = 12
    # Images smaller than this cannot hold readable text and are not OCR'd.
    ocr_min_image_side: int = 24
    ocr_min_image_pixels: int = 2500
    # Keep an artifact + database record for images that were not OCR'd.
    ocr_save_skipped_images: bool = True
    # Fraction of stray (non-Telugu) characters in Telugu text above which the
    # PDF text layer is treated as garbled and the page is read with OCR.
    garbled_text_threshold: float = 0.02
    # Always OCR the rendered page and ignore the PDF text layer. Use for
    # corpora whose fonts break text extraction in ways that cannot be detected.
    ocr_force_full_page: bool = False
    ocr_min_confidence: float = 0.20
    ocr_preprocess_orientation: bool = True
    ocr_preprocess_deskew: bool = True
    ocr_preprocess_contrast: bool = True
    ocr_preprocess_denoise: bool = True
    ocr_preprocess_binarize: bool = False
    ocr_upscale: float = 1.0
    vision_enrichment_enabled: bool = False
    vision_model: str = ""
    allow_remote_assets: bool = False
    embedding_enabled: bool = False
    embedding_model: str = "BAAI/bge-m3"
    embedding_batch_size: int = 32
    default_language: str = "en"
    # Exact duplicate matching is intentionally limited to meaningful
    # sentences. Short phrases remain independent records.
    dedup_min_words: int = 5
    deduplicate_short_sentences: bool = False
    near_duplicate_detection: bool = True
    dedup_cross_domain: bool = True
    dedup_scope: str = "global"
    dedup_claim_ttl_seconds: int = 300
    dedup_claim_wait_seconds: float = 1.0
    # Keep the number of sentences sent to one Arrow write bounded. The
    # current page-level writer already provides a safe upper bound; this
    # setting is exposed for the planned cross-page batch writer.
    persistence_batch_size: int = 5000
    parquet_compaction_parts: int = 20
    parquet_compaction_target_rows: int = 50000
    parquet_write_batch_rows: int = 5000
    parquet_row_group_size: int = 5000
    parquet_storage_backend: str = "local"
    parquet_s3_bucket: str = ""
    parquet_s3_prefix: str = ""
    source_storage_backend: str = "local"
    source_s3_bucket: str = ""
    source_s3_prefix: str = "uploads"
    source_s3_region: str = ""
    source_download_timeout_seconds: int = 120
    processing_version: str = "dataset-prep-v1"
    pii_redaction_enabled: bool = True
    license_allowlist: str = ""
    restricted_licenses: str = ""
    quarantine_unknown_license: bool = False
    quality_min_score: float = 0.0
    quality_accepted_threshold: float = 0.65
    quality_warning_threshold: float = 0.45
    quality_quarantine_threshold: float = 0.25
    nlp_batch_size: int = 128
    nlp_max_workers: int = 4
    nlp_cache_size: int = 4096
    nlp_gpu_enabled: bool = False
    near_duplicate_similarity_threshold: float = 0.85
    dataset_validation_ratio: float = 0.1
    dataset_split_seed: int = 0
    cors_origins: str = ""
    rate_limit_enabled: bool = True
    rate_limit_requests: int = 120
    rate_limit_window_seconds: int = 60
    remote_max_bytes: int = 50_000_000
    remote_max_redirects: int = 5

    @model_validator(mode="after")
    def validate_runtime_security(self):
        # Persist absolute directories so API and Celery processes share the
        # same filesystem regardless of their launch directory.
        self.data_dir = resolve_config_path(self.data_dir)
        self.upload_dir = resolve_config_path(self.upload_dir)
        self.artifact_dir = resolve_config_path(self.artifact_dir)
        self.parquet_dir = resolve_config_path(self.parquet_dir)
        self.language_registry_path = resolve_config_path(self.language_registry_path)
        if self.rate_limit_requests < 1 or self.rate_limit_window_seconds < 1:
            raise ValueError("Rate-limit settings must be positive")
        if self.app_env.lower() == "production" and not self.api_keys.strip():
            raise ValueError("API_KEYS must be configured in production")
        if self.remote_max_bytes < 1 or self.remote_max_redirects < 0:
            raise ValueError("Remote fetch limits must be positive")
        return self

    @property
    def tesseract_languages(self) -> str:
        return self.ocr_languages.strip()

    @property
    def license_allowlist_values(self) -> set[str]:
        return {value.strip() for value in self.license_allowlist.split(",") if value.strip()}

    @property
    def restricted_license_values(self) -> set[str]:
        return {value.strip() for value in self.restricted_licenses.split(",") if value.strip()}

    @property
    def cors_origin_values(self) -> list[str]:
        return [value.strip() for value in self.cors_origins.split(",") if value.strip()]

    @property
    def api_key_values(self) -> set[str]:
        return {value.strip() for value in self.api_keys.split(",") if value.strip()}

    @property
    def admin_api_key_values(self) -> set[str]:
        return {value.strip() for value in self.admin_api_keys.split(",") if value.strip()}


@lru_cache
def get_settings() -> Settings:
    return Settings()
