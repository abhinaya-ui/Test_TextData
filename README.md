# PDF Ingestion

PDF Ingestion is a FastAPI service for uploading documents, extracting text,
creating sentence records, and monitoring background processing. The browser
interface supports multi-file batches and displays the current batch, document
status, sentence chunks, tables, and OCR image results.

## Current architecture

- **FastAPI** provides upload, status, document, search, domain, and export APIs.
- **Redis** stores mutable workflow state: documents, jobs, batches, errors, and indexes.
- **Parquet** stores durable append-only datasets partitioned by domain.
- **Celery** is the only supported queue. The single `run.py` launcher starts
  Redis (when needed), the Celery worker, stale-job recovery, and FastAPI.
- **LiteParse with OCRia-nano** performs PDF text/OCR extraction.
- **SHA-256 hashing** detects duplicate uploads.

The application data store is Redis plus Parquet. The legacy database
compatibility modules remain in the source tree, but runtime document state is
written through Redis and durable records through Parquet.

## Quick start

From the project directory:

```bash
python3 run.py
```

The launcher prepares data directories, starts or checks Redis, starts the
configured Celery worker and stale-job recovery loop, and launches FastAPI.
No separate Celery worker or beat command is required.

- Web UI: <http://127.0.0.1:8000/>
- Swagger: <http://127.0.0.1:8000/docs>
- ReDoc: <http://127.0.0.1:8000/redoc>

Redis defaults to `redis://127.0.0.1:6379/0`. The supported runtime uses Celery
for ingestion jobs. `run.py` starts the worker automatically:

```env
QUEUE_BACKEND=celery
```

## Uploading files

The web UI accepts any number of selected files in one batch. Each file is
streamed to a temporary file, validated against its content and extension,
hashed, stored under `data/uploads/`, and assigned its own document and job
ID. Duplicate content is rejected in the domain-scoped batch endpoint.
Supported formats include PDF, HTML, XML/MediaWiki dumps, DOC/DOCX, TXT/Markdown,
CSV, JSON, RTF, ODT, EPUB, PPTX, XLSX, WARC, compressed MediaWiki dumps, and
PNG/JPEG/TIFF images through OCR. Optional parser dependencies report an explicit
parser error when unavailable; they are not silently treated as plain text.

DOC conversion requires LibreOffice (`soffice`) installed on the worker image.
WARC parsing requires `warcio`; XLSX requires `openpyxl`; MediaWiki cleanup uses
`mwparserfromhell`; HTML main-content extraction uses `trafilatura` when installed
and falls back to a sanitized DOM extraction. OCR additionally requires the
configured LiteParse or Tesseract engine and its installed language data.

```bash
curl -X POST http://127.0.0.1:8000/api/v1/ingestion/batches \
  -F "domain=education" \
  -F "files=@first.pdf" \
  -F "files=@second.pdf"
```

The response reports accepted and rejected files individually. Rejection
reasons include unsupported formats, content/extension mismatches, malformed
XML/HTML, invalid PDFs, oversized files, unreadable text, and duplicate uploads.
There is no document-count or extraction-count limit. `MAX_PENDING_JOBS=0`
means unlimited queued work, and a batch request may contain any number of
files subject to available disk, memory, and worker capacity. Rate limiting is
applied only to ingestion submissions; status, batch, content, table, image,
and export polling reads are not rate-limited.

Duplicate policy: single-document uploads return the existing canonical document
for an exact content hash, preserving source lineage; the domain-scoped batch
endpoint rejects duplicates with a conflict entry so the caller can resolve the
batch item. Both paths record the duplicate relationship and never enqueue a
second ingestion job.

### Website crawling

Use the website endpoint when the source is a homepage rather than one HTML
article. It queues a backend Celery job that crawls same-site links
breadth-first, extracts Telugu text from each reachable HTML page, persists URL
progress, and sends the combined text through the normal sentence splitting,
deduplication, and Parquet persistence pipeline. Browser refreshes do not stop
the job.

```bash
curl -X POST http://127.0.0.1:8000/api/v1/sources/website \
  -H 'Content-Type: application/json' \
  -d '{"url":"https://example.com","max_pages":100,"max_depth":3,"domain_id":"news"}'
```

`max_pages` and `max_depth` bound one crawl request for safety; they do not
limit the number of sentences stored.

Every upload accepts an optional `domain_id`. The single-document and legacy
batch routes default to `common_crawl` for backward compatibility; the
domain-scoped batch route requires a configured domain. The eight built-in
profiles are `education`, `entertainment`, `historical`, `news`, `blogs`,
`wikipedia`, `common_crawl`, and `reddit`. Profiles are defined in
`app/core/domains.py` and carry default language, allowed languages, extraction
profile, quality profile, and version metadata. Parsing, normalization,
segmentation, deduplication, and persistence remain shared across domains.

## Processing flow

```text
Browser/API upload
  -> validate filename, extension, size, and file signature
  -> calculate SHA-256 and detect duplicates
  -> move accepted file to data/uploads/<document_id>.<extension>
  -> write document/job/batch state to Redis
  -> queue pdf_ingestion.process_document
  -> classify each PDF page as native, scanned, mixed, blank, tabular, or complex
  -> use native text for reliable pages and route only scanned/unreliable pages to configured OCR
  -> normalize text and split it into sentence records
  -> batch exact-dedup claims in Redis
  -> append canonical sentences, exact duplicate references, and near-duplicate candidates to Parquet

Jobs expose explicit stage state under `job.stages` for ingestion, extraction,
normalization, segmentation, deduplication, persistence, and artifacts. A
checkpoint records flushed section indexes. After a worker crash or transient
dependency failure, completed sections are skipped and only uncheckpointed
work is retried. Permanent document/data errors fail without retrying.
```

Text processing is Unicode-preserving and language-aware. The registry in
`app/ingestion/languages.py` supports Hindi (`hi`), Telugu (`te`), Tamil
(`ta`), Bengali (`bn`), and Marathi (`mr`) with script/lexical detection,
per-segment language metadata, confidence, and shared Indic sentence-boundary
rules. New languages can be added through `LanguageProfile` and
`register_language()` without changing the persistence pipeline.

OCR helpers in [`app/ingestion/ocr.py`](app/ingestion/ocr.py) use a temporary
local image file for the parser and remove it after parsing. They do not upload
additional files. Page classification and routing are implemented in
[`app/ingestion/page_classification.py`](app/ingestion/page_classification.py)
and [`app/ingestion/parsers/pdf.py`](app/ingestion/parsers/pdf.py); reliable
native and mixed pages avoid OCR.

## Storage layout

| Data | Location |
|---|---|
| Accepted source files | `data/uploads/` |
| Generated artifacts | `data/artifacts/` |
| Durable datasets | `data/parquet/<domain>/` |
| Mutable documents/jobs/batches | Redis configured by `REDIS_URL` |

Parquet is append-only and uses logical datasets such as sentences, duplicates,
near_duplicates, tables, images, errors, and exports when those records are
produced. Page-level extraction is kept in document state rather than a
separate `pages` directory. Sentence records use deterministic IDs derived from document,
page, paragraph, and sentence position. Exact duplicates are not stored again
when the configured policy enables them, but their source references are stored
in `duplicates`. Potential near-duplicates remain in `sentences` and are
separately indexed in `near_duplicates` for review.

Dataset preparation adds immutable provenance to documents, pages, and sentence
records; configurable license eligibility; conservative PII placeholders with
counts; explainable quality components; deterministic document-level train /
validation assignment; and streaming JSONL/CSV export through
`app.ingestion.export.export_stream`. Raw uploaded files and raw extraction remain
separate from redacted training text. Set `LICENSE_ALLOWLIST` and
`QUARANTINE_UNKNOWN_LICENSE=true` before exporting a restricted corpus.
Redis is not cleared when the application restarts, so historical document
records can remain available until Redis is explicitly cleaned.

For production Redis, enable AOF and durable fsync (for example
`appendonly yes` and `appendfsync everysec`) and configure persistence on a
durable volume. Redis outage errors are surfaced as storage errors; Parquet
temporary files are removed after failed atomic writes. Parquet parts use
explicit versioned schemas, stable retry names, and can
be compacted with `ParquetStore.compact(dataset, domain_id)`.

## API endpoints

All routes use the `/api/v1` prefix.

| Method | Endpoint | Purpose |
|---|---|---|
| POST | `/documents/upload` | Upload one supported file |
| POST | `/documents/upload-batch` | Upload multiple files using the legacy route |
| POST | `/ingestion/batches` | Upload a domain-scoped multi-file batch |
| POST | `/sources/url` | Fetch a public URL and ingest it for a selected domain |
| POST | `/sources/wikipedia` | Crawl bounded Wikipedia pages and ingest them for a selected domain |
| GET | `/batches/{batch_id}` | Read batch status and rejection details |
| GET | `/batches/{batch_id}/errors` | Read batch processing errors |
| GET | `/documents/{document_id}` | Read document metadata |
| GET | `/documents/{document_id}/status` | Read document/job progress |
| GET | `/documents/{document_id}/pages` | Read page records |
| GET | `/documents/{document_id}/content` | Read sentence chunks |
| GET | `/documents/{document_id}/tables` | Read extracted table records |
| GET | `/documents/{document_id}/images` | Read OCR image records |
| GET | `/processing/jobs` | List jobs |
| GET | `/processing/jobs/{job_id}` | Read one job |
| POST | `/processing/jobs/{job_id}/retry` | Manually retry failed/dead-letter jobs |
| GET | `/statistics` | Aggregate ingestion statistics |
| GET | `/health` | Health check |
| GET | `/health/ready` | Redis/storage readiness check |
| GET | `/search` | Search indexed sentence records |
| POST | `/batches/{batch_id}/export` | Queue a batch export |
| POST | `/domains/{domain_id}/export` | Queue a domain export |

## Configuration

Configuration is loaded from `.env` through [`app/core/config.py`](app/core/config.py).

| Setting | Default | Purpose |
|---|---|---|
| `UPLOAD_DIR` | `./data/uploads` | Accepted source files |
| `ARTIFACT_DIR` | `./data/artifacts` | Generated artifacts |
| `PARQUET_DIR` | `./data/parquet` | Durable datasets |
| `REDIS_URL` | `redis://127.0.0.1:6379/0` | Redis state and queue |
| `QUEUE_BACKEND` | `celery` | Celery + Redis is the only supported queue architecture |
| `CELERY_WORKER_CONCURRENCY` | `2` | Initial worker concurrency; accepted-file backlog drives autoscaling |
| `MAX_PAGE_WORKERS` | `4` | Page-processing concurrency setting |
| `OCR_ENABLED` | `true` | Enable OCR during PDF extraction |
| `OCR_LANGUAGES` | `eng` | OCR language configuration |
| `OCR_MAX_WORKERS` | `2` | OCR concurrency limit |
| `MAX_UPLOAD_BYTES` | `0` | Upload size limit in bytes; `0` means unlimited |
| `DEDUP_MIN_WORDS` | `5` | Minimum sentence length for exact deduplication |
| `DEDUPLICATE_SHORT_SENTENCES` | `false` | Apply exact deduplication to short phrases |
| `NEAR_DUPLICATE_DETECTION` | `true` | Record candidate near-duplicates without deleting them |
| `PERSISTENCE_BATCH_SIZE` | `5000` | Maximum sentence records per Redis/Parquet persistence batch |
| `JOB_MAX_ATTEMPTS` | `3` | Maximum job attempts, including worker-crash recovery |
| `RETRY_BASE_DELAY_SECONDS` | `2` | Initial transient retry delay |
| `RETRY_MAX_DELAY_SECONDS` | `60` | Maximum transient retry delay |
| API authentication | disabled | API endpoints do not require API keys or bearer tokens |
| `CORS_ORIGINS` | empty | Explicit allowed origins; empty disables CORS |
| `RATE_LIMIT_REQUESTS` | `120` | Requests per client/window |

### Sentence person/gender representation

Each sentence receives a `gender` field during local NLP processing. Its value
is limited to `male`, `female`, or `none`; `none` means that the sentence has no
single unambiguous explicit gender cue. The legacy
`gender_representation` field is also retained with its `male`, `female`,
`mixed`, or `unknown` values. These are conservative text signals: they do not
infer a person's gender from their name, tone, or writing style, and they do not
require an LLM API key.

## Project layout

```text
app/
  api/                 FastAPI routes and response schemas
  core/                Settings, Redis state, Parquet storage, logging
  ingestion/           Validation, parsing, OCR, text, tables, persistence
  search/              Search/indexing support
  workers/             Celery tasks, claiming, heartbeat, and recovery
web/                   Browser interface
tests/                 Automated tests
run.py                 Local launcher
requirements.txt       Runtime dependencies
```

## Testing

```bash
python3 -m pip install -e '.[dev]'
python3 -m pytest
```

Useful focused tests include `tests/test_upload_validation.py`,
`tests/test_ocr.py`, `tests/test_extraction.py`, `tests/test_project_flow.py`,
and the deduplication tests.

## Notes

- Password-protected PDFs are rejected because no password workflow exists.
- Tables spanning multiple pages are marked with continuation metadata when
  adjacent pages expose the same table signature; physical merging remains a
  downstream policy decision.
- OCR quality depends on the source document and installed OCR runtime.
- Existing Redis records survive application restarts, so historical document
  metadata can reappear when the API requests it.
