# PDF Ingestion Project: Complete Process and File Guide

This document explains how the project receives a file, validates it, extracts
content, processes the content, stores the results, and exposes the results
through the API. It also maps the important files and functions to each stage
and describes the technologies used.

## 1. What the project does

The project is an asynchronous document-ingestion service. It accepts PDFs and
many other document formats, extracts text and tables, optionally performs OCR,
normalizes and validates the text, splits it into sentence records, detects
duplicates, and writes durable records to Parquet.

The application has two storage layers:

1. **Redis** stores mutable workflow state such as documents, batches, jobs,
   statuses, checkpoints, errors, and indexes.
2. **Parquet** stores durable append-only datasets such as pages, sentences,
   duplicates, tables, images, errors, and exports.

The normal runtime architecture is:

```text
Browser or client
    |
    v
FastAPI HTTP API
    |
    +--> validate upload, hash file, check duplicates
    +--> save source file under data/uploads/
    +--> create document, batch, and job state in Redis
    +--> enqueue Celery task
              |
              v
        Celery worker
              |
              +--> parse document section by section
              +--> normalize, validate, redact, score, and segment text
              +--> deduplicate sentence records
              +--> write sentences and durable artifacts to Parquet
              +--> update Redis progress and final status
```

## 2. Starting the application

### Main launcher

[`run.py`](run.py) is the single-command launcher. Its main responsibilities
are:

- `prepare_runtime()` creates the data, upload, artifact, and Parquet folders.
- `start_queue_services()` checks Redis, starts a local Redis server when it is
  not already available, starts a Celery worker, and starts stale-job recovery.
- `report_worker_slots()` reports the worker concurrency visible to Celery.
- `main()` starts the queue services and then launches Uvicorn with FastAPI.

Run locally with:

```bash
python3 run.py
```

The launcher starts:

- FastAPI at `http://127.0.0.1:8000`
- Swagger UI at `/docs`
- ReDoc at `/redoc`
- Redis, if the configured local Redis server is not already running
- A Celery worker using the configured minimum concurrency and autoscaling

### FastAPI application

[`app/main.py`](app/main.py) creates the FastAPI application. Its responsibilities
include:

- configure logging during application lifespan;
- create required data directories;
- initialize compatibility database structures;
- apply API-key authentication when enabled;
- rate-limit ingestion write requests;
- attach request IDs to responses;
- register the API router;
- serve the static web interface from [`web/`](web/).

[`app/api/router.py`](app/api/router.py) combines the route modules under the
configured API prefix, normally `/api/v1`.

## 3. End-to-end ingestion process

### Step 1: A client submits a document

Files can enter the system through:

- `POST /api/v1/documents/upload` for one file;
- `POST /api/v1/documents/upload-batch` for the legacy batch route;
- `POST /api/v1/ingestion/batches` for a domain-scoped batch;
- `POST /api/v1/sources/url` for a remotely fetched URL;
- `POST /api/v1/sources/wikipedia` for bounded Wikipedia ingestion.

The route implementations are in:

- [`app/api/routes/upload.py`](app/api/routes/upload.py)
- [`app/api/routes/batches.py`](app/api/routes/batches.py)
- [`app/api/routes/sources.py`](app/api/routes/sources.py)

Important upload functions include:

- `upload_document()` and `upload_documents()` receive individual and legacy
  batch uploads.
- `upload_ingestion_batch()` handles domain-scoped multi-file ingestion.
- `_accept_upload()` and `_accept_batch_files()` perform the common acceptance
  workflow.
- `_create_batch()` creates batch state.
- `_finalize_batch()` updates the final accepted/rejected batch response.
- `_queue_job()` submits accepted work to Celery.
- `ingest_url()` and `ingest_wikipedia()` fetch external content before sending
  it through the same upload pipeline.

### Step 2: Request security and rate limiting

Before a route runs, [`app/main.py`](app/main.py) applies middleware that:

- creates a request ID;
- authenticates API requests through
  [`app/core/security.py`](app/core/security.py) when `API_AUTH_ENABLED=true`;
- rate-limits ingestion submissions only;
- converts common exceptions into safe JSON error responses.

[`app/core/security.py`](app/core/security.py) contains:

- `RateLimiter.allow()` for request-window enforcement;
- `client_key()` for identifying callers;
- `authenticate()` for API key or bearer-token validation;
- `request_id()` for correlation IDs.

### Step 3: Validate the file

[`app/ingestion/validation.py`](app/ingestion/validation.py) validates both the
filename and the actual file content. `validate_file()` checks:

- extension and supported format;
- maximum file size;
- file signatures and content/extension consistency;
- readability;
- PDF validity;
- HTML structure;
- DOCX XML validity;
- XML and MediaWiki structure where applicable.

`FileValidationError` represents a user-correctable input error. The validation
module does not silently treat a parser dependency failure as plain text.

### Step 4: Calculate the content hash and detect duplicates

The accepted file is hashed before it is queued. The SHA-256 digest is used to
identify identical content. [`app/ingestion/deduplication.py`](app/ingestion/deduplication.py)
contains:

- `normalize_for_hash()` for stable text normalization;
- `content_hash()` for content hashing;
- `stable_id()` for deterministic IDs;
- `near_duplicate_signature()` and `minhash_signature()` for approximate
  similarity;
- `minhash_similarity()` and `near_duplicate_similarity()` for comparison.

Exact duplicate behavior is domain-aware:

- single-document uploads may return the existing canonical document;
- domain-scoped batch uploads report a conflict entry;
- a duplicate is not queued for a second full ingestion job;
- the duplicate relationship is retained for lineage and auditability.

### Step 5: Save the source and create Redis state

Accepted files are moved into `data/uploads/` with a document-specific name.
[`app/ingestion/store.py`](app/ingestion/store.py) contains the
`IngestionStore` abstraction and `accept_document()` logic used to create or
update document records.

[`app/core/state.py`](app/core/state.py) is the Redis state layer. Important
functions include:

- `put()` writes document, batch, and job records;
- `get()` reads one record;
- `update()` applies changes to a record;
- `transition()` changes status only from expected prior states;
- `ensure_indexes()` creates Redis indexes;
- `documents_with_hash()` finds exact duplicate uploads;
- `documents_in_batch()` retrieves batch members;
- `job_for_document()` finds the job associated with a document;
- `append_error()` and `list_errors()` manage batch errors;
- `count_jobs()` and `ordered_identifiers()` support monitoring and polling.

### Step 6: Queue the asynchronous job

[`app/workers/tasks.py`](app/workers/tasks.py) defines the Celery tasks:

- `process_document_task(job_id)` runs the ingestion pipeline;
- `export_batch_task(batch_id)` exports one batch;
- `export_domain_task(domain_id)` exports a domain;
- `recover_stale_jobs_task()` resubmits stale jobs.

`process_document_task()` first calls `claim_job()` to transition a queued job
with a Redis compare-and-set. It runs the async `process_document()` function, updates the batch status,
classifies failures, and retries transient failures with exponential backoff.

[`app/workers/job_control.py`](app/workers/job_control.py) manages:

- queue claims and heartbeat-based stale-job recovery;
- worker heartbeats through `heartbeat()`;
- stage progress through `update_stage()`;
- resumability through `update_checkpoint()`;
- terminal failure state through `finish_failed_job()`;
- stale-job recovery through `recover_stale_jobs()`;
- heartbeat wrapping through `run_with_heartbeat()`.

[`app/workers/errors.py`](app/workers/errors.py) distinguishes permanent and
transient failures with `classify_exception()` and protects logs/API responses
with `safe_error_message()`.

## 4. Format detection and parser selection

### Format detection

[`app/ingestion/format_detection.py`](app/ingestion/format_detection.py)
contains `detect_format()`. It considers the filename, MIME type, and file
content instead of trusting only the extension. `_decode_sample()` and
`_looks_like_html()` support content inspection.

### Parser registry

[`app/ingestion/extraction.py`](app/ingestion/extraction.py) builds the parser
registry with `build_parser_registry()`. `TextExtractionService` provides:

- `extract()` for a document-level extraction result;
- `parse_sections()` for bounded, section-by-section parsing;
- `_annotate_sections()` for extraction-quality metadata.

[`app/ingestion/parsers/base.py`](app/ingestion/parsers/base.py) defines the
shared parser contract:

- `ParserError` is the parser-specific error type;
- `ExtractedSection` represents one page, article, slide, or logical section;
- `ParsedDocument` represents the parser output stream;
- `DocumentParser` is the protocol every parser follows;
- `ParserRegistry.get()` selects a parser;
- `ParserRegistry.parse()` invokes the selected parser.

The parser registry currently includes:

| File | Responsibility |
|---|---|
| [`parsers/pdf.py`](app/ingestion/parsers/pdf.py) | PDF native extraction, page classification, OCR fallback, metadata, and tables |
| [`parsers/html.py`](app/ingestion/parsers/html.py) | HTML main-content extraction and sanitization |
| [`parsers/xml.py`](app/ingestion/parsers/xml.py) | Generic XML extraction |
| [`parsers/mediawiki.py`](app/ingestion/parsers/mediawiki.py) | MediaWiki XML dump extraction, including `.bz2` dumps |
| [`parsers/doc.py`](app/ingestion/parsers/doc.py) | Legacy Microsoft Word `.doc` files |
| [`parsers/docx.py`](app/ingestion/parsers/docx.py) | Microsoft Word `.docx` files |
| [`parsers/text.py`](app/ingestion/parsers/text.py) | Plain text and Markdown |
| [`parsers/image.py`](app/ingestion/parsers/image.py) | Image files routed through OCR |
| [`parsers/epub.py`](app/ingestion/parsers/epub.py) | EPUB books |
| [`parsers/rtf.py`](app/ingestion/parsers/rtf.py) | RTF documents |
| [`parsers/odt.py`](app/ingestion/parsers/odt.py) | OpenDocument text files |
| [`parsers/pptx.py`](app/ingestion/parsers/pptx.py) | PowerPoint presentations |
| [`parsers/xlsx.py`](app/ingestion/parsers/xlsx.py) | Excel workbooks |
| [`parsers/csv.py`](app/ingestion/parsers/csv.py) | CSV files |
| [`parsers/json.py`](app/ingestion/parsers/json.py) | JSON files |
| [`parsers/warc.py`](app/ingestion/parsers/warc.py) | Web ARChive files |
| [`parsers/encoding.py`](app/ingestion/parsers/encoding.py) | Charset detection and byte decoding |
| [`parsers/simple_formats.py`](app/ingestion/parsers/simple_formats.py) | Shared implementations for CSV, JSON, RTF, ODT, and EPUB |

Some format modules are intentionally small wrappers. Their actual shared
logic is in `simple_formats.py`.

## 5. The MediaWiki parser and legacy font handling

### MediaWiki parser

[`app/ingestion/parsers/mediawiki.py`](app/ingestion/parsers/mediawiki.py)
implements `MediaWikiParser.parse()`:

1. Opens normal XML or compressed `.bz2` input.
2. Streams XML with `xml.etree.ElementTree.iterparse()` rather than loading the
   entire dump into memory.
3. Finds each `<page>` element.
4. Extracts the page title and current revision.
5. Reads the revision text.
6. Calls `_clean_wikitext()` to remove templates, tags, and wiki markup.
7. Extracts headings from the original wikitext.
8. Emits one `ExtractedSection` per non-empty page.
9. Clears processed XML elements to keep memory use bounded.

The parser stores title, headings, revision ID, raw text, and an
`extraction_source` marker in section metadata.

### Legacy Indic PDF fonts

[`app/ingestion/legacy_fonts.py`](app/ingestion/legacy_fonts.py) handles a
specific PDF extraction risk: older Indian-language PDFs may use custom font
encodings instead of Unicode text. In that situation, text extracted from the
PDF can look like random Latin characters even though the page visually shows
Hindi or another Indic script.

The module contains:

- `_KNOWN_FAMILIES`, a conservative set of known legacy font-family patterns:
  Kruti Dev, DevLys, Chanakya, and Shusha;
- `detect_legacy_fonts(page)`, which inspects `page.get_fonts(full=True)` and
  returns evidence about suspicious fonts.

`detect_legacy_fonts(page)` deliberately does **not** mark a page as corrupted
just because a font family name matches. It also looks for custom or WinAnsi
encoding, or missing encoding evidence. Modern Identity-H/Identity-V Unicode
fonts are not treated as proof of corruption.

The result has this shape:

```python
{
    "suspected": True or False,
    "fonts": [{"family": "...", "encoding": "..."}],
    "reason": "known legacy Indic family with non-Unicode/custom encoding"
}
```

This detection is evidence used by the PDF extraction and quality-routing logic;
it does not itself convert the legacy encoding. The relevant tests are in
[`tests/test_legacy_fonts.py`](tests/test_legacy_fonts.py).

## 6. PDF extraction, page classification, and OCR

### PDF parser

[`app/ingestion/parsers/pdf.py`](app/ingestion/parsers/pdf.py) is the main PDF
parser. It uses PyMuPDF and the project OCR helpers to process each page. Its
responsibilities include:

- opening and validating PDFs;
- extracting native text;
- classifying page content;
- detecting unusable or suspicious native extraction;
- extracting tables;
- rendering images for OCR when necessary;
- preserving page metadata and extraction confidence;
- reporting extraction failures without losing the page audit record.

### Page classification

[`app/ingestion/page_classification.py`](app/ingestion/page_classification.py)
contains `classify_page()`. It returns a `PageClassification` object describing
whether a page is native-text, scanned, mixed, blank, tabular, or complex.
Reliable native pages can skip OCR; only scanned or unreliable pages are routed
to OCR.

### OCR

[`app/ingestion/ocr.py`](app/ingestion/ocr.py) provides:

- `_get_parser()` to load the configured OCR runtime;
- `_ocr_semaphore()` to limit OCR concurrency;
- `_validate_image()` to reject invalid image bytes;
- `should_ocr_image()` to decide whether OCR is appropriate;
- `_extract_ocria()` for the LiteParse/OCRia path;
- `_extract_tesseract()` for Tesseract;
- `extract_text()` as the public OCR entry point.

OCR is controlled by `OCR_ENABLED`, `OCR_LANGUAGES`, and `OCR_MAX_WORKERS`.
OCR confidence is preserved in section/page metadata where available.

### PDF document helpers

[`app/ingestion/document.py`](app/ingestion/document.py) contains lower-level
PDF helpers:

- `_open_pdf()` opens a PDF and applies project error handling;
- `inspect_pdf()` returns page count;
- `extract_native_page()` extracts text and page metadata;
- `render_page()` renders a page to an image;
- `extract_embedded_images()` extracts images;
- `_validate_page_number()` guards page access.

## 7. Section processing in `processing.py`

[`app/ingestion/processing.py`](app/ingestion/processing.py) is the central
document-processing pipeline. Its async `process_document(job_id)` function
does the following:

1. Reads the job and document from Redis.
2. Changes the document to `processing`.
3. Records the extraction stage as running.
4. Uses `TextExtractionService.parse_sections()` to stream sections.
5. Skips sections already present in the job checkpoint.
6. Validates and normalizes each section.
7. Builds a page record containing raw text, cleaned text, quality metadata,
   extraction method, page number, provenance, and processing version.
8. Redacts configured PII from normalized text.
9. Calculates a quality score.
10. Writes the page audit record to Parquet.
11. Segments valid text into sentence records.
12. Adds sentence batches to an in-memory pending queue.
13. Flushes batches through `persist_sentence_batches()`.
14. Updates exact/near-duplicate counts, checkpoints, stage statuses, and batch
    progress in Redis.
15. Records failures at page/section level so one bad section does not erase
    the rest of the document.
16. Completes or partially completes the document based on the section results.

The pipeline has explicit stages:

```text
ingestion -> extraction -> normalization -> segmentation
          -> deduplication -> persistence -> artifacts
```

The checkpoint contains completed section indexes. If a worker crashes, a later
attempt can skip completed sections and retry only unfinished work.

## 8. Text validation, normalization, and NLP

### Validation and normalization

[`app/ingestion/text_validation.py`](app/ingestion/text_validation.py) defines
`TextValidationResult` and `validate_text()`. It detects empty, whitespace-only,
and invalid text.

[`app/ingestion/normalization.py`](app/ingestion/normalization.py) defines
`NormalizationConfig` and `normalize_text()`. It performs configurable Unicode
and whitespace normalization while preserving meaningful text.

[`app/ingestion/text_pipeline.py`](app/ingestion/text_pipeline.py) combines the
two operations:

- `validate_and_normalize()` validates and cleans one section;
- `process_text()` creates sentence-level records with metadata.

### Language detection

[`app/ingestion/languages.py`](app/ingestion/languages.py) supports language
profiles and script-aware detection. Key functions/classes are:

- `LanguageProfile` describes one language;
- `LanguageDetection` stores the detected language and confidence;
- `register_language()` adds a profile;
- `normalize_unicode_text()` normalizes input;
- `script_counts()` and `script_language()` inspect writing systems;
- `detect_language_info()` returns detailed language information;
- `detect_language()` returns the compact language code.

The configured profiles include English, Hindi, Telugu, Tamil, Bengali, and
Marathi. The design allows additional profiles without changing persistence.

### Sentence segmentation

[`app/ingestion/chunks.py`](app/ingestion/chunks.py) contains language-aware
sentence splitting. Important functions include:

- `detect_language()` for segment-level hints;
- `_get_segmenter()` for the configured segmenter;
- `_split_script_aware()` for script-aware boundaries;
- `_split_telugu()` for Telugu-specific handling;
- `_split_paragraph()` for one paragraph;
- `merge_short_sentences()` for combining overly short fragments;
- `split_sentences()` as the main public splitter.

### NLP analysis

[`app/ingestion/nlp.py`](app/ingestion/nlp.py) provides `analyze_sentence()`
and supporting helpers for:

- code-switching detection;
- sentiment classification;
- tone classification;
- POS tagging;
- entity extraction;
- fallback behavior when optional NLP models are not available.

`analyze_sentence()` emits `gender` with one of `male`, `female`, or `none`.
It also retains `gender_representation` for backwards compatibility. These are
conservative, non-LLM fields. `gender_representation` uses these values:

- `female` when the sentence has explicit female pronouns, gender terms, or
  honorifics;
- `male` when it has explicit male pronouns, gender terms, or honorifics;
- `mixed` when both types of explicit cues occur;
- `unknown` when the sentence does not provide explicit evidence.

It does not infer gender from writing style, sentiment, tone, or a person's name.
The value is persisted in the `sentences` Parquet dataset and returned by the
document content API. This makes it possible to replace the local classifier
with an optional LLM-backed classifier later without changing the storage/API
field name. No LLM key is required for the current implementation.

## 9. Tables, images, assets, and quality

### Tables

[`app/ingestion/tables.py`](app/ingestion/tables.py) supports extraction and
normalization of PDF tables. Important functions include:

- `structured_table()` creates a table record;
- `normalize_cell()` cleans one cell;
- `normalize_table()` standardizes rows and columns;
- `is_valid_table()` rejects unusable tables;
- `table_signature()` identifies equivalent tables;
- `remove_duplicate_tables()` removes repeated table results;
- `extract_with_pdfplumber()` and `extract_with_pymupdf()` provide extraction
  backends;
- `extract_tables()` selects and combines extraction methods;
- `to_markdown()` converts a table to Markdown;
- `extract_pdf_tables()` extracts tables for a PDF page/document.

### Images and assets

[`app/ingestion/assets.py`](app/ingestion/assets.py) contains
`extract_assets()`, which extracts document assets and associates them with the
document record. Image-specific parsing is handled by
[`app/ingestion/parsers/image.py`](app/ingestion/parsers/image.py).

### Extraction quality

[`app/ingestion/extraction_quality.py`](app/ingestion/extraction_quality.py)
defines `ExtractionQuality` and `assess_text()`. It creates quality metadata
for extracted sections.

[`app/ingestion/textquality.py`](app/ingestion/textquality.py) provides deeper
script-quality checks:

- `script_shares()` measures writing-system proportions;
- `telugu_share()` measures Telugu text;
- `_quality_flags()` detects suspicious patterns;
- `native_text_quality()` returns quality details;
- `native_text_looks_garbled()` identifies likely broken native extraction.

[`app/ingestion/quality.py`](app/ingestion/quality.py) contains `score_text()`,
which combines text and OCR signals into an explainable score.

## 10. PII, provenance, and persistence

### PII redaction

[`app/ingestion/pii.py`](app/ingestion/pii.py) defines `PiiResult` and
`redact_pii()`. When enabled, it replaces configured sensitive values with
conservative placeholders and records redaction counts. Raw extraction and
redacted training text remain separate.

### Provenance and licensing

[`app/ingestion/provenance.py`](app/ingestion/provenance.py) contains:

- `validate_license()` for allowlist/restricted-license decisions;
- `build_provenance()` for immutable source metadata;
- `LicenseDecision` for the result of license evaluation.

Provenance is attached to document, page, and sentence records.

### Sentence persistence

[`app/ingestion/persistence.py`](app/ingestion/persistence.py) contains
`persist_sentence_batch()` and `persist_sentence_batches()`. It:

- creates sentence records;
- claims exact duplicate ownership in Redis;
- creates duplicate references instead of writing repeated canonical content;
- calculates near-duplicate candidates;
- appends canonical records and references to Parquet;
- returns persistence counts used to update document and batch status.

Supporting helpers include `_claim_exact()`, `_claim_near()`, `_reference()`,
`_dedup_key()`, `_sha1()`, `_sha256()`, and `_chunk_index()`.

## 11. Durable Parquet storage and exports

[`app/core/parquet_schema.py`](app/core/parquet_schema.py) defines versioned
schemas through `schema_for()`. It also provides JSON-safe conversion,
schema-row conversion, and `validate_schema()`.

[`app/core/parquet_store.py`](app/core/parquet_store.py) provides the
`ParquetStore` class:

- `append()` writes records as new Parquet parts;
- `append_unique()` writes only records not already present by key;
- `rows()`, `iter_rows()`, `find()`, and `filter()` read datasets;
- `compact()` combines small parts;
- `integrity_report()` checks storage integrity;
- `cleanup_temporary_files()` removes abandoned temporary files;
- atomic temporary writes keep individual Parquet parts readable while workers write.

[`app/ingestion/export.py`](app/ingestion/export.py) contains:

- `export_batch()` for one batch;
- `export_domain()` for one domain;
- `_export()` for shared export orchestration;
- `export_stream()` for streaming JSONL/CSV output;
- `_export_eligible()` for license and quality eligibility checks.

## 12. Domains and document metadata

[`app/core/domains.py`](app/core/domains.py) defines `DomainConfig` and the
built-in profiles. `create_domain()`, `get_domain_config()`,
`is_supported_domain()`, `require_supported_domain()`, and `domain_metadata()`
control domain behavior.

Parsing, normalization, segmentation, deduplication, and persistence are shared
across domains. A domain mainly supplies defaults such as language, allowed
languages, extraction profile, quality profile, and version metadata.

[`app/models/entities.py`](app/models/entities.py) contains domain/application
data models used by the API and service layers.

## 13. API read and control endpoints

The API route modules are:

| File | Main purpose |
|---|---|
| [`routes/upload.py`](app/api/routes/upload.py) | Single-file and legacy batch upload |
| [`routes/batches.py`](app/api/routes/batches.py) | Domain-scoped upload batches and batch status/errors |
| [`routes/documents.py`](app/api/routes/documents.py) | Documents, pages, content, tables, images, and metadata |
| [`routes/processing.py`](app/api/routes/processing.py) | Job listing, job details, retry, and document status |
| [`routes/domains.py`](app/api/routes/domains.py) | Domain listing, creation, and details |
| [`routes/sources.py`](app/api/routes/sources.py) | URL and Wikipedia ingestion |
| [`routes/exports.py`](app/api/routes/exports.py) | Batch/domain export requests and export status |
| [`routes/search.py`](app/api/routes/search.py) | Sentence search |
| [`routes/health.py`](app/api/routes/health.py) | Liveness and readiness checks |
| [`routes/metrics.py`](app/api/routes/metrics.py) | Metrics and statistics |
| [`schemas/responses.py`](app/api/schemas/responses.py) | Response models used by the API |

## 14. Web interface

The browser client is in [`web/`](web/):

- [`web/index.html`](web/index.html) defines the page structure;
- [`web/app.js`](web/app.js) uploads files, polls status, and renders results;
- [`web/style.css`](web/style.css) contains the user-interface styling.

The UI is served by FastAPI's `StaticFiles` mount in `app/main.py`.

## 15. Search and optional embeddings

[`app/search/embeddings.py`](app/search/embeddings.py) provides embedding/search
support. Sentence records are persisted independently of the optional embedding
feature, so ingestion can operate without an embedding model.

## 16. Technology stack

### Runtime and API

- **Python 3.11 or newer** — application language.
- **FastAPI** — asynchronous HTTP API and OpenAPI documentation.
- **Uvicorn** — ASGI server.
- **Pydantic Settings** — environment-based configuration.
- **python-multipart** — multipart file uploads.

### Queue and state

- **Celery** — asynchronous document and export tasks.
- **Redis** — task broker and mutable workflow state.
- **psutil** — worker/resource information used for autoscaling decisions.

### Document extraction

- **PyMuPDF** — PDF opening, native text, fonts, rendering, and images.
- **LiteParse/OCRia** — configured PDF/OCR extraction path.
- **pytesseract** — Tesseract OCR fallback.
- **Pillow** — image validation and image handling.
- **pdfplumber** — table extraction backend.
- **python-docx** — DOCX content extraction.
- **openpyxl** — XLSX workbook extraction.
- **warcio** — WARC parsing.
- **mwparserfromhell** — MediaWiki markup cleanup.
- **BeautifulSoup4** — sanitized HTML parsing.
- **trafilatura** — HTML main-content extraction when available.
- **charset-normalizer** — character encoding detection.
- **defusedxml** — safer XML parsing.

### Text and NLP

- **langdetect** — language detection fallback/support.
- **pysbd** — sentence boundary detection.
- **NLTK** — NLP utilities and tokenization support.
- **NumPy** — numerical operations, including similarity helpers.

### Storage and serialization

- **Apache Arrow / PyArrow** — Parquet schemas, tables, and durable datasets.
- **orjson** — fast JSON serialization.
- **SHA-1/SHA-256 hashing** — stable IDs, integrity, and duplicate detection.

### Development and testing

- **pytest** — automated tests.
- **pytest-asyncio** — async test support.
- **httpx** — API/client testing.
- **Ruff** — linting and formatting checks.

## 17. Configuration and important environment variables

Configuration is defined in [`app/core/config.py`](app/core/config.py) and
loaded from `.env`.

| Variable | Purpose |
|---|---|
| `UPLOAD_DIR` | Source-file location |
| `ARTIFACT_DIR` | Generated artifacts |
| `PARQUET_DIR` | Durable Parquet root |
| `REDIS_URL` | Redis connection |
| `QUEUE_BACKEND` | Must be `celery` in the supported runtime |
| `CELERY_WORKER_CONCURRENCY` | Minimum Celery worker concurrency |
| `MAX_PAGE_WORKERS` | Page-processing concurrency setting |
| `OCR_ENABLED` | Enables/disables OCR |
| `OCR_LANGUAGES` | OCR language list |
| `OCR_MAX_WORKERS` | OCR concurrency limit |
| `MAX_UPLOAD_BYTES` | Maximum upload size |
| `DEDUP_MIN_WORDS` | Minimum text length for exact deduplication |
| `NEAR_DUPLICATE_DETECTION` | Enables approximate duplicate tracking |
| `PERSISTENCE_BATCH_SIZE` | Maximum sentence batch size |
| `JOB_MAX_ATTEMPTS` | Maximum transient retry attempts |
| `API_AUTH_ENABLED` | Enables API authentication |
| `API_KEYS` | API keys loaded from environment |
| `CORS_ORIGINS` | Allowed browser origins |
| `LICENSE_ALLOWLIST` | Allowed licenses for export |
| `QUARANTINE_UNKNOWN_LICENSE` | Holds records with unknown licenses |

## 18. Tests and what they protect

Tests are under [`tests/`](tests/). The most relevant groups are:

| Test file | Coverage |
|---|---|
| [`test_project_flow.py`](tests/test_project_flow.py) | End-to-end project flow |
| [`test_upload_validation.py`](tests/test_upload_validation.py) | Upload validation and rejection behavior |
| [`test_extraction.py`](tests/test_extraction.py) | Parser and extraction service behavior |
| [`test_parsers.py`](tests/test_parsers.py) | Format-specific parser behavior |
| [`test_page_extraction.py`](tests/test_page_extraction.py) | PDF page extraction and routing |
| [`test_ocr.py`](tests/test_ocr.py) | OCR decisions and extraction |
| [`test_legacy_fonts.py`](tests/test_legacy_fonts.py) | Legacy Indic font detection |
| [`test_extraction_quality.py`](tests/test_extraction_quality.py) | Extraction quality assessment |
| [`test_text_validation.py`](tests/test_text_validation.py) | Text validation |
| [`test_sentence_processor.py`](tests/test_sentence_processor.py) | Text pipeline and sentence records |
| [`test_nlp.py`](tests/test_nlp.py) | NLP analysis |
| [`test_indic_languages.py`](tests/test_indic_languages.py) | Indic language detection |
| [`test_telugu.py`](tests/test_telugu.py) | Telugu-specific segmentation/quality behavior |
| [`test_deduplication.py`](tests/test_deduplication.py) | Hashing and similarity |
| [`test_deduplication_db.py`](tests/test_deduplication_db.py) | Persistent duplicate handling |
| [`test_storage_integrity.py`](tests/test_storage_integrity.py) | Parquet and storage integrity |
| [`test_export.py`](tests/test_export.py) | Batch/domain export behavior |
| [`test_table_markdown.py`](tests/test_table_markdown.py) | Table normalization and Markdown output |
| [`test_security.py`](tests/test_security.py) | Authentication and request security |
| [`test_worker_errors.py`](tests/test_worker_errors.py) | Failure classification and worker retry behavior |

Run the suite with:

```bash
python3 -m pytest
```

## 19. Final result of a successful ingestion

After successful processing:

- the Redis document record is marked completed;
- the job has completed stage statuses and checkpoints;
- page records exist in the Parquet `pages` dataset;
- canonical sentence records exist in `sentences`;
- exact duplicates are represented in `duplicates`;
- near-duplicate candidates are represented in `near_duplicates`;
- extracted tables and images are available when present;
- quality, language, PII, provenance, and extraction-method metadata are
  preserved;
- batch-level counters and status are updated;
- clients can retrieve status and content through the API;
- eligible records can be exported as JSONL or CSV.

