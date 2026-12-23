"""Bounded, format-independent visual asset extraction and OCR persistence."""
from __future__ import annotations

import hashlib
import mimetypes
import urllib.parse
import urllib.request
import zipfile
from pathlib import Path
from typing import Iterable

from app.core.config import get_settings, resolve_storage_path
from app.core.metrics import metrics
from app.core.parquet_store import store
from app.ingestion.deduplication import stable_id
from app.ingestion.languages import get_language_profile
from app.ingestion.ocr import extract_text, should_ocr_image
from app.ingestion.tables import extract_with_pymupdf, structured_table

EXTRACTION_VERSION = "visual-assets-v1"
CLASSIFICATIONS = {"native_text", "scanned", "hybrid", "text_image", "chart", "diagram",
                   "photograph", "table", "decorative", "blank", "unreadable"}


def _hash(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _language(document: dict) -> tuple[str | None, str | None]:
    metadata = document.get("metadata") or {}
    value = metadata.get("language") or document.get("language")
    profile = get_language_profile(value) if value else None
    mapping = (profile.ocr_engine_mappings.get(get_settings().ocr_engine)
               if profile else None)
    return value, mapping


def _image_type(width: int, height: int, *, text: str = "", page_type: str | None = None) -> str:
    if page_type in CLASSIFICATIONS:
        return page_type
    if not text and width * height < 2500:
        return "decorative"
    if text:
        return "text_image"
    ratio = width / max(height, 1)
    return "photograph" if 0.45 < ratio < 2.2 else "diagram"


def _asset(document: dict, data: bytes, *, index: int, page_number: int | None,
           page_id: str | None, extension: str, width: int, height: int,
           image_type: str, bbox=None, ocr: dict | None = None,
           disposition: str = "processed", error: str | None = None) -> dict:
    settings = get_settings()
    document_id = document["document_id"]
    checksum = _hash(data)
    image_id = stable_id("image", document_id, page_number or 0, index, checksum)
    folder = settings.artifact_dir / document_id / "images"
    folder.mkdir(parents=True, exist_ok=True)
    ext = extension.lstrip(".").lower() or "bin"
    artifact = folder / f"{image_id}.{ext}"
    if not artifact.exists():
        artifact.write_bytes(data)
    language, ocr_language = _language(document)
    ocr = ocr or {}
    return {
        "record_id": image_id, "image_id": image_id, "document_id": document_id,
        "batch_id": document.get("batch_id"), "domain_id": document.get("domain_id"),
        "language": language or "unknown", "page_id": page_id or f"{document_id}-section-{page_number or 1}",
        "page_number": page_number, "image_index": index, "file_path": str(artifact),
        "artifact_uri": str(artifact), "format": ext, "mime_type": mimetypes.types_map.get("." + ext),
        "checksum": checksum, "source_hash": checksum, "bounding_box": bbox,
        "width": width, "height": height, "image_type": image_type,
        "ocr_engine": ocr.get("engine"), "ocr_language": ocr.get("language") or ocr_language or language,
        "ocr_confidence": ocr.get("confidence"), "ocr_text": ocr.get("text", ""),
        "ocr_status": ocr.get("status", "not_attempted"), "ocr_error": ocr.get("error") or error,
        "caption": None, "caption_provenance": None, "extraction_version": EXTRACTION_VERSION,
        "status": "completed" if disposition == "processed" else disposition,
        "disposition": disposition, "error": error or ocr.get("error"),
        "source_lineage": {"document_id": document_id, "page_number": page_number,
                           "image_id": image_id, "checksum": checksum},
        "_partition_scope": "batches" if document.get("batch_id") else "documents",
    }


def _ocr(data: bytes, document: dict, *, page_type: str) -> dict:
    language, mapping = _language(document)
    settings = get_settings()
    if not should_ocr_image(data, settings.ocr_min_image_side, settings.ocr_min_image_pixels):
        return {"status": "skipped", "engine": settings.ocr_engine, "language": mapping,
                "text": "", "confidence": None, "error": "below OCR size/content threshold"}
    if language and not mapping and settings.ocr_engine == "tesseract":
        return {"status": "quarantined", "engine": "tesseract", "language": language,
                "text": "", "confidence": None, "error": "no OCR mapping registered for language"}
    try:
        text, confidence = extract_text(data, languages=mapping or settings.tesseract_languages,
                                        engine=settings.ocr_engine,
                                        min_confidence=float(getattr(settings, "ocr_min_confidence", 0.20)))
        if not text.strip():
            return {"status": "quarantined", "engine": settings.ocr_engine, "language": mapping,
                    "text": "", "confidence": confidence, "error": "OCR returned empty text"}
        return {"status": "completed", "engine": settings.ocr_engine, "language": mapping,
                "text": text, "confidence": confidence}
    except Exception as exc:
        return {"status": "quarantined", "engine": settings.ocr_engine, "language": mapping,
                "text": "", "confidence": None, "error": f"{type(exc).__name__}: {exc}"}


def _record_tables(document: dict, tables: Iterable[dict]) -> list[dict]:
    result = []
    for index, table in enumerate(tables, 1):
        page = int(table.get("page_number") or 1)
        record = {**table, "record_id": stable_id("table", document["document_id"], page,
                                                     table.get("table_index", index)),
                  "document_id": document["document_id"], "batch_id": document.get("batch_id"),
                  "domain_id": document.get("domain_id"), "language": _language(document)[0] or "unknown",
                  "page_id": table.get("page_id") or f"{document['document_id']}-section-{page}",
                  "status": table.get("status", "completed"), "source_lineage": {
                      "document_id": document["document_id"], "page_number": page},
                  "_partition_scope": "batches" if document.get("batch_id") else "documents"}
        result.append(record)
    return result


def persist_structured_tables(document: dict, tables: Iterable[dict], page_number: int = 1) -> int:
    """Persist parser-produced tables using the same stable identity as PDF tables."""
    values = list(tables)
    if not values:
        return 0
    prepared = []
    for index, table in enumerate(values, 1):
        item = {"page_number": table.get("page_number") or page_number,
                "table_index": table.get("table_index") or index, **table}
        prepared.extend(_record_tables(document, [item]))
    return len(store.append_unique("tables", prepared, ("record_id",)))


def _pdf_assets(document: dict) -> tuple[list[dict], list[dict]]:
    import pymupdf
    settings = get_settings()
    images: list[dict] = []
    tables: list[dict] = []
    with pymupdf.open(resolve_storage_path(document["file_path"])) as pdf:
        for page_number, page in enumerate(pdf, 1):
            page_id = f"{document['document_id']}-section-{page_number}"
            native = page.get_text("text", sort=True) or ""
            drawings = page.get_cdrawings()
            if settings.extract_tables and drawings:
                try:
                    for index, rows in enumerate(extract_with_pymupdf(page), 1):
                        tables.append(_record_tables(document, [structured_table(
                            rows, page_number=page_number, table_index=index, source="pymupdf")])[0])
                except Exception as exc:
                    tables.append(_record_tables(document, [{"page_number": page_number,
                        "table_index": 1, "source": "pymupdf", "rows": [], "columns": 0,
                        "raw_text": "", "status": "failed", "error": f"{type(exc).__name__}: {exc}"}])[0])
            if not settings.extract_images:
                continue
            embedded = list(page.get_images(full=True))
            if not native.strip() and not embedded:
                # A scanned page is itself a visual asset. Its OCR is recorded
                # once here; sentence generation remains owned by the parser.
                data = page.get_pixmap(dpi=settings.ocr_dpi, alpha=False).tobytes("png")
                with __import__("PIL.Image", fromlist=["Image"]).open(__import__("io").BytesIO(data)) as image:
                    result = _ocr(data, document, page_type="scanned")
                    images.append(_asset(document, data, index=1, page_number=page_number,
                                         page_id=page_id, extension="png", width=image.width,
                                         height=image.height, image_type="scanned", ocr=result))
            for index, info in enumerate(embedded, 1):
                try:
                    extracted = pdf.extract_image(info[0])
                    data = extracted["image"]
                    width, height, ext = extracted["width"], extracted["height"], extracted["ext"]
                    result = _ocr(data, document, page_type="text_image")
                    images.append(_asset(document, data, index=index, page_number=page_number,
                                         page_id=page_id, extension=ext, width=width, height=height,
                                         image_type=_image_type(width, height, text=result.get("text", "")),
                                         ocr=result, disposition="processed" if result["status"] == "completed" else result["status"]))
                except Exception as exc:
                    images.append(_asset(document, b"", index=index, page_number=page_number,
                                         page_id=page_id, extension="bin", width=0, height=0,
                                         image_type="unreadable", disposition="quarantined",
                                         error=f"{type(exc).__name__}: {exc}"))
    return images, tables


def _zip_media(document: dict, prefix: str) -> list[tuple[int, bytes, str]]:
    output = []
    with zipfile.ZipFile(resolve_storage_path(document["file_path"])) as archive:
        for index, name in enumerate(sorted(n for n in archive.namelist() if n.startswith(prefix)), 1):
            data = archive.read(name)
            output.append((index, data, Path(name).suffix.lstrip(".") or "bin"))
    return output


def extract_visual_assets(document: dict) -> dict:
    """Extract every supported format's images/tables and persist dispositions."""
    source_type = document.get("source_type")
    images: list[dict] = []
    tables: list[dict] = []
    path = resolve_storage_path(document["file_path"])
    if source_type == "pdf":
        images, tables = _pdf_assets(document)
    elif source_type == "docx":
        for index, data, ext in _zip_media(document, "word/media/"):
            from PIL import Image
            try:
                with Image.open(__import__("io").BytesIO(data)) as image:
                    result = _ocr(data, document, page_type="text_image")
                    images.append(_asset(document, data, index=index, page_number=1,
                        page_id=f"{document['document_id']}-section-1", extension=ext,
                        width=image.width, height=image.height, image_type=_image_type(image.width, image.height, text=result.get("text", "")), ocr=result,
                        disposition="processed" if result["status"] == "completed" else result["status"]))
            except Exception as exc:
                images.append(_asset(document, data, index=index, page_number=1, page_id=f"{document['document_id']}-section-1",
                    extension=ext, width=0, height=0, image_type="unreadable", disposition="quarantined", error=f"{type(exc).__name__}: {exc}"))
    elif source_type == "pptx":
        for index, data, ext in _zip_media(document, "ppt/media/"):
            from PIL import Image
            try:
                with Image.open(__import__("io").BytesIO(data)) as image:
                    result = _ocr(data, document, page_type="text_image")
                    images.append(_asset(document, data, index=index, page_number=None, page_id=None, extension=ext,
                        width=image.width, height=image.height, image_type=_image_type(image.width, image.height, text=result.get("text", "")), ocr=result,
                        disposition="processed" if result["status"] == "completed" else result["status"]))
            except Exception as exc:
                images.append(_asset(document, data, index=index, page_number=None, page_id=None, extension=ext,
                    width=0, height=0, image_type="unreadable", disposition="quarantined", error=f"{type(exc).__name__}: {exc}"))
    elif source_type == "image":
        data = path.read_bytes()
        from PIL import Image
        with Image.open(__import__("io").BytesIO(data)) as image:
            for frame in range(getattr(image, "n_frames", 1)):
                image.seek(frame)
                frame_data = __import__("io").BytesIO()
                image.convert("RGB").save(frame_data, format="PNG")
                payload = frame_data.getvalue()
                result = _ocr(payload, document, page_type="scanned")
                images.append(_asset(document, payload, index=frame + 1, page_number=frame + 1,
                    page_id=f"{document['document_id']}-section-{frame + 1}", extension="png",
                    width=image.width, height=image.height, image_type="scanned", ocr=result,
                    disposition="processed" if result["status"] == "completed" else result["status"]))
    elif source_type == "html":
        from bs4 import BeautifulSoup
        soup = BeautifulSoup(path.read_bytes(), "html.parser")
        for index, node in enumerate(soup.find_all("img"), 1):
            src = node.get("src") or ""
            parsed = urllib.parse.urlparse(src)
            try:
                if parsed.scheme in {"http", "https"}:
                    if not getattr(get_settings(), "allow_remote_assets", False):
                        raise PermissionError("remote HTML assets are disabled by configuration")
                    if parsed.username or parsed.password or parsed.hostname in {"localhost", "127.0.0.1", "::1"}:
                        raise PermissionError("unsafe HTML asset URL")
                    request = urllib.request.Request(src, headers={"User-Agent": "pdf-ingestion/1.0"})
                    with urllib.request.urlopen(request, timeout=10) as response:
                        data = response.read(20 * 1024 * 1024 + 1)
                    if len(data) > 20 * 1024 * 1024:
                        raise ValueError("HTML image exceeds 20 MiB limit")
                else:
                    data = (path.parent / urllib.parse.unquote(parsed.path)).read_bytes()
                from PIL import Image
                with Image.open(__import__("io").BytesIO(data)) as image:
                    result = _ocr(data, document, page_type="text_image")
                    images.append(_asset(document, data, index=index, page_number=1, page_id=f"{document['document_id']}-section-1",
                        extension=Path(parsed.path).suffix or ".bin", width=image.width, height=image.height,
                        image_type=_image_type(image.width, image.height, text=result.get("text", "")), ocr=result,
                        disposition="processed" if result["status"] == "completed" else result["status"]))
            except Exception as exc:
                images.append(_asset(document, b"", index=index, page_number=1, page_id=f"{document['document_id']}-section-1",
                    extension="bin", width=0, height=0, image_type="unreadable", disposition="quarantined", error=f"{type(exc).__name__}: {exc}"))
    if images:
        settings = get_settings()
        scope = getattr(settings, "dedup_scope", "global")
        for image in images:
            canonical = store.find("images", checksum=image.get("checksum"))
            if canonical and canonical.get("record_id") != image.get("record_id"):
                image["duplicate_of"] = canonical.get("record_id")
                image["deduplication_status"] = "duplicate_binary"
                image["dedup_scope"] = scope
                image["disposition"] = "duplicate_binary"
            else:
                image["deduplication_status"] = "canonical"
                image["dedup_scope"] = scope
        store.append_unique("images", images, ("record_id",))
    if tables:
        store.append_unique("tables", tables, ("record_id",))
    return {"images": len(images), "tables": len(tables), "version": EXTRACTION_VERSION}

