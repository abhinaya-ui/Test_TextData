"""Safe, bounded validation for uploaded source documents."""

from __future__ import annotations

import mimetypes
import zipfile
from html.parser import HTMLParser
from pathlib import Path
from xml.etree import ElementTree as StdElementTree

from app.ingestion.format_detection import EXTENSION_TO_FORMAT, detect_format

SUPPORTED_EXTENSIONS = {
        ".pdf", ".html", ".htm", ".xml", ".doc", ".docx", ".txt", ".md", ".csv", ".json",
    ".rtf", ".odt", ".epub", ".pptx", ".xlsx", ".png", ".jpg", ".jpeg", ".tif", ".tiff", ".warc", ".bz2",
}
MAX_FILE_SIZE = 50 * 1024 * 1024


class FileValidationError(ValueError):
    """Raised when an uploaded file is not safe to ingest."""


def validate_file(
    path: str | Path,
    filename: str,
    max_size: int | None = MAX_FILE_SIZE,
    declared_mime_type: str | None = None,
) -> str:
    file_path = Path(path)
    if not filename or Path(filename).name != filename or any(
        character in filename for character in ("/", "\\", "\x00")
    ) or any(ord(character) < 32 for character in filename):
        raise FileValidationError("Unsafe filename")
    suffix = Path(filename).suffix.lower()
    if suffix not in SUPPORTED_EXTENSIONS:
        raise FileValidationError(f"Unsupported file format: {suffix or 'unknown'}")
    if not file_path.is_file():
        raise FileValidationError("Uploaded file does not exist")
    size = file_path.stat().st_size
    if size == 0:
        raise FileValidationError("Uploaded file is empty")
    if max_size and max_size > 0 and size > max_size:
        raise FileValidationError(f"Uploaded file exceeds the {max_size} byte limit")
    with file_path.open("rb") as stream:
        header = stream.read(4096)

    try:
        source_type = detect_format(filename, path=file_path)
    except (OSError, ValueError, zipfile.BadZipFile) as exc:
        raise FileValidationError(str(exc)) from exc

    expected_type = EXTENSION_TO_FORMAT[suffix]
    if not (expected_type == "xml" and source_type == "mediawiki") and source_type != expected_type:
        raise FileValidationError(
            f"File content ({source_type}) does not match extension {suffix} ({expected_type})"
        )

    allowed_mimes = {
        "pdf": {"application/pdf"},
        "html": {"text/html", "application/xhtml+xml"},
        "xml": {"application/xml", "text/xml"},
        "doc": {"application/msword"},
        "docx": {"application/vnd.openxmlformats-officedocument.wordprocessingml.document"},
        "txt": {"text/plain", "text/markdown"},
        "csv": {"text/csv", "text/plain"}, "json": {"application/json", "text/plain"},
        "rtf": {"application/rtf", "text/rtf"}, "odt": {"application/vnd.oasis.opendocument.text"},
        "epub": {"application/epub+zip"}, "pptx": {"application/vnd.openxmlformats-officedocument.presentationml.presentation"},
        "xlsx": {"application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"},
        "image": {"image/png", "image/jpeg", "image/tiff"}, "warc": {"application/warc", "application/octet-stream"},
        "mediawiki": {"application/xml", "application/x-bzip2", "application/octet-stream"},
    }
    if declared_mime_type and declared_mime_type not in {"application/octet-stream", "binary/octet-stream"}:
        if declared_mime_type not in allowed_mimes[source_type]:
            raise FileValidationError(
                f"Declared MIME type {declared_mime_type!r} does not match {source_type} content"
            )

    if source_type == "mediawiki" and suffix == ".xml":
        try:
            from defusedxml import ElementTree
            with file_path.open("rb") as stream:
                next((event for event, element in ElementTree.iterparse(stream, events=("start",)) if element.tag.endswith("mediawiki")), None)
        except Exception as exc:
            raise FileValidationError(f"Malformed MediaWiki XML: {exc}") from exc
    elif source_type == "xml":
        try:
            try:
                from defusedxml import ElementTree
            except ImportError:
                ElementTree = StdElementTree
            with file_path.open("rb") as stream:
                for _, element in ElementTree.iterparse(stream, events=("end",)):
                    element.clear()
        except Exception as exc:
            raise FileValidationError(f"Malformed XML: {exc}") from exc
    elif source_type == "html":
        try:
            _validate_html(file_path)
        except Exception as exc:
            raise FileValidationError(f"Malformed HTML: {exc}") from exc
    elif source_type in {"docx", "odt", "epub", "pptx", "xlsx"}:
        _validate_zip_container(file_path, max_size or MAX_FILE_SIZE)
    if source_type == "docx":
        try:
            _validate_docx_xml(file_path)
        except Exception as exc:
            raise FileValidationError(f"Malformed DOCX: {exc}") from exc
    elif source_type == "txt" and not _is_readable_text(header):
        raise FileValidationError("Text file is not readable")
    elif source_type == "image":
        try:
            from PIL import Image
            Image.MAX_IMAGE_PIXELS = min(getattr(Image, "MAX_IMAGE_PIXELS", 89_478_485) or 89_478_485, 100_000_000)
            with Image.open(file_path) as image:
                width, height = image.size
                if width * height > 100_000_000:
                    raise ValueError("Image dimensions exceed the safe pixel limit")
                image.verify()
        except Exception as exc:
            raise FileValidationError(f"Invalid image file: {type(exc).__name__}") from exc

    return _mime_for(source_type, filename)


def _is_readable_text(sample: bytes) -> bool:
    for encoding in ("utf-8-sig", "utf-16", "cp1252", "latin-1"):
        try:
            decoded = sample.decode(encoding)
            controls = sum(1 for char in decoded if ord(char) < 32 and char not in "\n\r\t")
            return controls / max(1, len(decoded)) < 0.02
        except UnicodeDecodeError:
            continue
    return False


class _HTMLContentParser(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.has_tag = False
        self.has_text = False

    def handle_starttag(self, _tag, _attrs):
        self.has_tag = True

    def handle_startendtag(self, _tag, _attrs):
        self.has_tag = True

    def handle_data(self, data):
        if data.strip():
            self.has_text = True


def _validate_html(path: Path) -> None:
    parser = _HTMLContentParser()
    with path.open("rb") as stream:
        while chunk := stream.read(1024 * 1024):
            parser.feed(chunk.decode("utf-8", errors="replace"))
    parser.close()
    if not parser.has_tag or not parser.has_text:
        raise ValueError("HTML contains no readable content")


def _validate_docx_xml(path: Path) -> None:
    try:
        from defusedxml import ElementTree
    except ImportError:
        ElementTree = StdElementTree
    with zipfile.ZipFile(path) as archive:
        for name in ("[Content_Types].xml", "word/document.xml"):
            ElementTree.fromstring(archive.read(name))


def _validate_zip_container(path: Path, max_size: int) -> None:
    """Reject traversal, excessive members, and decompression bombs before parsing."""
    with zipfile.ZipFile(path) as archive:
        infos = archive.infolist()
        if len(infos) > 10_000:
            raise FileValidationError("Archive contains too many members")
        total = 0
        for info in infos:
            name = info.filename.replace("\\", "/")
            if name.startswith("/") or any(part in {"", ".", ".."} for part in name.split("/")):
                raise FileValidationError("Archive contains an unsafe path")
            total += max(0, int(info.file_size))
            if info.compress_size and info.file_size / info.compress_size > 1000:
                raise FileValidationError("Archive member compression ratio is unsafe")
            if total > max(1, max_size) * 10:
                raise FileValidationError("Archive uncompressed size exceeds the safe limit")


def _mime_for(source_type: str, filename: str) -> str:
    known = {
        "pdf": "application/pdf",
        "html": "text/html",
        "xml": "application/xml",
        "doc": "application/msword",
        "docx": "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        "txt": "text/plain",
        "csv": "text/csv", "json": "application/json", "rtf": "application/rtf",
        "odt": "application/vnd.oasis.opendocument.text", "epub": "application/epub+zip",
        "pptx": "application/vnd.openxmlformats-officedocument.presentationml.presentation",
        "xlsx": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        "image": mimetypes.guess_type(filename)[0] or "image/*", "warc": "application/warc",
        "mediawiki": "application/xml",
    }
    return known.get(source_type) or mimetypes.guess_type(filename)[0] or "application/octet-stream"
