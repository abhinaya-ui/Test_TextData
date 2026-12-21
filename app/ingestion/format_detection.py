"""Content-aware format detection shared by upload and parser selection."""

from pathlib import Path
import zipfile


EXTENSION_TO_FORMAT = {
    ".pdf": "pdf", ".html": "html", ".htm": "html", ".xml": "xml",
    ".doc": "doc", ".docx": "docx", ".txt": "txt", ".md": "txt",
}
EXTENSION_TO_FORMAT.update({
    ".csv": "csv", ".json": "json", ".rtf": "rtf", ".odt": "odt", ".epub": "epub",
    ".pptx": "pptx", ".xlsx": "xlsx", ".png": "image", ".jpg": "image", ".jpeg": "image",
    ".tif": "image", ".tiff": "image", ".warc": "warc", ".bz2": "mediawiki",
})


def detect_format(
    filename: str,
    mime_type: str | None = None,
    *,
    path: str | Path | None = None,
) -> str:
    """Detect a parser type using content when a file path is available."""
    suffix = Path(filename).suffix.lower()
    if path is not None:
        file_path = Path(path)
        with file_path.open("rb") as stream:
            header = stream.read(4096)

        if header.startswith(b"%PDF-"):
            return "pdf"
        # OLE compound files are identified by the first four bytes.  Some
        # upload adapters expose only a short prefix during validation.
        if header.startswith(b"\xd0\xcf\x11\xe0"):
            return "doc"
        if suffix in {".png", ".jpg", ".jpeg", ".tif", ".tiff"}:
            return "image"
        if zipfile.is_zipfile(file_path):
            with zipfile.ZipFile(file_path) as archive:
                names = set(archive.namelist())
            if "[Content_Types].xml" in names and "word/document.xml" in names:
                return "docx"
            if "xl/workbook.xml" in names:
                return "xlsx"
            if "ppt/presentation.xml" in names:
                return "pptx"
            if "mimetype" in names and "META-INF/container.xml" in names:
                return "epub"
            if "mimetype" in names and "content.xml" in names:
                return "odt"

        sample = _decode_sample(header).lstrip().lower()
        if b"<mediawiki" in sample[:4096] or b"<mediawiki:" in sample[:4096]:
            return "mediawiki"
        if sample.startswith(b"<?xml") or (suffix == ".xml" and sample.startswith(b"<")):
            return "xml"
        if _looks_like_html(sample) or (suffix in {".html", ".htm"} and sample.startswith(b"<")):
            return "html"
        if suffix == ".bz2":
            return "mediawiki"
        if suffix in EXTENSION_TO_FORMAT and suffix not in {".pdf", ".doc", ".docx"}:
            return EXTENSION_TO_FORMAT[suffix]
        if suffix in {".txt", ".md"} or (mime_type and mime_type.startswith("text/")):
            return "txt"
        raise ValueError(f"Unsupported or unrecognised document content: {filename}")

    detected = EXTENSION_TO_FORMAT.get(suffix)
    if detected:
        return detected
    if mime_type in {"text/html"}:
        return "html"
    if mime_type in {"text/xml", "application/xml"}:
        return "xml"
    if mime_type and mime_type.startswith("text/"):
        return "txt"
    raise ValueError(f"Unsupported document format: {filename}")


def _decode_sample(value: bytes) -> bytes:
    for encoding in ("utf-8-sig", "utf-16", "cp1252", "latin-1"):
        try:
            return value.decode(encoding).encode("utf-8")
        except UnicodeDecodeError:
            continue
    return b""


def _looks_like_html(sample: bytes) -> bool:
    return any(
        marker in sample
        for marker in (b"<html", b"<!doctype html", b"<body", b"<main", b"<p", b"<div")
    )
