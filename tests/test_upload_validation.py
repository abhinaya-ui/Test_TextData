from pathlib import Path
import zipfile

import pytest

from app.ingestion.validation import FileValidationError, validate_file


def test_validate_supported_pdf_content(tmp_path: Path):
    path = tmp_path / "sample.pdf"
    path.write_bytes(b"%PDF-1.7\nexample")
    assert validate_file(path, "sample.pdf", max_size=100) == "application/pdf"


def test_validate_rejects_unsafe_filename(tmp_path: Path):
    path = tmp_path / "notes.txt"
    path.write_text("hello", encoding="utf-8")
    with pytest.raises(FileValidationError, match="Unsafe filename"):
        validate_file(path, "../notes.txt")


def test_validate_rejects_large_file(tmp_path: Path):
    path = tmp_path / "notes.txt"
    path.write_bytes(b"12345")
    with pytest.raises(FileValidationError, match="exceeds"):
        validate_file(path, "notes.txt", max_size=4)


def test_validate_rejects_unsupported_extension(tmp_path: Path):
    path = tmp_path / "program.exe"
    path.write_bytes(b"MZ")
    with pytest.raises(FileValidationError, match="Unsupported file format"):
        validate_file(path, "program.exe")


@pytest.mark.parametrize(("filename", "content"), [
    ("page.html", b"<html><body>content</body></html>"),
    ("page.xml", b"<?xml version='1.0'?><root>content</root>"),
    ("notes.txt", b"plain text"),
])
def test_validate_supported_text_formats_by_content(
    tmp_path: Path, filename: str, content: bytes,
):
    path = tmp_path / filename
    path.write_bytes(content)
    assert validate_file(path, filename).startswith(("text/", "application/"))


def test_validate_docx_requires_a_real_word_archive(tmp_path: Path):
    path = tmp_path / "broken.docx"
    path.write_bytes(b"PK but not a zip archive")
    with pytest.raises(FileValidationError, match="unrecognised|Unsupported"):
        validate_file(path, path.name)


def test_validate_docx_content_signature(tmp_path: Path):
    path = tmp_path / "sample.docx"
    with zipfile.ZipFile(path, "w") as archive:
        archive.writestr("[Content_Types].xml", "<Types/>")
        archive.writestr("word/document.xml", "<document/>")
    assert validate_file(path, path.name).startswith("application/")


def test_validate_rejects_malformed_docx_xml(tmp_path: Path):
    path = tmp_path / "broken.docx"
    with zipfile.ZipFile(path, "w") as archive:
        archive.writestr("[Content_Types].xml", "<Types/>")
        archive.writestr("word/document.xml", "<document>")
    with pytest.raises(FileValidationError, match="Malformed DOCX"):
        validate_file(path, path.name)


def test_validate_rejects_malformed_xml(tmp_path: Path):
    path = tmp_path / "broken.xml"
    path.write_text("<root>", encoding="utf-8")
    with pytest.raises(FileValidationError, match="Malformed XML"):
        validate_file(path, path.name)


def test_validate_rejects_empty_html_content(tmp_path: Path):
    path = tmp_path / "empty.html"
    path.write_text("<html></html>", encoding="utf-8")
    with pytest.raises(FileValidationError, match="HTML contains no readable content"):
        validate_file(path, path.name)


def test_validate_rejects_mismatched_declared_mime_type(tmp_path: Path):
    path = tmp_path / "notes.txt"
    path.write_text("plain text", encoding="utf-8")
    with pytest.raises(FileValidationError, match="Declared MIME type"):
        validate_file(path, path.name, declared_mime_type="application/pdf")
