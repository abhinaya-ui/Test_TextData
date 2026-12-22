"""Executable documentation for the PDF-ingestion execution contract.

These tests intentionally follow the production order: a PDF is validated,
its page is extracted, content is classified, and the normalized outputs are
ready to be persisted. They use temporary files and Parquet datasets.
"""

from pathlib import Path
from types import SimpleNamespace

import pymupdf
from app.core.parquet_store import ParquetStore
from app.ingestion.chunks import detect_language, split_sentences
from app.ingestion.document import (
    extract_embedded_images,
    extract_native_page,
    inspect_pdf,
    render_page,
)
from app.ingestion.store import IngestionStore
from app.ingestion.tables import (
    is_valid_table,
    normalize_table,
    remove_duplicate_tables,
    to_markdown,
)
from app.utils import new_id, sha256_file


def _make_pdf(path: Path) -> Path:
    """Create a small deterministic PDF fixture for extraction tests."""
    document = pymupdf.open()
    page = document.new_page()
    page.insert_text((72, 72), "A test sentence. A second sentence.")
    document.save(path)
    document.close()
    return path


def test_pdf_document_functions_run_in_execution_order(tmp_path):
    """document.py validates, counts, extracts native text, renders, and scans images."""
    pdf_path = _make_pdf(tmp_path / "input.pdf")

    assert inspect_pdf(pdf_path) == 1
    text, image_refs = extract_native_page(pdf_path, 1)
    assert "A test sentence." in text
    assert image_refs == []
    assert render_page(pdf_path, 1, 72).startswith(b"\x89PNG")
    assert extract_embedded_images(pdf_path, 1) == []


def test_content_functions_normalize_and_chunk_page_text():
    """chunks.py detects language and preserves sentence/paragraph boundaries."""
    text = "This is a sufficiently long English sentence for detection. Next sentence."
    language = detect_language(text)
    chunks = split_sentences(text, language=language, document_id="doc-1")

    assert language == "en"
    assert [chunk["text"] for chunk in chunks] == [
        "This is a sufficiently long English sentence for detection.",
        "Next sentence.",
    ]
    assert all(chunk["document_id"] == "doc-1" for chunk in chunks)


def test_table_functions_normalize_dedupe_and_render():
    """tables.py makes rectangular tables, removes duplicates, and emits Markdown."""
    rows = normalize_table([[" Name ", "Value"], ["A", None]])
    assert rows == [["Name", "Value"], ["A", ""]]
    assert is_valid_table(rows)
    assert remove_duplicate_tables([rows, rows]) == [rows]
    assert "| Name | Value |" in to_markdown(rows)
    assert "| --- | --- |" in to_markdown(rows)


def test_store_validates_hashes_and_creates_document_job(tmp_path, monkeypatch):
    """store.py moves an accepted PDF and creates Parquet/Redis records."""
    upload_dir = tmp_path / "uploads"
    parquet = ParquetStore(tmp_path / "parquet")
    monkeypatch.setattr(
        "app.ingestion.store.get_settings",
        lambda: SimpleNamespace(upload_dir=upload_dir, max_upload_bytes=100 * 1024 * 1024),
    )
    monkeypatch.setattr("app.ingestion.store.store", parquet)
    monkeypatch.setattr("app.ingestion.store.put", lambda *args, **kwargs: None)
    source = _make_pdf(tmp_path / "source.pdf")

    document, job = IngestionStore().accept_pdf("source.pdf", source, domain_id="education")
    assert document.status == "queued"
    assert job.status == "queued"
    assert Path(document.file_path).exists()
    assert Path(document.file_path).is_absolute()
    assert document.sha256 == sha256_file(Path(document.file_path))
    assert document.domain_metadata["domain_id"] == "education"
    assert job.domain_metadata["domain_id"] == "education"
    assert not (tmp_path / "parquet" / "education" / "documents").exists()


def test_store_accepts_non_pdf_and_preserves_extension(tmp_path, monkeypatch):
    """Non-PDF uploads remain identifiable for the document parser."""
    upload_dir = tmp_path / "uploads"
    parquet = ParquetStore(tmp_path / "parquet")
    monkeypatch.setattr(
        "app.ingestion.store.get_settings",
        lambda: SimpleNamespace(upload_dir=upload_dir, max_upload_bytes=100 * 1024 * 1024),
    )
    monkeypatch.setattr("app.ingestion.store.store", parquet)
    monkeypatch.setattr("app.ingestion.store.put", lambda *args, **kwargs: None)
    source = tmp_path / "notes.md"
    source.write_text("# Regional language notes\n", encoding="utf-8")

    document, job = IngestionStore().accept_document("notes.md", source, domain_id="education")

    assert job.status == "queued"
    assert Path(document.file_path).suffix == ".md"
    assert document.total_pages == 0
    assert document.metadata["file_extension"] == ".md"


def test_store_does_not_reuse_duplicate_from_another_domain(tmp_path, monkeypatch):
    upload_dir = tmp_path / "uploads"
    monkeypatch.setattr(
        "app.ingestion.store.get_settings",
        lambda: SimpleNamespace(upload_dir=upload_dir, max_upload_bytes=100 * 1024 * 1024),
    )
    monkeypatch.setattr("app.ingestion.store.put", lambda *args, **kwargs: None)
    source = tmp_path / "notes.md"
    source.write_text("# Legal notes\n", encoding="utf-8")
    existing = {
        "document_id": "existing-document",
        "domain_id": "law",
        "file_path": str(source),
    }
    monkeypatch.setattr("app.ingestion.store.documents_with_hash", lambda _digest: [existing])

    document, job = IngestionStore().accept_document("notes.md", source, domain_id="education")

    assert document.domain_id == "education"
    assert job.domain_id == "education"


def test_identifiers_are_compact_and_unique():
    """utils.py supplies identifiers for documents, pages, jobs, and artifacts."""
    first, second = new_id(), new_id()
    assert first != second
    assert len(first) == len(second) == 12

