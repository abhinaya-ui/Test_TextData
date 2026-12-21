from pathlib import Path
from types import SimpleNamespace

import pytest

from app.ingestion.extraction import TextExtractionService


def assert_success(result, document_id, filename):
    assert result.document_id == document_id
    assert result.source_filename == filename
    assert result.status == "success"
    assert result.extracted_text
    assert result.duration_ms >= 0
    assert result.sections
    assert all(section.document_id == document_id for section in result.sections)


def test_extract_txt(tmp_path: Path):
    path = tmp_path / "sample.txt"
    path.write_text("తెలుగు text extraction", encoding="utf-8")
    result = TextExtractionService().extract("doc-txt", path)
    assert_success(result, "doc-txt", "sample.txt")
    assert "తెలుగు" in result.extracted_text


def test_extract_html(tmp_path: Path):
    pytest.importorskip("bs4")
    path = tmp_path / "sample.html"
    path.write_text("<nav>ignore</nav><main>HTML content</main>", encoding="utf-8")
    result = TextExtractionService().extract("doc-html", path)
    assert_success(result, "doc-html", "sample.html")
    assert "ignore" not in result.extracted_text


def test_extract_xml(tmp_path: Path):
    pytest.importorskip("defusedxml")
    path = tmp_path / "sample.xml"
    path.write_text("<root><item>XML content</item></root>", encoding="utf-8")
    result = TextExtractionService().extract("doc-xml", path)
    assert_success(result, "doc-xml", "sample.xml")


def test_extract_docx(tmp_path: Path):
    docx = pytest.importorskip("docx")
    document = docx.Document()
    document.add_paragraph("DOCX content")
    path = tmp_path / "sample.docx"
    document.save(path)
    result = TextExtractionService().extract("doc-docx", path)
    assert_success(result, "doc-docx", "sample.docx")


def test_extract_doc_with_conversion_adapter(monkeypatch, tmp_path: Path):
    def fake_run(command, **_kwargs):
        output_dir = Path(command[command.index("--outdir") + 1])
        (output_dir / "sample.txt").write_text("DOC content", encoding="utf-8")

    monkeypatch.setattr("subprocess.run", fake_run)
    path = tmp_path / "sample.doc"
    path.write_bytes(b"\xd0\xcf\x11\xe0")
    result = TextExtractionService().extract("doc-doc", path)
    assert_success(result, "doc-doc", "sample.doc")


def test_extract_pdf_preserves_page_boundaries(monkeypatch, tmp_path: Path):
    class FakeLiteParse:
        def __init__(self, **_options):
            pass

        def parse(self, _path):
            return SimpleNamespace(
                pages=[
                    SimpleNamespace(page_num=1, text="PDF page one"),
                    SimpleNamespace(page_num=2, text="PDF page two"),
                ],
                page_errors=[],
            )

    monkeypatch.setitem(__import__("sys").modules, "liteparse", SimpleNamespace(LiteParse=FakeLiteParse))
    path = tmp_path / "sample.pdf"
    path.write_bytes(b"%PDF-1.7")
    result = TextExtractionService().extract("doc-pdf", path)
    assert_success(result, "doc-pdf", "sample.pdf")
    assert [section.page_number for section in result.sections] == [1, 2]


def test_extract_corrupt_document_returns_failure(tmp_path: Path):
    path = tmp_path / "broken.xml"
    path.write_text("<root>", encoding="utf-8")
    pytest.importorskip("defusedxml")
    result = TextExtractionService().extract("doc-broken", path)
    assert result.status == "failed"
    assert result.errors
    assert result.duration_ms >= 0
