from pathlib import Path
from types import SimpleNamespace

import pytest

from app.ingestion.format_detection import detect_format
from app.ingestion.parsers.base import ParserRegistry
from app.ingestion.parsers.doc import DocParser
from app.ingestion.parsers.docx import DocxParser
from app.ingestion.parsers.html import HtmlParser
from app.ingestion.parsers.pdf import PdfParser
from app.ingestion.parsers.text import TextParser
from app.ingestion.parsers.xml import XmlParser
from app.ingestion.parsers.image import ImageParser


def first_section(parsed):
    section = next(iter(parsed.sections))
    assert section.document_id == "doc-1"
    assert section.source_filename
    assert section.extraction_status == "success"
    return section


def test_text_parser_supports_unicode_and_fallback(tmp_path: Path):
    path = tmp_path / "sample.txt"
    path.write_bytes("తెలుగు text".encode("utf-8"))
    section = first_section(TextParser().parse(path, document_id="doc-1"))
    assert "తెలుగు" in section.extracted_text


def test_html_parser_excludes_non_content_nodes(tmp_path: Path):
    pytest.importorskip("bs4")
    path = tmp_path / "sample.html"
    path.write_text("<nav>Menu</nav><main>Hello <b>world</b></main><script>bad</script>", encoding="utf-8")
    section = first_section(HtmlParser().parse(path, document_id="doc-1"))
    assert section.extracted_text == "Hello\nworld"
    assert "Menu" not in section.extracted_text
    assert "bad" not in section.extracted_text


def test_xml_parser_uses_safe_text_extraction(tmp_path: Path):
    pytest.importorskip("defusedxml")
    path = tmp_path / "sample.xml"
    path.write_text("<root><title>Title</title><body>తెలుగు content</body></root>", encoding="utf-8")
    section = first_section(XmlParser().parse(path, document_id="doc-1"))
    assert "Title" in section.extracted_text
    assert "తెలుగు" in section.extracted_text


def test_docx_parser_includes_paragraphs_and_tables(tmp_path: Path):
    docx = pytest.importorskip("docx")
    document = docx.Document()
    document.add_paragraph("Paragraph")
    table = document.add_table(rows=1, cols=2)
    table.rows[0].cells[0].text = "A"
    table.rows[0].cells[1].text = "B"
    path = tmp_path / "sample.docx"
    document.save(path)
    section = first_section(DocxParser().parse(path, document_id="doc-1"))
    assert "Paragraph" in section.extracted_text
    assert "A | B" in section.extracted_text


def test_registry_routes_supported_formats(tmp_path: Path):
    path = tmp_path / "sample.txt"
    path.write_text("content", encoding="utf-8")
    registry = ParserRegistry([TextParser()])
    assert first_section(registry.parse("txt", path, document_id="doc-1")).file_format == "txt"


def test_pdf_parser_preserves_page_numbers_and_metadata(monkeypatch, tmp_path: Path):
    class FakeLiteParse:
        def __init__(self, **_options):
            pass

        def parse(self, _path):
            return SimpleNamespace(
                pages=[SimpleNamespace(page_num=3, text="తెలుగు page")],
                page_errors=[],
            )

    monkeypatch.setitem(__import__("sys").modules, "liteparse", SimpleNamespace(LiteParse=FakeLiteParse))
    path = tmp_path / "sample.pdf"
    path.write_bytes(b"%PDF-1.7")
    parsed = PdfParser().parse(path, document_id="doc-1", source_filename="original.pdf")
    section = first_section(parsed)
    assert section.page_number == 3
    assert section.source_filename == "original.pdf"
    assert "తెలుగు" in section.extracted_text


def test_doc_parser_uses_conversion_adapter(monkeypatch, tmp_path: Path):
    def fake_run(command, **_kwargs):
        output_dir = Path(command[command.index("--outdir") + 1])
        (output_dir / "sample.txt").write_text("Converted DOC", encoding="utf-8")

    monkeypatch.setattr("subprocess.run", fake_run)
    path = tmp_path / "sample.doc"
    path.write_bytes(b"\xd0\xcf\x11\xe0")
    section = first_section(DocParser().parse(path, document_id="doc-1"))
    assert section.extracted_text == "Converted DOC"


def test_registry_rejects_unsupported_format():
    with pytest.raises(ValueError, match="No parser registered"):
        ParserRegistry([]).get("unknown")


def test_image_parser_uses_current_ocr_api(monkeypatch, tmp_path: Path):
    from PIL import Image

    path = tmp_path / "sample.png"
    Image.new("RGB", (80, 40), "white").save(path)
    calls = {}

    def fake_extract_text(image_bytes, **kwargs):
        calls["image_bytes"] = image_bytes
        calls["kwargs"] = kwargs
        return "Recognized image text", 0.91

    monkeypatch.setattr("app.ingestion.ocr.extract_text", fake_extract_text)
    section = first_section(ImageParser().parse(path, document_id="doc-1"))

    assert section.extracted_text == "Recognized image text"
    assert section.metadata["ocr_confidence"] == 0.91
    assert calls["kwargs"] == {"engine": "auto"}
    assert calls["image_bytes"]


def test_format_detection_is_case_insensitive():
    assert detect_format("file.PDF") == "pdf"
    assert detect_format("file.HTML") == "html"
    assert detect_format("file.DOCX") == "docx"
