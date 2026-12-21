from types import SimpleNamespace
import sys

from app.ingestion.page_classification import classify_page


class FakePage:
    def __init__(self, text="", images=None, rotation=0, tables=False, blocks=None, drawings=None):
        self.text = text
        self.images = images or []
        self.rotation = rotation
        self.rect = SimpleNamespace(width=600, height=800)
        self.tables = tables
        self.blocks = blocks or []
        self.drawings = drawings or []

    def get_text(self, kind, **_kwargs):
        if kind == "text":
            return self.text
        if kind == "blocks":
            return self.blocks
        return []

    def get_images(self, full=True):
        return self.images

    def get_image_rects(self, _xref):
        return [SimpleNamespace(width=600, height=800)]

    def get_drawings(self):
        return self.drawings

    def find_tables(self):
        return SimpleNamespace(tables=[object()] if self.tables else [])

    def get_pixmap(self, **_kwargs):
        return SimpleNamespace(tobytes=lambda _format: b"png-bytes")


def test_classifies_reliable_native_text_without_ocr():
    result = classify_page(FakePage(text="A reliable native text page with enough content."), 1)
    assert result.page_type == "native_text"
    assert result.route == "native"
    assert result.native_text_reliable is True


def test_classifies_scanned_image_page_for_ocr():
    result = classify_page(FakePage(images=[(1, 0, 1200, 1600)]), 2)
    assert result.page_type == "scanned_image"
    assert result.route == "ocr"


def test_classifies_mixed_page_and_keeps_native_route():
    result = classify_page(
        FakePage(text="Native text remains reliable alongside a figure on this page.", images=[(1, 0, 1200, 1600)]),
        3,
    )
    assert result.page_type == "mixed"
    assert result.route == "native"


def test_classifies_blank_table_and_rotated_page():
    blank = classify_page(FakePage(rotation=90), 4)
    assert blank.blank is True
    assert blank.route == "native"
    table = classify_page(FakePage(text="Table heading and values with enough native text.", tables=True), 5)
    assert table.has_tables is True


def test_classifies_complex_layout():
    result = classify_page(
        FakePage(text="Complex layout content with enough native text.", blocks=[object()] * 21), 6,
    )
    assert result.complex_layout is True
    assert result.page_type == "complex_layout"


def test_pdf_parser_ocr_is_selective_and_preserves_page_metadata(monkeypatch):
    from app.ingestion.parsers import pdf as pdf_module

    pages = [
        FakePage(text="This native page has enough reliable text to avoid OCR."),
        FakePage(images=[(1, 0, 1200, 1600)]),
        FakePage(text="This mixed page has enough reliable native text.", images=[(2, 0, 1200, 1600)]),
        FakePage(rotation=90),
    ]
    calls = []

    class FakeDocument:
        def __iter__(self):
            return iter(pages)

        def close(self):
            pass

    fake_pymupdf = SimpleNamespace(open=lambda _path: FakeDocument())
    fake_ocr = SimpleNamespace(extract_text=lambda *args, **kwargs: (calls.append(kwargs) or ("OCR text", 0.91)))
    monkeypatch.setitem(sys.modules, "pymupdf", fake_pymupdf)
    monkeypatch.setitem(sys.modules, "app.ingestion.ocr", fake_ocr)
    monkeypatch.setattr(pdf_module, "get_settings", lambda: SimpleNamespace(
        min_native_text_chars=30, ocr_enabled=True, ocr_dpi=220,
        ocr_languages="eng", ocr_max_workers=2, ocr_engine="auto", max_page_workers=1,
    ))

    result = pdf_module.PdfParser().parse("document.pdf", document_id="doc-1")
    sections = list(result.sections)
    assert len(calls) == 1
    assert sections[0].metadata["extraction_source"] == "native"
    assert sections[1].metadata["extraction_source"] == "ocr"
    assert sections[2].metadata["extraction_source"] == "native"
    assert sections[3].metadata["page_type"] == "blank"
    assert sections[3].metadata["rotation"] == 90


def test_pdf_parser_reports_ocr_failure(monkeypatch):
    from app.ingestion.parsers import pdf as pdf_module

    class FakeDocument:
        def __iter__(self):
            return iter([FakePage(images=[(1, 0, 1200, 1600)])])

        def close(self):
            pass

    monkeypatch.setitem(sys.modules, "pymupdf", SimpleNamespace(open=lambda _path: FakeDocument()))
    monkeypatch.setitem(sys.modules, "app.ingestion.ocr", SimpleNamespace(
        extract_text=lambda *args, **kwargs: (_ for _ in ()).throw(RuntimeError("OCR unavailable")),
    ))
    monkeypatch.setattr(pdf_module, "get_settings", lambda: SimpleNamespace(
        min_native_text_chars=30, ocr_enabled=True, ocr_dpi=220,
        ocr_languages="eng", ocr_max_workers=2, ocr_engine="auto", max_page_workers=1,
    ))

    result = pdf_module.PdfParser().parse("document.pdf", document_id="doc-2")
    section = list(result.sections)[0]
    assert result.extraction_status == "partial"
    assert "OCR failed" in section.extraction_errors[0]
    assert result.extraction_errors
