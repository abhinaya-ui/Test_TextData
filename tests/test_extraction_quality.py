from app.ingestion.extraction_quality import assess_text
import pytest


def test_quality_flags_corruption_without_mutating_source():
    quality = assess_text("valid\ufffd\nAAAAAAAAB")
    assert "unicode_replacement_characters" in quality.warnings
    assert "excessive_repeated_characters" in quality.warnings
    assert quality.character_count == len("valid\ufffd\nAAAAAAAAB")


def test_structured_table_retains_rows_and_raw_text():
    pytest.importorskip("pymupdf")
    pytest.importorskip("pdfplumber")
    from app.ingestion.tables import structured_table

    result = structured_table([["A", "B"], ["1", "2"]], page_number=3,
                              table_index=1, source="test")
    assert result["rows"] == [["A", "B"], ["1", "2"]]
    assert result["columns"] == 2
    assert result["raw_text"] == "A\tB\n1\t2"

