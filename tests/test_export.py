from pathlib import Path

import pytest

pytest.importorskip("pyarrow")

from app.core.parquet_store import ParquetStore
from app.ingestion import export as export_module


def test_domain_export_schema_and_readback(monkeypatch, tmp_path: Path):
    parquet = ParquetStore(tmp_path / "datasets")
    parquet.append("sentences", [{
        "record_id": "r1", "domain_id": "education", "document_id": "d1",
        "sentence": "Sentence.", "normalized_sentence": "Sentence.",
        "content_hash": "a" * 64, "source_filename": "sample.txt",
        "file_format": "txt", "page_number": 1, "section_index": 1,
    }])
    monkeypatch.setattr(export_module, "store", parquet)
    monkeypatch.setattr(export_module, "get_settings", lambda: type("S", (), {"parquet_dir": tmp_path / "exports"})())
    monkeypatch.setattr(export_module, "put", lambda *args, **kwargs: None)
    result = export_module.export_domain("education")
    assert result["status"] == "completed"
    import pyarrow.parquet as pq
    table = pq.read_table(result["file_path"])
    assert table.column_names == export_module.EXPORT_COLUMNS
    assert table.num_rows == 1


def test_empty_domain_export_is_valid(monkeypatch, tmp_path: Path):
    parquet = ParquetStore(tmp_path / "datasets")
    monkeypatch.setattr(export_module, "store", parquet)
    monkeypatch.setattr(export_module, "get_settings", lambda: type("S", (), {"parquet_dir": tmp_path / "exports"})())
    monkeypatch.setattr(export_module, "put", lambda *args, **kwargs: None)
    result = export_module.export_domain("news")
    assert result["status"] == "completed"
