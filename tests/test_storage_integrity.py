from pathlib import Path
import pytest

pytest.importorskip("pyarrow")

from app.core.parquet_store import ParquetStore
from app.core.parquet_schema import SCHEMA_VERSION, schema_for
import pyarrow.parquet as pq


def test_explicit_schema_survives_none_then_value_parts(tmp_path: Path):
    parquet = ParquetStore(tmp_path)
    parquet.append("sentences", [{"domain_id": "d", "record_id": "r1", "page_number": None}], name="one")
    parquet.append("sentences", [{"domain_id": "d", "record_id": "r2", "page_number": 2}], name="two")
    rows = parquet.rows("sentences", domain_id="d")
    assert {row["record_id"] for row in rows} == {"r1", "r2"}
    metadata = pq.read_metadata(next((tmp_path / "undetermined" / "d" / "sentences").glob("part-one-*.parquet"))).metadata
    assert metadata[b"schema_version"] == str(SCHEMA_VERSION).encode()


def test_sentence_schema_has_only_two_sentence_text_columns():
    names = set(schema_for("sentences").names)
    assert {"sentence", "normalized_sentence"}.issubset(names)
    assert not names.intersection({"original_sentence", "raw_text", "normalized_text"})


def test_sentence_schema_includes_gender_field():
    assert "gender" in schema_for("sentences").names


def test_append_unique_uses_stable_key_index(tmp_path: Path):
    parquet = ParquetStore(tmp_path)
    rows = [{"domain_id": "d", "record_id": "r1", "content_hash": "h"}]
    assert len(parquet.append_unique("sentences", rows, ("content_hash",))) == 1
    assert len(parquet.append_unique("sentences", rows, ("content_hash",))) == 0
    assert len(parquet.rows("sentences", domain_id="d")) == 1


def test_table_append_coerces_numeric_values_in_string_columns(tmp_path: Path):
    parquet = ParquetStore(tmp_path)
    parquet.append("tables", [{
        "domain_id": "d",
        "document_id": "doc",
        "table_id": 123,
        "source": "pymupdf",
        "rows": [["Year", 2026]],
        "raw_text": 2026,
        "columns": 2,
        "page_number": 1,
        "table_index": 1,
        "continuation": False,
    }], name="doc")

    row = parquet.rows("tables", domain_id="d")[0]
    assert row["table_id"] == "123"
    assert row["raw_text"] == "2026"
    assert row["rows"] == '[["Year", 2026]]'


def test_compaction_rewrites_parts_atomically(tmp_path: Path):
    parquet = ParquetStore(tmp_path)
    for index in range(3):
        parquet.append("sentences", [{"domain_id": "d", "record_id": str(index)}], name=str(index))
    result = parquet.compact("sentences", "d", max_parts=2)
    assert result["compacted"] is True
    assert len(parquet.rows("sentences", domain_id="d")) == 3
