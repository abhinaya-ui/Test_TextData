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
    metadata = pq.read_metadata(tmp_path / "d" / "sentences" / "part-one.parquet").metadata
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


def test_compaction_rewrites_parts_atomically(tmp_path: Path):
    parquet = ParquetStore(tmp_path)
    for index in range(3):
        parquet.append("sentences", [{"domain_id": "d", "record_id": str(index)}], name=str(index))
    result = parquet.compact("sentences", "d", max_parts=2)
    assert result["compacted"] is True
    assert len(parquet.rows("sentences", domain_id="d")) == 3
