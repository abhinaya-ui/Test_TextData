from app.core.parquet_store import ParquetStore
from app.ingestion.deduplication import binary_hash, dedup_scope_key
from app.ingestion.persistence import rebuild_exact_dedup_indexes


class FakeRedis:
    def __init__(self):
        self.values = {}

    def set(self, key, value, nx=False, **_kwargs):
        if nx and key in self.values:
            return False
        self.values[key] = value
        return True


def test_scope_keys_keep_language_and_domain_isolation():
    first = dedup_scope_key("within_language", digest="h", language="hi", domain_id="news")
    second = dedup_scope_key("within_language", digest="h", language="mr", domain_id="news")
    assert first != second
    assert binary_hash(b"same bytes") == binary_hash(b"same bytes")


def test_exact_index_rebuild_uses_visible_parquet_rows(tmp_path, monkeypatch):
    import app.ingestion.persistence as persistence
    parquet = ParquetStore(tmp_path / "parquet")
    parquet.append("sentences", [{"record_id": "r1", "document_id": "d1",
                                  "domain_id": "news", "language": "en",
                                  "content_hash": "hash-1", "normalized_sentence": "same"}], name="commit")
    monkeypatch.setattr(persistence, "store", parquet)
    fake = FakeRedis()
    report = rebuild_exact_dedup_indexes(fake)
    assert report["rebuilt"] == 1
    assert any('"state": "committed"' in value for value in fake.values.values())
