from pathlib import Path

from app.core.parquet_store import ParquetStore
from app.ingestion.persistence import persist_sentence_batch


def _sentence(text, index, normalized=None):
    normalized = normalized or text
    return {"paragraph_id": "paragraph_000001", "sentence_index": index,
            "sentence_text": text, "content_hash": ("b" * 63) + str(index),
            "normalized_content": normalized, "normalized_sentence": normalized,
            "language": "en"}


def test_parquet_persistence_retains_canonical_and_duplicate(monkeypatch, tmp_path: Path):
    import app.ingestion.persistence as persistence
    parquet = ParquetStore(tmp_path / "parquet")
    monkeypatch.setattr(persistence, "store", parquet)
    claims = {}
    def claim(key, **kwargs):
        if key not in claims:
            claims[key] = {"state": "pending", "record_id": kwargs["record_id"], "claim_token": "t"}
            return True, claims[key]
        return False, claims[key]
    monkeypatch.setattr(persistence, "claim_deduplication", claim)
    monkeypatch.setattr(persistence, "commit_deduplication_claim", lambda *args, **kwargs: True)
    text = "This is one sufficiently long sentence."
    rows = [_sentence(text, 1), _sentence(text, 2)]
    rows[1]["content_hash"] = rows[0]["content_hash"]
    counts = persist_sentence_batch(
        document_id="document-1", batch_id="batch-1", domain_id="education",
        page_id="page-1", page_number=1, source_filename="sample.txt",
        source_type="txt", sentences=rows,
    )
    assert counts.unique_sentences == 1
    assert counts.duplicate_sentences == 1
    assert len(parquet.rows("sentences", domain_id="education")) == 1
    assert len(parquet.rows("duplicates", domain_id="education")) == 1


def test_short_phrases_are_not_deduplicated(monkeypatch, tmp_path: Path):
    import app.ingestion.persistence as persistence
    parquet = ParquetStore(tmp_path / "parquet")
    monkeypatch.setattr(persistence, "store", parquet)
    rows = [_sentence("Short phrase.", 1), _sentence("Short phrase.", 2)]
    rows[1]["content_hash"] = rows[0]["content_hash"]
    counts = persist_sentence_batch(
        document_id="document-1", batch_id="batch-1", domain_id="education",
        page_id="page-1", page_number=1, source_filename="sample.txt",
        source_type="txt", sentences=rows,
    )
    assert counts.unique_sentences == 2
    assert counts.duplicate_sentences == 0