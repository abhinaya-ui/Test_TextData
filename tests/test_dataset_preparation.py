from app.ingestion.deduplication import minhash_similarity, minhash_signature, near_duplicate_similarity
from app.ingestion.pii import redact_pii
from app.ingestion.provenance import validate_license
from app.ingestion.quality import score_text
from app.ingestion.splits import assign_split, split_documents


def test_pii_redaction_is_conservative_and_counted():
    result = redact_pii("Contact a@example.com or +91 9876543210. PAN ABCDE1234F.")
    assert "<PII_EMAIL>" in result.text
    assert "<PII_PHONE_INDIA>" in result.text
    assert "<PII_PAN>" in result.text
    assert result.counts == {"email": 1, "phone_india": 1, "pan": 1}
    assert redact_pii("Order 12345, page 2024.").redacted is False


def test_license_allowlist_and_unknown_status():
    assert validate_license("CC-BY", allowlist={"CC-BY"}).eligible
    assert validate_license("All rights reserved", allowlist={"CC-BY"}).status == "unknown"
    assert validate_license("restricted", restricted={"restricted"}).eligible is False


def test_quality_score_is_explainable():
    result = score_text("This is a clean multilingual sentence. यह एक वाक्य है।", language_confidence=.9)
    assert 0 <= result["overall"] <= 1
    assert "components" in result
    assert result["components"]["language_confidence"] == .9


def test_minhash_is_deterministic_and_short_text_is_not_matched():
    first = minhash_signature("This is a sufficiently long sentence for matching.")
    second = minhash_signature("This is a sufficiently long sentence for matching.")
    assert first == second
    assert minhash_similarity(first, second) == 1
    assert near_duplicate_similarity("hello world", "world hello") == 0


def test_document_split_is_reproducible_and_grouped():
    first = split_documents(["d1", "d2", "d3"], validation_ratio=.5, seed=7)
    second = split_documents(["d3", "d2", "d1"], validation_ratio=.5, seed=7)
    assert first == second
    assert set(first["train"]).isdisjoint(first["validation"])
    assert assign_split("d1", validation_ratio=.5, seed=7) in {"train", "validation"}
