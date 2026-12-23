from app.ingestion.normalization_pipeline import CleaningPolicy, clean_text


def test_cleaning_pipeline_is_idempotent_and_auditable():
    text = "Page 2\nक्\u200dषेत्र  email@example.com\nThis is a line-\nbreak."
    once = clean_text(text, source_format="html", extraction_method="ocr")
    twice = clean_text(once.normalized_text, source_format="html", extraction_method="ocr")
    assert twice.normalized_text == once.normalized_text
    assert once.original_text == text
    assert once.source_lineage["source_offsets"] == {"start": 0, "end": len(text)}
    assert once.audit()["normalization_version"] == "text-cleaning-v1"
    assert "ocr_line_breaks_reconstructed" in once.transformations_applied
    assert "\u200d" in once.normalized_text


def test_pipeline_preserves_meaningful_punctuation_urls_and_indic_marks():
    text = "Visit https://example.org/a-b?x=1.\nहिन्दी: क्\u200dष, क्\u200cष; Urdu: عربی۔"
    result = clean_text(text, source_format="txt")
    assert "https://example.org/a-b?x=1." in result.normalized_text
    assert "हिन्दी:" in result.normalized_text
    assert "\u200d" in result.normalized_text and "\u200c" in result.normalized_text
    assert "عربی۔" in result.normalized_text


def test_quality_policy_is_enforced_and_raw_is_recoverable():
    result = clean_text("\ufffd\ufffd\ufffd", policy=CleaningPolicy(
        accepted_threshold=0.9, warning_threshold=0.8, quarantine_threshold=0.7,
    ))
    assert result.processing_eligibility in {"quarantined", "rejected"}
    assert result.original_text == "\ufffd\ufffd\ufffd"
    assert result.quality_reasons
