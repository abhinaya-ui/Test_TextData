import pytest

from app.ingestion.normalization import NormalizationConfig, normalize_text
from app.ingestion.text_pipeline import validate_and_normalize
from app.ingestion.text_validation import validate_text


@pytest.mark.parametrize("text", [
    "This is valid English text.",
    "తెలుగు భాష ద్రావిడ భాష.",
    "यह हिंदी भाषा है।",
    "English తెలుగు हिंदी मिश्रित text.",
])
def test_valid_multilingual_text_is_not_rejected(text):
    result = validate_text(text)
    assert result.valid is True
    assert result.status == "valid"


def test_empty_and_whitespace_text_are_distinguished():
    assert validate_text("").status == "empty"
    assert validate_text(" \t\n ").status == "whitespace_only"


def test_normalization_preserves_punctuation_and_regional_characters():
    original = "తెలుగు\tభాష  ఉంది!\r\nयह  हिंदी है।"
    normalized = normalize_text(original)
    assert normalized == "తెలుగు భాష ఉంది!\nयह हिंदी है।"
    assert "!" in normalized
    assert "।" in normalized


def test_normalization_removes_unwanted_controls_without_lowercasing():
    original = "Hello\u0000 WORLD\u00ad!"
    normalized = normalize_text(original)
    assert normalized == "Hello WORLD!"


def test_normalization_is_configurable():
    text = "A\t B\n\nC"
    config = NormalizationConfig(collapse_whitespace=False, trim_lines=False)
    assert normalize_text(text, config) == "A\t B\n\nC"


def test_invalid_unicode_surrogate_is_reported_without_silent_replacement():
    result = validate_text("valid\ud800text")
    assert result.valid is False
    assert result.status == "corrupt"
    assert any("Unicode" in error for error in result.errors)


def test_pipeline_keeps_original_separate_from_normalized_text():
    original = "తెలుగు\tభాష  ఉంది."
    validation, normalized = validate_and_normalize(original)
    assert validation.valid is True
    assert original != normalized
    assert original == "తెలుగు\tభాష  ఉంది."


def test_normalization_is_idempotent_and_preserves_indic_joiners_and_marks():
    text = "ക്\u200dഷേത്ര ക്\u200cഷേത്ര\ufeff\u00ad"
    once = normalize_text(text)
    assert "\u200d" in once and "\u200c" in once
    assert "\ufeff" not in once and "\u00ad" not in once
    assert normalize_text(once) == once


def test_normalization_keeps_indic_digits_by_default_and_can_convert_them():
    text = "वर्ष २०२६، رقم ١٢٣"
    assert "२०२६" in normalize_text(text)
    assert "١٢٣" in normalize_text(text)
    converted = normalize_text(text, NormalizationConfig(preserve_indic_digits=False))
    assert "2026" in converted and "123" in converted
