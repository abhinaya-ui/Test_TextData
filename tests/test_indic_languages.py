import pytest

from app.ingestion.chunks import detect_language, split_sentences
from app.ingestion.languages import normalize_unicode_text


@pytest.mark.parametrize(
    ("language", "text"),
    [
        ("te", "ఇది తెలుగు పత్రం. ఇది రెండవ వాక్యం."),
        ("hi", "यह हिंदी दस्तावेज़ है। यह दूसरा वाक्य है।"),
        ("ta", "இது தமிழ் ஆவணம். இது இரண்டாவது வாக்கியம்."),
        ("kn", "ಇದು ಕನ್ನಡ ದಾಖಲೆ. ಇದು ಎರಡನೇ ವಾಕ್ಯ."),
        ("ml", "ഇത് മലയാളം രേഖയാണ്. ഇത് രണ്ടാമത്തെ വാക്യമാണ്."),
        ("bn", "এটি বাংলা নথি। এটি দ্বিতীয় বাক্য।"),
        ("mr", "हा मराठी दस्तऐवज आहे. हे दुसरे वाक्य आहे."),
        ("gu", "આ ગુજરાતી દસ્તાવેજ છે. આ બીજું વાક્ય છે."),
    ],
)
def test_indian_language_detection_and_sentence_chunks(language, text):
    assert detect_language(text) == language
    chunks = split_sentences(text, language=language, document_id="doc")
    assert len(chunks) == 2
    assert all(chunk["language"] == language for chunk in chunks)
    assert all(chunk["document_id"] == "doc" for chunk in chunks)


def test_unicode_normalization_preserves_regional_characters_and_paragraphs():
    text = "తెలుగు\r\nవాక్యం.\n\nதமிழ் வாக்கியம்."
    normalized = normalize_unicode_text(text)
    assert "తెలుగు" in normalized
    assert "தமிழ்" in normalized
    assert "\n\n" in normalized


def test_all_requested_languages_preserve_original_and_add_confidence():
    examples = {
        "hi": "यह हिंदी वाक्य है। अगला वाक्य भी हिंदी है।",
        "te": "ఇది తెలుగు వాక్యం. ఇది మరో వాక్యం.",
        "ta": "இது தமிழ் வாக்கியம். இது மற்றொரு வாக்கியம்.",
        "bn": "এটি বাংলা বাক্য। এটি আরেকটি বাক্য।",
        "mr": "हा मराठी वाक्य आहे। हे दुसरे वाक्य आहे।",
    }
    for language, text in examples.items():
        rows = split_sentences(text, language=language, document_id="doc")
        assert len(rows) == 2
        assert all(row["language"] == language for row in rows)
        assert all(row["original_sentence"] == row["sentence_text"] for row in rows)
        assert all(0 <= row["language_confidence"] <= 1 for row in rows)


def test_mixed_language_segments_are_detected_independently():
    text = "यह हिंदी वाक्य है। This is English. తెలుగు వాక్యం ఉంది."
    rows = split_sentences(text, document_id="mixed")
    assert [row["language"] for row in rows] == ["hi", "en", "te"]
    assert all(row["document_id"] == "mixed" for row in rows)


def test_indic_joiners_and_numbers_survive_normalization():
    text = "क्\u200dषेत्र का मूल्य ₹12,500 है। தமிழ் வாக்கியம் 2026-ஆம் ஆண்டு."
    normalized = normalize_unicode_text(text)
    assert "क्\u200dषेत्र" in normalized
    assert "₹12,500" in normalized
    assert "2026-ஆம்" in normalized


@pytest.mark.parametrize(("language", "text"), [
    ("pa", "ਇਹ ਪੰਜਾਬੀ ਭਾਸ਼ਾ ਹੈ। ਇਹ ਇੱਕ ਵਾਕ ਹੈ।"),
    ("or", "ଏହା ଓଡ଼ିଆ ଭାଷା। ଏହା ଏକ ବାକ୍ୟ।"),
    ("as", "এই অসমীয়া ভাষা। এই এটা বাক্য।"),
    ("ur", "یہ اردو زبان ہے۔ یہ ایک جملہ ہے۔"),
])
def test_extended_indic_scripts_are_supported(language, text):
    assert detect_language(text) == language
    assert len(split_sentences(text, language=language, document_id="extended")) == 2


def test_short_ambiguous_text_is_unknown_without_a_hint():
    from app.ingestion.languages import detect_language_info
    result = detect_language_info("123 !!!")
    assert result.language is None
    assert result.confidence < 0.5
