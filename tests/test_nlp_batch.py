from app.ingestion.nlp import analyze_sentence, analyze_sentences_batch


def test_normal_english_is_not_code_switched():
    result = analyze_sentence("This is a normal English sentence with punctuation.", document_language="en")
    assert result["code_switching"] is False


def test_negation_changes_sentiment_and_unknown_is_not_neutral():
    assert analyze_sentence("This is good.")["sentiment"] == "positive"
    assert analyze_sentence("This is not good.")["sentiment"] == "negative"
    assert analyze_sentence("The document contains a reference.")["sentiment"] == "unknown"
    assert analyze_sentence("The result is okay.")["sentiment"] == "neutral"


def test_batch_metadata_and_optional_capabilities_are_explicit():
    rows = analyze_sentences_batch([
        {"raw_text": "यह अच्छा है।", "document_language": "hi"},
        {"raw_text": "The result is unclear.", "document_language": "en"},
    ])
    assert len(rows) == 2
    for row in rows:
        assert row["language_status"] in {"completed", "unknown"}
        assert row["script_status"] in {"completed", "unknown"}
        assert row["sentiment_model_version"]
        assert row["topic_status"] == "unavailable"
        assert row["toxicity_status"] == "unavailable"
        assert row["pii_status"] in {"completed", "detected"}
        assert all("status" in tag and "model_version" in tag for tag in row["pos_tags"])


def test_indic_tokens_are_not_split_into_combining_marks():
    result = analyze_sentence("क्\u200dषेत्र में शिक्षा महत्वपूर्ण है।", document_language="hi")
    tokens = [tag["token"] for tag in result["pos_tags"]]
    assert "क्\u200dषेत्र" in tokens
    assert all(token.strip() for token in tokens)
