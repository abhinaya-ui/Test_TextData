from app.ingestion.chunks import merge_short_sentences, split_sentences as split_paragraphs_and_sentences
from app.ingestion.text_pipeline import process_text


def test_short_sentences_merge_with_neighbouring_context():
    assert merge_short_sentences(["Yes.", "This is a sufficiently long sentence."]) == [
        "Yes. This is a sufficiently long sentence."
    ]
    assert merge_short_sentences(["This is a sufficiently long sentence.", "ಹೌದು."]) == [
        "This is a sufficiently long sentence. ಹೌದು."
    ]


def test_ingestion_preserves_valid_short_sentences_as_separate_records():
    rows = process_text("Yes. This is a sufficiently long sentence.", "doc-1")
    assert [row["text"] for row in rows] == [
        "Yes.", "This is a sufficiently long sentence.",
    ]


def test_sentence_split_keeps_sentence_content():
    rows = split_paragraphs_and_sentences("First sentence. Second sentence.", "en")
    assert [row["text"] for row in rows] == ["First sentence.", "Second sentence."]


def test_empty_text_returns_no_records():
    assert split_paragraphs_and_sentences("", "en") == []


def test_paragraph_is_split_into_one_chunk_per_sentence():
    text = (
        "Morning walks are one of the easiest habits to build for a calmer, clearer day. "
        "Stepping outside soon after waking up gives your brain a chance to wake up slowly "
        "without staring at a screen right away. Fresh air and early sunlight help reset your "
        "energy levels, while steady movement loosens up stiff muscles from sleep."
    )
    rows = split_paragraphs_and_sentences(text, "en")
    assert [row["text"] for row in rows] == [
        "Morning walks are one of the easiest habits to build for a calmer, clearer day.",
        "Stepping outside soon after waking up gives your brain a chance to wake up slowly without staring at a screen right away.",
        "Fresh air and early sunlight help reset your energy levels, while steady movement loosens up stiff muscles from sleep.",
    ]


def test_line_wrapped_sentence_stays_in_one_chunk():
    text = "We show that the Transformer generalizes well to\nother tasks by applying it successfully."
    rows = split_paragraphs_and_sentences(text, "en")
    assert [row["text"] for row in rows] == [
        "We show that the Transformer generalizes well to other tasks by applying it successfully."
    ]


def test_multiple_wrapped_sentences_keep_sentence_boundaries():
    text = (
        "Morning walks are one of the easiest habits to build for a calmer, clearer day.\n"
        "Stepping outside soon after waking up gives your brain a chance to wake up slowly\n"
        "without staring at a screen right away. Fresh air and early sunlight help reset your\n"
        "energy levels, while steady movement loosens up stiff muscles from sleep."
    )
    rows = split_paragraphs_and_sentences(text, "en")
    assert [row["text"] for row in rows] == [
        "Morning walks are one of the easiest habits to build for a calmer, clearer day.",
        "Stepping outside soon after waking up gives your brain a chance to wake up slowly without staring at a screen right away.",
        "Fresh air and early sunlight help reset your energy levels, while steady movement loosens up stiff muscles from sleep.",
    ]


def test_short_document_is_not_rejected():
    rows = split_paragraphs_and_sentences("One sentence.", "en", document_id="doc-1")
    assert len(rows) == 1
    assert rows[0]["sentence_text"] == "One sentence."


def test_sentence_records_preserve_source_metadata():
    rows = split_paragraphs_and_sentences(
        "First sentence. Second sentence.",
        "en",
        document_id="doc-1",
        domain_id="education",
        source_filename="source.txt",
        page_number=4,
    )
    assert all(row["document_id"] == "doc-1" for row in rows)
    assert all(row["domain_id"] == "education" for row in rows)
    assert all(row["source_filename"] == "source.txt" for row in rows)
    assert all(row["page_number"] == 4 for row in rows)
    assert [row["sentence_index"] for row in rows] == [1, 2]


def test_sentence_index_is_document_ordered_across_paragraphs():
    rows = split_paragraphs_and_sentences(
        "First paragraph.\n\nSecond paragraph one. Second paragraph two.",
        "en",
        document_id="doc-1",
    )
    assert [row["sentence_index"] for row in rows] == [1, 2, 3]
    assert [row["sentence_id"] for row in rows] == [1, 1, 2]


def test_bullets_are_independent_records():
    rows = split_paragraphs_and_sentences("Shopping list:\n- Apples\n- Oranges\n- తెలుగు పండ్లు", "en")
    assert [row["sentence_text"] for row in rows] == [
        "Shopping list:", "- Apples", "- Oranges", "- తెలుగు పండ్లు",
    ]


def test_abbreviations_decimals_quotes_and_punctuation():
    text = 'Dr. Smith paid 3.14 dollars. "Done!" he said. Mr. Jones agreed.'
    rows = split_paragraphs_and_sentences(text, "en")
    assert [row["sentence_text"] for row in rows] == [
        'Dr. Smith paid 3.14 dollars.', '"Done!" he said.', "Mr. Jones agreed.",
    ]


def test_multilingual_sentence_boundaries():
    text = "తెలుగు భాష ఒక భాష. यह हिंदी वाक्य है। English sentence."
    rows = split_paragraphs_and_sentences(text, "te")
    assert len(rows) == 3
    assert all(row["sentence_text"] for row in rows)
