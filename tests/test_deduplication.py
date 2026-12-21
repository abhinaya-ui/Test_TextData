from app.ingestion.deduplication import (
    content_hash, near_duplicate_signature, normalize_for_hash, stable_id,
)


def test_whitespace_variations_have_same_exact_normalized_hash():
    assert normalize_for_hash("Hello   world.\n") == "Hello world."
    assert content_hash("Hello   world.") == content_hash("Hello world.")


def test_punctuation_changes_are_not_treated_as_exact_duplicates():
    assert content_hash("Hello world.") != content_hash("Hello world!")


def test_case_is_preserved_for_exact_normalized_matching():
    assert content_hash("Hello world.") != content_hash("hello world.")


def test_multilingual_hashing_is_deterministic():
    sentence = "తెలుగు భాష ఒక భాష। यह हिंदी है।"
    assert content_hash(sentence) == content_hash(sentence)


def test_stable_id_is_retry_safe_and_source_addressed():
    first = stable_id("sentence", "doc-1", "page-2", "paragraph_1", 3)
    second = stable_id("sentence", "doc-1", "page-2", "paragraph_1", 3)
    assert first == second
    assert first != stable_id("sentence", "doc-1", "page-3", "paragraph_1", 3)


def test_near_signature_is_not_the_exact_hash():
    assert near_duplicate_signature("Hello world.") == near_duplicate_signature("world hello!")
    assert content_hash("Hello world.") != content_hash("world hello!")
