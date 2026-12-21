"""Format-independent text validation and sentence processing."""

from app.ingestion.deduplication import content_hash, normalize_for_hash
from app.ingestion.normalization import NormalizationConfig, normalize_text
from app.ingestion.nlp import analyze_sentence
from app.ingestion.text_validation import TextValidationResult, validate_text


def validate_and_normalize(
    text: str,
    config: NormalizationConfig | None = None,
) -> tuple[TextValidationResult, str]:
    validation = validate_text(text)
    if validation.status in {"empty", "whitespace_only"}:
        return validation, ""
    if not validation.valid:
        return validation, ""
    return validation, normalize_text(text, config)


def process_text(
    text: str,
    document_id: str,
    default_language: str = "en",
    *,
    domain_id: str | None = None,
    source_filename: str | None = None,
    page_number: int | None = None,
    section_index: int | None = None,
    page_id: str | None = None,
    processing_job_id: str | None = None,
    extraction_method: str | None = None,
    provenance: dict | None = None,
    pii_redacted: bool = False,
    pii_redaction_counts: dict | None = None,
) -> list[dict]:
    from app.ingestion.chunks import detect_language, merge_short_sentences, split_sentences

    validation, normalized = validate_and_normalize(text or "")
    if not validation.valid and validation.status not in {"empty", "whitespace_only"}:
        raise ValueError("Text validation failed: " + "; ".join(validation.errors))
    normalized = normalized.strip()
    if not normalized:
        return []
    language = detect_language(normalized) or default_language
    records = []
    chunks = split_sentences(
        normalized,
        language,
        document_id,
        domain_id=domain_id,
        source_filename=source_filename,
        page_number=page_number,
        section_index=section_index,
        page_id=page_id,
        processing_job_id=processing_job_id,
        extraction_method=extraction_method,
        provenance=provenance,
        pii_redacted=pii_redacted,
        pii_redaction_counts=pii_redaction_counts,
    )
    # Training records should not contain isolated fragments such as "Yes."
    # or a one-word Indic sentence.  Merge them with adjacent context while
    # retaining a single short-document sentence when no context exists.
    short_sentence_texts = merge_short_sentences(
        [chunk["text"] for chunk in chunks], minimum_words=4,
    )
    if len(short_sentence_texts) != len(chunks) or any(
        left != right["text"] for left, right in zip(short_sentence_texts, chunks)
    ):
        # Recompute NLP metadata directly instead of re-segmenting the merged
        # text, otherwise punctuation would split the newly joined sentence.
        rebuilt = []
        for index, sentence_text in enumerate(short_sentence_texts):
            base = dict(chunks[min(index, len(chunks) - 1)])
            normalized_sentence = normalize_text(sentence_text)
            nlp = analyze_sentence(
                sentence_text, normalized_text=normalized_sentence,
                document_language=language,
            )
            base.update({
                "chunk_id": f"chunk_{index + 1:06d}",
                "sentence_id": index + 1,
                "sentence_index": index + 1,
                "text": sentence_text,
                "sentence_text": sentence_text,
                "original_sentence": sentence_text,
                "normalized_sentence": normalized_sentence,
                "raw_text": nlp["raw_text"],
                "normalized_text": nlp["normalized_text"],
                "word_count": nlp["word_count"],
                "language": nlp["language"] or language,
                "language_confidence": nlp["language_confidence"],
                "language_detection_method": nlp["language_detection_method"],
                "code_switching": nlp["code_switching"],
                "detected_languages": nlp["detected_languages"],
                "script": nlp.get("script"),
                "sentiment": nlp["sentiment"],
                "sentiment_score": nlp["sentiment_score"],
                "tone": nlp["tone"],
                "gender": nlp["gender"],
                "gender_representation": nlp["gender_representation"],
                "pos_tags": nlp["pos_tags"],
                "pos_tagging_method": nlp["pos_tagging_method"],
                "entities": nlp["entities"],
            })
            rebuilt.append(base)
        chunks = rebuilt
    for chunk in chunks:
        sentence = chunk["text"].strip()
        if not sentence:
            continue
        chunk["text"] = sentence
        chunk["normalized_content"] = normalize_for_hash(sentence)
        chunk["content_hash"] = content_hash(sentence)
        records.append(chunk)
    return records
