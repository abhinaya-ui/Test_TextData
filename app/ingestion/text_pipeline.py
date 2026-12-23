"""Format-independent text validation and sentence processing."""

from app.ingestion.deduplication import content_hash, normalize_for_hash
from app.ingestion.normalization import NormalizationConfig, normalize_text
from app.ingestion.nlp import analyze_sentence
from app.ingestion.text_validation import TextValidationResult, validate_text
from app.ingestion.normalization_pipeline import CleaningPolicy, clean_text


def validate_and_normalize(
    text: str,
    config: NormalizationConfig | None = None,
) -> tuple[TextValidationResult, str]:
    result = clean_text(text, policy=CleaningPolicy(
        unicode_form=(config.unicode_form if config else "NFC"),
        collapse_whitespace=(config.collapse_whitespace if config else True),
        trim_lines=(config.trim_lines if config else True),
        remove_soft_hyphen=(config.remove_soft_hyphen if config else True),
        normalize_equivalent_punctuation=(config.normalize_equivalent_punctuation if config else True),
        pii_redaction=False,
    ))
    if result.validation.status in {"empty", "whitespace_only"}:
        return result.validation, ""
    if not result.validation.valid:
        return result.validation, ""
    return result.validation, result.normalized_text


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
    language_mode: str = "auto", language_hint: str | None = None,
    language_stats: dict | None = None,
) -> list[dict]:
    from app.ingestion.chunks import detect_language, split_sentences

    cleaning = clean_text(
        text or "", source_format=source_filename.rsplit(".", 1)[-1].lower()
        if source_filename and "." in source_filename else None,
        extraction_method=extraction_method, language_hint=language_hint,
        language_mode=language_mode,
        policy=CleaningPolicy(pii_redaction=False),
        source_lineage=provenance,
    )
    validation, normalized = cleaning.validation, cleaning.normalized_text
    if not validation.valid and validation.status not in {"empty", "whitespace_only"}:
        raise ValueError("Text validation failed: " + "; ".join(validation.errors))
    normalized = normalized.strip()
    if not normalized:
        return []
    hint = language_hint or (default_language if language_mode == "hint" else None)
    language = detect_language(normalized, hint, mode=language_mode)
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
        language_mode=language_mode, excluded_counter=language_stats,
    )
    for chunk in chunks:
        sentence = chunk["text"].strip()
        if not sentence:
            continue
        chunk["text"] = sentence
        chunk["normalized_content"] = normalize_for_hash(sentence)
        chunk["content_hash"] = content_hash(sentence)
        chunk["normalization_version"] = "text-cleaning-v1"
        chunk["transformations_applied"] = list(cleaning.transformations_applied)
        chunk["removed_content_counts"] = cleaning.removed_content_counts
        chunk["validation_status"] = cleaning.validation_status
        chunk["quality_score"] = cleaning.quality_score
        chunk["quality_reasons"] = list(cleaning.quality_reasons)
        chunk["processing_eligibility"] = cleaning.processing_eligibility
        chunk["source_lineage"] = cleaning.source_lineage
        records.append(chunk)
    return records
