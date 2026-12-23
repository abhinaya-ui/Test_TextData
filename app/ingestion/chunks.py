"""Language-aware paragraph and sentence processing."""

from __future__ import annotations

import re
import unicodedata
import uuid

try:
    import pysbd
except ImportError:  # Keep the pipeline usable with the standard-library fallback.
    pysbd = None

from app.ingestion.languages import (
    detect_language_info, get_language_profile, normalize_unicode_text, script_language,
)
from app.ingestion.normalization import normalize_text
from app.ingestion.nlp import analyze_sentences_batch
from app.ingestion.textquality import is_telugu_char


_SENTENCE_END = re.compile(r"[.!?\u061f\u0964\u0965\u06d4]+[\"\u201d\u2019)\]]*")
_URL_OR_EMAIL = re.compile(r"(?:https?://|www\.)[^\s]+|[\w.+-]+@[\w.-]+\.[A-Za-z]{2,}", re.IGNORECASE)
_DECIMAL = re.compile(r"(?<=\d)\.(?=\d)")
def _abbreviations() -> set[str]:
    from app.ingestion.languages import language_profiles
    return set().union(*(profile.abbreviations for profile in language_profiles().values()))


def detect_language(text: str, hint: str | None = None, *, mode: str = "auto") -> str | None:
    return detect_language_info(text, hint, mode=mode).language


def _get_segmenter(language: str | None):
    lang = (language or "en").split("-")[0]
    if pysbd is None:
        return _FallbackSegmenter()
    try:
        profile = get_language_profile(lang)
        segment_language = (profile.bcp47_tags[0] if profile and profile.bcp47_tags else lang)
        return pysbd.Segmenter(language=segment_language.split("-", 1)[0], clean=False)
    except Exception:
        return pysbd.Segmenter(language="en", clean=False)


class _FallbackSegmenter:
    def segment(self, paragraph: str) -> list[str]:
        return _split_script_aware(paragraph)


def _normalize_paragraphs(text: str) -> list[str]:
    normalized_text = normalize_unicode_text(text)
    raw_paragraphs = re.split(r"\n\s*\n+", normalized_text)
    paragraphs = []
    bullet_pattern = re.compile(r"^\s*(?:[-*•▪◦‣]|\d+[.)])\s+")
    for paragraph in raw_paragraphs:
        lines = [line.strip() for line in paragraph.splitlines() if line.strip()]
        current: list[str] = []
        for line in lines:
            is_bullet = bool(bullet_pattern.match(line))
            is_heading = len(line) <= 120 and not re.search(r"[.!?।॥:]$", line) and (line.isupper() or line.endswith(":"))
            if (is_bullet or is_heading) and current:
                paragraphs.append(" ".join(current).strip())
                current = []
            if is_bullet or is_heading:
                if current:
                    paragraphs.append(" ".join(current).strip())
                    current = []
                paragraphs.append(re.sub(r"\s+", " ", line).strip())
            else:
                current.append(line)
        if current:
            paragraphs.append(re.sub(r"\s+", " ", " ".join(current)).strip())
    return paragraphs


def _ends_with_abbreviation(piece: str) -> bool:
    if not piece.endswith("."):
        return False
    token = piece.rsplit(None, 1)[-1].rstrip(".").casefold()
    if token in _abbreviations():
        return True
    # Only Latin initials are treated generically. Short Indic words such as
    # Telugu "నా" are valid sentence-final words and must not be merged.
    return len(token) <= 2 and token.isascii() and token.isalpha()


def _protect_non_sentence_dots(paragraph: str) -> str:
    protected = paragraph
    for match in reversed(list(_URL_OR_EMAIL.finditer(protected))):
        value = match.group(0).replace(".", "\uf000")
        protected = protected[:match.start()] + value + protected[match.end():]
    protected = _DECIMAL.sub("\uf000", protected)
    for abbreviation in sorted(_abbreviations(), key=len, reverse=True):
        pattern = re.compile(r"(?<!\w)" + re.escape(abbreviation) + r"\.(?!\w)", re.IGNORECASE)
        protected = pattern.sub(lambda match: match.group(0)[:-1] + "\uf000", protected)
    protected = re.sub(r"\b([A-Za-z])\.", lambda match: match.group(1) + "\uf000", protected)
    return protected


def _plausible_sentence_start(text: str, language: str | None = None) -> bool:
    candidate = text.lstrip()
    if not candidate:
        return True
    first = candidate[0]
    if first in "\"'“‘([{":
        return len(candidate) > 1 and _plausible_sentence_start(candidate[1:], language)
    if first.isupper() or first.isdigit():
        return True
    if first.isascii() and first.isalpha():
        return False
    # Indic scripts have no case; a letter/mark is a valid start. A hint is
    # intentionally not required so mixed-language paragraphs remain usable.
    return bool(unicodedata.category(first).startswith(("L", "M")))


def _split_script_aware(paragraph: str, language: str | None = None) -> list[str]:
    """Split Indic/mixed text while protecting URLs, decimals and abbreviations."""
    protected = _protect_non_sentence_dots(paragraph)
    sentences: list[str] = []
    start = 0
    for match in _SENTENCE_END.finditer(protected):
        if match.end() < len(protected) and not protected[match.end()].isspace():
            continue
        candidate = protected[start:match.end()].strip()
        if not candidate or _ends_with_abbreviation(candidate):
            continue
        following = protected[match.end():]
        has_closing_quote = match.group(0)[0] in ".\u0964\u0965\u06d4" and bool(
            re.search(r"[\"\u201d\u2019)\]]$", match.group(0))
        )
        if following and not _plausible_sentence_start(following, language) and not has_closing_quote:
            continue
        sentences.append(candidate.replace("\uf000", "."))
        start = match.end()
    tail = protected[start:].strip().replace("\uf000", ".")
    if tail:
        sentences.append(tail)
    return sentences


def _split_telugu(paragraph: str) -> list[str]:
    """Backward-compatible alias for the shared Indic segmenter."""
    return _split_script_aware(paragraph, "te")


def _split_paragraph(paragraph: str, segmenter, language: str | None = None) -> list[str]:
    detected = detect_language_info(paragraph, language)
    profile = get_language_profile(detected.language)
    if (profile and profile.script) or script_language(paragraph):
        return _split_script_aware(paragraph, detected.language)
    try:
        sentences = segmenter.segment(paragraph)
    except Exception:
        sentences = re.split(r"(?<=[.!?])\s+", paragraph)
    return [sentence.strip() for sentence in sentences if sentence and sentence.strip()]


def merge_short_sentences(sentences: list[str], minimum_words: int = 4) -> list[str]:
    """Merge short sentence fragments without changing their source order.

    A fragment is joined to the preceding sentence when one exists;
    otherwise it is joined to the following sentence.  A document containing
    only one short sentence is retained because there is no safe neighbouring
    context to merge with.  This is applied by the ingestion pipeline, while
    ``split_sentences`` remains available as the lossless segmentation API.
    """
    minimum_words = max(1, int(minimum_words))
    merged = [sentence.strip() for sentence in sentences if sentence and sentence.strip()]
    index = 0
    while index < len(merged):
        if len(merged[index].split()) >= minimum_words:
            index += 1
            continue
        if index > 0:
            merged[index - 1] = f"{merged[index - 1]} {merged[index]}".strip()
            del merged[index]
            index -= 1
        elif index + 1 < len(merged):
            merged[index + 1] = f"{merged[index]} {merged[index + 1]}".strip()
            del merged[index]
        else:
            index += 1
    return merged


def split_sentences(
    text: str, language: str | None = None, document_id: str | None = None,
    *, domain_id: str | None = None, source_filename: str | None = None,
    page_number: int | None = None, section_index: int | None = None,
    page_id: str | None = None, processing_job_id: str | None = None,
    extraction_method: str | None = None,
    provenance: dict | None = None, pii_redacted: bool = False,
    pii_redaction_counts: dict | None = None,
    language_mode: str = "auto", excluded_counter: dict[str, int] | None = None,
) -> list[dict]:
    if not isinstance(text, str):
        raise TypeError("Input text must be a string.")
    if not text.strip():
        return []
    document_id = document_id or str(uuid.uuid4())
    paragraphs = _normalize_paragraphs(text)
    document_detection = detect_language_info(text, language, mode=language_mode)
    segmenter = _get_segmenter(document_detection.language or language)
    chunks = []
    chunk_number = 1
    for paragraph_number, paragraph in enumerate(paragraphs, start=1):
        sentences = _split_paragraph(paragraph, segmenter, document_detection.language or language)
        candidates = []
        for sentence in sentences:
            detection = detect_language_info(sentence, language, mode=language_mode)
            if language_mode == "strict" and detection.language != language:
                if excluded_counter is not None:
                    excluded_counter["strict_excluded_sentences"] = excluded_counter.get("strict_excluded_sentences", 0) + 1
                continue
            original = sentence.strip()
            candidates.append((original, normalize_text(original), detection))
        enriched = analyze_sentences_batch([
            {"raw_text": original, "normalized_text": normalized_sentence,
             "document_language": detection.language or document_detection.language,
             "language_mode": language_mode}
            for original, normalized_sentence, detection in candidates
        ])
        for sentence_number, ((original, normalized_sentence, detection), nlp) in enumerate(zip(candidates, enriched), start=1):
            chunks.append({
                "chunk_id": f"chunk_{chunk_number:06d}",
                "document_id": document_id,
                "paragraph_id": f"paragraph_{paragraph_number:06d}",
                "sentence_id": sentence_number,
                "sentence_index": chunk_number,
                "text": original,
                "sentence_text": original,
                "original_sentence": original,
                "normalized_sentence": normalized_sentence,
                "raw_text": nlp["raw_text"], "normalized_text": nlp["normalized_text"],
                "word_count": nlp["word_count"],
                "language": nlp["language"] or detection.language or document_detection.language or language,
                "language_confidence": nlp["language_confidence"] or detection.confidence,
                "language_detection_method": nlp["language_detection_method"],
                "language_model_version": nlp.get("language_model_version"),
                "language_status": nlp.get("language_status"),
                "code_switching": nlp["code_switching"],
                "detected_languages": nlp["detected_languages"],
                "script": nlp.get("script"),
                "script_confidence": nlp.get("script_confidence"), "script_method": nlp.get("script_method"),
                "script_model_version": nlp.get("script_model_version"), "script_status": nlp.get("script_status"),
                "sentiment": nlp["sentiment"], "sentiment_score": nlp["sentiment_score"],
                "sentiment_confidence": nlp.get("sentiment_confidence"),
                "sentiment_method": nlp.get("sentiment_method"),
                "sentiment_model_version": nlp.get("sentiment_model_version"),
                "sentiment_status": nlp.get("sentiment_status"),
                "tone": nlp["tone"], "gender": nlp["gender"],
                "gender_representation": nlp["gender_representation"],
                "tone_confidence": nlp.get("tone_confidence"), "tone_method": nlp.get("tone_method"),
                "tone_model_version": nlp.get("tone_model_version"), "tone_status": nlp.get("tone_status"),
                "gender_confidence": nlp.get("gender_confidence"), "gender_method": nlp.get("gender_method"),
                "gender_model_version": nlp.get("gender_model_version"), "gender_status": nlp.get("gender_status"),
                "pos_tags": nlp["pos_tags"],
                "pos_tagging_method": nlp["pos_tagging_method"], "entities": nlp["entities"],
                "pos_confidence": nlp.get("pos_confidence"), "pos_model_version": nlp.get("pos_model_version"),
                "pos_status": nlp.get("pos_status"), "entity_confidence": nlp.get("entity_confidence"),
                "entity_method": nlp.get("entity_method"), "entity_model_version": nlp.get("entity_model_version"),
                "entity_status": nlp.get("entity_status"), "token_count": nlp.get("token_count"),
                "word_count_method": nlp.get("word_count_method"), "word_count_confidence": nlp.get("word_count_confidence"),
                "word_count_status": nlp.get("word_count_status"), "quality_score": nlp.get("quality_score"),
                "quality_reasons": nlp.get("quality_reasons"), "quality_method": nlp.get("quality_method"),
                "quality_model_version": nlp.get("quality_model_version"), "quality_status": nlp.get("quality_status"),
                "topic": nlp.get("topic"), "topic_confidence": nlp.get("topic_confidence"),
                "topic_method": nlp.get("topic_method"), "topic_model_version": nlp.get("topic_model_version"),
                "topic_status": nlp.get("topic_status"), "toxicity": nlp.get("toxicity"),
                "toxicity_confidence": nlp.get("toxicity_confidence"), "toxicity_method": nlp.get("toxicity_method"),
                "toxicity_model_version": nlp.get("toxicity_model_version"), "toxicity_status": nlp.get("toxicity_status"),
                "pii_detected": nlp.get("pii_detected"), "pii_counts": nlp.get("pii_counts"),
                "pii_confidence": nlp.get("pii_confidence"), "pii_method": nlp.get("pii_method"),
                "pii_model_version": nlp.get("pii_model_version"), "pii_status": nlp.get("pii_status"),
                "domain_id": domain_id,
                "source_filename": source_filename,
                "page_number": page_number,
                "page_id": page_id,
                "processing_job_id": processing_job_id,
                "extraction_method": extraction_method,
                "provenance": provenance or {},
                "pii_redacted": pii_redacted,
                "pii_redaction_counts": pii_redaction_counts or {},
                "section_index": section_index or paragraph_number,
            })
            chunk_number += 1
    return chunks
