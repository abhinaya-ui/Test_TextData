"""Shared, conservative, auditable text cleaning pipeline.

The pipeline deliberately keeps source text immutable.  It returns both the
cleaned representation and an audit record describing every transformation.
"""
from __future__ import annotations

import html
import re
import unicodedata
from dataclasses import dataclass, field
from hashlib import sha256
from typing import Any

from app.ingestion.languages import detect_language_info
from app.ingestion.normalization import NormalizationConfig, normalize_text
from app.ingestion.pii import redact_pii
from app.ingestion.quality import score_text
from app.ingestion.text_validation import TextValidationResult, validate_text

NORMALIZATION_VERSION = "text-cleaning-v1"
_ENTITY = re.compile(r"&(?:#\d{1,7}|#x[0-9a-f]{1,6}|[a-z][a-z0-9]{1,31});", re.I)
_PAGE_NUMBER = re.compile(r"^\s*(?:page\s+)?(?:\d{1,5}|[-–—]\s*\d{1,5}\s*[-–—])\s*$", re.I)
_SAFE_DEHYPHEN = re.compile(r"(?<=[\w])-[ \t]*\n[ \t]*(?=[\w])", re.UNICODE)
_OCR_JOIN = re.compile(r"(?<![.!?।॥:;])\n(?=[a-z\u0900-\u0dff])", re.I)
_BOILERPLATE = re.compile(r"^(?:accept cookies?|cookie settings?|subscribe|sign in|log in|all rights reserved)\b", re.I)


@dataclass(frozen=True)
class CleaningPolicy:
    pii_redaction: bool = False
    remove_navigation: bool = True
    remove_layout_artifacts: bool = True
    reconstruct_ocr_lines: bool = True
    dehyphenate: bool = True
    unicode_form: str = "NFC"
    collapse_whitespace: bool = True
    trim_lines: bool = True
    remove_soft_hyphen: bool = True
    normalize_equivalent_punctuation: bool = True
    # Scores below quarantine/reject are not eligible for the primary dataset.
    accepted_threshold: float = 0.65
    warning_threshold: float = 0.45
    quarantine_threshold: float = 0.25


@dataclass(frozen=True)
class CleaningResult:
    original_text: str
    normalized_text: str
    redacted_text: str
    validation: TextValidationResult
    validation_status: str
    quality_score: float
    quality_reasons: tuple[str, ...]
    processing_eligibility: str
    language: str | None
    language_confidence: float
    language_detection_method: str
    transformations_applied: tuple[str, ...] = field(default_factory=tuple)
    removed_content_counts: dict[str, int] = field(default_factory=dict)
    source_lineage: dict[str, Any] = field(default_factory=dict)
    pii_counts: dict[str, int] = field(default_factory=dict)

    def audit(self) -> dict[str, Any]:
        return {
            "normalization_version": NORMALIZATION_VERSION,
            "transformations_applied": list(self.transformations_applied),
            "removed_content_counts": dict(self.removed_content_counts),
            "validation_status": self.validation_status,
            "quality_score": self.quality_score,
            "quality_reasons": list(self.quality_reasons),
            "processing_eligibility": self.processing_eligibility,
            "language": self.language,
            "language_confidence": self.language_confidence,
            "language_detection_method": self.language_detection_method,
            "source_lineage": dict(self.source_lineage),
            "pii_counts": dict(self.pii_counts),
        }


def _decode_source(value: str | bytes, source_encoding: str | None) -> tuple[str, str, list[str]]:
    if isinstance(value, str):
        return value, "unicode-string", []
    if not isinstance(value, (bytes, bytearray)):
        raise TypeError("text must be str or bytes")
    raw = bytes(value)
    if raw.startswith(b"\xef\xbb\xbf"):
        return raw.decode("utf-8-sig"), "utf-8-sig", ["encoding_bom_removed"]
    try:
        return raw.decode("utf-8"), "utf-8", ["encoding_utf8"]
    except UnicodeDecodeError:
        if source_encoding:
            return raw.decode(source_encoding, errors="strict"), source_encoding, ["encoding_declared"]
        # cp1252 is a reversible last-resort decode for legacy web/document
        # bytes. It is recorded, never hidden, and does not invent characters.
        return raw.decode("cp1252", errors="replace"), "cp1252", ["encoding_legacy_fallback"]


def _decode_entities_once(value: str) -> tuple[str, int]:
    decoded = html.unescape(value)
    # Avoid repeatedly decoding nested escaped entities on retries.
    if _ENTITY.search(decoded):
        return value, 0
    return decoded, int(decoded != value)


def _remove_controls(value: str) -> tuple[str, int]:
    removed = 0
    output = []
    for char in value:
        category = unicodedata.category(char)
        # ZWJ/ZWNJ and Arabic Letter Mark are retained for shaping and script
        # behavior. Other controls are not linguistic content.
        if category == "Cc" and char not in "\n\r\t":
            removed += 1
            continue
        if category == "Cf" and char not in {"\u200c", "\u200d", "\u061c"}:
            removed += 1
            continue
        output.append(char)
    return "".join(output), removed


def _layout_cleanup(value: str, *, context: dict[str, Any] | None, source_format: str | None) -> tuple[str, dict[str, int]]:
    counts = {"page_numbers": 0, "repeated_layout_lines": 0, "boilerplate_lines": 0}
    lines = value.splitlines()
    repeated = (context or {}).setdefault("layout_line_counts", {})
    result = []
    for index, line in enumerate(lines):
        stripped = line.strip()
        if _PAGE_NUMBER.match(stripped) and (index == 0 or index == len(lines) - 1):
            counts["page_numbers"] += 1
            continue
        if source_format in {"html", "crawl", "wikipedia"} and _BOILERPLATE.match(stripped):
            counts["boilerplate_lines"] += 1
            continue
        if stripped and (index <= 2 or index >= len(lines) - 3):
            prior = int(repeated.get(stripped, 0))
            repeated[stripped] = prior + 1
            if prior >= 1:
                counts["repeated_layout_lines"] += 1
                continue
        result.append(line)
    return "\n".join(result), counts


def _reconstruct_lines(value: str) -> tuple[str, int]:
    reconstructed = _OCR_JOIN.sub(" ", value)
    return reconstructed, int(reconstructed != value)


def _dehyphenate(value: str) -> tuple[str, int]:
    result = _SAFE_DEHYPHEN.sub("", value)
    return result, int(result != value)


def _eligibility(validation: TextValidationResult, score: float, reasons: list[str], policy: CleaningPolicy) -> str:
    if validation.status in {"empty", "whitespace_only", "invalid_type", "corrupt"}:
        return "rejected"
    if score < policy.quarantine_threshold or "replacement_characters" in reasons:
        return "quarantined"
    if score < policy.accepted_threshold or reasons:
        return "accepted_with_warning" if score >= policy.warning_threshold else "quarantined"
    return "accepted"


def clean_text(value: str | bytes, *, source_format: str | None = None,
               source_encoding: str | None = None, extraction_method: str | None = None,
               language_hint: str | None = None, language_mode: str = "auto",
               policy: CleaningPolicy | None = None, context: dict[str, Any] | None = None,
               source_lineage: dict[str, Any] | None = None) -> CleaningResult:
    options = policy or CleaningPolicy()
    original, encoding, transformations = _decode_source(value, source_encoding)
    removed: dict[str, int] = {}
    current = original

    # Ordered stages: encoding/UTF-8 validation, legacy recovery marker,
    # Unicode normalization, entity decoding, then control/invisible policy.
    current = unicodedata.normalize(options.unicode_form, current)
    transformations.append("unicode_normalized")
    legacy_mapping = (source_lineage or {}).get("legacy_font_mapping") or {}
    if legacy_mapping:
        recovered = "".join(legacy_mapping.get(char, char) for char in current)
        if recovered != current:
            current = recovered
            transformations.append("legacy_font_recovered")
    elif (source_lineage or {}).get("legacy_font_suspected"):
        transformations.append("legacy_font_recovery_required")
    if source_format in {"html", "xml", "wikipedia", "crawl"}:
        current, count = _decode_entities_once(current)
        if count:
            transformations.append("html_entities_decoded")
            removed["html_entities_decoded"] = count
    current, control_count = _remove_controls(current)
    if control_count:
        transformations.append("invalid_controls_removed")
        removed["invalid_controls"] = control_count
    if extraction_method and "ocr" in extraction_method.lower() and options.reconstruct_ocr_lines:
        current, changed = _reconstruct_lines(current)
        if changed:
            transformations.append("ocr_line_breaks_reconstructed")
    if options.dehyphenate:
        current, changed = _dehyphenate(current)
        if changed:
            transformations.append("safe_dehyphenation")
    if options.remove_layout_artifacts:
        current, layout_counts = _layout_cleanup(current, context=context, source_format=source_format)
        for key, count in layout_counts.items():
            if count:
                removed[key] = count
                transformations.append(key + "_removed")
    current = normalize_text(current, NormalizationConfig(unicode_form=options.unicode_form,
                                                          remove_soft_hyphen=options.remove_soft_hyphen,
                                                          remove_control_characters=False,
                                                          collapse_whitespace=options.collapse_whitespace,
                                                          trim_lines=options.trim_lines,
                                                          normalize_equivalent_punctuation=options.normalize_equivalent_punctuation))
    transformations.append("whitespace_normalized")
    validation = validate_text(current)
    detection = detect_language_info(current, language_hint, mode=language_mode) if current.strip() else None
    quality = score_text(current, language_confidence=detection.confidence if detection else 0.0,
                         garbled_score=1.0 if validation.status == "corrupt" else 0.0)
    reasons = list(quality.get("reasons", []))
    if validation.errors:
        reasons.extend(validation.errors)
    pii = redact_pii(current, enabled=options.pii_redaction)
    if pii.redacted:
        transformations.append("pii_redacted")
        removed["pii"] = sum(pii.counts.values())
    lineage = {"source_sha256": sha256(original.encode("utf-8", errors="replace")).hexdigest(),
               "original_length": len(original), "normalized_length": len(current),
               "encoding": encoding, "source_offsets": {"start": 0, "end": len(original)},
               **(source_lineage or {})}
    eligibility = _eligibility(validation, float(quality["overall"]), reasons, options)
    return CleaningResult(original, current, pii.text, validation, validation.status,
                          float(quality["overall"]), tuple(dict.fromkeys(reasons)), eligibility,
                          detection.language if detection else None,
                          float(detection.confidence if detection else 0.0),
                          detection.method if detection else "none",
                          tuple(dict.fromkeys(transformations)), removed, lineage, pii.counts)

