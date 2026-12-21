"""Non-destructive validation of extracted text."""

from __future__ import annotations

import unicodedata
from dataclasses import dataclass, field

from app.ingestion.textquality import native_text_looks_garbled


@dataclass(frozen=True)
class TextValidationResult:
    valid: bool
    status: str
    errors: tuple[str, ...] = field(default_factory=tuple)
    character_count: int = 0
    replacement_character_count: int = 0


def validate_text(text: str) -> TextValidationResult:
    if not isinstance(text, str):
        return TextValidationResult(False, "invalid_type", ("Text must be a string",))
    if not text:
        return TextValidationResult(False, "empty", ("Text is empty",))
    if not text.strip():
        return TextValidationResult(False, "whitespace_only", ("Text contains only whitespace",))

    errors: list[str] = []
    try:
        text.encode("utf-8")
    except UnicodeEncodeError:
        errors.append("Text contains invalid Unicode surrogate characters")

    replacement_count = text.count("\ufffd")
    if replacement_count and replacement_count / max(1, len(text)) >= 0.02:
        errors.append("Text contains too many Unicode replacement characters")

    control_count = sum(
        1 for char in text
        if unicodedata.category(char) == "Cc" and char not in "\n\r\t"
    )
    if control_count / max(1, len(text)) >= 0.02:
        errors.append("Text contains excessive control characters")

    if native_text_looks_garbled(text):
        errors.append("Text appears corrupted by a font-to-Unicode mapping")

    if errors:
        return TextValidationResult(False, "corrupt", tuple(errors), len(text), replacement_count)
    return TextValidationResult(True, "valid", character_count=len(text), replacement_character_count=replacement_count)
