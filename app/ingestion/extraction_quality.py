"""Format-independent quality checks for extracted text."""

from __future__ import annotations

from dataclasses import asdict, dataclass
import re
import unicodedata

from app.ingestion.textquality import native_text_quality


@dataclass(frozen=True)
class ExtractionQuality:
    score: float
    warnings: tuple[str, ...]
    character_count: int
    replacement_character_count: int
    control_character_count: int
    repeated_character_runs: int
    line_count: int

    def as_dict(self) -> dict:
        result = asdict(self)
        result["warnings"] = list(self.warnings)
        return result


def assess_text(text: str | None) -> ExtractionQuality:
    """Detect suspicious loss/corruption without deleting any source text."""
    value = text or ""
    warnings: list[str] = []
    replacement = value.count("\ufffd")
    controls = sum(
        1 for char in value
        if unicodedata.category(char) == "Cc" and char not in "\n\r\t"
    )
    repeated = len(re.findall(r"(.)\1{7,}", value, flags=re.DOTALL))
    nonempty_lines = [line.strip() for line in value.splitlines() if line.strip()]

    if not value.strip():
        warnings.append("empty_or_whitespace_only")
    if replacement:
        warnings.append("unicode_replacement_characters")
    if controls:
        warnings.append("unexpected_control_characters")
    if repeated:
        warnings.append("excessive_repeated_characters")
    if len(nonempty_lines) >= 4:
        lengths = [len(line) for line in nonempty_lines]
        if max(lengths) > 8 * max(1, min(lengths)):
            warnings.append("irregular_line_lengths_possible_reading_order_issue")
    script_quality = native_text_quality(value)
    warnings.extend(script_quality["warnings"])

    penalty = min(1.0, 0.2 * len(warnings) + 0.1 * min(5, replacement + controls))
    return ExtractionQuality(
        score=round(max(0.0, 1.0 - penalty), 4),
        warnings=tuple(warnings),
        character_count=len(value),
        replacement_character_count=replacement,
        control_character_count=controls,
        repeated_character_runs=repeated,
        line_count=len(nonempty_lines),
    )
