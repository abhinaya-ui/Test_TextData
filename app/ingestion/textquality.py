"""Script-aware quality checks for PDF text layers."""

from __future__ import annotations

import unicodedata

from app.ingestion.languages import script_ranges

MIN_SCRIPT_CHARS = 10
VIRAMAS = set("਼्্્ொ்్್്" )


def _script_for(char: str) -> str | None:
    code = ord(char)
    for script, (start, end) in script_ranges().items():
        if start <= code <= end:
            return script
    return None


def is_script_char(char: str, script: str) -> bool:
    return _script_for(char) == script


def is_telugu_char(char: str) -> bool:
    """Compatibility alias; new code should use ``is_script_char``."""
    return is_script_char(char, "telugu")


def _is_letter_or_mark(char: str) -> bool:
    return unicodedata.category(char).startswith(("L", "M"))


def script_shares(text: str) -> dict[str, float]:
    counts: dict[str, int] = {}
    total = 0
    for char in text:
        if _is_letter_or_mark(char):
            total += 1
            script = _script_for(char) or ("latin" if char.isascii() else "other")
            counts[script] = counts.get(script, 0) + 1
    return {script: count / total for script, count in counts.items()} if total else {}


def telugu_share(text: str) -> float:
    return script_shares(text).get("telugu", 0.0)


def _quality_flags(text: str) -> list[str]:
    if not text:
        return []
    flags: list[str] = []
    visible = [char for char in text if not char.isspace()]
    letters_marks = [char for char in visible if _is_letter_or_mark(char)]
    if any(unicodedata.category(char) == "Co" for char in text):
        flags.append("private_use_characters")
    if "\ufffd" in text:
        flags.append("unicode_replacement_characters")
    if visible and sum(unicodedata.category(char)[0] in {"S", "P"} for char in visible) / len(visible) > 0.55:
        flags.append("excessive_symbols_or_punctuation")
    if letters_marks:
        orphan_marks = sum(
            unicodedata.category(char).startswith("M") and (index == 0 or not _is_letter_or_mark(text[index - 1]))
            for index, char in enumerate(text)
        )
        if orphan_marks / len(letters_marks) > 0.20:
            flags.append("orphan_combining_marks")
    virama_orphans = sum(
        char in VIRAMAS and (index == 0 or not _is_letter_or_mark(text[index - 1]))
        for index, char in enumerate(text)
    )
    if virama_orphans:
        flags.append("invalid_virama_usage")
    return flags


def native_text_quality(text: str) -> dict:
    flags = _quality_flags(text)
    shares = script_shares(text)
    # A small amount of Latin/digits/punctuation in Indic text is normal. The
    # legacy-font detector supplies the stronger font-level signal.
    if any(share >= 0.20 for script, share in shares.items() if script != "latin"):
        if shares.get("other", 0.0) > 0.25:
            flags.append("invalid_script_distribution")
    return {"warnings": sorted(set(flags)), "script_shares": shares,
            "valid": not flags, "confidence": max(0.0, 1.0 - 0.2 * len(set(flags)))}


def native_text_looks_garbled(text: str, threshold: float = 0.02) -> bool:
    """Detect corruption without rejecting normal mixed-language documents."""
    if not text:
        return False
    shares = script_shares(text)
    non_latin_indic = max((share for script, share in shares.items() if script != "latin"), default=0.0)
    if non_latin_indic < 0.20:
        return False
    flags = set(_quality_flags(text))
    if flags & {"private_use_characters", "unicode_replacement_characters", "orphan_combining_marks", "invalid_virama_usage"}:
        return True
    # Keep the historical Telugu heuristic for stray Latin-extended glyphs,
    # and generalize it to every Indic script.
    suspect = sum(
        0x00C0 <= ord(char) <= 0x052F or 0xE000 <= ord(char) <= 0xF8FF
        for char in text
    )
    script_chars = sum(1 for char in text if _script_for(char))
    return bool(script_chars >= MIN_SCRIPT_CHARS and suspect / max(1, script_chars + suspect) >= threshold)
