"""Explainable dataset-quality measurements; scores do not silently reject text."""
from __future__ import annotations
import math
import statistics
import unicodedata
from collections import Counter

def score_text(text: str, *, language_confidence: float | None = None,
               garbled_score: float | None = None, ocr_confidence: float | None = None,
               boilerplate_ratio: float = 0.0, duplicate_similarity: float | None = None) -> dict:
    value = text or ""
    chars = len(value)
    replacement = value.count("\ufffd") / max(1, chars)
    symbols = sum(unicodedata.category(c).startswith("S") for c in value) / max(1, chars)
    words = value.split()
    lengths = [len(word) for word in words]
    repetition = 1.0 - len(set(words)) / max(1, len(words))
    components = {
        "length": min(1.0, math.log1p(chars) / math.log1p(10000)),
        "repetition": max(0.0, 1.0 - repetition),
        "symbol_ratio": max(0.0, 1.0 - min(1.0, symbols * 4)),
        "replacement_ratio": max(0.0, 1.0 - min(1.0, replacement * 20)),
        "sentence_length": max(0.0, 1.0 - min(1.0, (statistics.pstdev(lengths) / 100 if len(lengths) > 1 else 0))),
        "language_confidence": max(0.0, min(1.0, language_confidence if language_confidence is not None else 0.0)),
        "garbled_text": max(0.0, 1.0 - min(1.0, garbled_score or 0.0)),
        "ocr_confidence": max(0.0, min(1.0, ocr_confidence if ocr_confidence is not None else 1.0)),
        "boilerplate": max(0.0, 1.0 - min(1.0, boilerplate_ratio)),
        "duplicate_similarity": max(0.0, 1.0 - min(1.0, duplicate_similarity or 0.0)),
    }
    overall = round(sum(components.values()) / len(components), 4)
    reasons = []
    if replacement > 0: reasons.append("replacement_characters")
    if symbols > 0.25: reasons.append("excessive_symbols")
    if repetition > 0.8: reasons.append("high_repetition")
    return {"overall": overall, "components": components, "reasons": reasons,
            "word_count": len(words), "character_count": chars,
            "sentence_length_mean": round(statistics.mean(lengths), 2) if lengths else 0.0}
