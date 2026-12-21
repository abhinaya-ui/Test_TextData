"""Conservative, deterministic PII detection for Indian-oriented corpora."""
from __future__ import annotations
from dataclasses import dataclass
import re

PATTERNS = {
    "email": re.compile(r"(?i)\b[a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,}\b"),
    "phone_india": re.compile(r"(?<!\d)(?:\+?91[\s.-]?)?[6-9]\d{9}(?!\d)"),
    "aadhaar_like": re.compile(r"(?<!\d)(?:\d{4}[ -]){2}\d{4}(?!\d)"),
    "pan": re.compile(r"\b[A-Z]{5}\d{4}[A-Z]\b"),
    "voter_id": re.compile(r"\b[A-Z]{3}\d{7}\b"),
}

@dataclass(frozen=True)
class PiiResult:
    text: str
    counts: dict[str, int]
    redacted: bool

def redact_pii(text: str, *, enabled: bool = True) -> PiiResult:
    if not enabled or not text:
        return PiiResult(text, {}, False)
    counts: dict[str, int] = {}
    output = text
    # Email and phone are applied first to avoid overlapping numeric matches.
    for category, pattern in PATTERNS.items():
        def replace(match, category=category):
            counts[category] = counts.get(category, 0) + 1
            return f"<PII_{category.upper()}>"
        output = pattern.sub(replace, output)
    return PiiResult(output, counts, bool(counts))
