"""Deterministic script-aware language identification for Indic text."""

from __future__ import annotations

import re
import unicodedata
from collections import Counter
from dataclasses import dataclass, field

from app.ingestion.normalization import normalize_text

SUPPORTED_LANGUAGES = {
    "en", "hi", "mr", "te", "ta", "bn", "as", "pa", "or", "ur", "kn", "ml", "gu",
}
SCRIPT_RANGES = {
    "devanagari": (0x0900, 0x097F), "bengali": (0x0980, 0x09FF),
    "gurmukhi": (0x0A00, 0x0A7F), "gujarati": (0x0A80, 0x0AFF),
    "oriya": (0x0B00, 0x0B7F), "tamil": (0x0B80, 0x0BFF),
    "telugu": (0x0C00, 0x0C7F), "kannada": (0x0C80, 0x0CFF),
    "malayalam": (0x0D00, 0x0D7F), "arabic": (0x0600, 0x06FF),
}


@dataclass(frozen=True)
class LanguageProfile:
    code: str
    script: str | None
    keywords: frozenset[str] = frozenset()
    abbreviations: frozenset[str] = frozenset()


LANGUAGE_PROFILES: dict[str, LanguageProfile] = {
    "en": LanguageProfile("en", "latin", abbreviations=frozenset(
        {"dr", "mr", "mrs", "ms", "prof", "no", "rs", "st", "vs", "sri", "smt", "sr", "jr", "mt"}
    )),
    "hi": LanguageProfile("hi", "devanagari", frozenset("यह है और में की का के नहीं एक हिंदी भाषा दस्तावेज़ रु डॉ".split()), frozenset({"डॉ", "श्री", "श्रीमती", "रु", "रू"})),
    "mr": LanguageProfile("mr", "devanagari", frozenset("हा हे आहे आणि मध्ये मराठी दस्तऐवज दुसरे एक".split()), frozenset({"डॉ", "श्री", "श्रीमती", "रु"})),
    "te": LanguageProfile("te", "telugu", frozenset("ఇది తెలుగు మరియు ఒక వాక్యం ఉంది భాష".split()), frozenset({"డా", "శ్రీ", "శ్రీమతి", "రూ", "ప్రొ"})),
    "ta": LanguageProfile("ta", "tamil", frozenset("இது தமிழ் மற்றும் ஒரு வாக்கியம் உள்ளது மொழி".split()), frozenset({"திரு", "திருமதி"})),
    "bn": LanguageProfile("bn", "bengali", frozenset("এটি বাংলা এবং একটি বাক্য ভাষা".split()), frozenset({"শ্রী", "ডা"})),
    "as": LanguageProfile("as", "bengali", frozenset("এই অসমীয়া আৰু এটা বাক্য ভাষা".split())),
    "pa": LanguageProfile("pa", "gurmukhi", frozenset("ਇਹ ਪੰਜਾਬੀ ਅਤੇ ਇੱਕ ਵਾਕ ਭਾਸ਼ਾ".split())),
    "or": LanguageProfile("or", "oriya", frozenset("ଏହା ଓଡ଼ିଆ ଏବଂ ଗୋଟିଏ ବାକ୍ୟ ଭାଷା".split())),
    "ur": LanguageProfile("ur", "arabic", frozenset("یہ اردو اور ایک جملہ زبان ہے".split())),
    "kn": LanguageProfile("kn", "kannada"), "ml": LanguageProfile("ml", "malayalam"),
    "gu": LanguageProfile("gu", "gujarati"),
}


@dataclass(frozen=True)
class LanguageDetection:
    language: str | None
    confidence: float
    method: str
    script: str | None
    detected_languages: tuple[str, ...] = field(default_factory=tuple)


def register_language(profile: LanguageProfile) -> None:
    LANGUAGE_PROFILES[profile.code] = profile


def normalize_unicode_text(text: str) -> str:
    return normalize_text(text)


def _script_for_char(char: str) -> str | None:
    category = unicodedata.category(char)
    if not (category.startswith("L") or category.startswith("M")):
        return "latin" if char.isascii() and char.isalpha() else None
    code = ord(char)
    for script, (start, end) in SCRIPT_RANGES.items():
        if start <= code <= end:
            return script
    return "latin" if char.isascii() and char.isalpha() else None


def script_counts(text: str) -> Counter[str]:
    counts: Counter[str] = Counter()
    for char in text:
        script = _script_for_char(char)
        if script:
            counts[script] += 1
    return counts


def script_language(text: str) -> str | None:
    counts = script_counts(text)
    if not counts:
        return None
    script, count = counts.most_common(1)[0]
    return script if count / sum(counts.values()) >= 0.30 else None


def detect_language_info(text: str, hint: str | None = None) -> LanguageDetection:
    sample = normalize_unicode_text(text).strip()
    if not sample:
        return LanguageDetection(None, 0.0, "empty", None)
    counts = script_counts(sample)
    total = sum(counts.values())
    script, script_count = counts.most_common(1)[0] if counts else (None, 0)
    share = script_count / max(1, total)
    words = {token.casefold() for token in re.findall(r"[^\s.,;:!?।॥]+", sample, flags=re.UNICODE)}
    candidates = [profile for profile in LANGUAGE_PROFILES.values() if profile.script == script]
    if script == "bengali" and len(candidates) > 1:
        # Assamese is the only language here that uses the letters ৰ (U+09F0) and ৱ (U+09F1).
        distinctive = {"\u0985\u09b8\u09ae\u09c0\u09af\u09bc\u09be", "\u0986\u09f0\u09c1", "\u098f\u099f\u09be"}
        wants = "as" if (any(char in sample for char in "\u09f0\u09f1") or words & distinctive) else "bn"
        candidates = [profile for profile in candidates if profile.code == wants] or candidates
    # Whole-word matching: substring matching made e.g. Hindi "का" match inside Marathi "पत्रकार".
    scored = sorted(((sum(keyword in words for keyword in profile.keywords), profile) for profile in candidates),
                    key=lambda item: item[0], reverse=True)
    if len(scored) > 1 and scored[0][0] == scored[1][0]:
        # Tie (including 0 matches): trust the caller's language hint when it is one of the tied candidates.
        tied = [item for item in scored if item[0] == scored[0][0]]
        hinted = [item for item in tied if item[1].code == hint]
        if hinted:
            scored = hinted + [item for item in scored if item not in hinted]
    if candidates and share >= 0.45:
        score, profile = scored[0]
        if score:
            return LanguageDetection(profile.code, min(0.99, 0.80 + score * 0.05), "script_keywords", script, (profile.code,))
        if len(candidates) == 1:
            return LanguageDetection(candidates[0].code, min(0.98, share), "script", script, (candidates[0].code,))
        if hint in {item.code for item in candidates}:
            return LanguageDetection(hint, 0.70, "hint_shared_script", script, (hint,))
        return LanguageDetection(None, round(min(0.49, share), 3), "shared_script_unknown", script,
                                 tuple(item.code for item in candidates))
    if counts.get("latin", 0) >= 4 and counts.get(script, 0) / max(1, total) < 0.45:
        return LanguageDetection("en", round(counts["latin"] / total, 3), "latin_majority", script, ("en",))
    if len(sample) >= 20:
        try:
            from langdetect import DetectorFactory, LangDetectException, detect
            DetectorFactory.seed = 0
            detected = detect(sample)
            if detected in SUPPORTED_LANGUAGES:
                return LanguageDetection(detected, 0.65, "langdetect", script, (detected,))
        except (ImportError, LangDetectException, ValueError):
            pass
    if hint in SUPPORTED_LANGUAGES and (not script or share < 0.45):
        return LanguageDetection(hint, 0.35, "hint", script, (hint,))
    return LanguageDetection(None, round(min(0.44, share), 3), "insufficient_evidence", script,
                             tuple(item for item, _ in counts.most_common()))


def detect_language(text: str, hint: str | None = None) -> str | None:
    return detect_language_info(text, hint).language