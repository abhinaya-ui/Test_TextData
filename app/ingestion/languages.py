"""Persistent, runtime-refreshable language registry and detection primitives."""
from __future__ import annotations

import json
import os
import re
import tempfile
import time
import unicodedata
from collections import Counter
from dataclasses import asdict, dataclass, field
from pathlib import Path
from threading import RLock
from typing import Any

from app.ingestion.normalization import normalize_text


@dataclass(frozen=True)
class LanguageProfile:
    code: str
    script: str | None = None
    keywords: frozenset[str] = frozenset()
    abbreviations: frozenset[str] = frozenset()
    name: str | None = None
    supported_scripts: tuple[str, ...] = ()
    aliases: tuple[str, ...] = ()
    bcp47_tags: tuple[str, ...] = ()
    ocr_engine_mappings: dict[str, str] = field(default_factory=dict)
    sentence_segmentation: tuple[str, ...] = ("punctuation",)
    tokenization: tuple[str, ...] = ("unicode_words",)
    language_detection: tuple[str, ...] = ("script", "keywords", "statistical_optional")
    nlp_model_capabilities: tuple[str, ...] = ()
    enabled: bool = True
    version: str = "1"
    script_ranges: dict[str, tuple[int, int]] = field(default_factory=dict)

    def __post_init__(self):
        object.__setattr__(self, "code", normalize_code(self.code))
        object.__setattr__(self, "name", self.name or self.code)
        if self.script and not self.supported_scripts:
            object.__setattr__(self, "supported_scripts", (self.script,))

    def as_dict(self) -> dict[str, Any]:
        value = asdict(self)
        for key in ("supported_scripts", "aliases", "bcp47_tags", "sentence_segmentation",
                    "tokenization", "language_detection", "nlp_model_capabilities",
                    "keywords", "abbreviations"):
            value[key] = sorted(value[key])
        value["script_ranges"] = {key: list(bounds) for key, bounds in self.script_ranges.items()}
        return value


@dataclass(frozen=True)
class LanguageDetection:
    language: str | None
    confidence: float
    method: str
    script: str | None
    detected_languages: tuple[str, ...] = field(default_factory=tuple)


_BUILTIN_SCRIPT_RANGES = {
    "devanagari": (0x0900, 0x097F), "bengali": (0x0980, 0x09FF),
    "gurmukhi": (0x0A00, 0x0A7F), "gujarati": (0x0A80, 0x0AFF),
    "oriya": (0x0B00, 0x0B7F), "tamil": (0x0B80, 0x0BFF),
    "telugu": (0x0C00, 0x0C7F), "kannada": (0x0C80, 0x0CFF),
    "malayalam": (0x0D00, 0x0D7F), "arabic": (0x0600, 0x06FF),
}


def normalize_code(value: object) -> str:
    code = str(value or "").strip().lower().replace("_", "-")
    if not re.fullmatch(r"[a-z0-9]{2,16}(?:-[a-z0-9]{2,8})?", code):
        raise ValueError("Language code must be an alphanumeric ISO/BCP-47 code")
    return code.split("-", 1)[0]


def _profile(code: str, name: str, script: str, keywords: str = "", aliases=(), tags=(), abbreviations=()) -> LanguageProfile:
    ocr_codes = {"en": "eng", "hi": "hin", "mr": "mar", "te": "tel", "ta": "tam",
                 "bn": "ben", "as": "asm", "pa": "pan", "or": "ori", "ur": "urd",
                 "kn": "kan", "ml": "mal", "gu": "guj"}
    return LanguageProfile(code, script, name=name,
                           aliases=tuple(aliases), bcp47_tags=tuple(tags),
                           ocr_engine_mappings={"tesseract": ocr_codes.get(code, code)},
                           keywords=frozenset(keywords.split()), abbreviations=frozenset(abbreviations))


_DEFAULT_PROFILES = {
    "en": _profile("en", "English", "latin", aliases=("eng",), tags=("en", "en-US", "en-IN")),
    "hi": _profile("hi", "Hindi", "devanagari", "यह है और में की का के नहीं एक हिंदी भाषा दस्तावेज़", ("hin",), ("hi", "hi-IN")),
    "mr": _profile("mr", "Marathi", "devanagari", "हा हे आहे आणि मध्ये मराठी दस्तऐवज दुसरे", ("mar",), ("mr", "mr-IN")),
    "te": _profile("te", "Telugu", "telugu", "ఇది తెలుగు మరియు ఒక వాక్యం ఉంది భాష", ("tel",), ("te", "te-IN"), ("డా", "శ్రీ", "శ్రీమతి", "కుమారి", "రూ", "ప్రొ", "కె", "ఎం", "బి", "డి", "వి", "సి", "జి", "టి")),
    "ta": _profile("ta", "Tamil", "tamil", "இது தமிழ் மற்றும் ஒரு வாக்கியம் உள்ளது மொழி", ("tam",), ("ta", "ta-IN")),
    "bn": _profile("bn", "Bengali", "bengali", "এটি বাংলা এবং একটি বাক্য ভাষা", ("ben",), ("bn", "bn-IN")),
    "as": _profile("as", "Assamese", "bengali", "এই অসমীয়া আৰু এটা বাক্য ভাষা", ("asm",), ("as", "as-IN")),
    "pa": _profile("pa", "Punjabi", "gurmukhi", "ਇਹ ਪੰਜਾਬੀ ਅਤੇ ਇੱਕ ਵਾਕ ਭਾਸ਼ਾ", ("pan",), ("pa", "pa-IN")),
    "or": _profile("or", "Odia", "oriya", "ଏହା ଓଡ଼ିଆ ଏବଂ ଗୋଟିଏ ବାକ୍ୟ ଭାଷା", ("ori",), ("or", "or-IN")),
    "ur": _profile("ur", "Urdu", "arabic", "یہ اردو اور ایک جملہ زبان ہے", ("urd",), ("ur", "ur-IN")),
    "kn": _profile("kn", "Kannada", "kannada", aliases=("kan",), tags=("kn", "kn-IN")),
    "ml": _profile("ml", "Malayalam", "malayalam", aliases=("mal",), tags=("ml", "ml-IN")),
    "gu": _profile("gu", "Gujarati", "gujarati", aliases=("guj",), tags=("gu", "gu-IN")),
}

LANGUAGE_PROFILES: dict[str, LanguageProfile] = dict(_DEFAULT_PROFILES)
SUPPORTED_LANGUAGES: set[str] = set(LANGUAGE_PROFILES)  # compatibility snapshot
SCRIPT_RANGES: dict[str, tuple[int, int]] = dict(_BUILTIN_SCRIPT_RANGES)
_LOCK = RLock()
_REGISTRY_MTIME: int | None = None
_REGISTRY_VERSION = "1"
_CHECK_INTERVAL = 2.0
_LAST_CHECK = 0.0
_LAST_SETTINGS: object | None = None


def _registry_path() -> Path:
    from app.core.config import get_settings
    settings = get_settings()
    return Path(getattr(settings, "language_registry_path", settings.data_dir / "languages.json"))


def _from_dict(value: dict[str, Any]) -> LanguageProfile:
    ranges = {str(key): (int(bounds[0]), int(bounds[1]))
              for key, bounds in (value.get("script_ranges") or {}).items() if len(bounds) == 2}
    return LanguageProfile(
        code=str(value["code"]), script=value.get("script"),
        keywords=frozenset(value.get("keywords") or ()), abbreviations=frozenset(value.get("abbreviations") or ()),
        name=value.get("name"),
        supported_scripts=tuple(value.get("supported_scripts") or ()), aliases=tuple(value.get("aliases") or ()),
        bcp47_tags=tuple(value.get("bcp47_tags") or ()), ocr_engine_mappings=dict(value.get("ocr_engine_mappings") or {}),
        sentence_segmentation=tuple(value.get("sentence_segmentation") or ("punctuation",)),
        tokenization=tuple(value.get("tokenization") or ("unicode_words",)),
        language_detection=tuple(value.get("language_detection") or ("script",)),
        nlp_model_capabilities=tuple(value.get("nlp_model_capabilities") or ()),
        enabled=bool(value.get("enabled", True)), version=str(value.get("version") or "1"),
        script_ranges=ranges,
    )


def refresh_language_registry(force: bool = False) -> str:
    global _REGISTRY_MTIME, _REGISTRY_VERSION, _LAST_CHECK, _LAST_SETTINGS
    # This runs for every character of every document, so only look at the
    # file system every few seconds (or when the settings object changes).
    from app.core.config import get_settings
    settings, current = get_settings(), time.monotonic()
    if not force and settings is _LAST_SETTINGS and current - _LAST_CHECK < _CHECK_INTERVAL:
        return _REGISTRY_VERSION
    _LAST_SETTINGS, _LAST_CHECK = settings, current
    path = _registry_path()
    try: mtime = path.stat().st_mtime_ns
    except FileNotFoundError: return _REGISTRY_VERSION
    if not force and _REGISTRY_MTIME == mtime: return _REGISTRY_VERSION
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
        entries = payload.get("languages", []) if isinstance(payload, dict) else payload
        loaded = dict(_DEFAULT_PROFILES)
        for entry in entries:
            if isinstance(entry, dict) and entry.get("code"):
                profile = _from_dict(entry); loaded[profile.code] = profile
        with _LOCK:
            LANGUAGE_PROFILES.clear(); LANGUAGE_PROFILES.update(loaded)
            SUPPORTED_LANGUAGES.clear(); SUPPORTED_LANGUAGES.update(
                code for code, profile in loaded.items() if profile.enabled)
            SCRIPT_RANGES.clear(); SCRIPT_RANGES.update(_BUILTIN_SCRIPT_RANGES)
            for profile in loaded.values(): SCRIPT_RANGES.update(profile.script_ranges)
            _REGISTRY_VERSION = str(payload.get("registry_version", "1")) if isinstance(payload, dict) else "1"
            _REGISTRY_MTIME = mtime
    except (OSError, ValueError, json.JSONDecodeError):
        return _REGISTRY_VERSION
    return _REGISTRY_VERSION


def _persist() -> None:
    global _REGISTRY_MTIME
    path = _registry_path(); path.parent.mkdir(parents=True, exist_ok=True)
    version = str(int(_REGISTRY_VERSION) + 1) if _REGISTRY_VERSION.isdigit() else _REGISTRY_VERSION
    payload = {"registry_version": version, "languages": [profile.as_dict() for profile in LANGUAGE_PROFILES.values()]}
    fd, temporary = tempfile.mkstemp(prefix="languages-", suffix=".json", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            json.dump(payload, stream, ensure_ascii=False, indent=2); stream.write("\n")
        os.replace(temporary, path)
    finally: Path(temporary).unlink(missing_ok=True)
    refresh_language_registry(force=True)


def language_profiles(*, enabled_only: bool = False) -> dict[str, LanguageProfile]:
    refresh_language_registry()
    return {code: profile for code, profile in LANGUAGE_PROFILES.items()
            if not enabled_only or profile.enabled}


def supported_languages() -> set[str]:
    return set(language_profiles(enabled_only=True))


def get_language_profile(code: str | None, *, include_disabled: bool = False) -> LanguageProfile | None:
    if not code: return None
    refresh_language_registry(); normalized = normalize_code(code)
    for profile in LANGUAGE_PROFILES.values():
        if (profile.code == normalized or normalized in {normalize_code(alias) for alias in profile.aliases}) and (profile.enabled or include_disabled):
            return profile
    return None


def register_language(profile: LanguageProfile, *, persist: bool = True) -> LanguageProfile:
    with _LOCK:
        refresh_language_registry()
        if profile.code in LANGUAGE_PROFILES: raise ValueError(f"Language '{profile.code}' already exists")
        LANGUAGE_PROFILES[profile.code] = profile
        if persist: _persist()
    return profile


def ocr_language_mapping(code: str | None, engine: str) -> str | None:
    """Return only a registry-approved OCR mapping for the requested language."""
    if not code:
        return None
    profile = get_language_profile(code)
    return profile.ocr_engine_mappings.get(engine) if profile else None


def update_language(code: str, changes: dict[str, Any], *, persist: bool = True) -> LanguageProfile:
    with _LOCK:
        current = get_language_profile(code, include_disabled=True)
        if not current: raise ValueError(f"Unknown language '{code}'")
        updated = _from_dict(current.as_dict() | changes | {"code": current.code, "version": str(int(current.version) + 1)})
        LANGUAGE_PROFILES[current.code] = updated
        if persist: _persist()
    return updated


def normalize_unicode_text(text: str) -> str: return normalize_text(text)


def script_ranges() -> dict[str, tuple[int, int]]:
    refresh_language_registry(); return dict(SCRIPT_RANGES)


def _script_for_char(char: str) -> str | None:
    category = unicodedata.category(char)
    if not (category.startswith("L") or category.startswith("M")):
        return "latin" if char.isascii() and char.isalpha() else None
    code = ord(char)
    for script, (start, end) in SCRIPT_RANGES.items():
        if start <= code <= end: return script
    return "latin" if char.isascii() and char.isalpha() else None


def script_counts(text: str) -> Counter[str]:
    refresh_language_registry()
    counts: Counter[str] = Counter()
    for char in text:
        script = _script_for_char(char)
        if script: counts[script] += 1
    return counts


def script_language(text: str) -> str | None:
    counts = script_counts(text)
    if not counts: return None
    script, count = counts.most_common(1)[0]
    return script if count / sum(counts.values()) >= 0.30 else None


def detect_language_info(text: str, hint: str | None = None, *, mode: str = "auto") -> LanguageDetection:
    sample = normalize_unicode_text(text).strip()
    if not sample: return LanguageDetection(None, 0.0, "empty", None)
    if mode not in {"auto", "hint", "strict"}: raise ValueError("language mode must be auto, hint, or strict")
    hint_profile = get_language_profile(hint); hint_code = hint_profile.code if hint_profile else None
    counts = script_counts(sample); total = sum(counts.values())
    script, script_count = counts.most_common(1)[0] if counts else (None, 0)
    share = script_count / max(1, total)
    words = {token.casefold() for token in re.findall(r"[^\s.,;:!?।॥]+", sample, flags=re.UNICODE)}
    profiles = [p for p in language_profiles(enabled_only=True).values()
                if script in p.supported_scripts or (script == "latin" and "latin" in p.supported_scripts)]
    scored = sorted(((sum(keyword.casefold() in words for keyword in p.keywords), p) for p in profiles),
                    key=lambda item: item[0], reverse=True)
    if scored:
        best = scored[0][0]
        tied = [item for item in scored if item[0] == best]
        if hint_code and any(item[1].code == hint_code for item in tied):
            scored = [item for item in tied if item[1].code == hint_code] + [item for item in scored if item not in tied]
        if best:
            profile = scored[0][1]
            return LanguageDetection(profile.code, min(0.99, 0.80 + best * 0.05), "registry_keywords", script, (profile.code,))
        if len(profiles) == 1 and share >= 0.45:
            return LanguageDetection(profiles[0].code, min(0.98, share), "registry_script", script, (profiles[0].code,))
    if len(sample) >= 20:
        try:
            from langdetect import DetectorFactory, LangDetectException, detect
            DetectorFactory.seed = 0; detected = detect(sample); profile = get_language_profile(detected)
            if profile: return LanguageDetection(profile.code, 0.65, "langdetect", script, (profile.code,))
        except (ImportError, LangDetectException, ValueError): pass
    return LanguageDetection(None, round(min(0.49 if hint_code else 0.44, share), 3),
                             "hint_unconfirmed" if hint_code else "insufficient_evidence", script,
                             tuple(profile.code for profile in profiles))


def detect_language(text: str, hint: str | None = None, *, mode: str = "auto") -> str | None:
    return detect_language_info(text, hint, mode=mode).language