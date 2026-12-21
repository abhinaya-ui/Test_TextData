"""Deterministic, language-aware NLP enrichment for extracted sentences.

The pipeline is deliberately usable without downloading large ML models. NLTK
POS tagging is attempted when installed and its model is available; otherwise
the conservative fallback keeps the record complete and marks its method.
"""

from __future__ import annotations

import re
from collections import Counter

from app.ingestion.languages import detect_language_info, script_counts
from app.ingestion.normalization import normalize_text


_WORD = re.compile(r"[^\W_]+", re.UNICODE)
_EMAIL = re.compile(r"\b[\w.+-]+@[\w.-]+\.[A-Za-z]{2,}\b")
_URL = re.compile(r"\bhttps?://[^\s]+", re.IGNORECASE)
_LATIN_NAME = re.compile(r"\b[A-Z][a-z]{2,}(?:\s+[A-Z][a-z]{2,}){1,3}\b")
_HONORIFIC_NAME = re.compile(
    r"(?:Mr\.?|Mrs\.?|Ms\.?|Dr\.?|Prof\.?|श्री|श्रीमती|डॉ\.?|திரு|திருமதி)\s+([^,.;:!?\n]+)",
    re.IGNORECASE,
)

_POSITIVE = {
    "good", "great", "excellent", "happy", "success", "successful", "love", "ช",
    "अच्छा", "अच्छी", "खुश", "सफल", "प्रेम", "उत्कृष्ट",
    "நல்ல", "மகிழ்ச்சி", "విజయం", "మంచి", "ভালো", "সফল",
}
_NEGATIVE = {
    "bad", "poor", "terrible", "sad", "failure", "failed", "hate", "angry", "problem",
    "बुरा", "दुखी", "असफल", "नफरत", "गुस्सा", "समस्या",
    "மோசம்", "கோபம்", "విఫలం", "కోపం", "খারাপ", "সমস্যা",
}
_AGGRESSIVE = {
    "angry", "attack", "threat", "kill", "hate", "stupid", "idiot", "असभ्य", "गुस्सा",
    "धमकी", "मारो", "கோபம்", "அச்சுறுத்தல்", "కోపం", "బెదిరింపు",
}
_CALM = {
    "calm", "peace", "peaceful", "please", "thank", "thanks", "शांत", "शांति",
    "कृपया", "धन्यवाद", "அமைதி", "நன்றி", "శాంతి", "దయచేసి", "শান্তি",
}
_FEMALE_GENDER_TERMS = {
    "female", "woman", "women", "girl", "mother", "daughter", "wife", "sister",
    "she", "her", "hers", "herself", "माँ", "माता", "महिला", "लड़की", "बेटी",
    "पत्नी", "बहन", "स्त्री", "பெண்", "பெண்கள்", "அம்மா", "மகள்", "மனைவி",
    "స్త్రీ", "మహిళ", "అమ్మ", "కూతురు", "భార్య", "মহিলা", "মেয়ে", "মা", "কন্যা",
    "নারী", "স্ত্রী", "বোন", "आई", "मुलगी", "बहीण", "સ્ત્રી", "મહિલા", "છોકરી",
    "માતા", "દીકરી", "પત્ની", "બહેન", "ಮಹಿಳೆ", "ಹೆಣ್ಣು", "ಹುಡುಗಿ", "ತಾಯಿ", "ಮಗಳು",
    "ಹೆಂಡತಿ", "ಸಹೋದರಿ", "വനിത", "പെൺകുട്ടി", "അമ്മ", "മകൾ", "ഭാര്യ", "സഹോദരി",
    "ଔରତ", "ନାରୀ", "ମହିଳା", "ଝିଅ", "ମା", "ପତ୍ନୀ", "ଭଉଣୀ", "ਔਰਤ", "ਮਹਿਲਾ",
    "ਕੁੜੀ", "ਮਾਂ", "ਧੀ", "ਪਤਨੀ", "ਭੈਣ", "عورت", "خاتون", "لڑکی", "ماں", "بیٹی",
    "بیوی", "بہن", "ছোৱালী", "জীয়ৰী", "পত্নী", "ভনী",
}
_MALE_GENDER_TERMS = {
    "male", "man", "men", "boy", "father", "son", "husband", "brother",
    "he", "him", "his", "himself", "पिता", "पिताजी", "पुरुष", "लड़का", "बेटा",
    "पति", "भाई", "ஆண்", "ஆண்கள்", "அப்பா", "மகன்", "கணவர்", "சகோதரர்",
    "పురుషుడు", "మగ", "అబ్బాయి", "తండ్రి", "కొడుకు", "భర్త", "అన్న", "পুরুষ", "ছেলে",
    "বাবা", "পুত্র", "স্বামী", "ভাই",
    "नर", "माणूस", "मुलगा", "वडील", "बाबा", "नवरा", "પુરુષ", "માણસ", "છોકરો",
    "પિતા", "પુત્ર", "પતિ", "ભાઈ", "ಪುರುಷ", "ಗಂಡಸು", "ಹುಡುಗ", "ತಂದೆ", "ಮಗ", "ಗಂಡ",
    "ಸಹೋದರ", "പുരുഷൻ", "മനുഷ്യൻ", "ആൺകുട്ടി", "അച്ഛൻ", "മകൻ", "ഭർത്താവ്", "സഹോദരൻ",
    "ପୁରୁଷ", "ମଣିଷ", "ପୁଅ", "ବାପା", "ପୁତ୍ର", "ସ୍ୱାମୀ", "ଭାଇ", "ਮਰਦ", "ਆਦਮੀ",
    "ਮੁੰਡਾ", "ਪਿਤਾ", "ਪੁੱਤਰ", "ਪਤੀ", "ਭਰਾ", "مرد", "آدمی", "لڑکا", "باپ", "بیٹا",
    "شوہر", "بھائی", "পুৰুষ", "মানুহ", "ল'ৰা", "পিতা", "পুত্ৰ", "স্বামী", "ভায়েক",
}
_FEMALE_HONORIFICS = re.compile(
    r"\b(?:mrs\.?|ms\.?|miss)\b|श्रीमती|सुश्री|திருமதி|মিসেস|শ্রীমতী|શ્રીમતી|ಶ್ರೀಮತಿ|ശ്രീമതി|ଶ୍ରୀମତୀ|ਸ਼੍ਰੀਮਤੀ|مسز|محترمہ",
    re.I,
)
_MALE_HONORIFICS = re.compile(
    r"\b(?:mr\.?|sir)\b|श्री(?!मती)|திரு|শ্রী(?!মতী)|શ્રી(?!મતી)|ಶ್ರೀ(?!ಮತಿ)|ശ്രീ(?!മതി)|ଶ୍ରୀ(?!ମତୀ)|ਸ਼੍ਰੀ(?!ਮਤੀ)|جناب|مسٹر",
    re.I,
)


def analyze_sentence(raw_text: str, *, normalized_text: str | None = None,
                     document_language: str | None = None) -> dict:
    """Return reproducible NLP fields for one sentence."""
    raw = raw_text or ""
    normalized = normalized_text if normalized_text is not None else normalize_text(raw)
    tokens = _WORD.findall(normalized)
    lowered = {token.casefold() for token in tokens}
    detection = detect_language_info(normalized, document_language)
    scripts = script_counts(normalized)
    languages = [language for language, count in scripts.items() if count >= 2]
    if detection.language and detection.language not in languages:
        languages.append(detection.language)
    code_switching = _is_code_switched(normalized, document_language, detection.language, scripts)
    sentiment = _sentiment(lowered)
    gender_representation = _gender_representation(lowered, raw)
    return {
        "raw_text": raw,
        "normalized_text": normalized,
        "word_count": len(tokens),
        "language": detection.language,
        "language_confidence": detection.confidence,
        "language_detection_method": detection.method,
        "code_switching": code_switching,
        "detected_languages": sorted(set(languages)),
        "script": max(scripts, key=scripts.get) if scripts else None,
        "sentiment": sentiment[0],
        "sentiment_score": sentiment[1],
        "tone": _tone(lowered, raw),
        # ``gender`` is the stable three-value dataset field. Keep the more
        # descriptive representation for backwards compatibility and audits.
        "gender": "female" if gender_representation == "female" else (
            "male" if gender_representation == "male" else "none"
        ),
        "gender_representation": gender_representation,
        "pos_tags": _pos_tags(tokens, detection.language),
        "pos_tagging_method": _pos_method(tokens, detection.language),
        "entities": _entities(raw),
    }


def _is_code_switched(text: str, document_language: str | None,
                      sentence_language: str | None, scripts: Counter[str]) -> bool:
    if len([count for count in scripts.values() if count >= 2]) > 1:
        return True
    if document_language and sentence_language and document_language != sentence_language:
        return True
    return bool(scripts and re.search(r"[A-Za-z]", text) and sum(scripts.values()) >= 2)


def _sentiment(tokens: set[str]) -> tuple[str, float]:
    positive = len(tokens & _POSITIVE)
    negative = len(tokens & _NEGATIVE)
    if positive == negative:
        return "neutral", 0.0
    score = (positive - negative) / max(1, positive + negative)
    return ("positive" if score > 0 else "negative", round(score, 3))


def _tone(tokens: set[str], raw: str) -> str:
    aggressive = len(tokens & _AGGRESSIVE) + int(raw.count("!") >= 2) + int(raw.isupper() and len(raw) > 8)
    calm = len(tokens & _CALM)
    return "Aggressive" if aggressive > calm else "Calm"


def _gender_representation(tokens: set[str], raw: str) -> str:
    """Classify explicit gender cues without making an identity prediction.

    This is intentionally conservative and local. It reports ``unknown`` when
    a sentence has no explicit gendered word or pronoun, rather than inferring
    gender from names, writing style, or tone. An LLM-based classifier can be
    added later as an optional replacement while preserving this field's
    values.
    """
    female = _has_gender_term(tokens, raw, _FEMALE_GENDER_TERMS) or bool(_FEMALE_HONORIFICS.search(raw))
    male = _has_gender_term(tokens, raw, _MALE_GENDER_TERMS) or bool(_MALE_HONORIFICS.search(raw))
    if female and male:
        return "mixed"
    if female:
        return "female"
    if male:
        return "male"
    return "unknown"


def _has_gender_term(tokens: set[str], raw: str, terms: set[str]) -> bool:
    """Match ASCII terms by token and native-script terms in normalized text.

    Python's standard word-character handling can split Indic grapheme clusters around
    combining marks. Substring matching is safe for the explicit native-script
    vocabulary, while ASCII terms remain token-based to avoid matching ``he``
    inside words such as ``the``.
    """
    lowered_raw = raw.casefold()
    for term in terms:
        folded = term.casefold()
        if folded in tokens:
            return True
        if any(ord(char) > 127 for char in folded) and folded in lowered_raw:
            return True
    return False


def _pos_tags(tokens: list[str], language: str | None) -> list[dict[str, str]]:
    if not tokens:
        return []
    try:
        import nltk
        tagged = nltk.pos_tag(tokens, lang="eng") if (language or "en").split("-")[0] == "en" else None
        if tagged:
            return [{"token": token, "tag": tag} for token, tag in tagged]
    except (ImportError, LookupError, TypeError):
        pass
    return [{"token": token, "tag": _fallback_pos(token)} for token in tokens]


def _pos_method(tokens: list[str], language: str | None) -> str:
    if not tokens:
        return "none"
    if (language or "en").split("-")[0] != "en":
        return "heuristic_indic_fallback"
    try:
        import nltk
        nltk.pos_tag(tokens, lang="eng")
        return "nltk"
    except (ImportError, LookupError, TypeError):
        return "heuristic"


def _fallback_pos(token: str) -> str:
    if token.isdigit():
        return "NUM"
    if token.casefold() in {"a", "an", "the", "एक", "यह", "एक"}:
        return "DET"
    if token.casefold() in _POSITIVE | _NEGATIVE:
        return "ADJ"
    if token.endswith(("ing", "ed")):
        return "VERB"
    if token[:1].isupper() and token[1:].islower():
        return "PROPN"
    return "X"


def _entities(text: str) -> list[dict[str, str]]:
    entities: list[dict[str, str]] = []
    for value in _EMAIL.findall(text):
        entities.append({"text": value, "label": "EMAIL", "method": "regex"})
    for value in _URL.findall(text):
        entities.append({"text": value.rstrip(".,);"), "label": "URL", "method": "regex"})
    for match in _HONORIFIC_NAME.finditer(text):
        value = match.group(0).strip()
        entities.append({"text": value, "label": "PERSON", "method": "honorific"})
    for value in _LATIN_NAME.findall(text):
        if value not in {item["text"] for item in entities}:
            entities.append({"text": value, "label": "PERSON", "method": "capitalization"})
    return entities
