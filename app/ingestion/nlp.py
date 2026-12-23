"""Deterministic, language-aware NLP enrichment for extracted sentences.

The pipeline is deliberately usable without downloading large ML models. NLTK
POS tagging is attempted when installed and its model is available; otherwise
the conservative fallback keeps the record complete and marks its method.
"""

from __future__ import annotations

import re
import hashlib
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from typing import Any

from app.ingestion.languages import detect_language_info, script_counts
from app.ingestion.normalization import normalize_text
from app.ingestion.quality import score_text
from app.ingestion.pii import PATTERNS
from app.ingestion.nlp_registry import MODEL_REGISTRY, ModelSpec

NLP_MODEL_VERSION = "deterministic-nlp-v2"
for _name, _capability in (
    ("language_identification", "language_identification"),
    ("script_identification", "script_identification"),
    ("code_switching", "code_switching_detection"),
    ("sentiment", "sentiment_classification"), ("tone", "tone_classification"),
    ("gender_representation", "explicit_gender_representation"),
    ("ner", "named_entity_recognition"), ("pos", "pos_tagging"),
    ("quality", "text_quality"), ("pii", "pii_detection"),
    ("topic", "topic_classification"), ("toxicity", "toxicity_classification"),
):
    MODEL_REGISTRY.register(ModelSpec(_name, NLP_MODEL_VERSION, (_capability,), optional=True))


_WORD = re.compile(r"[^\W_]+", re.UNICODE)
_EMAIL = re.compile(r"\b[\w.+-]+@[\w.-]+\.[A-Za-z]{2,}\b")
_URL = re.compile(r"\bhttps?://[^\s]+", re.IGNORECASE)
_LATIN_NAME = re.compile(r"\b[A-Z][a-z]{2,}(?:\s+[A-Z][a-z]{2,}){1,3}\b")
_HONORIFIC_NAME = re.compile(
    r"(?:Mr\.?|Mrs\.?|Ms\.?|Dr\.?|Prof\.?|श्री|श्रीमती|डॉ\.?|திரு|திருமதி)\s+([^,.;:!?\n]+)",
    re.IGNORECASE,
)


def _tokenize(text: str) -> list[str]:
    """Tokenize by Unicode letters while retaining Indic marks and joiners."""
    tokens: list[str] = []
    current: list[str] = []
    for char in text:
        category = __import__("unicodedata").category(char)
        if category.startswith("L") or category.startswith("M") or char in {"\u200c", "\u200d"}:
            current.append(char)
        elif category.startswith("N"):
            current.append(char)
        elif current:
            tokens.append("".join(current)); current = []
    if current:
        tokens.append("".join(current))
    return tokens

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


def _analyze_sentence_legacy(raw_text: str, *, normalized_text: str | None = None,
                     document_language: str | None = None,
                     language_mode: str = "auto") -> dict:
    """Return reproducible NLP fields for one sentence."""
    raw = raw_text or ""
    normalized = normalized_text if normalized_text is not None else normalize_text(raw)
    tokens = _tokenize(normalized)
    lowered = {token.casefold() for token in tokens}
    detection = detect_language_info(normalized, document_language, mode=language_mode)
    scripts = script_counts(normalized)
    languages = list(detection.detected_languages)
    # Detect independent script spans, rather than treating script names as
    # language labels. This keeps Hindi/Marathi and Bengali/Assamese distinct.
    for script in scripts:
        span = "".join(char for char in normalized if script_counts(char).get(script))
        span_detection = detect_language_info(span, document_language, mode=language_mode)
        if span_detection.language and span_detection.language not in languages:
            languages.append(span_detection.language)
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


def _sentiment_with_negation(text: str) -> tuple[str, float, float]:
    tokens = [token.casefold() for token in _tokenize(text)]
    positive = negative = 0
    negations = {"not", "no", "never", "neither", "nor", "n't", "नहीं", "ना", "न", "இல்லை", "కాదు", "নয়", "নেই", "नाही"}
    for index, token in enumerate(tokens):
        negated = any(item in negations for item in tokens[max(0, index - 3):index])
        if token in _POSITIVE:
            negative += int(negated)
            positive += int(not negated)
        elif token in _NEGATIVE:
            positive += int(negated)
            negative += int(not negated)
    if positive and negative:
        return "mixed", round((positive - negative) / (positive + negative), 3), 0.80
    if positive:
        return "positive", 1.0, 0.80
    if negative:
        return "negative", -1.0, 0.80
    if any(token in {"okay", "ok", "fine", "normal", "neutral", "ठीक", "சரி", "సరే"} for token in tokens):
        return "neutral", 0.0, 0.70
    return "unknown", 0.0, 0.0


def _enrich_one(item: dict[str, Any]) -> dict[str, Any]:
    raw = item.get("raw_text") or ""
    normalized = item.get("normalized_text")
    result = _analyze_sentence_legacy(
        raw, normalized_text=normalized,
        document_language=item.get("document_language"),
        language_mode=item.get("language_mode", "auto"),
    )
    sentiment, sentiment_score, sentiment_confidence = _sentiment_with_negation(result["normalized_text"])
    if (result.get("code_switching") and len(result.get("detected_languages") or []) <= 1
            and len([count for count in script_counts(result["normalized_text"]).values() if count >= 2]) <= 1):
        # A single-script, single-language sentence is not code-switched merely
        # because it contains ASCII punctuation or digits.
        result["code_switching"] = False
    tone = result.get("tone")
    tone = {"Aggressive": "aggressive", "Calm": "unknown"}.get(tone, tone or "unknown")
    gender = result.get("gender_representation") or "unknown"
    tokens = {token.casefold() for token in _tokenize(result["normalized_text"])}
    if tokens & {"nonbinary", "non-binary", "genderqueer", "agender"}:
        gender = "nonbinary_explicit"
    elif gender == "unknown" and tokens & {"person", "people", "individual", "they", "them", "their"}:
        gender = "gender_neutral"
    result.update({
        "sentiment": sentiment, "sentiment_score": sentiment_score,
        "sentiment_confidence": sentiment_confidence,
        "sentiment_method": "lexicon_negation_fallback",
        "sentiment_model_version": NLP_MODEL_VERSION,
        "sentiment_status": "completed" if sentiment != "unknown" else "unknown",
        "tone": tone, "tone_confidence": 0.78 if tone != "unknown" else 0.0,
        "tone_method": "deterministic_cue_fallback" if tone != "unknown" else "unknown",
        "tone_model_version": NLP_MODEL_VERSION,
        "tone_status": "completed" if tone != "unknown" else "unknown",
        "gender_representation": gender,
        "gender_confidence": 0.95 if gender not in {"unknown", "gender_neutral"} else (0.70 if gender == "gender_neutral" else 0.0),
        "gender_method": "explicit_terms_only", "gender_model_version": NLP_MODEL_VERSION,
        "gender_status": "completed",
        "token_count": result.get("word_count", 0),
        "word_count_method": "unicode_regex_fallback", "word_count_confidence": 0.98,
        "word_count_status": "completed",
        "language_model_version": NLP_MODEL_VERSION,
        "language_status": "completed" if result.get("language") else "unknown",
        "script_confidence": 1.0 if result.get("script") else 0.0,
        "script_method": "unicode_script_ranges", "script_model_version": NLP_MODEL_VERSION,
        "script_status": "completed" if result.get("script") else "unknown",
        "code_switching_confidence": 0.95 if not result.get("code_switching") else 0.85,
        "code_switching_method": "script_and_language_consistency",
        "code_switching_model_version": NLP_MODEL_VERSION,
        "code_switching_status": "completed",
    })
    result["pos_tags"] = [{**tag, "confidence": tag.get("confidence", 0.45),
                            "method": tag.get("method", result.get("pos_tagging_method", "fallback")),
                            "model_version": NLP_MODEL_VERSION, "status": "completed"}
                           for tag in result.get("pos_tags", [])]
    result.update({
        "pos_confidence": 0.80 if result.get("pos_tagging_method") == "nltk" else 0.45,
        "pos_model_version": NLP_MODEL_VERSION, "pos_status": "completed",
        "entity_confidence": 0.78 if result.get("entities") else 0.0,
        "entity_method": "regex_and_honorific_fallback", "entity_model_version": NLP_MODEL_VERSION,
        "entity_status": "completed",
    })
    result["entities"] = [{**entity, "confidence": entity.get("confidence", 0.78),
                           "model_version": NLP_MODEL_VERSION, "status": "completed"}
                          for entity in result.get("entities", [])]
    quality = score_text(result["normalized_text"], language_confidence=result.get("language_confidence"))
    pii_counts = {name: len(pattern.findall(result["normalized_text"])) for name, pattern in PATTERNS.items()}
    pii_counts = {name: count for name, count in pii_counts.items() if count}
    result.update({
        "quality_score": quality["overall"], "quality_reasons": quality["reasons"],
        "quality_method": "text_quality_heuristic", "quality_model_version": NLP_MODEL_VERSION,
        "quality_status": "completed", "topic": None, "topic_confidence": None,
        "topic_method": "unavailable", "topic_model_version": None, "topic_status": "unavailable",
        "toxicity": None, "toxicity_confidence": None, "toxicity_method": "unavailable",
        "toxicity_model_version": None, "toxicity_status": "unavailable",
        "pii_detected": bool(pii_counts), "pii_counts": pii_counts,
        "pii_confidence": 0.99, "pii_method": "regex_fallback",
        "pii_model_version": NLP_MODEL_VERSION, "pii_status": "detected" if pii_counts else "completed",
    })
    return result


def analyze_sentences_batch(items: list[dict[str, Any]], *, max_workers: int = 4) -> list[dict[str, Any]]:
    """Process bounded batches concurrently while loading no network models."""
    if not items:
        return []
    workers = max(1, min(int(max_workers), len(items)))
    def cached(item):
        text = str(item.get("normalized_text") or item.get("raw_text") or "")
        key = "sentence:" + hashlib.sha256(
            f"{item.get('document_language')}:{item.get('language_mode', 'auto')}:{text}".encode("utf-8")
        ).hexdigest()
        return MODEL_REGISTRY.cached(key, lambda: _enrich_one(item))
    output = []
    for start in range(0, len(items), max(1, int(MODEL_REGISTRY.max_batch_size))):
        with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="nlp-enrich") as executor:
            output.extend(executor.map(cached, items[start:start + MODEL_REGISTRY.max_batch_size]))
    return output


def analyze_sentence(raw_text: str, *, normalized_text: str | None = None,
                     document_language: str | None = None,
                     language_mode: str = "auto") -> dict:
    return analyze_sentences_batch([{"raw_text": raw_text, "normalized_text": normalized_text,
                                     "document_language": document_language,
                                     "language_mode": language_mode}], max_workers=1)[0]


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
