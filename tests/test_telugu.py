from app.ingestion.chunks import detect_language, split_sentences
from app.ingestion.textquality import native_text_looks_garbled, telugu_share

CLEAN = "తెలుగు భాష ద్రావిడ భాషా కుటుంబానికి చెందినది. ఇది ఆంధ్రప్రదేశ్ రాష్ట్ర భాష."
GARBLED = "తెలుగు భాష Ƴద్రావిడ భాషా కుƚటుంబానికి ȓటుందినది. ఇది ĵటుంŔధ్రŖప్రదేశ్ రాష్ట్ర భాష."


def _sentences(text):
    return [chunk["text"] for chunk in split_sentences(text, None, "doc")]


def test_clean_telugu_is_not_garbled():
    assert native_text_looks_garbled(CLEAN) is False


def test_stray_characters_in_telugu_are_garbled():
    assert native_text_looks_garbled(GARBLED) is True


def test_other_languages_are_never_flagged():
    assert native_text_looks_garbled("Les élèves étudient à l'école.") is False
    assert native_text_looks_garbled("The Law will never be perfect.") is False
    assert native_text_looks_garbled("") is False


def test_mixed_telugu_english_and_symbols_are_not_flagged():
    text = "Invoice No. 4521 తేదీ: 15-12-2026. ధర ₹12,500 – “తెలుగు” • మొత్తం రూ. 500"
    assert native_text_looks_garbled(text) is False


def test_telugu_share():
    assert telugu_share(CLEAN) > 0.9
    assert telugu_share("English only") == 0.0


def test_language_detected_from_script():
    assert detect_language(CLEAN) == "te"
    assert detect_language("Invoice 4521 తేదీ మొత్తం చెల్లించవలసిన మొత్తం రూ. 12,500") == "te"


def test_telugu_abbreviations_do_not_split_sentences():
    text = "డా. రామారావు గారు ఏమి చెప్పారు? ఆయన రూ. 12,500 చెల్లించారు! శ్రీ. కృష్ణ వచ్చారు."
    assert _sentences(text) == [
        "డా. రామారావు గారు ఏమి చెప్పారు?",
        "ఆయన రూ. 12,500 చెల్లించారు!",
        "శ్రీ. కృష్ణ వచ్చారు.",
    ]


def test_initials_stay_with_the_name():
    assert _sentences("కె. సురేష్ మరియు ఎం. రాజు వచ్చారు. ఇది రెండవ వాక్యం.") == [
        "కె. సురేష్ మరియు ఎం. రాజు వచ్చారు.",
        "ఇది రెండవ వాక్యం.",
    ]


def test_normal_telugu_sentences_split():
    assert len(_sentences(CLEAN)) == 2


def test_english_sentence_splitting_is_unchanged():
    assert _sentences("The Law will never be perfect. Mr. Smith agrees.") == [
        "The Law will never be perfect.",
        "Mr. Smith agrees.",
    ]