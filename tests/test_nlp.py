import pytest

from app.ingestion.nlp import analyze_sentence
from app.ingestion.web_sources import html_to_text


def test_nlp_enriches_indic_and_mixed_sentence():
    result = analyze_sentence("This is good. यह अच्छा है।")
    assert result["raw_text"]
    assert result["normalized_text"]
    assert result["word_count"] >= 5
    assert result["code_switching"] is True
    assert result["sentiment"] == "positive"
    assert result["pos_tags"]


def test_gender_representation_uses_explicit_cues_only():
    assert analyze_sentence("She completed the assignment.")["gender"] == "female"
    assert analyze_sentence("Mr. Kumar completed the assignment.")["gender"] == "male"
    assert analyze_sentence("The team completed the assignment.")["gender"] == "none"
    assert analyze_sentence("She thanked him.")["gender"] == "none"


def test_gender_field_is_limited_to_three_values():
    for sentence in ("She completed it.", "Mr. Kumar completed it.", "The team completed it."):
        assert analyze_sentence(sentence)["gender"] in {"male", "female", "none"}


@pytest.mark.parametrize(
    ("sentence", "expected"),
    [
        ("ही महिला आई है।", "female"),
        ("हा पुरुष आहे.", "male"),
        ("இந்த பெண் வந்தார்.", "female"),
        ("ఆ పురుషుడు వచ్చాడు.", "male"),
        ("આ સ્ત્રી આવી છે.", "female"),
        ("ಈ ಹುಡುಗ ಬಂದನು.", "male"),
        ("ഈ പെൺകുട്ടി വന്നു.", "female"),
        ("ଏହି ମହିଳା ଆସିଲେ।", "female"),
        ("ਇਹ ਮੁੰਡਾ ਆਇਆ।", "male"),
        ("یہ عورت آئی ہے۔", "female"),
        ("এই মহিলা আহিছে।", "female"),
        ("এই পুরুষ এসেছে।", "male"),
    ],
)
def test_gender_representation_supports_all_configured_languages(sentence, expected):
    assert analyze_sentence(sentence)["gender_representation"] == expected


def test_html_source_is_reduced_to_readable_text():
    pytest.importorskip("bs4")
    text = html_to_text(b"<html><script>ignore()</script><h1>Title</h1><p>Hello</p></html>")
    assert "Title" in text
    assert "Hello" in text
    assert "ignore" not in text
