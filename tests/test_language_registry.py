from pathlib import Path
from types import SimpleNamespace

from app.ingestion import languages
from app.ingestion.chunks import split_sentences


def test_registry_persists_runtime_language_without_source_change(tmp_path, monkeypatch):
    registry = tmp_path / "languages.json"
    monkeypatch.setattr(
        "app.core.config.get_settings",
        lambda: SimpleNamespace(data_dir=tmp_path, language_registry_path=registry),
    )
    profile = languages.LanguageProfile(
        code="fr", name="French", script="latin", aliases=("fra",),
        bcp47_tags=("fr", "fr-FR"), ocr_engine_mappings={"tesseract": "fra"},
        sentence_segmentation=("punctuation",), tokenization=("unicode_words",),
        language_detection=("statistical_optional",), nlp_model_capabilities=(),
        keywords=frozenset({"français", "et", "une"}),
    )
    languages.register_language(profile)
    assert registry.exists()
    languages.refresh_language_registry(force=True)
    assert languages.get_language_profile("fra").code == "fr"
    assert "fr" in languages.supported_languages()
    languages.LANGUAGE_PROFILES.pop("fr", None)
    languages.SUPPORTED_LANGUAGES.discard("fr")


def test_registered_scripts_and_shared_scripts_are_detected(monkeypatch, tmp_path):
    monkeypatch.setattr(
        "app.core.config.get_settings",
        lambda: SimpleNamespace(data_dir=tmp_path, language_registry_path=tmp_path / "languages.json"),
    )
    languages.register_language(languages.LanguageProfile(
        code="ja", name="Japanese", script="japanese", supported_scripts=("japanese",),
        script_ranges={"japanese": (0x3040, 0x30FF)},
        bcp47_tags=("ja", "ja-JP"),
    ))
    languages.register_language(languages.LanguageProfile(
        code="fr", name="French", script="latin", keywords=frozenset({"français", "une"}),
        bcp47_tags=("fr",),
    ))
    assert languages.detect_language("Ceci est une phrase française.") == "fr"
    assert languages.detect_language("これは日本語の文章です。") == "ja"
    mixed = split_sentences("यह हिंदी वाक्य है। मराठी दस्तऐवज आहे।", language_mode="auto")
    assert {row["language"] for row in mixed} >= {"hi", "mr"}
    languages.LANGUAGE_PROFILES.pop("fr", None)
    languages.LANGUAGE_PROFILES.pop("ja", None)
    languages.SUPPORTED_LANGUAGES.difference_update({"fr", "ja"})
