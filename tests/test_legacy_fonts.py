from app.ingestion.legacy_fonts import detect_legacy_fonts


class FontPage:
    def __init__(self, fonts):
        self.fonts = fonts

    def get_fonts(self, full=True):
        return self.fonts


def test_known_legacy_font_requires_custom_encoding_evidence():
    result = detect_legacy_fonts(FontPage([(1, 0, "Type1", "KrutiDev010", "", "Custom")]))
    assert result["suspected"] is True
    assert result["fonts"][0]["family"] == "KrutiDev010"

    modern = detect_legacy_fonts(FontPage([(1, 0, "Type0", "KrutiDev010", "", "Identity-H")]))
    assert modern["suspected"] is False


def test_unrelated_similar_font_name_is_not_flagged():
    result = detect_legacy_fonts(FontPage([(1, 0, "Type1", "Kruti Devotional", "", "Custom")]))
    assert result["suspected"] is False
