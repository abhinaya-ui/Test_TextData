from types import SimpleNamespace

import app.ingestion.ocr as ocr


def test_ocria_extracts_text(monkeypatch):
    class FakeParser:
        def parse(self, image_path):
            return SimpleNamespace(text="Hello world\nPDF extraction")

    monkeypatch.setattr(ocr, "_validate_image", lambda image_bytes: None)
    monkeypatch.setattr(ocr, "_get_parser", lambda: FakeParser())

    text, confidence = ocr.extract_text(
        b"test",
        languages="en",
        engine="ocria-nano",
    )

    assert text == "Hello world\nPDF extraction"
    assert confidence is None


def test_ocria_parser_is_called_once(monkeypatch):
    calls = {"count": 0}

    class FakeParser:
        def parse(self, image_path):
            calls["count"] += 1
            return SimpleNamespace(text="Recognized text")

    monkeypatch.setattr(ocr, "_validate_image", lambda image_bytes: None)
    monkeypatch.setattr(ocr, "_get_parser", lambda: FakeParser())

    text, confidence = ocr.extract_text(
        b"test",
        languages="en",
        engine="ocria-nano",
    )

    assert calls["count"] == 1
    assert text == "Recognized text"
    assert confidence is None


def test_ocria_accepts_multilingual_configuration(monkeypatch):
    class FakeParser:
        def parse(self, image_path):
            return SimpleNamespace(text="తెలుగు Hindi")

    monkeypatch.setattr(ocr, "_validate_image", lambda image_bytes: None)
    monkeypatch.setattr(ocr, "_get_parser", lambda: FakeParser())

    text, confidence = ocr.extract_text(
        b"test",
        languages="eng+hin+tel",
        engine="ocria-nano",
    )

    assert text == "తెలుగు Hindi"
    assert confidence is None


def test_auto_ocr_falls_back_when_liteparse_fails(monkeypatch):
    monkeypatch.setattr(ocr, "_validate_image", lambda image_bytes: None)
    monkeypatch.setattr(ocr, "_extract_ocria", lambda image_bytes: (_ for _ in ()).throw(RuntimeError("missing model")))
    monkeypatch.setattr(ocr, "_extract_tesseract", lambda image_bytes, languages: ("తెలుగు text", 0.88))
    text, confidence = ocr.extract_text(b"test", languages="eng+hin", engine="auto")
    assert text == "తెలుగు text"
    assert confidence == 0.88


def _png_bytes(size, color=(255, 255, 255), noise=False):
    from io import BytesIO

    import numpy as np

    if noise:
        array = np.random.default_rng(0).integers(
            0, 255, (size[1], size[0], 3), dtype="uint8"
        )
        image = ocr.Image.fromarray(array)
    else:
        image = ocr.Image.new("RGB", size, color)

    buffer = BytesIO()
    image.save(buffer, format="PNG")
    return buffer.getvalue()


def test_should_ocr_skips_tiny_images():
    assert ocr.should_ocr_image(_png_bytes((20, 18), noise=True)) is False


def test_should_ocr_skips_blank_images():
    assert ocr.should_ocr_image(_png_bytes((300, 200))) is False


def test_should_ocr_accepts_normal_images():
    assert ocr.should_ocr_image(_png_bytes((300, 200), noise=True)) is True


def test_should_ocr_lets_corrupt_images_reach_ocr():
    assert ocr.should_ocr_image(b"not an image") is True
