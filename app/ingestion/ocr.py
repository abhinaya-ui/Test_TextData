from __future__ import annotations

import logging
import tempfile
import re

from functools import lru_cache
from pathlib import Path
from threading import BoundedSemaphore, Lock
from typing import Optional

from io import BytesIO

from PIL import Image
from app.core.metrics import metrics

try:
    from liteparse import LiteParse
except ImportError:
    LiteParse = None


logger = logging.getLogger(__name__)

DEFAULT_MAX_WORKERS = 2
DEFAULT_MIN_CONFIDENCE = 0.20
MAX_IMAGE_PIXELS = 100_000_000
SUPPORTED_ENGINES = {"auto", "ocria-nano", "tesseract"}

_parse_lock = Lock()


def preprocess_image(image_bytes: bytes) -> bytes:
    """Apply bounded, configurable preprocessing without changing source bytes."""
    settings = __import__("app.core.config", fromlist=["get_settings"]).get_settings()
    with Image.open(BytesIO(image_bytes)) as source:
        image = source.convert("L")
        scale = max(1.0, float(getattr(settings, "ocr_upscale", 1.0)))
        if scale != 1.0:
            image = image.resize((round(image.width * scale), round(image.height * scale)))
        if getattr(settings, "ocr_preprocess_contrast", True):
            from PIL import ImageOps
            image = ImageOps.autocontrast(image)
        if getattr(settings, "ocr_preprocess_denoise", True):
            from PIL import ImageFilter
            image = image.filter(ImageFilter.MedianFilter(size=3))
        if getattr(settings, "ocr_preprocess_binarize", False):
            image = image.point(lambda value: 255 if value > 160 else 0)
        output = BytesIO()
        image.save(output, format="PNG")
        return output.getvalue()


def _corrupted(text: str) -> bool:
    return bool(text and ("\ufffd" in text or sum(ord(c) < 32 and c not in "\n\r\t" for c in text) / len(text) > 0.02))


@lru_cache(maxsize=1)
def _get_parser():
    """
    Initialize and reuse one LiteParse OCRia-nano parser.
    """

    if LiteParse is None:
        raise RuntimeError(
            "LiteParse is not installed. Install it using: pip install liteparse"
        )

    logger.info("Initializing LiteParse with OCRia-nano")

    return LiteParse(
        ocr_enabled=True,
        ocr_backend="ocria-nano",
        output_format="text",
        num_workers=1,
        quiet=True,
    )


@lru_cache(maxsize=8)
def _ocr_semaphore(max_workers: int) -> BoundedSemaphore:
    """
    Limit simultaneous OCR requests.
    """

    return BoundedSemaphore(max(1, max_workers))


def _validate_image(image_bytes: bytes) -> None:
    """
    Validate image data and prevent excessively large images.
    """

    if not image_bytes:
        raise ValueError("OCR received empty image data")

    try:
        with Image.open(BytesIO(image_bytes)) as image:
            if image.width * image.height > MAX_IMAGE_PIXELS:
                raise ValueError(
                    "Image dimensions exceed the allowed OCR limit"
                )

            image.verify()

    except (OSError, Image.DecompressionBombError) as exc:
        raise ValueError(
            "Invalid or corrupted OCR image"
        ) from exc


def should_ocr_image(
    image_bytes: bytes,
    min_side: int = 24,
    min_pixels: int = 2500,
) -> bool:
    """
    Skip images that are too small or contain no meaningful visual content.
    """

    try:
        with Image.open(BytesIO(image_bytes)) as image:
            width, height = image.size

            if min(width, height) < min_side:
                return False

            if width * height < min_pixels:
                return False

            low, high = image.convert("L").getextrema()
            if isinstance(low, tuple) or isinstance(high, tuple):
                return True

            return (float(high) - float(low)) >= 8

    except Exception:
        return True


def _extract_ocria(
    image_bytes: bytes,
) -> tuple[str, Optional[float]]:
    """
    Extract text using LiteParse and OCRia-nano.

    LiteParse accepts image files, so image bytes are temporarily
    written to a file before parsing.
    """

    parser = _get_parser()

    with tempfile.NamedTemporaryFile(
        suffix=".png",
        delete=False,
    ) as temp_file:

        temp_path = Path(temp_file.name)
        temp_file.write(image_bytes)

    try:
        # Keep parsing serialized within this process.
        with _parse_lock:
            result = parser.parse(str(temp_path))

        text = _result_text(result)

        if not text:
            return "", None

        # LiteParse's documented result does not provide an
        # OCR confidence score compatible with the old RapidOCR output.
        return text, None

    finally:
        temp_path.unlink(missing_ok=True)


def _extract_tesseract(image_bytes: bytes, languages: str) -> tuple[str, Optional[float]]:
    """Use the local Tesseract binary as a fallback when LiteParse is unavailable."""
    try:
        import pytesseract
        from pytesseract import Output
        available = set(pytesseract.get_languages(config=""))
        requested = [item.strip() for item in (languages or "eng").split("+") if item.strip()]
        usable = [item for item in requested if item in available]
        # Never substitute English for a requested language. An unavailable
        # traineddata file is an explicit OCR failure, not a successful result.
        lang = "+".join(usable) if usable and len(usable) == len(requested) else None
        if not lang:
            raise RuntimeError("No requested Tesseract language data is installed")
        with Image.open(BytesIO(image_bytes)) as image:
            data = pytesseract.image_to_data(
                image, lang=lang, config="--psm 6", output_type=Output.DICT,
            )
    except Exception as exc:
        raise RuntimeError(f"Tesseract OCR is unavailable: {exc}") from exc
    words = []
    confidences = []
    for word, confidence in zip(data.get("text", []), data.get("conf", [])):
        word = str(word or "").strip()
        try:
            confidence = float(confidence)
        except (TypeError, ValueError):
            confidence = -1
        if word and confidence >= 0:
            words.append(word)
            confidences.append(confidence / 100)
    return " ".join(words).strip(), (sum(confidences) / len(confidences) if confidences else None)


def _result_text(result) -> str:
    if isinstance(result, dict):
        return str(result.get("text") or "").strip()
    return str(getattr(result, "text", None) or "").strip()


def extract_text(
    image_bytes: bytes,
    languages: str = "en",
    max_workers: int = DEFAULT_MAX_WORKERS,
    engine: str = "ocria-nano",
    min_confidence: float = DEFAULT_MIN_CONFIDENCE,
) -> tuple[str, Optional[float]]:
    """
    Extract text using OCRia-nano.

    Preserves the previous application interface:
        (extracted_text, confidence)

    The languages argument is retained for compatibility.
    OCRia-nano detects scripts automatically.
    """

    if max_workers < 1:
        raise ValueError("max_workers must be at least 1")

    if not 0 <= min_confidence <= 1:
        raise ValueError(
            "min_confidence must be between 0 and 1"
        )

    if engine not in SUPPORTED_ENGINES:
        raise RuntimeError(
            f"Unsupported OCR engine {engine!r}; configured engines: {sorted(SUPPORTED_ENGINES)}"
        )

    _validate_image(image_bytes)
    try:
        processed = preprocess_image(image_bytes)
    except Exception:
        # Validation is authoritative; this fallback preserves compatibility
        # with callers that provide a test double after validation.
        processed = image_bytes

    with metrics.timed("stage.ocr_seconds", engine=engine):
        with _ocr_semaphore(max_workers):
            if engine == "tesseract":
                text, confidence = _extract_tesseract(processed, languages)
            elif engine == "auto":
                try:
                    text, confidence = _extract_ocria(processed)
                    if not text.strip() or (confidence is not None and confidence < min_confidence) or _corrupted(text):
                        raise RuntimeError("primary OCR result was empty, low-confidence, or corrupted")
                except Exception as first_error:
                    logger.warning("LiteParse OCR failed; trying Tesseract fallback: %s", first_error)
                    text, confidence = _extract_tesseract(processed, languages)
            else:
                text, confidence = _extract_ocria(processed)

    if text and "\ufffd" in text:
        raise RuntimeError("OCR returned Unicode replacement characters")
    if text and sum(ord(char) < 32 and char not in "\n\r\t" for char in text) / len(text) > 0.02:
        raise RuntimeError("OCR returned excessive control characters")

    logger.info(
        "OCR completed: engine=%s "
        "characters=%s confidence=%s",
        engine,
        len(text),
        confidence,
    )
    metrics.increment("ocr_pages", domain_id=None, engine=engine)

    return text, confidence
