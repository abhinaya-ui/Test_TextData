"""Page-level PDF classification used to route native extraction and OCR."""

from __future__ import annotations

from dataclasses import asdict, dataclass

from app.ingestion.textquality import native_text_looks_garbled


@dataclass(frozen=True)
class PageClassification:
    page_number: int
    page_type: str
    native_text_chars: int
    native_text_reliable: bool
    image_count: int
    image_area_ratio: float
    has_tables: bool
    complex_layout: bool
    blank: bool
    rotated: bool
    rotation: int
    low_resolution_images: bool
    route: str
    native_confidence: float

    def as_dict(self) -> dict:
        return asdict(self)


def classify_page(page, page_number: int, *, min_native_text_chars: int = 30) -> PageClassification:
    """Classify one PyMuPDF page without rendering it or invoking OCR."""
    try:
        text = page.get_text("text", sort=True) or ""
    except TypeError:
        text = page.get_text("text") or ""
    text_chars = len(text.strip())
    reliable = text_chars >= min_native_text_chars and not native_text_looks_garbled(text)

    images = list(page.get_images(full=True) or [])
    page_area = max(float(getattr(page.rect, "width", 0)) * float(getattr(page.rect, "height", 0)), 1.0)
    image_area = 0.0
    low_resolution = False
    for image in images:
        xref = image[0]
        width = int(image[2] or 0) if len(image) > 2 else 0
        height = int(image[3] or 0) if len(image) > 3 else 0
        low_resolution |= bool(width and height and min(width, height) < 500)
        try:
            image_area += sum(float(rect.width) * float(rect.height) for rect in page.get_image_rects(xref))
        except Exception:
            pass
    area_ratio = min(1.0, image_area / page_area)

    try:
        blocks = page.get_text("blocks") or []
    except Exception:
        blocks = []
    try:
        drawings = page.get_drawings() or []
    except Exception:
        drawings = []
    complex_layout = len(blocks) > 20 or len(drawings) > 30 or len(images) > 3

    has_tables = False
    try:
        finder = page.find_tables()
        has_tables = bool(getattr(finder, "tables", None))
    except Exception:
        pass

    blank = text_chars < 3 and not images
    if blank:
        page_type, route = "blank", "native"
    elif images and text_chars:
        page_type, route = "mixed", ("native" if reliable else "ocr")
    elif images:
        page_type, route = "scanned_image", "ocr"
    elif reliable:
        page_type, route = ("complex_layout" if complex_layout else "native_text"), "native"
    else:
        page_type = "complex_layout" if complex_layout else "native_text"
        route = "ocr" if complex_layout else "native"

    rotation = int(getattr(page, "rotation", 0) or 0) % 360
    confidence = min(1.0, text_chars / 1000.0) if text_chars else 0.0
    if native_text_looks_garbled(text):
        confidence *= 0.25

    return PageClassification(
        page_number=page_number, page_type=page_type,
        native_text_chars=text_chars, native_text_reliable=reliable,
        image_count=len(images), image_area_ratio=round(area_ratio, 4),
        has_tables=has_tables, complex_layout=complex_layout, blank=blank,
        rotated=rotation != 0, rotation=rotation,
        low_resolution_images=low_resolution, route=route,
        native_confidence=round(confidence, 4),
    )
