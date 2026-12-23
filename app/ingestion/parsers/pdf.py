"""Page-aware PDF parser with selective OCR routing."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from app.core.config import get_settings
from app.ingestion.languages import normalize_unicode_text
from app.ingestion.page_classification import classify_page
from app.ingestion.parsers.base import ExtractedSection, ParsedDocument, ParserError
from app.ingestion.extraction_quality import assess_text
from app.ingestion.legacy_fonts import detect_legacy_fonts


class PdfParser:
    source_type = "pdf"

    def __init__(self, ocr_enabled: bool = True):
        self.ocr_enabled = ocr_enabled

    def parse(self, path: str | Path, mime_type: str | None = None, *, document_id=None, source_filename=None, language=None) -> ParsedDocument:
        file_name = source_filename or Path(path).name
        settings = get_settings()
        try:
            import pymupdf
            document = pymupdf.open(str(path))
        except Exception:
            return self._parse_with_liteparse(path, mime_type, document_id, file_name)

        try:
            sections = []
            classifications: list[dict] = []
            errors: list[str] = []
            for index, page in enumerate(document, start=1):
                legacy_font = detect_legacy_fonts(page)
                try:
                    classification = classify_page(
                        page, index, min_native_text_chars=settings.min_native_text_chars,
                    )
                except Exception as exc:
                    message = f"Page {index} classification failed: {type(exc).__name__}: {exc}"
                    errors.append(message)
                    yield_section = ExtractedSection(
                        document_id, file_name, "pdf", index, "", page_number=index,
                        metadata={"extraction_source": "failed", "extraction_method": "failed",
                                  "legacy_font": legacy_font, "error_category": "page_classification"},
                        extraction_status="failed", extraction_errors=[message], raw_text="",
                    )
                    sections.append(yield_section)
                    continue
                if legacy_font["suspected"]:
                    classification = classification.__class__(
                        **{**classification.as_dict(), "route": "ocr", "native_text_reliable": False}
                    )
                classifications.append(classification.as_dict())
                native_text = self._native_text(page)
                text = native_text
                source = "native"
                confidence = classification.native_confidence
                page_errors: list[str] = []
                native_quality = assess_text(native_text)
                low_quality_native = any(name in native_quality.warnings for name in (
                    "unicode_replacement_characters",
                    "unexpected_control_characters",
                    "excessive_repeated_characters",
                    "irregular_line_lengths_possible_reading_order_issue",
                    "private_use_characters",
                    "orphan_combining_marks",
                    "invalid_virama_usage",
                    "invalid_script_distribution",
                ))

                if (classification.route == "ocr" or low_quality_native) and not classification.blank:
                    if self.ocr_enabled and settings.ocr_enabled:
                        try:
                            from app.ingestion.ocr import extract_text
                            from app.ingestion.languages import ocr_language_mapping
                            image_bytes = page.get_pixmap(
                                dpi=settings.ocr_dpi, alpha=False,
                            ).tobytes("png")
                            text, confidence = extract_text(
                                image_bytes,
                                languages=ocr_language_mapping(language, settings.ocr_engine) or getattr(settings, "tesseract_languages", None) or settings.ocr_languages,
                                max_workers=settings.ocr_max_workers,
                                engine=settings.ocr_engine,
                            )
                            if not text.strip():
                                raise RuntimeError("OCR returned no usable text")
                            source = "ocr"
                        except Exception as exc:
                            page_errors.append(f"OCR failed: {type(exc).__name__}: {exc}")
                            errors.extend(f"page {index}: {error}" for error in page_errors)
                            text = native_text
                            source = "native_fallback" if native_text.strip() else "none"
                            confidence = classification.native_confidence if native_text.strip() else None
                    else:
                        page_errors.append("OCR is disabled for an image-only page")
                        errors.extend(f"page {index}: {error}" for error in page_errors)
                        source, text, confidence = "none", "", None

                tables = []
                if classification.has_tables:
                    try:
                        from app.ingestion.tables import extract_with_pymupdf, structured_table
                        for table_index, rows in enumerate(extract_with_pymupdf(page), start=1):
                            tables.append(structured_table(
                                rows, page_number=index, table_index=table_index,
                                source="pymupdf",
                            ))
                    except Exception as exc:
                        page_errors.append(f"Table extraction failed: {type(exc).__name__}: {exc}")
                quality = assess_text(text)
                layout = self._layout_metadata(page)
                metadata = classification.as_dict()
                metadata.update({
                    "extraction_source": source,
                    "extraction_method": source,
                    "native_confidence": classification.native_confidence,
                    "ocr_confidence": confidence if source == "ocr" else None,
                    "quality": quality.as_dict(),
                    "native_quality": native_quality.as_dict(),
                    "table_count": len(tables),
                    "layout": layout,
                    "legacy_font": legacy_font,
                })
                if legacy_font["suspected"]:
                    metadata["legacy_font_conversion"] = "not_configured"
                    metadata["legacy_font_detection_reason"] = legacy_font["reason"]
                    if source == "native":
                        page_errors.append("Legacy-font page retained native fallback; OCR was unavailable")
                sections.append(ExtractedSection(
                    document_id, file_name, "pdf", index,
                    normalize_unicode_text(text).strip(), page_number=index,
                    metadata=metadata,
                    extraction_status="partial" if page_errors else "success",
                    extraction_errors=page_errors,
                    raw_text=text,
                    tables=tables,
                ))

            return ParsedDocument(
                document_id, file_name, "pdf", "pdf", mime_type or "application/pdf",
                iter(sections), metadata={"page_classifications": classifications},
                extraction_status="partial" if errors else "success",
                extraction_errors=errors,
            )
        except Exception as exc:
            raise ParserError(f"PDF extraction failed: {type(exc).__name__}: {exc}") from exc
        finally:
            document.close()

    @staticmethod
    def _native_text(page) -> str:
        try:
            return page.get_text("text", sort=True) or ""
        except TypeError:
            return page.get_text("text") or ""

    @staticmethod
    def _layout_metadata(page) -> dict:
        """Retain block geometry so downstream consumers can re-order text."""
        try:
            blocks = page.get_text("blocks", sort=True) or []
        except Exception:
            return {"block_count": 0, "reading_order": []}
        reading_order = []
        x_positions = set()
        for index, block in enumerate(blocks):
            if len(block) < 5:
                continue
            x0, y0, x1, y1, value = block[:5]
            value = str(value or "").strip()
            if not value:
                continue
            x_positions.add(round(float(x0), -1))
            reading_order.append({
                "order": index, "bbox": [x0, y0, x1, y1], "text": value,
            })
        return {
            "block_count": len(reading_order),
            "column_count": min(4, max(1, len(x_positions))),
            "reading_order": reading_order,
        }

    def _parse_with_liteparse(self, path, mime_type, document_id, file_name) -> ParsedDocument:
        try:
            from liteparse import LiteParse
            settings = get_settings()
            parser = LiteParse(
                ocr_enabled=self.ocr_enabled,
                output_format="json",
                continue_on_page_error=True,
                quiet=True,
                num_workers=max(1, settings.max_page_workers),
                dpi=settings.ocr_dpi,
                ocr_language=settings.ocr_languages,
            )
            result = parser.parse(str(path))
        except Exception as exc:
            raise ParserError(f"PDF extraction failed: {type(exc).__name__}: {exc}") from exc

        errors = [str(error) for error in (getattr(result, "page_errors", None) or [])]

        def sections():
            for index, page in enumerate(getattr(result, "pages", None) or [], start=1):
                page_number = getattr(page, "page_num", None)
                if not isinstance(page_number, int) or page_number < 1:
                    page_number = index
                text = getattr(page, "text", None)
                if not isinstance(text, str):
                    parts = []
                    for item in getattr(page, "text_items", None) or []:
                        value: Any = getattr(item, "text", None)
                        if value is None and isinstance(item, dict):
                            value = item.get("text")
                        if value:
                            parts.append(str(value))
                    text = "\n".join(parts)
                yield ExtractedSection(
                    document_id, file_name, "pdf", page_number,
                    normalize_unicode_text(text).strip(), page_number=page_number,
                    metadata={"extraction_source": "liteparse", "extraction_method": "liteparse",
                              "quality": assess_text(text).as_dict()},
                    extraction_errors=errors,
                    raw_text=text,
                )

        return ParsedDocument(
            document_id, file_name, "pdf", "pdf", mime_type or "application/pdf",
            sections(), metadata={"extraction_backend": "liteparse"},
            extraction_status="partial" if errors else "success",
            extraction_errors=errors,
        )
