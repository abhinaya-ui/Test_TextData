"""Unified, side-effect-free text extraction service."""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass, field
from pathlib import Path

from app.ingestion.format_detection import detect_format
from app.ingestion.parsers.base import ExtractedSection, ParsedDocument, ParserRegistry
from app.ingestion.parsers.doc import DocParser
from app.ingestion.parsers.docx import DocxParser
from app.ingestion.parsers.html import HtmlParser
from app.ingestion.parsers.pdf import PdfParser
from app.ingestion.parsers.text import TextParser
from app.ingestion.parsers.xml import XmlParser
from app.ingestion.parsers.image import ImageParser
from app.ingestion.parsers.epub import EpubParser
from app.ingestion.parsers.rtf import RtfParser
from app.ingestion.parsers.odt import OdtParser
from app.ingestion.parsers.pptx import PptxParser
from app.ingestion.parsers.xlsx import XlsxParser
from app.ingestion.parsers.csv import CsvParser
from app.ingestion.parsers.json import JsonParser
from app.ingestion.parsers.warc import WarcParser
from app.ingestion.parsers.mediawiki import MediaWikiParser
from app.ingestion.text_pipeline import validate_and_normalize
from app.ingestion.normalization_pipeline import clean_text
from app.ingestion.extraction_quality import assess_text

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class ExtractionResult:
    document_id: str
    source_filename: str
    file_location: str
    file_format: str | None
    sections: tuple[ExtractedSection, ...]
    extracted_text: str
    normalized_text: str
    status: str
    duration_ms: float
    errors: tuple[str, ...] = field(default_factory=tuple)
    metadata: dict = field(default_factory=dict)

    @property
    def has_text(self) -> bool:
        return bool(self.extracted_text.strip())


def build_parser_registry(ocr_enabled: bool = True) -> ParserRegistry:
    """Build the supported parser set without importing optional runtimes eagerly."""
    return ParserRegistry([
        PdfParser(ocr_enabled=ocr_enabled),
        HtmlParser(),
        XmlParser(),
        DocParser(),
        DocxParser(),
        TextParser(), ImageParser(), EpubParser(), RtfParser(), OdtParser(),
        PptxParser(), XlsxParser(), CsvParser(), JsonParser(), WarcParser(), MediaWikiParser(),
    ])


class TextExtractionService:
    """Extract text for one document without performing persistence or deduplication."""

    def __init__(self, registry: ParserRegistry | None = None, *, ocr_enabled: bool = True):
        self.registry = registry or build_parser_registry(ocr_enabled)

    def extract(
        self,
        document_id: str,
        file_location: str | Path,
        *,
        source_filename: str | None = None,
        mime_type: str | None = None,
        language: str | None = None,
    ) -> ExtractionResult:
        started = time.perf_counter()
        path = Path(file_location)
        filename = source_filename or path.name
        file_format: str | None = None
        errors: list[str] = []
        sections: tuple[ExtractedSection, ...] = ()
        metadata: dict = {}
        status = "failed"

        try:
            if not path.is_file():
                raise FileNotFoundError(f"Document file does not exist: {path}")
            file_format = detect_format(filename, mime_type, path=path)
            parsed = self.parse_sections(
                document_id, path, source_filename=filename, mime_type=mime_type,
            )
            sections = tuple(parsed.sections)
            metadata = dict(parsed.metadata)
            errors.extend(parsed.extraction_errors)
            text = "\n\n".join(section.extracted_text for section in sections if section.extracted_text)
            cleaning = clean_text(
                text, source_format=file_format,
                source_lineage={"document_id": document_id, "source_filename": filename},
            )
            validation, normalized_text = cleaning.validation, cleaning.normalized_text
            metadata["normalization"] = cleaning.audit()
            errors.extend(validation.errors)
            if validation.status in {"empty", "whitespace_only"}:
                status = validation.status
            elif not validation.valid:
                status = "invalid_text"
            else:
                status = "partial" if errors else "success"
            return ExtractionResult(
                document_id=document_id,
                source_filename=filename,
                file_location=str(path),
                file_format=file_format,
                sections=sections,
                extracted_text=text,
                normalized_text=normalized_text,
                status=status,
                duration_ms=round((time.perf_counter() - started) * 1000, 2),
                errors=tuple(errors),
                metadata=metadata,
            )

        except Exception as exc:
            errors.append(f"{type(exc).__name__}: {exc}")
            logger.error("Text extraction failed: document=%s error=%s", document_id, type(exc).__name__)
            return ExtractionResult(
                document_id=document_id,
                source_filename=filename,
                file_location=str(path),
                file_format=file_format,
                sections=sections,
                extracted_text="",
                normalized_text="",
                status="failed",
                duration_ms=round((time.perf_counter() - started) * 1000, 2),
                errors=tuple(errors),
                metadata=metadata,
            )

    def parse_sections(
        self,
        document_id: str,
        file_location: str | Path,
        *,
        source_filename: str | None = None,
        mime_type: str | None = None,
        language: str | None = None,
    ) -> ParsedDocument:
        """Parse without joining the entire document into one giant string.

        The legacy ``extract`` API remains available for callers that need a
        document-level result. The worker uses this bounded form so sentence
        processing and persistence can happen section by section.
        """
        path = Path(file_location)
        filename = source_filename or path.name
        if not path.is_file():
            raise FileNotFoundError(f"Document file does not exist: {path}")
        file_format = detect_format(filename, mime_type, path=path)
        parser_kwargs = {"document_id": document_id, "source_filename": filename}
        if file_format in {"pdf", "image"}:
            parser_kwargs["language"] = language
        parsed = self.registry.parse(file_format, path, mime_type, **parser_kwargs)
        parsed.sections = self._annotate_sections(parsed.sections)
        return parsed

    @staticmethod
    def _annotate_sections(sections):
        for section in sections:
            raw_text = section.raw_text if section.raw_text is not None else section.text
            quality = assess_text(raw_text)
            section.raw_text = raw_text
            section.metadata = {**section.metadata, "quality": quality.as_dict()}
            if quality.warnings and section.extraction_status == "success":
                section.extraction_status = "partial"
                section.extraction_errors.extend(quality.warnings)
            yield section
