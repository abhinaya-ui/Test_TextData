"""Common parser contract and registry."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterator, Protocol


class ParserError(ValueError):
    """A document-specific parser failure."""


@dataclass
class ExtractedSection:
    document_id: str | None
    source_filename: str
    file_format: str
    section_index: int
    text: str
    page_number: int | None = None
    metadata: dict[str, Any] = field(default_factory=dict)
    extraction_status: str = "success"
    extraction_errors: list[str] = field(default_factory=list)
    # ``text`` remains the cleaned representation used by NLP. Raw text is
    # retained for auditability and downstream re-processing.
    raw_text: str | None = None
    tables: list[dict[str, Any]] = field(default_factory=list)

    @property
    def extracted_text(self) -> str:
        return self.text


@dataclass
class ParsedDocument:
    document_id: str | None
    source_filename: str
    file_format: str
    source_type: str
    mime_type: str
    sections: Iterator[ExtractedSection]
    metadata: dict[str, Any] = field(default_factory=dict)
    extraction_status: str = "success"
    extraction_errors: list[str] = field(default_factory=list)


class DocumentParser(Protocol):
    source_type: str

    def parse(
        self,
        path: str | Path,
        mime_type: str | None = None,
        *,
        document_id: str | None = None,
        source_filename: str | None = None,
        language: str | None = None,
    ) -> ParsedDocument:
        ...


class ParserRegistry:
    def __init__(self, parsers: list[DocumentParser]):
        self._parsers = {parser.source_type: parser for parser in parsers}

    def get(self, source_type: str) -> DocumentParser:
        try:
            return self._parsers[source_type]
        except KeyError as exc:
            raise ValueError(f"No parser registered for {source_type}") from exc

    def parse(
        self,
        source_type: str,
        path: str | Path,
        mime_type: str | None = None,
        *,
        document_id: str | None = None,
        source_filename: str | None = None,
        language: str | None = None,
    ) -> ParsedDocument:
        parser = self.get(source_type)
        kwargs = {"document_id": document_id, "source_filename": source_filename}
        if language is not None and source_type in {"pdf", "image"}:
            kwargs["language"] = language
        return parser.parse(path, mime_type, **kwargs)
