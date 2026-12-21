from pathlib import Path

from app.ingestion.parsers.base import ExtractedSection, ParsedDocument


class TextParser:
    source_type = "txt"

    def parse(self, path: str | Path, mime_type: str | None = None, *, document_id=None, source_filename=None) -> ParsedDocument:
        file_path = Path(path)
        from .encoding import decode_bytes
        decoded = decode_bytes(file_path.read_bytes())
        text = decoded.text
        section = ExtractedSection(document_id, source_filename or file_path.name, "txt", 1, text,
                                   metadata={"extraction_source": "text_stream",
                                             "encoding": decoded.encoding,
                                             "encoding_confidence": decoded.confidence,
                                             "encoding_warnings": list(decoded.errors),
                                             "quarantined": decoded.confidence < 0.55}, raw_text=text)
        return ParsedDocument(document_id, source_filename or file_path.name, "txt", "txt", "text/plain", iter([section]))
