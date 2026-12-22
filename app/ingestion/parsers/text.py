import re
from pathlib import Path

from app.ingestion.parsers.base import ExtractedSection, ParsedDocument

# The website crawler writes "Source: <url>\n<text>" blocks separated by a blank line.
_CRAWL_BLOCK = re.compile(r"(?m)^(?=Source: https?://)")


class TextParser:
    source_type = "txt"

    def parse(self, path: str | Path, mime_type: str | None = None, *, document_id=None, source_filename=None) -> ParsedDocument:
        file_path = Path(path)
        from .encoding import decode_bytes
        decoded = decode_bytes(file_path.read_bytes())
        text = decoded.text
        name = source_filename or file_path.name
        metadata = {"extraction_source": "text_stream",
                    "encoding": decoded.encoding,
                    "encoding_confidence": decoded.confidence,
                    "encoding_warnings": list(decoded.errors),
                    "quarantined": decoded.confidence < 0.55}
        if file_path.name.endswith(".website.txt"):
            # A crawl is thousands of pages. Treating it as ONE section meant a
            # single odd character on any page rejected every sentence of the
            # whole crawl. One section per page isolates bad pages.
            blocks = [block.strip() for block in _CRAWL_BLOCK.split(text) if block.strip()]
            sections = (
                ExtractedSection(document_id, name, "txt", index, block,
                                 metadata={**metadata, "crawl_source_url": block.split("\n", 1)[0][8:].strip()},
                                 raw_text=block)
                for index, block in enumerate(blocks, start=1)
            )
            return ParsedDocument(document_id, name, "txt", "txt", "text/plain", sections)
        section = ExtractedSection(document_id, name, "txt", 1, text, metadata=metadata, raw_text=text)
        return ParsedDocument(document_id, name, "txt", "txt", "text/plain", iter([section]))