from pathlib import Path

from app.ingestion.parsers.base import ExtractedSection, ParsedDocument


class XmlParser:
    source_type = "xml"

    def parse(self, path: str | Path, mime_type: str | None = None, *, document_id=None, source_filename=None) -> ParsedDocument:
        from defusedxml import ElementTree

        root = ElementTree.parse(str(path)).getroot()
        raw_text = "\n".join(value for value in root.itertext())
        text = "\n".join(value.strip() for value in root.itertext() if value.strip())
        file_name = source_filename or Path(path).name
        section = ExtractedSection(document_id, file_name, "xml", 1, text,
                                   metadata={"root_tag": root.tag, "extraction_source": "xml_tree"},
                                   raw_text=raw_text)
        return ParsedDocument(document_id, file_name, "xml", "xml", mime_type or "application/xml", iter([section]), {"root_tag": root.tag})
