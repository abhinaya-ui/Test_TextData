from pathlib import Path

from app.ingestion.parsers.base import ExtractedSection, ParsedDocument


class DocxParser:
    source_type = "docx"

    def parse(self, path: str | Path, mime_type: str | None = None, *, document_id=None, source_filename=None) -> ParsedDocument:
        from docx import Document as WordDocument

        document = WordDocument(str(path))
        from docx.document import Document as DocumentProxy
        from docx.table import Table
        from docx.text.paragraph import Paragraph
        from docx.oxml.ns import qn
        def iter_blocks(parent):
            body = parent.element.body if isinstance(parent, DocumentProxy) else parent._tc
            for child in body.iterchildren():
                if child.tag == qn("w:p"):
                    yield Paragraph(child, parent)
                elif child.tag == qn("w:tbl"):
                    yield Table(child, parent)
        blocks = list(iter_blocks(document))
        paragraphs = [block.text.strip() for block in blocks if isinstance(block, Paragraph) and block.text.strip()]
        structured_tables = []
        for table_index, table in enumerate(document.tables, start=1):
            rows = []
            for row in table.rows:
                values = []
                seen_cells = set()
                for cell in row.cells:
                    key = id(cell._tc)
                    if key in seen_cells:
                        continue
                    seen_cells.add(key)
                    values.append(cell.text.strip())
                rows.append(values)
            structured_tables.append({
                "table_id": f"docx-{table_index}", "table_index": table_index,
                "page_number": 1, "source": "python-docx", "rows": rows,
                "columns": max((len(row) for row in rows), default=0),
                "raw_text": "\n".join("\t".join(row) for row in rows),
                "confidence": 0.8,
            })
        ordered = []
        table_index = 0
        for block in blocks:
            if isinstance(block, Paragraph) and block.text.strip():
                ordered.append(block.text.strip())
            elif isinstance(block, Table):
                table_index += 1
                if table_index <= len(structured_tables):
                    # Keep the human-readable table representation in the
                    # text stream while retaining structured rows in metadata.
                    ordered.append("\n".join(
                        " | ".join(row) for row in structured_tables[table_index - 1]["rows"]
                    ))
        headers = [p.text.strip() for section in document.sections for p in section.header.paragraphs if p.text.strip()]
        footers = [p.text.strip() for section in document.sections for p in section.footer.paragraphs if p.text.strip()]
        legacy_fonts = sorted({run.font.name for paragraph in document.paragraphs for run in paragraph.runs if run.font.name and any(token in run.font.name.lower() for token in ("kruti", "devlys", "chanakya", "shusha"))})
        if headers: ordered.append("Headers: " + " | ".join(headers))
        if footers: ordered.append("Footers: " + " | ".join(footers))
        text = "\n\n".join(ordered)
        file_name = source_filename or Path(path).name
        section = ExtractedSection(document_id, file_name, "docx", 1, text,
                                   metadata={"extraction_source": "python-docx",
                                             "paragraph_count": len(paragraphs),
                                             "table_count": len(structured_tables),
                                             "header_count": len(headers), "footer_count": len(footers),
                                             "legacy_fonts": legacy_fonts,
                                             "extraction_order": "document_blocks"},
                                   raw_text=text, tables=structured_tables)
        return ParsedDocument(document_id, file_name, "docx", "docx", mime_type or "application/vnd.openxmlformats-officedocument.wordprocessingml.document", iter([section]))
