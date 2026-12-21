from pathlib import Path

from app.ingestion.parsers.base import ExtractedSection, ParsedDocument


class HtmlParser:
    source_type = "html"

    def parse(self, path: str | Path, mime_type: str | None = None, *, document_id=None, source_filename=None) -> ParsedDocument:
        from bs4 import BeautifulSoup

        from .encoding import decode_bytes, html_declared_charset
        data = Path(path).read_bytes()
        decoded = decode_bytes(data, declared=html_declared_charset(data))
        html = decoded.text
        soup = BeautifulSoup(html, "html.parser")
        raw_text = soup.get_text("\n", strip=True)
        headings = [node.get_text(" ", strip=True) for node in soup.find_all(["h1", "h2", "h3", "h4", "h5", "h6"])]
        for node in soup(["script", "style", "noscript", "nav", "footer", "header", "aside", "form"]):
            node.decompose()
        text = ""
        extraction_source = "html_dom"
        try:
            import trafilatura
            text = trafilatura.extract(html, include_comments=False, include_tables=True) or ""
            extraction_source = "trafilatura" if text else extraction_source
        except ImportError:
            pass
        text = text.strip() or soup.get_text("\n", strip=True)
        title = soup.title.get_text(strip=True) if soup.title else ""
        canonical = soup.find("link", rel="canonical")
        source_url = canonical.get("href") if canonical else None
        file_name = source_filename or Path(path).name
        section = ExtractedSection(document_id, file_name, "html", 1, text,
                                   metadata={"title": title, "headings": headings,
                                             "source_url": source_url,
                                             "encoding": decoded.encoding,
                                             "encoding_confidence": decoded.confidence,
                                             "encoding_warnings": list(decoded.errors),
                                             "extraction_source": extraction_source},
                                   raw_text=raw_text)
        return ParsedDocument(document_id, file_name, "html", "html", mime_type or "text/html", iter([section]), {"title": title})
