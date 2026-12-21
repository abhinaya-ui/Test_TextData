from app.ingestion.parsers.base import ExtractedSection, ParsedDocument, ParserError, ParserRegistry
__all__ = ["ExtractedSection", "ParsedDocument", "ParserError", "ParserRegistry", "PdfParser"]

def __getattr__(name):
    if name == "PdfParser":
        from app.ingestion.parsers.pdf import PdfParser
        return PdfParser
    raise AttributeError(name)
