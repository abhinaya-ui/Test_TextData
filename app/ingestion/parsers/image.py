from pathlib import Path
from .base import ExtractedSection, ParsedDocument, ParserError

class ImageParser:
    source_type = 'image'
    def parse(self, path, mime_type=None, *, document_id=None, source_filename=None):
        from PIL import Image
        from app.ingestion.ocr import extract_text_from_image
        image = Image.open(path)
        with open(path, 'rb') as stream:
            text, confidence = extract_text(stream.read(), engine='auto')
        if not text.strip():
            raise ParserError('OCR returned no usable text')
        name = source_filename or Path(path).name
        section = ExtractedSection(document_id, name, 'image', 1, text, metadata={'extraction_source':'ocr','ocr_confidence':confidence,'width':image.width,'height':image.height}, raw_text=text)
        return ParsedDocument(document_id,name,'image','image',mime_type or 'image/*',iter([section]))
