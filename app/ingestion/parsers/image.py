from pathlib import Path
from .base import ExtractedSection, ParsedDocument, ParserError

class ImageParser:
    source_type = 'image'
    def parse(self, path, mime_type=None, *, document_id=None, source_filename=None, language=None):
        from PIL import Image
        from app.ingestion.ocr import extract_text
        name = source_filename or Path(path).name
        sections = []
        with Image.open(path) as image:
            for frame in range(getattr(image, 'n_frames', 1)):
                image.seek(frame)
                from io import BytesIO
                payload = BytesIO()
                image.convert('RGB').save(payload, format='PNG')
                text, confidence = extract_text(payload.getvalue(), engine='auto')
                status = 'success' if text.strip() else 'partial'
                sections.append(ExtractedSection(document_id, name, 'image', frame + 1, text,
                    page_number=frame + 1, metadata={'extraction_source':'ocr',
                        'ocr_confidence':confidence,'width':image.width,'height':image.height,
                        'ocr_status': status}, raw_text=text, extraction_status=status,
                    extraction_errors=[] if text.strip() else ['OCR returned no usable text; asset disposition is recorded']))
        return ParsedDocument(document_id,name,'image','image',mime_type or 'image/*',iter(sections))
