from .simple_formats import _one
from pathlib import Path
import zipfile
from xml.etree import ElementTree as ET

class PptxParser:
    source_type='pptx'
    def parse(self,path,mime_type=None,*,document_id=None,source_filename=None):
        with zipfile.ZipFile(path) as z:
            slides=sorted(n for n in z.namelist() if n.startswith('ppt/slides/slide') and n.endswith('.xml'))
            notes={n for n in z.namelist() if n.startswith('ppt/notesSlides/') and n.endswith('.xml')}
            sections=[]
            for i,name in enumerate(slides,1):
                root=ET.fromstring(z.read(name)); text='\n'.join(t.text or '' for t in root.iter() if t.tag.endswith('}t'))
                sections.append((i,text))
        from .base import ExtractedSection, ParsedDocument
        fname=source_filename or Path(path).name
        out=[ExtractedSection(document_id,fname,'pptx',i,text,page_number=i,metadata={'slide_number':i,'extraction_source':'pptx_xml'},raw_text=text,
                              extraction_status='success' if text.strip() else 'partial',
                              extraction_errors=[] if text.strip() else ['image-only slide; visual asset pipeline required'])
            for i,text in sections]
        return ParsedDocument(document_id,fname,'pptx','pptx',mime_type or 'application/vnd.openxmlformats-officedocument.presentationml.presentation',iter(out),{'slide_count':len(slides),'notes_available':bool(notes)})
