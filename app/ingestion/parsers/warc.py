from pathlib import Path
from .base import ExtractedSection, ParsedDocument, ParserError

class WarcParser:
    source_type='warc'
    def parse(self,path,mime_type=None,*,document_id=None,source_filename=None):
        try:
            from warcio.archiveiterator import ArchiveIterator
        except ImportError as exc:
            raise ParserError('WARC support requires warcio') from exc
        sections=[]
        with open(path,'rb') as stream:
            for index, record in enumerate(ArchiveIterator(stream),1):
                if record.rec_type != 'response': continue
                payload=record.content_stream().read()
                content_type=record.http_headers.get_header('Content-Type','') if record.http_headers else ''
                text=payload.decode('utf-8','replace')
                if 'html' in content_type:
                    from bs4 import BeautifulSoup
                    text=BeautifulSoup(text,'html.parser').get_text('\n',strip=True)
                if text.strip(): sections.append(__import__('app.ingestion.parsers.base',fromlist=['ExtractedSection']).ExtractedSection(document_id,source_filename or Path(path).name,'warc',len(sections)+1,text,metadata={'url':record.rec_headers.get_header('WARC-Target-URI'),'content_type':content_type,'extraction_source':'warcio'},raw_text=text))
        fname=source_filename or Path(path).name
        return ParsedDocument(document_id,fname,'warc','warc','application/warc',iter(sections),{'record_count':len(sections)})
