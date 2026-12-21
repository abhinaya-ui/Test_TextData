from __future__ import annotations
import bz2
import re
from pathlib import Path
from xml.etree import ElementTree as ET
from .base import ExtractedSection, ParsedDocument

def _clean_wikitext(value: str) -> str:
    try:
        import mwparserfromhell
        code = mwparserfromhell.parse(value)
        for template in list(code.filter_templates()): code.remove(template)
        for tag in list(code.filter_tags()):
            if tag.contents is not None: tag.replace(tag.contents)
        value = code.strip_code()
    except ImportError:
        value = re.sub(r'\{\{.*?\}\}', '', value, flags=re.S)
        value = re.sub(r'\[\[([^]|]+)(?:\|([^]]+))?\]\]', lambda m: m.group(2) or m.group(1), value)
    return re.sub(r'\n{3,}', '\n\n', value).strip()

class MediaWikiParser:
    source_type='mediawiki'
    def parse(self,path,mime_type=None,*,document_id=None,source_filename=None):
        source = bz2.open(path,'rb') if str(path).lower().endswith('.bz2') else open(path,'rb')
        sections=[]
        try:
            for _,elem in ET.iterparse(source, events=('end',)):
                if not elem.tag.endswith('}page') and elem.tag != 'page': continue
                title=next((n.text or '' for n in elem.iter() if n.tag.endswith('}title') or n.tag=='title'),'')
                revision=next((n for n in elem.iter() if n.tag.endswith('}revision') or n.tag=='revision'),None)
                text_node=next((n for n in (revision.iter() if revision is not None else []) if n.tag.endswith('}text') or n.tag=='text'),None)
                raw=text_node.text or '' if text_node is not None else ''
                text=_clean_wikitext(raw)
                if text:
                    headings=re.findall(r'^\s*=+\s*(.*?)\s*=+\s*$', raw, re.M)
                    sections.append(ExtractedSection(document_id,source_filename or Path(path).name,'mediawiki',len(sections)+1,text,metadata={'title':title,'headings':headings,'revision_id':next((n.text for n in revision.iter() if n.tag.endswith('}id')),None) if revision is not None else None,'extraction_source':'mediawiki_parser'},raw_text=raw))
                elem.clear()
        finally: source.close()
        fname=source_filename or Path(path).name
        return ParsedDocument(document_id,fname,'mediawiki','mediawiki',mime_type or 'application/xml',iter(sections),{'article_count':len(sections),'streaming':True})
