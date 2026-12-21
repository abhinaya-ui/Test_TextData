"""Small, dependency-light parsers for non-PDF office and data formats."""
from __future__ import annotations
import csv as csvlib
import json as jsonlib
import re
import zipfile
from pathlib import Path
from xml.etree import ElementTree as ET
from .base import ExtractedSection, ParsedDocument, ParserError
from .encoding import decode_bytes

def _one(document_id, name, fmt, text, metadata=None, raw=None, tables=None, mime='application/octet-stream'):
    section = ExtractedSection(document_id, name, fmt, 1, text, metadata=metadata or {}, raw_text=raw if raw is not None else text, tables=tables or [])
    return ParsedDocument(document_id, name, fmt, fmt, mime, iter([section]), metadata or {})

class CsvParser:
    source_type = 'csv'
    def parse(self, path, mime_type=None, *, document_id=None, source_filename=None):
        data = Path(path).read_bytes(); decoded = decode_bytes(data)
        rows = list(csvlib.reader(decoded.text.splitlines()))
        text = '\n'.join(' | '.join(row) for row in rows)
        return _one(document_id, source_filename or Path(path).name, 'csv', text, {'extraction_source':'csv_reader','encoding':decoded.encoding,'row_count':len(rows),'headers':rows[0] if rows else []}, decoded.text, [{'rows':rows,'columns':max((len(r) for r in rows), default=0)}], 'text/csv')

class JsonParser:
    source_type = 'json'
    def parse(self, path, mime_type=None, *, document_id=None, source_filename=None):
        data = Path(path).read_bytes(); decoded = decode_bytes(data)
        value = jsonlib.loads(decoded.text)
        lines = []
        def walk(node, prefix='$'):
            if isinstance(node, dict):
                for key, child in node.items(): walk(child, f'{prefix}.{key}')
            elif isinstance(node, list):
                for index, child in enumerate(node): walk(child, f'{prefix}[{index}]')
            else: lines.append(f'{prefix}: {node}')
        walk(value)
        text = '\n'.join(lines) or jsonlib.dumps(value, ensure_ascii=False)
        return _one(document_id, source_filename or Path(path).name, 'json', text, {'extraction_source':'json_structural','encoding':decoded.encoding,'root_type':type(value).__name__}, decoded.text, mime='application/json')

class RtfParser:
    source_type = 'rtf'
    def parse(self, path, mime_type=None, *, document_id=None, source_filename=None):
        data = Path(path).read_bytes(); decoded = decode_bytes(data, declared='cp1252')
        text = re.sub(r'\\\'[0-9a-fA-F]{2}', '', decoded.text)
        text = re.sub(r'\\u(-?\d+)\??', lambda m: chr(int(m.group(1)) % 65536), text)
        text = re.sub(r'\\[a-zA-Z]+\d* ?', '', text).replace('{','').replace('}','')
        return _one(document_id, source_filename or Path(path).name, 'rtf', text.strip(), {'extraction_source':'rtf_control_word_parser'}, decoded.text, mime='application/rtf')

class OdtParser:
    source_type = 'odt'
    def parse(self, path, mime_type=None, *, document_id=None, source_filename=None):
        with zipfile.ZipFile(path) as archive:
            root = ET.fromstring(archive.read('content.xml'))
        ns = {'text':'urn:oasis:names:tc:opendocument:xmlns:text:1.0','table':'urn:oasis:names:tc:opendocument:xmlns:table:1.0'}
        parts=[]; tables=[]
        for node in root.iter():
            if node.tag.endswith('}p') or node.tag.endswith('}h'):
                value=''.join(node.itertext()).strip()
                if value: parts.append(value)
            elif node.tag.endswith('}table'):
                rows=[]
                for row in node.findall('.//table:table-row', ns): rows.append([''.join(cell.itertext()).strip() for cell in row.findall('./table:table-cell', ns)])
                if rows: tables.append({'rows':rows}); parts.append('\n'.join(' | '.join(r) for r in rows))
        return _one(document_id, source_filename or Path(path).name, 'odt', '\n\n'.join(parts), {'extraction_source':'odt_xml','table_count':len(tables)}, tables=tables, mime='application/vnd.oasis.opendocument.text')

class EpubParser:
    source_type = 'epub'
    def parse(self, path, mime_type=None, *, document_id=None, source_filename=None):
        from bs4 import BeautifulSoup
        with zipfile.ZipFile(path) as archive:
            names=[n for n in archive.namelist() if n.lower().endswith(('.xhtml','.html','.htm'))]
            chunks=[]; title=''
            for name in names:
                soup=BeautifulSoup(archive.read(name), 'html.parser')
                title=title or (soup.title.get_text(' ',strip=True) if soup.title else '')
                chunks.append(soup.get_text('\n',strip=True))
        return _one(document_id, source_filename or Path(path).name, 'epub', '\n\n'.join(filter(None,chunks)), {'extraction_source':'epub_xhtml','title':title,'chapters':len(names)}, mime='application/epub+zip')
