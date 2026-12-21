from pathlib import Path
from .simple_formats import _one

class XlsxParser:
    source_type='xlsx'
    def parse(self,path,mime_type=None,*,document_id=None,source_filename=None):
        try:
            from openpyxl import load_workbook
        except ImportError as exc:
            raise RuntimeError('XLSX support requires openpyxl') from exc
        book=load_workbook(path, read_only=True, data_only=True)
        lines=[]; tables=[]
        for sheet in book.worksheets:
            rows=[[str(v) if v is not None else '' for v in row] for row in sheet.iter_rows(values_only=True)]
            tables.append({'sheet_name':sheet.title,'rows':rows})
            lines.append(f'## Sheet: {sheet.title}\n'+'\n'.join(' | '.join(r) for r in rows))
        return _one(document_id,source_filename or Path(path).name,'xlsx','\n\n'.join(lines),{'extraction_source':'openpyxl','sheet_count':len(book.sheetnames)},tables=tables,mime='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet')
