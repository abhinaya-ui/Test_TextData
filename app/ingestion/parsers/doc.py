"""Legacy DOC adapter using an isolated LibreOffice conversion."""

import subprocess
import tempfile
import shutil
from pathlib import Path

from app.ingestion.parsers.base import ExtractedSection, ParsedDocument


class DocParser:
    source_type = "doc"

    def parse(self, path: str | Path, mime_type: str | None = None, *, document_id=None, source_filename=None) -> ParsedDocument:
        soffice = shutil.which("soffice") or shutil.which("libreoffice")
        if not soffice:
            raise RuntimeError("DOC conversion requires LibreOffice (soffice) on PATH")
        with tempfile.TemporaryDirectory(prefix="doc-convert-") as directory, tempfile.TemporaryDirectory(prefix="libreoffice-profile-") as profile:
            output = Path(directory) / "converted.txt"
            subprocess.run(
                [soffice, "--headless", f"-env:UserInstallation=file://{profile}", "--convert-to", "txt:Text (encoded):UTF8", "--outdir", directory, str(path)],
                check=True,
                timeout=60,
                capture_output=True,
            )
            generated = Path(directory) / f"{Path(path).stem}.txt"
            if not generated.exists():
                raise ValueError("DOC conversion did not produce text output")
            output.write_bytes(generated.read_bytes())
            text = output.read_text(encoding="utf-8")
        file_name = source_filename or Path(path).name
        section = ExtractedSection(document_id, file_name, "doc", 1, text, metadata={"extraction_source":"libreoffice_utf8"}, raw_text=text)
        return ParsedDocument(document_id, file_name, "doc", "doc", mime_type or "application/msword", iter([section]))
