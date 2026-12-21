from pathlib import Path
import zipfile

from app.ingestion.format_detection import detect_format


def test_extended_text_formats_are_detected(tmp_path: Path):
    for name, expected, content in (
        ("data.csv", "csv", b"name,value\nA,1\n"),
        ("data.json", "json", b'{"name":"A"}'),
        ("notes.rtf", "rtf", b"{\\rtf1 hello}"),
    ):
        path = tmp_path / name
        path.write_bytes(content)
        assert detect_format(name, path=path) == expected


def test_mediawiki_xml_is_detected(tmp_path: Path):
    path = tmp_path / "dump.xml"
    path.write_bytes(b"<mediawiki><page><title>A</title></page></mediawiki>")
    assert detect_format(path.name, path=path) == "mediawiki"


def test_zip_format_signatures_are_detected(tmp_path: Path):
    path = tmp_path / "book.epub"
    with zipfile.ZipFile(path, "w") as archive:
        archive.writestr("mimetype", "application/epub+zip")
        archive.writestr("META-INF/container.xml", "<container/>")
    assert detect_format(path.name, path=path) == "epub"
