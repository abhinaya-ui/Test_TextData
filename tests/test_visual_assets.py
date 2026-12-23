from pathlib import Path

from PIL import Image

from app.core.parquet_store import ParquetStore
from app.ingestion import visual_assets


def _settings(tmp_path):
    return type("Settings", (), {
        "artifact_dir": tmp_path / "artifacts", "ocr_engine": "auto",
        "ocr_min_image_side": 1, "ocr_min_image_pixels": 1,
        "tesseract_languages": "eng", "extract_images": True,
        "extract_tables": True, "ocr_dpi": 150,
    })()


def test_standalone_tiff_frames_have_real_ocr_and_stable_assets(tmp_path, monkeypatch):
    path = tmp_path / "scan.tiff"
    first = Image.new("RGB", (120, 80), "white")
    second = Image.new("RGB", (120, 80), "white")
    first.save(path, save_all=True, append_images=[second], format="TIFF")
    target = ParquetStore(tmp_path / "parquet")
    monkeypatch.setattr(visual_assets, "store", target)
    monkeypatch.setattr(visual_assets, "get_settings", lambda: _settings(tmp_path))
    monkeypatch.setattr(visual_assets, "should_ocr_image", lambda *_args: True)
    monkeypatch.setattr(visual_assets, "extract_text", lambda *_args, **_kwargs: ("visible OCR", 0.91))

    document = {"document_id": "doc-1", "domain_id": "news", "source_type": "image",
                "file_path": str(path), "metadata": {"language": "en"}}
    result = visual_assets.extract_visual_assets(document)
    rows = target.rows("images", domain_id="news", document_id="doc-1")

    assert result["images"] == 2
    assert len(rows) == 2
    assert {row["ocr_text"] for row in rows} == {"visible OCR"}
    assert all(row["artifact_uri"] and row["checksum"] for row in rows)
    assert all("Image saved" not in row["ocr_text"] for row in rows)
    visual_assets.extract_visual_assets(document)
    assert len(target.rows("images", domain_id="news", document_id="doc-1")) == 2


def test_failed_asset_is_quarantined_and_not_dropped(tmp_path, monkeypatch):
    path = tmp_path / "bad.png"
    path.write_bytes(b"not-an-image")
    target = ParquetStore(tmp_path / "parquet")
    monkeypatch.setattr(visual_assets, "store", target)
    monkeypatch.setattr(visual_assets, "get_settings", lambda: _settings(tmp_path))
    document = {"document_id": "doc-2", "domain_id": "news", "source_type": "html",
                "file_path": str(tmp_path / "page.html"), "metadata": {"language": "en"}}
    (tmp_path / "page.html").write_text('<main><img src="bad.png"></main>', encoding="utf-8")
    result = visual_assets.extract_visual_assets(document)
    rows = target.rows("images", domain_id="news", document_id="doc-2")
    assert result["images"] == 1
    assert rows[0]["disposition"] == "quarantined"
    assert rows[0]["ocr_error"]
