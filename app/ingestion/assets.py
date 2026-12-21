"""Save the tables and embedded images of a PDF, opening the file only once."""

from __future__ import annotations

import pymupdf

from app.core.config import get_settings
from app.core.parquet_store import store
from app.core.config import resolve_storage_path
from app.ingestion.tables import extract_with_pymupdf, structured_table
from app.core.metrics import metrics


def extract_assets(document: dict) -> None:
    settings = get_settings()
    base = {"document_id": document["document_id"], "domain_id": document["domain_id"]}
    image_dir = settings.artifact_dir / document["document_id"]
    tables, images = [], []
    last_table_page: dict[str, int] = {}
    with metrics.timed("stage.table_extraction_seconds", domain_id=document.get("domain_id")):
      with pymupdf.open(resolve_storage_path(document["file_path"])) as pdf:
        for number, page in enumerate(pdf, start=1):
            # Table detection is slow, so skip pages with no drawn lines or boxes.
            if settings.extract_tables and page.get_cdrawings():
                for index, rows in enumerate(extract_with_pymupdf(page), start=1):
                    table_record = {**base, **structured_table(
                        rows, page_number=number, table_index=index, source="pymupdf",
                    )}
                    previous_page = last_table_page.get(table_record["table_id"])
                    table_record["continuation"] = previous_page == number - 1
                    if previous_page == number - 1:
                        table_record["continues_from_page"] = previous_page
                    last_table_page[table_record["table_id"]] = number
                    tables.append(table_record)
            if settings.extract_images:
                for index, info in enumerate(page.get_images(full=True), start=1):
                    image = pdf.extract_image(info[0])
                    if not image or min(image["width"], image["height"]) < settings.ocr_min_image_side:
                        continue
                    image_dir.mkdir(parents=True, exist_ok=True)
                    path = image_dir / f"page{number}-image{index}.{image['ext']}"
                    path.write_bytes(image["image"])
                    images.append({**base, "page_number": number, "image_index": index,
                                   "file_path": str(path),
                                   "ocr_text": f"Image saved to {path}. Any OCR text is in the page content."})
    store.append("tables", tables, name=document["document_id"])
    store.append("images", images, name=document["document_id"])
