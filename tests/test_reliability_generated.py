"""Generated end-to-end, multilingual, large-document, and resource tests."""
from __future__ import annotations

import tracemalloc
from pathlib import Path

import fitz

from app.core.parquet_store import ParquetStore
from app.ingestion.extraction import TextExtractionService
from app.ingestion.text_pipeline import process_text
from app.workers.autoscaler import safe_worker_concurrency


def _make_pdf(path: Path, pages: int = 8) -> Path:
    document = fitz.open()
    for index in range(pages):
        page = document.new_page()
        page.insert_text((72, 72), f"Generated page {index}. Reliable extraction test.")
    document.save(path)
    document.close()
    return path


def test_generated_pdf_end_to_end_extraction_preserves_all_pages(tmp_path: Path):
    source = _make_pdf(tmp_path / "generated.pdf", pages=8)
    result = TextExtractionService(ocr_enabled=False).parse_sections(
        "generated-doc", source, source_filename="generated.pdf", mime_type="application/pdf"
    )
    assert result.extraction_status in {"success", "completed", "partially_completed"}
    sections = list(result.sections)
    assert len(sections) == 8
    assert all(section.page_number for section in sections)
    assert "Generated page 7" in "\n".join(section.text for section in sections)


def test_multilingual_regression_keeps_language_lineage_and_partitions(tmp_path: Path):
    records = []
    for language, text in [("fr", "Bonjour le monde."), ("ja", "こんにちは世界。"),
                           ("hi", "नमस्ते दुनिया।"), ("mr", "नमस्कार जग.")]:
        chunks = process_text(text, f"doc-{language}", default_language=language,
                              language_hint=language, language_mode="hint",
                              domain_id="regression", source_filename="generated.txt")
        assert chunks
        records.extend({"record_id": f"{language}-{index}", "document_id": f"doc-{language}",
                        "domain_id": "regression", "language": language,
                        "sentence": chunk["text"]} for index, chunk in enumerate(chunks))
    store = ParquetStore(tmp_path)
    store.append("sentences", records, name="multilingual-regression")
    assert {row["language"] for row in store.rows("sentences")} == {"fr", "ja", "hi", "mr"}


def test_large_generated_dataset_is_bounded_and_reconcilable(tmp_path: Path):
    rows = [{"record_id": f"large-{index}", "document_id": "large-doc",
             "domain_id": "large", "language": "en", "sentence": "bounded text"}
            for index in range(10_000)]
    store = ParquetStore(tmp_path)
    tracemalloc.start()
    store.append("sentences", rows, name="large-generated")
    current, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    assert len(store.rows("sentences", document_id="large-doc")) == 10_000
    assert peak < 256 * 1024 * 1024


def test_resource_budget_caps_worker_concurrency(monkeypatch):
    from app.workers import autoscaler
    monkeypatch.setattr(autoscaler, "get_settings", lambda: type("S", (), {
        "ocr_max_workers": 4, "measured_peak_task_memory_mb": 1024,
        "worker_process_overhead_mb": 256, "ocr_task_memory_mb": 1024,
        "nlp_model_memory_mb": 512, "worker_cpu_utilization_target": 0.8,
        "storage_write_mb_per_second": 50, "max_worker_count": 16,
        "nlp_gpu_enabled": False})())
    assert safe_worker_concurrency("ocr", vcpus=16, available_ram_mb=4096) <= 2
