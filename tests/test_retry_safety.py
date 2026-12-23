from app.core.parquet_store import ParquetStore


def test_append_unique_deduplicates_duplicate_rows_in_one_batch(tmp_path):
    store = ParquetStore(tmp_path / "parquet")
    row = {
        "document_id": "doc-1",
        "domain_id": "education",
        "url": "https://example.test/page",
        "status": "discovered",
        "depth": 1,
    }

    written = store.append_unique(
        "crawl_pages", [row, dict(row)], keys=("document_id", "url", "status")
    )

    assert len(written) == 1
    persisted = store.filter("crawl_pages", document_id="doc-1")
    assert len(persisted) == 1
    assert persisted[0]["url"] == row["url"]
    assert persisted[0]["status"] == row["status"]


def test_task_dispatch_preserves_website_crawl_task_type():
    from run import _task_dispatch

    assert _task_dispatch({"task_type": "website_crawl"}) == (
        "pdf_ingestion.crawl_website", "crawl-website"
    )
    assert _task_dispatch({"task_type": "document"}) == (
        "pdf_ingestion.process_document", "process-document"
    )
