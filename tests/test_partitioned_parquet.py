from __future__ import annotations

import multiprocessing
import time
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from app.core.parquet_schema import schema_for
from app.core.parquet_store import ParquetStore, resolve_partition


def _writer(root: str, start: int) -> None:
    store = ParquetStore(Path(root))
    rows = [{"document_id": "doc", "domain_id": "education", "language": "en",
             "record_id": f"r-{start + index}"} for index in range(10)]
    store.append("sentences", rows, name=f"writer-{start}")


def _writer_200(root: str, writer_id: int) -> None:
    store = ParquetStore(Path(root))
    start = writer_id * 200
    rows = [{"document_id": "doc", "domain_id": "education", "language": "en",
             "record_id": f"r-{start + index}"} for index in range(200)]
    store.append("sentences", rows, name=f"writer-{writer_id}")


def _write_part_then_pause(root: str, ready) -> None:
    store = ParquetStore(Path(root))
    partition = resolve_partition("sentences", {
        "document_id": "doc", "domain_id": "education", "language": "en",
    })
    store._write_parts(partition, [{"document_id": "doc", "domain_id": "education",
                                   "language": "en", "record_id": "interrupted"}],
                      "interrupted", 5000)
    ready.put(True)
    while True:
        time.sleep(1)


def test_languages_are_separate_inside_one_document(tmp_path: Path):
    store = ParquetStore(tmp_path)
    store.append("sentences", [{"document_id": "doc-1", "domain_id": "education",
                                 "language": "en", "record_id": "en-1"}], name="en")
    store.append("sentences", [{"document_id": "doc-1", "domain_id": "education",
                                 "language": "te", "record_id": "te-1"}], name="te")

    assert (tmp_path / "en" / "education" / "sentences").is_dir()
    assert (tmp_path / "te" / "education" / "sentences").is_dir()
    assert {row["record_id"] for row in store.rows("sentences", document_id="doc-1")} == {"en-1", "te-1"}


def test_batch_ingestion_uses_batch_partition(tmp_path: Path):
    store = ParquetStore(tmp_path)
    store.append("sentences", [{"document_id": "doc-1", "batch_id": "batch-1",
                                 "domain_id": "education", "language": "hi",
                                 "record_id": "r-1"}], name="batch-write")
    assert (tmp_path / "hi" / "education" / "sentences").is_dir()
    assert not (tmp_path / "hi" / "education" / "sentences" / "batches").exists()


def test_retry_same_commit_is_idempotent(tmp_path: Path):
    store = ParquetStore(tmp_path)
    rows = [{"document_id": "doc", "domain_id": "d", "language": "en", "record_id": "r"}]
    assert store.append("sentences", rows, name="stable-commit") == 1
    assert store.append("sentences", rows, name="stable-commit") == 0
    assert len(store.rows("sentences", document_id="doc")) == 1


def test_concurrent_writers_preserve_all_rows(tmp_path: Path):
    context = multiprocessing.get_context("fork")
    processes = [context.Process(target=_writer, args=(str(tmp_path), start))
                 for start in (0, 10, 20, 30)]
    for process in processes:
        process.start()
    for process in processes:
        process.join(20)
        assert process.exitcode == 0
    store = ParquetStore(tmp_path)
    rows = store.rows("sentences", document_id="doc")
    assert len(rows) == 40
    assert len({row["record_id"] for row in rows}) == 40


def test_sixteen_concurrent_writers_preserve_all_rows(tmp_path: Path):
    context = multiprocessing.get_context("fork")
    processes = [context.Process(target=_writer_200, args=(str(tmp_path), writer_id))
                 for writer_id in range(16)]
    for process in processes:
        process.start()
    for process in processes:
        process.join(60)
        assert process.exitcode == 0
    store = ParquetStore(tmp_path)
    rows = store.rows("sentences", document_id="doc")
    record_ids = [row["record_id"] for row in rows]
    assert len(record_ids) == 16 * 200
    assert len(set(record_ids)) == 16 * 200


def test_sixteen_writers_for_twenty_runs_preserve_all_rows(tmp_path: Path):
    context = multiprocessing.get_context("fork")
    for run_id in range(20):
        root = tmp_path / f"run-{run_id}"
        processes = [context.Process(target=_writer_200, args=(str(root), writer_id + run_id * 16))
                     for writer_id in range(16)]
        for process in processes:
            process.start()
        for process in processes:
            process.join(60)
            assert process.exitcode == 0
        rows = ParquetStore(root).rows("sentences", document_id="doc")
        record_ids = [row["record_id"] for row in rows]
        assert len(record_ids) == 16 * 200
        assert len(set(record_ids)) == 16 * 200


def test_kill_after_part_write_keeps_previous_manifest_visible(tmp_path: Path):
    store = ParquetStore(tmp_path)
    store.append("sentences", [{"document_id": "doc", "domain_id": "education",
                                 "language": "en", "record_id": "baseline"}], name="baseline")
    context = multiprocessing.get_context("fork")
    ready = context.Queue()
    process = context.Process(target=_write_part_then_pause, args=(str(tmp_path), ready))
    process.start()
    assert ready.get(timeout=30) is True
    process.kill()
    process.join(30)
    assert process.exitcode == -9
    rows = store.rows("sentences", document_id="doc")
    assert [row["record_id"] for row in rows] == ["baseline"]


def test_interrupted_compaction_keeps_active_manifest(tmp_path: Path, monkeypatch):
    store = ParquetStore(tmp_path)
    for index in range(3):
        store.append("sentences", [{"domain_id": "d", "language": "en",
                                     "record_id": str(index)}], name=str(index))
    before = [row["record_id"] for row in store.rows("sentences", domain_id="d")]

    def fail_publish(*args, **kwargs):
        raise RuntimeError("simulated interruption")

    monkeypatch.setattr(store, "_publish_manifest", fail_publish)
    with pytest.raises(RuntimeError):
        store.compact("sentences", "d", language="en", max_parts=2)
    assert [row["record_id"] for row in store.rows("sentences", domain_id="d")] == before


def test_migration_dry_run_verify_and_rollback_are_non_destructive(tmp_path: Path):
    legacy = tmp_path / "education" / "sentences"
    legacy.mkdir(parents=True)
    table = pa.Table.from_pylist(
        [{"domain_id": "education", "record_id": "legacy-1", "language": "en"}],
        schema=schema_for("sentences"),
    )
    pq.write_table(table, legacy / "part-legacy.parquet")
    store = ParquetStore(tmp_path)

    dry_run = store.migrate_legacy(dry_run=True)
    assert dry_run["source_rows"] == 1
    assert not (tmp_path / "en" / "education" / "sentences").exists()

    applied = store.migrate_legacy(dry_run=False, migration_id="migration-test")
    assert applied["verified"] is True
    assert (tmp_path / "education" / "sentences" / "part-legacy.parquet").exists()
    assert len(store.rows("sentences", domain_id="education")) == 1

    rolled_back = store.migrate_legacy(rollback="migration-test")
    assert rolled_back["rolled_back"] is True
    assert (tmp_path / "education" / "sentences" / "part-legacy.parquet").exists()


def test_partition_resolver_rejects_traversal_and_handles_multilingual():
    with pytest.raises(ValueError):
        resolve_partition("sentences", {"domain_id": "../escape", "record_id": "r"})
    partition = resolve_partition("sentences", {"domain_id": "d", "document_id": "doc",
                                                 "detected_languages": ["en", "te"]})
    assert partition.language == "multilingual"
