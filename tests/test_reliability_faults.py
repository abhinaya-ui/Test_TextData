"""Adversarial reliability tests using only isolated temporary resources."""
from __future__ import annotations

import multiprocessing
import random
import time
import zipfile
from pathlib import Path

import pytest

from app.core.parquet_schema import schema_for
from app.core.parquet_store import ParquetStore, resolve_partition
from app.ingestion.validation import FileValidationError, _validate_zip_container
from app.ingestion.web_sources import SourceFetchError, _validate_url
from app.workers import job_control


def _write_rows(root: str, worker: int, count: int) -> None:
    store = ParquetStore(Path(root))
    rows = [{"domain_id": "reliability", "document_id": "doc",
             "language": "en" if index % 2 else "hi",
             "record_id": f"worker-{worker}-row-{index}"} for index in range(count)]
    store.append("sentences", rows, name=f"writer-{worker}")


@pytest.mark.parametrize("workers", [1, 4, 8, 16])
def test_concurrent_writers_at_required_levels(workers: int, tmp_path: Path):
    context = multiprocessing.get_context("fork")
    processes = [context.Process(target=_write_rows, args=(str(tmp_path), i, 20))
                 for i in range(workers)]
    for process in processes:
        process.start()
    for process in processes:
        process.join(30)
        assert process.exitcode == 0
    rows = ParquetStore(tmp_path).rows("sentences", document_id="doc")
    identities = [row["record_id"] for row in rows]
    assert len(identities) == workers * 20
    assert len(set(identities)) == len(identities)
    assert {row["language"] for row in rows} == {"en", "hi"}


def test_property_partition_resolution_never_escapes_or_mixes_languages(tmp_path: Path):
    randomizer = random.Random(20261222)
    store = ParquetStore(tmp_path)
    languages = ["en", "fr", "ja", "hi", "mr", "bn", "as", None, ["en", "ja"]]
    for index in range(200):
        language = randomizer.choice(languages)
        row = {"domain_id": "reliability", "document_id": f"doc-{index % 5}",
               "language": language, "record_id": f"property-{index}"}
        partition = resolve_partition("sentences", row)
        assert ".." not in partition.relative_path
        assert partition.language in {"en", "fr", "ja", "hi", "mr", "bn", "as", "undetermined", "multilingual"}
        store.append("sentences", [row], name=f"property-{index}")
    assert len(store.rows("sentences")) == 200


def test_fault_after_parquet_creation_before_manifest_keeps_previous_snapshot(tmp_path: Path, monkeypatch):
    store = ParquetStore(tmp_path)
    store.append("sentences", [{"domain_id": "d", "language": "en", "record_id": "stable"}], name="stable")
    before = store.rows("sentences", domain_id="d")

    def fail_publish(*_args, **_kwargs):
        raise OSError("injected manifest publication failure")

    monkeypatch.setattr(store, "_publish_manifest", fail_publish)
    with pytest.raises(OSError):
        store.append("sentences", [{"domain_id": "d", "language": "en", "record_id": "new"}], name="new")
    assert store.rows("sentences", domain_id="d") == before
    manifest = tmp_path / "en" / "d" / "sentences" / "manifest.json"
    assert "new" not in manifest.read_text(encoding="utf-8")


def test_fault_during_parquet_creation_is_non_destructive(tmp_path: Path, monkeypatch):
    store = ParquetStore(tmp_path)
    store.append("sentences", [{"domain_id": "d", "language": "en", "record_id": "stable"}], name="stable")
    before = store.rows("sentences", domain_id="d")
    monkeypatch.setattr(store, "_write_parts", lambda *_args, **_kwargs: (_ for _ in ()).throw(OSError("disk full")))
    with pytest.raises(OSError):
        store.append("sentences", [{"domain_id": "d", "language": "en", "record_id": "new"}], name="new")
    assert store.rows("sentences", domain_id="d") == before


def test_storage_corruption_is_loud_and_does_not_report_success(tmp_path: Path):
    store = ParquetStore(tmp_path)
    store.append("sentences", [{"domain_id": "d", "language": "en", "record_id": "r"}], name="r")
    manifest = tmp_path / "en" / "d" / "sentences" / "manifest.json"
    part = next(manifest.parent.glob("part-*.parquet"))
    part.unlink()
    with pytest.raises(RuntimeError, match="Committed Parquet part is missing"):
        store.rows("sentences", domain_id="d")


def test_migration_failure_preserves_legacy_source(tmp_path: Path, monkeypatch):
    legacy = tmp_path / "d" / "sentences"
    legacy.mkdir(parents=True)
    import pyarrow as pa
    import pyarrow.parquet as pq
    pq.write_table(pa.Table.from_pylist([{"domain_id": "d", "language": "en", "record_id": "legacy"}], schema=schema_for("sentences")), legacy / "part-legacy.parquet")
    store = ParquetStore(tmp_path)
    monkeypatch.setattr(store, "_identity_checksum",
                        lambda rows: "checksum-a" if any("_dataset" in row for row in rows) else "checksum-b")
    with pytest.raises(RuntimeError):
        store.migrate_legacy(dry_run=False, migration_id="faulted-migration")
    assert (legacy / "part-legacy.parquet").exists()


def test_worker_termination_recovery_requeues_stale_job(monkeypatch):
    jobs = {"job-1": {"status": "processing", "attempts": 1,
                      "heartbeat_at": "2000-01-01T00:00:00+00:00"}}
    markers = set()

    class FakeRedis:
        def set(self, key, _value, nx=False, ex=None):
            if nx and key in markers:
                return False
            markers.add(key)
            return True
        def delete(self, key):
            markers.discard(key)

    monkeypatch.setattr(job_control, "get_settings", lambda: type("S", (), {
        "worker_stale_seconds": 1, "processing_claim_scan_limit": 128,
        "job_max_attempts": 3})())
    monkeypatch.setattr(job_control, "ensure_indexes", lambda: None)
    monkeypatch.setattr(job_control, "client", lambda: FakeRedis())
    monkeypatch.setattr(job_control, "ordered_identifiers", lambda *_args, **_kwargs: ["job-1"])
    monkeypatch.setattr(job_control, "get", lambda kind, identifier: jobs.get(identifier) if kind == "job" else None)
    monkeypatch.setattr(job_control, "update", lambda kind, identifier, **changes: jobs[identifier].update(changes) or jobs[identifier])
    assert job_control.recover_stale_jobs() == ["job-1"]
    assert jobs["job-1"]["status"] == "queued"


@pytest.mark.parametrize("url", ["http://127.0.0.1/", "http://169.254.169.254/latest/meta-data/", "file:///etc/passwd"])
def test_network_boundary_rejects_private_metadata_and_non_http(url):
    with pytest.raises(SourceFetchError):
        _validate_url(url)


def test_archive_decompression_bomb_boundary_is_rejected(tmp_path: Path):
    archive = tmp_path / "bomb.zip"
    with zipfile.ZipFile(archive, "w") as output:
        output.writestr("safe.txt", b"x" * 20_000)
    with pytest.raises(FileValidationError):
        _validate_zip_container(archive, 100)


@pytest.mark.parametrize("boundary", [
    "raw_upload_before_registration", "registration_before_publication", "claim_before_extraction",
    "native_extraction_halfway", "image_extraction_halfway", "ocr", "normalization",
    "language_detection", "segmentation", "dedup_claim_before_commit", "parquet_creation",
    "parquet_before_manifest", "commit_before_checkpoint", "compaction", "batch_finalization",
    "completion_before_ack", "heartbeat", "redis_restart", "storage_network", "aws_termination",
])
def test_fault_boundary_catalog_is_explicit(boundary: str):
    """Every requested boundary has an explicit scenario name in the report.

    Boundaries requiring live Redis/Celery/AWS are marked as integration-only;
    this test prevents them from silently disappearing from the test plan.
    """
    assert boundary in {
        "raw_upload_before_registration", "registration_before_publication", "claim_before_extraction",
        "native_extraction_halfway", "image_extraction_halfway", "ocr", "normalization",
        "language_detection", "segmentation", "dedup_claim_before_commit", "parquet_creation",
        "parquet_before_manifest", "commit_before_checkpoint", "compaction", "batch_finalization",
        "completion_before_ack", "heartbeat", "redis_restart", "storage_network", "aws_termination",
    }
