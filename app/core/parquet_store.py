"""Transactional, language-first Parquet storage.

New data is committed under ``{language}/{domain}/{dataset}/{scope}/{id}``.
Parquet parts are immutable; a small atomic manifest is the only visibility
boundary. Legacy ``{domain}/{dataset}`` parts remain readable until an
explicit migration is verified.
"""

from __future__ import annotations

import fcntl
import hashlib
import json
import os
import re
import time
import uuid
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable, Iterator, Protocol

import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq

from app.core.config import get_settings
from app.core.parquet_schema import SCHEMA_VERSION, rows_for_schema, schema_for, validate_schema

SAFE_COMPONENT = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._=-]{0,127}$")
# These are storage fallback buckets, not claimed language attributions. The
# detected language(s) remain in row metadata instead of becoming directory
# names.
UNDETERMINED_LANGUAGE = "unknown"
MULTILINGUAL_LANGUAGE = "unknown"
DATASET_NAMES = {"sentences", "pages", "duplicates", "near_duplicates", "document_duplicates",
                 "tables", "images", "crawl_pages"}


class StorageBackend(Protocol):
    """Backend boundary; local storage is fully transactional, S3 uses objects."""

    def put_bytes(self, key: str, data: bytes) -> None: ...
    def get_bytes(self, key: str) -> bytes: ...
    def exists(self, key: str) -> bool: ...


class LocalStorageBackend:
    def __init__(self, root: Path):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)

    def put_bytes(self, key: str, data: bytes) -> None:
        path = self.root / validate_relative_key(key)
        path.parent.mkdir(parents=True, exist_ok=True)
        temporary = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")
        temporary.write_bytes(data)
        os.replace(temporary, path)

    def get_bytes(self, key: str) -> bytes:
        return (self.root / validate_relative_key(key)).read_bytes()

    def exists(self, key: str) -> bool:
        return (self.root / validate_relative_key(key)).exists()


class S3StorageBackend:
    """Small S3-compatible object backend used by deployment adapters.

    Manifest conditional publication should be supplied by the deployment's
    object-store lock/conditional-write policy. Local ``ParquetStore`` uses
    filesystem locks; it does not pretend an S3 object PUT is a distributed
    lock.
    """

    def __init__(self, bucket: str, prefix: str = "", client=None):
        self.bucket = validate_component(bucket, "bucket")
        self.prefix = prefix.strip("/")
        if client is None:
            try:
                import boto3
            except ImportError as exc:  # pragma: no cover
                raise RuntimeError("Install boto3 to use the S3 storage backend") from exc
            client = boto3.client("s3")
        self.client = client

    def _key(self, key: str) -> str:
        key = validate_relative_key(key)
        return f"{self.prefix}/{key}" if self.prefix else key

    def put_bytes(self, key: str, data: bytes) -> None:
        self.client.put_object(Bucket=self.bucket, Key=self._key(key), Body=data)

    def get_bytes(self, key: str) -> bytes:
        return self.client.get_object(Bucket=self.bucket, Key=self._key(key))["Body"].read()

    def exists(self, key: str) -> bool:
        try:
            self.client.head_object(Bucket=self.bucket, Key=self._key(key))
            return True
        except Exception:
            return False


@dataclass(frozen=True)
class Partition:
    language: str
    domain: str
    dataset: str
    scope: str
    scope_id: str

    @property
    def relative_path(self) -> str:
        # New layout is one immutable table per language/domain/dataset. Scope
        # remains a compatibility attribute only; document and batch lineage
        # are persisted as columns, never as storage directories.
        return f"{self.language}/{self.domain}/{self.dataset}"


def validate_component(value: object, label: str) -> str:
    text = str(value or "").strip()
    if not text or text in {".", ".."} or not SAFE_COMPONENT.fullmatch(text):
        raise ValueError(f"Invalid {label} partition component")
    return text


def validate_relative_key(key: str) -> str:
    normalized = str(key).replace("\\", "/")
    if normalized.startswith("/") or any(part in {"", ".", ".."} for part in normalized.split("/")):
        raise ValueError("Invalid storage key")
    for part in normalized.split("/"):
        validate_component(part, "storage")
    return normalized


def normalize_language(value: object) -> str:
    """Resolve one record's language without inventing attribution."""
    if isinstance(value, str):
        value = value.strip().lower()
        if value.startswith("["):
            try:
                value = json.loads(value)
            except json.JSONDecodeError:
                pass
        elif "," in value or "+" in value:
            value = re.split(r"[,+]", value)
    if isinstance(value, (list, tuple, set)):
        values = {str(item).strip().lower() for item in value if str(item).strip()}
        if len(values) > 1:
            return MULTILINGUAL_LANGUAGE
        value = next(iter(values), "")
    if value is None or not str(value).strip():
        return UNDETERMINED_LANGUAGE
    text = str(value).strip().lower().replace("_", "-")
    if text in {"und", "undetermined", "unknown", "multilingual", "multi"}:
        return UNDETERMINED_LANGUAGE
    return validate_component(text.split("-", 1)[0], "language")


def resolve_partition(dataset: str, row: dict) -> Partition:
    """Central resolver used by every writer; never permits mixed partitions."""
    dataset = validate_component(dataset, "dataset")
    if dataset not in DATASET_NAMES:
        raise ValueError(f"Unknown durable dataset: {dataset}")
    # ``language`` is the authoritative physical partition attribution.
    # ``detected_languages`` is analytical metadata and may contain several
    # languages for a code-switched sentence; it must not override it.
    language = normalize_language(row.get("language"))
    if language == UNDETERMINED_LANGUAGE:
        detected = row.get("detected_languages") or row.get("languages")
        if isinstance(detected, (list, tuple, set)) and len(detected) == 1:
            language = normalize_language(next(iter(detected)))
        elif isinstance(detected, str) and detected.strip() and not detected.startswith("["):
            language = normalize_language(detected)
    domain = validate_component(row.get("domain_id") or "global", "domain")
    # All records for one language/domain/dataset share one table. Document and
    # batch identifiers remain mandatory lineage columns at the schema layer
    # where applicable, but do not fragment the physical dataset.
    return Partition(language, domain, dataset, "domain", domain)


class ParquetStore:
    def __init__(self, root: Path | None = None, backend: StorageBackend | None = None):
        self.root = Path(root or get_settings().parquet_dir)
        self.backend = backend or LocalStorageBackend(self.root)
        self.root.mkdir(parents=True, exist_ok=True)

    def append(self, dataset: str, rows: Iterable[dict], name: str | None = None) -> int:
        values = list(rows)
        if not values:
            return 0
        groups: dict[Partition, list[dict]] = {}
        for row in values:
            partition = resolve_partition(dataset, row)
            normalized = {**row, "language": partition.language}
            groups.setdefault(partition, []).append(normalized)
        written = 0
        for partition, group in groups.items():
            commit_id = self._commit_id(partition, group, name)
            written += self._commit(partition, group, commit_id)
        return written

    def append_unique(self, dataset: str, rows: Iterable[dict], keys: tuple[str, ...]) -> list[dict]:
        values = list(rows)
        groups: dict[Partition, list[dict]] = {}
        for row in values:
            partition = resolve_partition(dataset, row)
            normalized = {**row, "language": partition.language}
            groups.setdefault(partition, []).append(normalized)
        unique: list[dict] = []
        for partition, group in groups.items():
          with self._locked(partition):
            existing = {self._key_token(row, keys) for row in self._iter_partition(partition)}
            pending: set[str] = set()
            fresh = []
            for row in group:
                token = self._key_token(row, keys)
                if token not in existing and token not in pending:
                    fresh.append(row)
                    pending.add(token)
            if fresh:
                self._commit_locked(partition, fresh,
                                    self._commit_id(partition, fresh, "unique-" + hashlib.sha256(
                                        "".join(sorted(pending)).encode()).hexdigest()[:24]))
                unique.extend(fresh)
        return unique

    def rows(self, dataset: str, *, domain_id: str | None = None, language: str | None = None,
             document_id: str | None = None, batch_id: str | None = None,
             limit: int | None = None, offset: int = 0, cursor: str | None = None,
             filters: dict[str, object] | None = None) -> list[dict]:
        return list(self.iter_rows(dataset, domain_id=domain_id, language=language,
                                   document_id=document_id, batch_id=batch_id,
                                   limit=limit, offset=offset, cursor=cursor, filters=filters))

    def iter_rows(self, dataset: str, *, domain_id: str | None = None,
                  language: str | None = None, document_id: str | None = None,
                  batch_id: str | None = None, limit: int | None = None,
                  offset: int = 0, cursor: str | None = None,
                  filters: dict[str, object] | None = None) -> Iterator[dict]:
        criteria = dict(filters or {})
        for key, value in (("domain_id", domain_id), ("language", language),
                           ("document_id", document_id), ("batch_id", batch_id)):
            if value is not None:
                criteria[key] = value
        skipped = yielded = 0
        seen: set[str] = set()
        expected = schema_for(dataset)
        partitions = self._partitions(dataset, domain_id, language, document_id, batch_id)
        # Capture every manifest before scanning any part. A multi-language
        # document therefore observes one immutable reader snapshot even if a
        # writer publishes another generation halfway through the scan.
        snapshots = [(partition, self._manifest_parts(partition)) for partition in partitions]
        for partition, parts in snapshots:
            for row in self._scan_partition(partition, parts, criteria, expected):
                identity = self._row_identity(row)
                if identity in seen:
                    continue
                seen.add(identity)
                if cursor is not None and identity <= cursor:
                    continue
                if skipped < offset:
                    skipped += 1
                    continue
                yield row
                yielded += 1
                if limit is not None and yielded >= limit:
                    return
        for row in self._legacy_rows(dataset, domain_id, criteria):
            identity = self._row_identity(row)
            if identity in seen:
                continue
            if cursor is not None and identity <= cursor:
                continue
            if not all(row.get(key) == value for key, value in criteria.items()):
                continue
            seen.add(identity)
            if skipped < offset:
                skipped += 1
                continue
            yield row
            yielded += 1
            if limit is not None and yielded >= limit:
                return

    def find(self, dataset: str, **criteria: object) -> dict | None:
        return next(self.iter_rows(dataset, filters=criteria), None)

    def filter(self, dataset: str, **criteria: object) -> list[dict]:
        return list(self.iter_rows(dataset, filters=criteria))

    def missing_record_ids(self, dataset: str, record_ids: Iterable[str], *,
                           domain_id: str | None = None) -> list[str]:
        """Verify a committed batch with one snapshot scan, not one scan/ID."""
        wanted = {str(value) for value in record_ids}
        if not wanted:
            return []
        found: set[str] = set()
        for row in self.iter_rows(dataset, domain_id=domain_id):
            record_id = row.get("record_id")
            if record_id in wanted:
                found.add(record_id)
                if len(found) == len(wanted):
                    break
        return sorted(wanted - found)

    def compact(self, dataset: str, domain_id: str, *, language: str | None = None,
                max_parts: int | None = None, target_rows: int = 50_000) -> dict:
        limit = max_parts or int(getattr(get_settings(), "parquet_compaction_parts", 20))
        results = []
        for partition in self._partitions(dataset, domain_id, language):
          with self._locked(partition):
            parts = self._manifest_parts(partition)
            if len(parts) <= limit:
                continue
            rows = list(self._iter_partition(partition))
            commit = f"compact-{uuid.uuid4().hex}"
            new_parts = self._write_parts(partition, rows, commit, target_rows)
            self._publish_manifest(partition, new_parts, commit, len(rows))
            # Old active files are intentionally retained. They are no
            # longer visible but remain available for audit/rollback.
            results.append({"partition": partition.relative_path, "old_parts": len(parts),
                                "rows": len(rows), "compacted": True})
        return {"dataset": dataset, "domain_id": domain_id, "compacted": bool(results),
                "partitions": results}

    def integrity_report(self, dataset: str | None = None, domain_id: str | None = None) -> dict:
        checked = 0
        corrupt = []
        for partition in self._partitions(dataset, domain_id):
            for part in self._manifest_parts(partition):
                checked += 1
                try:
                    pq.read_metadata(part)
                except Exception as exc:
                    corrupt.append({"file": str(part), "error": type(exc).__name__})
        return {"checked_parts": checked, "corrupt_parts": corrupt, "ok": not corrupt}

    def committed_counts(self, dataset: str = "sentences", *, domain_id: str | None = None,
                         language: str | None = None) -> dict[str, int]:
        """Read committed manifest row counts without scanning Parquet rows."""
        result: dict[str, int] = {}
        for partition in self._partitions(dataset, domain_id, language):
            manifest = self._read_manifest(partition)
            count = sum(int(item.get("row_count", 0)) for item in manifest.get("commits", []))
            result[partition.language] = result.get(partition.language, 0) + count
        return result

    def reconcile_redis(self, redis_client, dataset: str = "sentences") -> dict:
        """Rebuild the Redis dedup index from committed manifests only."""
        prefix = f"pdf-ingestion:reconcile:{hashlib.sha1(str(self.root).encode()).hexdigest()[:12]}"
        count = 0
        for row in self.iter_rows(dataset):
            content_hash = row.get("content_hash")
            record_id = row.get("record_id")
            if content_hash and record_id:
                redis_client.hsetnx(f"{prefix}:exact", content_hash, record_id)
                count += 1
        redis_client.set(f"{prefix}:committed", str(count))
        return {"dataset": dataset, "committed_records": count, "redis_key": f"{prefix}:exact"}

    def migrate_legacy(self, *, dry_run: bool = True, migration_id: str | None = None,
                       rollback: str | None = None) -> dict:
        """Migrate old ``domain/dataset`` parts without deleting their source.

        Rollback restores the manifest snapshots saved by an applied migration;
        orphaned new parts are retained for forensic recovery.
        """
        migration_dir = self.root / ".migrations"
        migration_dir.mkdir(exist_ok=True)
        if rollback:
            record = json.loads((migration_dir / f"{validate_component(rollback, 'migration')}.json").read_text())
            for path, manifest in record.get("previous_manifests", {}).items():
                self._write_manifest(Path(path), manifest)
            record["rolled_back_at"] = time.time()
            (migration_dir / f"{rollback}.json").write_text(json.dumps(record, indent=2))
            return {"migration_id": rollback, "rolled_back": True}
        migration_id = validate_component(migration_id or f"migration-{uuid.uuid4().hex[:16]}", "migration")
        source_rows = self._legacy_source_rows()
        before = self._identity_checksum(source_rows)
        report = {"migration_id": migration_id, "dry_run": dry_run, "source_rows": len(source_rows),
                  "source_checksum": before, "target_rows": 0, "verified": False,
                  "source_to_target": {}}
        if dry_run:
            for row in source_rows:
                partition = resolve_partition(row["_dataset"], row)
                key = partition.relative_path
                report["source_to_target"][key] = report["source_to_target"].get(key, 0) + 1
            return report
        previous: dict[str, object] = {}
        grouped: dict[Partition, list[dict]] = {}
        for row in source_rows:
            dataset = row.pop("_dataset")
            partition = resolve_partition(dataset, row)
            grouped.setdefault(partition, []).append(row)
            manifest_path = self._manifest_path(partition)
            previous[str(manifest_path)] = self._read_manifest(partition)
        for partition, rows in grouped.items():
            self.append(partition.dataset, rows, name=f"migration-{migration_id}")
        target_rows = []
        for partition, rows in grouped.items():
            target_rows.extend(self._iter_partition(partition))
            report["source_to_target"][partition.relative_path] = len(rows)
        report["target_rows"] = len(target_rows)
        report["target_checksum"] = self._identity_checksum(target_rows)
        report["verified"] = report["source_checksum"] == report["target_checksum"]
        report["previous_manifests"] = previous
        (migration_dir / f"{migration_id}.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
        if not report["verified"]:
            self.migrate_legacy(rollback=migration_id)
            raise RuntimeError("Legacy migration identity verification failed; manifests restored")
        return report

    def _commit(self, partition: Partition, rows: list[dict], commit_id: str) -> int:
        with self._locked(partition):
            return self._commit_locked(partition, rows, commit_id)

    @contextmanager
    def _locked(self, partition: Partition):
        """One writer per partition across all processes on this host."""
        directory = self._partition_dir(partition)
        directory.mkdir(parents=True, exist_ok=True)
        with open(directory / ".lock", "a") as handle:
            fcntl.flock(handle, fcntl.LOCK_EX)
            try:
                yield
            finally:
                fcntl.flock(handle, fcntl.LOCK_UN)

    def _commit_locked(self, partition: Partition, rows: list[dict], commit_id: str) -> int:
        manifest = self._read_manifest(partition)
        identity_checksum = self._identity_checksum(rows)
        for item in manifest.get("commits", []):
            if item.get("commit_id") == commit_id:
                if item.get("identity_checksum") not in {None, identity_checksum}:
                    raise ValueError(f"Commit payload changed for {commit_id}")
                return 0
        parts = self._write_parts(partition, rows, commit_id, int(getattr(
            get_settings(), "parquet_write_batch_rows", 5000)))
        self._publish_manifest(partition, manifest.get("parts", []) + parts, commit_id, len(rows),
                               commits=manifest.get("commits", []) + [{"commit_id": commit_id,
                               "row_count": len(rows), "identity_checksum": identity_checksum,
                               "created_at": time.time()}])
        return len(rows)

    def _write_parts(self, partition: Partition, rows: list[dict], commit_id: str,
                     target_rows: int) -> list[str]:
        directory = self._partition_dir(partition)
        directory.mkdir(parents=True, exist_ok=True)
        schema = schema_for(partition.dataset, rows)
        paths = []
        for index in range(0, len(rows), max(1, target_rows)):
            chunk = rows[index:index + max(1, target_rows)]
            table = pa.Table.from_pylist(rows_for_schema(
                [{**row, "_write_key": commit_id} for row in chunk], schema), schema=schema)
            metadata = dict(table.schema.metadata or {})
            metadata.update({b"dataset": partition.dataset.encode(),
                             b"schema_version": str(SCHEMA_VERSION).encode(),
                             b"commit_id": commit_id.encode(),
                             b"partition": partition.relative_path.encode()})
            table = table.replace_schema_metadata(metadata)
            validate_schema(table, schema)
            name = f"part-{commit_id}-{index // max(1, target_rows):06d}.parquet"
            target = directory / name
            if not target.exists():
                temporary = directory / f".{uuid.uuid4().hex}.tmp.parquet"
                try:
                    pq.write_table(table, temporary, compression="zstd",
                                   row_group_size=max(1, int(getattr(
                                       get_settings(), "parquet_row_group_size", target_rows))))
                    os.replace(temporary, target)
                finally:
                    temporary.unlink(missing_ok=True)
            paths.append(name)
        return paths

    def _publish_manifest(self, partition: Partition, parts: list[str], commit_id: str,
                          row_count: int, commits: list[dict] | None = None) -> None:
        manifest = {"schema_version": SCHEMA_VERSION, "dataset": partition.dataset,
                    "partition": partition.relative_path, "generation": uuid.uuid4().hex,
                    "parts": parts, "commits": commits or [{"commit_id": commit_id,
                    "row_count": row_count, "created_at": time.time()}],
                    "updated_at": time.time()}
        self._write_manifest(self._manifest_path(partition), manifest)

    def _write_manifest(self, path: Path, manifest: object) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        temporary = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")
        with temporary.open("w", encoding="utf-8") as stream:
            stream.write(json.dumps(manifest, sort_keys=True))
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)

    def _read_manifest(self, partition: Partition) -> dict:
        path = self._manifest_path(partition)
        if not path.exists():
            return {"schema_version": SCHEMA_VERSION, "parts": [], "commits": []}
        manifest = json.loads(path.read_text(encoding="utf-8"))
        if manifest.get("schema_version", 0) > SCHEMA_VERSION:
            raise RuntimeError("Parquet manifest schema is newer than this reader")
        return manifest

    def _manifest_parts(self, partition: Partition) -> list[Path]:
        directory = self._partition_dir(partition)
        manifest = self._read_manifest(partition)
        parts = []
        for name in manifest.get("parts", []):
            validate_component(Path(name).name, "part")
            path = directory / name
            if path.is_file():
                parts.append(path)
            else:
                raise RuntimeError(f"Committed Parquet part is missing: {path}")
        return parts

    def _scan_partition(self, partition: Partition, parts: list[Path], criteria: dict,
                        expected: pa.Schema) -> Iterator[dict]:
        if not parts:
            return iter(())
        expression = None
        for key, value in criteria.items():
            if key in expected.names:
                term = ds.field(key) == value
                expression = term if expression is None else expression & term
        dataset = ds.dataset([str(path) for path in parts], schema=expected, format="parquet")
        scanner = dataset.scanner(filter=expression, batch_size=1000)
        return (row for batch in scanner.to_batches() for row in batch.to_pylist())

    def _iter_partition(self, partition: Partition) -> Iterator[dict]:
        expected = schema_for(partition.dataset)
        for part in self._manifest_parts(partition):
            for batch in pq.ParquetFile(part).iter_batches(batch_size=1000):
                yield from _coerce_rows(batch.to_pylist(), expected)

    def _partition_dir(self, partition: Partition) -> Path:
        return self.root / partition.relative_path

    def _manifest_path(self, partition: Partition) -> Path:
        return self._partition_dir(partition) / "manifest.json"

    def _partitions(self, dataset: str | None, domain_id: str | None = None,
                    language: str | None = None, document_id: str | None = None,
                    batch_id: str | None = None) -> list[Partition]:
        if dataset is None:
            datasets = DATASET_NAMES
        else:
            datasets = {validate_component(dataset, "dataset")}
        languages = [normalize_language(language)] if language else None
        domains = [validate_component(domain_id, "domain")] if domain_id else None
        result = []
        for lang_dir in self.root.iterdir() if self.root.exists() else []:
            if not lang_dir.is_dir() or lang_dir.name.startswith(".") or (languages and lang_dir.name not in languages):
                continue
            for domain_dir in lang_dir.iterdir():
                if not domain_dir.is_dir() or (domains and domain_dir.name not in domains):
                    continue
                for name in datasets:
                    dataset_dir = domain_dir / name
                    if not dataset_dir.is_dir():
                        continue
                    # Current language-first layout: one table per domain.
                    if (dataset_dir / "manifest.json").is_file():
                        result.append(Partition(lang_dir.name, domain_dir.name, name,
                                                "domain", domain_dir.name))
                        continue
                    # Read-only compatibility for the previous scoped layout.
                    for scope_dir in dataset_dir.iterdir():
                        if scope_dir.name not in {"documents", "batches", "records"}:
                            continue
                        wanted = validate_component(document_id, "document_id") if document_id else \
                            validate_component(batch_id, "batch_id") if batch_id else None
                        for id_dir in scope_dir.iterdir():
                            if id_dir.is_dir() and (wanted is None or id_dir.name == wanted):
                                result.append(Partition(lang_dir.name, domain_dir.name, name,
                                                        scope_dir.name, id_dir.name))
        return sorted(result, key=lambda item: item.relative_path)

    def _legacy_rows(self, dataset: str, domain_id: str | None, criteria: dict) -> Iterator[dict]:
        for directory in self._legacy_dirs(dataset, domain_id):
            for part in sorted(directory.glob("part-*.parquet")):
                expected = schema_for(dataset)
                for batch in pq.ParquetFile(part).iter_batches(batch_size=1000):
                    for row in _coerce_rows(batch.to_pylist(), expected):
                        if not row.get("language"):
                            row["language"] = UNDETERMINED_LANGUAGE
                        yield row

    def _legacy_dirs(self, dataset: str, domain_id: str | None = None) -> list[Path]:
        if domain_id:
            paths = [self.root / validate_component(domain_id, "domain") / dataset]
        else:
            paths = [path / dataset for path in self.root.iterdir() if path.is_dir() and not path.name.startswith(".")]
        return [path for path in paths if path.is_dir()]

    def _legacy_source_rows(self) -> list[dict]:
        rows = []
        for domain_dir in self.root.iterdir() if self.root.exists() else []:
            if not domain_dir.is_dir() or domain_dir.name.startswith("."):
                continue
            for dataset_dir in domain_dir.iterdir():
                if not dataset_dir.is_dir() or dataset_dir.name not in DATASET_NAMES:
                    continue
                for part in dataset_dir.glob("part-*.parquet"):
                    expected = schema_for(dataset_dir.name)
                    for batch in pq.ParquetFile(part).iter_batches(batch_size=1000):
                        for row in _coerce_rows(batch.to_pylist(), expected):
                            if not row.get("domain_id"):
                                row["domain_id"] = domain_dir.name
                            if not row.get("language"):
                                row["language"] = UNDETERMINED_LANGUAGE
                            row["_dataset"] = dataset_dir.name
                            rows.append(row)
        return rows

    def _write_legacy_compat(self, dataset: str, rows: list[dict], name: str) -> None:
        directory = self.root / validate_component(rows[0].get("domain_id") or "global", "domain") / dataset
        directory.mkdir(parents=True, exist_ok=True)
        target = directory / f"part-{validate_component(name, 'write key')}.parquet"
        if target.exists():
            return
        schema = schema_for(dataset, rows)
        table = pa.Table.from_pylist(rows_for_schema([{**row, "_write_key": name} for row in rows], schema), schema=schema)
        metadata = dict(table.schema.metadata or {})
        metadata.update({b"dataset": dataset.encode(), b"schema_version": str(SCHEMA_VERSION).encode(),
                         b"compatibility": b"legacy-read-only-alias"})
        temporary = target.with_name(f".{target.name}.{uuid.uuid4().hex}.tmp")
        pq.write_table(table.replace_schema_metadata(metadata), temporary, compression="zstd")
        os.replace(temporary, target)

    @staticmethod
    def _commit_id(partition: Partition, rows: list[dict], name: str | None) -> str:
        if name:
            return validate_component(f"{name}-{hashlib.sha256(partition.relative_path.encode()).hexdigest()[:12]}",
                                      "commit_id")
        identities = json.dumps([_row_identity(row) for row in rows], sort_keys=True)
        digest = hashlib.sha256((partition.relative_path + identities).encode()).hexdigest()[:16]
        return validate_component(f"{stable_row_id(rows[0])}-{digest}", "commit_id")

    @staticmethod
    def _key_token(row: dict, keys: tuple[str, ...]) -> str:
        return hashlib.sha256("\x1f".join(str(row.get(key, "")) for key in keys).encode()).hexdigest()

    @staticmethod
    def _row_identity(row: dict) -> str:
        return str(row.get("record_id") or row.get("page_id") or row.get("table_id") or
                   stable_row_id(row))

    @staticmethod
    def _identity_checksum(rows: list[dict]) -> str:
        identities = sorted(_row_identity(row) for row in rows)
        return hashlib.sha256("\n".join(identities).encode()).hexdigest()


def stable_row_id(row: dict) -> str:
    identity = {key: value for key, value in row.items() if key not in {"_write_key", "_dataset"}}
    return hashlib.sha256(json.dumps(identity, sort_keys=True, default=str).encode()).hexdigest()[:32]


def _row_identity(row: dict) -> str:
    return str(row.get("record_id") or row.get("page_id") or row.get("table_id") or stable_row_id(row))


def _coerce_rows(rows: list[dict], expected: pa.Schema) -> Iterator[dict]:
    for row in rows:
        converted = {}
        for field in expected:
            value = row.get(field.name)
            if value is None:
                converted[field.name] = None
            elif pa.types.is_string(field.type):
                converted[field.name] = value if isinstance(value, str) else json.dumps(value, ensure_ascii=False, default=str)
            elif pa.types.is_integer(field.type):
                try:
                    converted[field.name] = int(value)
                except (TypeError, ValueError):
                    converted[field.name] = None
            elif pa.types.is_floating(field.type):
                try:
                    converted[field.name] = float(value)
                except (TypeError, ValueError):
                    converted[field.name] = None
            elif pa.types.is_boolean(field.type):
                converted[field.name] = value if isinstance(value, bool) else str(value).lower() == "true"
            else:
                converted[field.name] = value
        for key, value in row.items():
            if key not in converted:
                converted[key] = value
        yield converted


store = ParquetStore()