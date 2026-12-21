"""Append-only Parquet datasets used as the application data store.

Mutable workflow state belongs in Redis. Parquet is used for durable,
append-only document, page, sentence, duplicate, error and export datasets.
Each logical dataset is a directory of immutable part files so ingestion does
not repeatedly rewrite a complete corpus.
"""

from __future__ import annotations

import json
import os
import uuid
import hashlib
import time
import fcntl
from pathlib import Path
from typing import Iterable, Iterator

import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq

from app.core.config import get_settings
from app.core.parquet_schema import SCHEMA_VERSION, rows_for_schema, schema_for, validate_schema


class ParquetStore:
    def __init__(self, root: Path | None = None):
        self.root = Path(root or get_settings().parquet_dir)
        self.root.mkdir(parents=True, exist_ok=True)

    def append(self, dataset: str, rows: Iterable[dict], name: str | None = None) -> int:
        values = list(rows)
        if not values:
            return 0
        domain_id = _domain_for(values)
        directory = self._directory(dataset, domain_id)
        directory.mkdir(parents=True, exist_ok=True)
        with self._directory_lock(directory):
            target = directory / f"part-{name}.parquet" if name else None
            if name and target is not None and not target.exists():
                existing = list(self.iter_rows(dataset, domain_id=domain_id))
                if any(row.get("_write_key") == name for row in existing):
                    remaining = [row for row in existing if row.get("_write_key") != name]
                    for part in directory.glob("part-*.parquet"):
                        part.unlink(missing_ok=True)
                    if remaining:
                        self._append_unlocked(dataset, directory, remaining, name="rebuild")
            self._append_unlocked(dataset, directory, values, name)
        self._maybe_compact_unlocked(dataset, directory)
        return len(values)

    def append_unique(self, dataset: str, rows: Iterable[dict], keys: tuple[str, ...]) -> list[dict]:
        values = list(rows)
        if not values:
            return []
        domain_id = _domain_for(values)
        directory = self._directory(dataset, domain_id)
        directory.mkdir(parents=True, exist_ok=True)
        with self._directory_lock(directory):
            index = self._key_index(directory, dataset, keys)
            unique = []
            new_tokens = []
            for row in values:
                token = self._key_token(row, keys)
                marker = index / token
                if marker.exists():
                    continue
                unique.append(row)
                new_tokens.append(token)
            if unique:
                self._append_unlocked(dataset, directory, unique)
                for token in new_tokens:
                    (index / token).touch(exist_ok=True)
        return unique

    def _append_unlocked(self, dataset: str, directory: Path, values: list[dict], name: str | None = None) -> None:
        temporary = directory / f".{uuid.uuid4().hex}.tmp.parquet"
        # A fixed name makes a retried job overwrite its own file.
        target = directory / f"part-{name or uuid.uuid4().hex}.parquet"
        schema = schema_for(dataset, values)
        values = [{**row, "_write_key": name} for row in values]
        table = pa.Table.from_pylist(rows_for_schema(values, schema), schema=schema)
        metadata = dict(table.schema.metadata or {})
        metadata[b"dataset"] = dataset.encode()
        metadata[b"schema_version"] = str(SCHEMA_VERSION).encode()
        table = table.replace_schema_metadata(metadata)
        validate_schema(table, schema)
        try:
            pq.write_table(table, temporary, compression="zstd")
            os.replace(temporary, target)
        finally:
            temporary.unlink(missing_ok=True)

    def rows(self, dataset: str, *, domain_id: str | None = None,
             limit: int | None = None, offset: int = 0) -> list[dict]:
        return list(self.iter_rows(dataset, domain_id=domain_id, limit=limit, offset=offset))

    def iter_rows(self, dataset: str, *, domain_id: str | None = None,
                  limit: int | None = None, offset: int = 0) -> Iterator[dict]:
        """Stream rows from Parquet without accumulating the whole dataset."""
        skipped = 0
        yielded = 0
        expected = schema_for(dataset)
        for directory in self._directories(dataset, domain_id):
            for part in sorted(directory.glob("*.parquet")):
                if part.name.startswith("."):
                    continue
                for batch in pq.ParquetFile(part).iter_batches(batch_size=1000):
                    for row in _coerce_legacy_rows(batch.to_pylist(), expected):
                        if skipped < offset:
                            skipped += 1
                            continue
                        yield row
                        yielded += 1
                        if limit is not None and yielded >= limit:
                            return

    def find(self, dataset: str, **criteria: object) -> dict | None:
        for row in self.iter_rows(dataset, domain_id=str(criteria["domain_id"]) if "domain_id" in criteria else None):
            if all(row.get(key) == value for key, value in criteria.items()):
                return row
        return None

    def filter(self, dataset: str, **criteria: object) -> list[dict]:
        domain_id = str(criteria["domain_id"]) if "domain_id" in criteria else None
        return [row for row in self.iter_rows(dataset, domain_id=domain_id)
                if all(row.get(key) == value for key, value in criteria.items())]

    def _directory(self, dataset: str, domain_id: str) -> Path:
        return self.root / domain_id / dataset

    def _directories(self, dataset: str, domain_id: str | None) -> list[Path]:
        if domain_id:
            directory = self._directory(dataset, domain_id)
            return [directory] if directory.exists() else []
        return [path for path in self.root.glob(f"*/{dataset}") if path.is_dir()]

    def compact(self, dataset: str, domain_id: str, *, max_parts: int | None = None,
                target_rows: int = 50_000) -> dict:
        """Atomically compact small parts while preserving the fixed schema."""
        directory = self._directory(dataset, domain_id)
        if not directory.exists():
            return {"dataset": dataset, "domain_id": domain_id, "compacted": False, "parts": 0}
        with self._directory_lock(directory):
            parts = sorted(directory.glob("part-*.parquet"))
            limit = max_parts or int(getattr(get_settings(), "parquet_compaction_parts", 20))
            if len(parts) <= limit:
                return {"dataset": dataset, "domain_id": domain_id, "compacted": False, "parts": len(parts)}
            schema = schema_for(dataset)
            row_count = 0; chunk = []; output_parts = 0
            for part in parts:
                for batch in pq.ParquetFile(part).iter_batches(batch_size=min(5000, target_rows)):
                    chunk.extend(_coerce_legacy_rows(batch.to_pylist(), schema))
                    while len(chunk) >= max(1, target_rows):
                        write_rows = rows_for_schema(chunk[:target_rows], schema)
                        chunk = chunk[target_rows:]
                        table = pa.Table.from_pylist(write_rows, schema=schema)
                        row_count += len(write_rows); output_parts += 1
                        self._write_compaction_part(directory, dataset, table, output_parts)
            if chunk:
                table = pa.Table.from_pylist(rows_for_schema(chunk, schema), schema=schema)
                row_count += len(chunk); output_parts += 1
                self._write_compaction_part(directory, dataset, table, output_parts)
            for part in parts:
                part.unlink(missing_ok=True)
            return {"dataset": dataset, "domain_id": domain_id, "compacted": True,
                    "old_parts": len(parts), "rows": row_count}

    def _write_compaction_part(self, directory: Path, dataset: str, table: pa.Table, index: int) -> None:
        metadata = dict(table.schema.metadata or {})
        metadata.update({b"dataset": dataset.encode(), b"schema_version": str(SCHEMA_VERSION).encode()})
        table = table.replace_schema_metadata(metadata)
        temp = directory / f".{uuid.uuid4().hex}.compact.tmp.parquet"
        # Keep compacted parts in the normal part namespace so readers and
        # older tooling discover them exactly like ordinary append parts.
        target = directory / f"part-compact-{uuid.uuid4().hex}-{index}.parquet"
        try:
            pq.write_table(table, temp, compression="zstd")
            os.replace(temp, target)
        finally:
            temp.unlink(missing_ok=True)

    def integrity_report(self, dataset: str | None = None, domain_id: str | None = None) -> dict:
        """Validate readable parts and report safe-to-remove temporary files."""
        checked = 0; corrupt = []; temporary = []
        datasets = [dataset] if dataset else sorted({path.name for path in self.root.glob("*/*") if path.is_dir()})
        for name in datasets:
            for directory in self._directories(name, domain_id):
                temporary.extend(str(path) for path in directory.glob(".*.tmp.parquet"))
                for part in directory.glob("part-*.parquet"):
                    checked += 1
                    try: pq.read_metadata(part)
                    except Exception as exc: corrupt.append({"file": str(part), "error": type(exc).__name__})
        return {"checked_parts": checked, "corrupt_parts": corrupt, "temporary_files": temporary,
                "ok": not corrupt}

    def cleanup_temporary_files(self, dataset: str | None = None, domain_id: str | None = None,
                                *, older_than_seconds: int = 3600) -> int:
        removed = 0; cutoff = time.time() - older_than_seconds
        report = self.integrity_report(dataset, domain_id)
        for filename in report["temporary_files"]:
            path = Path(filename)
            if path.exists() and path.stat().st_mtime < cutoff:
                path.unlink(missing_ok=True); removed += 1
        return removed

    def _directory_lock(self, directory: Path):
        directory.mkdir(parents=True, exist_ok=True)
        handle = (directory / ".write.lock").open("a+")
        class Lock:
            def __enter__(self_nonlocal):
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
                return self_nonlocal
            def __exit__(self_nonlocal, *_):
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
                handle.close()
        return Lock()

    def _key_index(self, directory: Path, dataset: str, keys: tuple[str, ...]) -> Path:
        index = directory / ".keys"
        index.mkdir(exist_ok=True)
        ready = index / ".ready"
        if not ready.exists():
            for row in self.iter_rows(dataset, domain_id=directory.parent.name):
                (index / self._key_token(row, keys)).touch(exist_ok=True)
            ready.touch()
        return index

    @staticmethod
    def _key_token(row: dict, keys: tuple[str, ...]) -> str:
        value = "\x1f".join(str(row.get(key, "")) for key in keys)
        return hashlib.sha256(value.encode("utf-8", "surrogatepass")).hexdigest()

    def _maybe_compact_unlocked(self, dataset: str, directory: Path) -> None:
        threshold = int(getattr(get_settings(), "parquet_compaction_parts", 20))
        if threshold > 0 and len(list(directory.glob("part-*.parquet"))) > threshold:
            self.compact(dataset, directory.parent.name, max_parts=threshold,
                         target_rows=int(getattr(get_settings(), "parquet_compaction_target_rows", 50000)))


def _open(directory: Path):
    """Open a dataset with one schema merged from all parts (fixes old null columns)."""
    files = sorted(directory.glob("part-*.parquet"))
    if not files:
        return None
    schema = pa.unify_schemas([pq.read_schema(path) for path in files], promote_options="permissive")
    return ds.dataset([str(path) for path in files], schema=schema, format="parquet")

def _coerce_legacy_rows(rows: list[dict], expected: pa.Schema) -> list[dict]:
    """Read older inferred parts without allowing a type mismatch to abort a scan."""
    if not expected.names:
        return rows
    result = []
    for row in rows:
        converted = {}
        for field in expected:
            value = row.get(field.name)
            if value is None:
                converted[field.name] = None
            elif pa.types.is_string(field.type):
                converted[field.name] = value if isinstance(value, str) else json.dumps(value, ensure_ascii=False, default=str)
            elif pa.types.is_integer(field.type):
                try: converted[field.name] = int(value)
                except (TypeError, ValueError): converted[field.name] = None
            elif pa.types.is_floating(field.type):
                try: converted[field.name] = float(value)
                except (TypeError, ValueError): converted[field.name] = None
            elif pa.types.is_boolean(field.type):
                converted[field.name] = bool(value) if not isinstance(value, str) else value.lower() == "true"
            else:
                converted[field.name] = value
        # Older sentence parts contained several aliases for the same text.
        # Keep those files readable, but do not expose the retired aliases as
        # columns when the current sentence schema is used.
        legacy_sentence_aliases = (
            {"original_sentence", "raw_text", "normalized_text"}
            if "normalized_sentence" in expected.names and "sentence" in expected.names
            else set()
        )
        for key, value in row.items():
            if key not in converted and key not in legacy_sentence_aliases:
                converted[key] = value
        result.append(converted)
    return result


def _json_safe(row: dict) -> dict:
    return {key: value if value is None or isinstance(value, (str, int, float, bool))
            else json.dumps(value, ensure_ascii=False, default=str)
            for key, value in row.items()}


def _domain_for(rows: list[dict]) -> str:
    domains = {str(row.get("domain_id") or "global") for row in rows}
    return domains.pop() if len(domains) == 1 else "global"


store = ParquetStore()
