"""Generated-data Parquet throughput and memory benchmark.

Example: ``python benchmarks/reliability_storage_benchmark.py --rows 50000``.
The benchmark always writes below a temporary directory unless ``--root`` is
explicitly supplied; it never touches configured production storage.
"""
from __future__ import annotations

import argparse
import json
import tempfile
import time
from pathlib import Path

import psutil

from app.core.parquet_store import ParquetStore


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--rows", type=int, default=20_000)
    parser.add_argument("--workers", type=int, default=1)
    parser.add_argument("--root", type=Path, default=None)
    args = parser.parse_args()
    root = args.root or Path(tempfile.mkdtemp(prefix="pdf-ingestion-reliability-"))
    store = ParquetStore(root)
    rows = [{"domain_id": "benchmark", "document_id": "generated",
             "batch_id": "benchmark-batch", "language": "en",
             "record_id": f"generated-{index}", "sentence": f"Generated sentence {index}."}
            for index in range(max(0, args.rows))]
    process = psutil.Process()
    rss_before = process.memory_info().rss
    started = time.perf_counter()
    written = store.append("sentences", rows, name=f"benchmark-{args.rows}")
    write_seconds = time.perf_counter() - started
    read_started = time.perf_counter()
    read_count = len(store.rows("sentences", batch_id="benchmark-batch"))
    read_seconds = time.perf_counter() - read_started
    rss_after = process.memory_info().rss
    print(json.dumps({"root": str(root), "rows_requested": args.rows, "rows_written": written,
                      "rows_read": read_count, "write_seconds": round(write_seconds, 6),
                      "read_seconds": round(read_seconds, 6),
                      "write_rows_per_second": round(written / max(write_seconds, 1e-9), 2),
                      "read_rows_per_second": round(read_count / max(read_seconds, 1e-9), 2),
                      "rss_delta_bytes": rss_after - rss_before}, indent=2))


if __name__ == "__main__":
    main()
