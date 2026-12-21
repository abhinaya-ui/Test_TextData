"""Small reproducible benchmark for explicit-schema and indexed Parquet writes."""
from __future__ import annotations
import argparse
import tempfile
import time
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.core.parquet_store import ParquetStore

def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--rows", type=int, default=10_000)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="parquet-benchmark-") as root:
        store = ParquetStore(Path(root))
        rows = [{"record_id": f"r{i}", "document_id": f"d{i // 100}",
                 "domain_id": "benchmark", "sentence": f"Sentence {i}",
                 "normalized_sentence": f"sentence {i}", "content_hash": f"{i:064x}"}
                for i in range(args.rows)]
        started = time.perf_counter(); store.append("sentences", rows, name="benchmark"); write_seconds = time.perf_counter() - started
        started = time.perf_counter(); existing = {row.get("content_hash") for row in store.rows("sentences", domain_id="benchmark")}; legacy_seconds = time.perf_counter() - started
        started = time.perf_counter(); unique = store.append_unique("sentences", rows, ("content_hash",)); indexed_seconds = time.perf_counter() - started
        print({"rows": args.rows, "write_seconds": round(write_seconds, 4),
               "legacy_full_scan_seconds": round(legacy_seconds, 4),
               "repeat_unique_rows": len(unique), "indexed_repeat_seconds": round(indexed_seconds, 4),
               "parts": len(list((Path(root) / "benchmark" / "sentences").glob("part-*.parquet")))})

if __name__ == "__main__":
    main()
