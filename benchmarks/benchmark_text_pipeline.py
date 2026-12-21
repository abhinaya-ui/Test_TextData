"""Small reproducible benchmark for the CPU-bound text stage.

This intentionally does not require Redis, PyMuPDF or Arrow. Run from the
repository root, for example::

    python benchmarks/benchmark_text_pipeline.py --lines 10000 --repeats 3

It reports wall time, throughput and maximum resident-set growth. PDF/OCR,
Redis and Parquet benchmarks must be run in an environment containing those
services and dependencies; this script does not invent those measurements.
"""

from __future__ import annotations

import argparse
import json
import resource
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from app.ingestion.text_pipeline import process_text


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--lines", type=int, default=10_000)
    parser.add_argument("--repeats", type=int, default=3)
    args = parser.parse_args()
    text = "\n".join(
        f"यह परीक्षण वाक्य {index} है. This is benchmark line {index}."
        for index in range(args.lines)
    )
    timings = []
    sentence_count = 0
    rss_before = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    for _ in range(max(1, args.repeats)):
        started = time.perf_counter()
        records = process_text(text, "benchmark-document", "hi")
        timings.append(time.perf_counter() - started)
        sentence_count = len(records)
    rss_after = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    print(json.dumps({
        "lines": args.lines,
        "repeats": max(1, args.repeats),
        "sentences": sentence_count,
        "best_seconds": round(min(timings), 6),
        "best_lines_per_second": round(args.lines / min(timings), 2),
        "max_rss_delta_kb": max(0, rss_after - rss_before),
    }, ensure_ascii=False))


if __name__ == "__main__":
    main()
