"""Bounded-memory multilingual text benchmark.

This benchmark measures only the CPU text stage. It deliberately generates
input in chunks, so ``--lines 10000000`` does not construct a 10-million-line
string in memory. PDF/OCR/Redis/Parquet measurements require the production
dependencies and services and are reported by the runtime metrics endpoint.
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


SAMPLES = (
    ("hi", "यह एक हिंदी वाक्य है. This is code switched."),
    ("te", "ఇది తెలుగు వాక్యం. This is mixed text."),
    ("ta", "இது தமிழ் வாக்கியம். This is mixed text."),
    ("bn", "এটি বাংলা বাক্য। This is mixed text."),
    ("mr", "हे मराठी वाक्य आहे. This is mixed text."),
)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--lines", type=int, default=100_000)
    parser.add_argument("--chunk-lines", type=int, default=1_000)
    args = parser.parse_args()
    started = time.perf_counter()
    sentences = 0
    chunks = 0
    for offset in range(0, args.lines, max(1, args.chunk_lines)):
        rows = []
        for index in range(offset, min(args.lines, offset + args.chunk_lines)):
            language, sample = SAMPLES[index % len(SAMPLES)]
            rows.append(f"{sample} {index}.")
        sentences += len(process_text("\n".join(rows), f"benchmark-{chunks}", language))
        chunks += 1
    elapsed = time.perf_counter() - started
    print(json.dumps({
        "stage": "text_processing_only", "lines": args.lines,
        "chunks": chunks, "sentences": sentences,
        "elapsed_seconds": round(elapsed, 6),
        "lines_per_second": round(args.lines / elapsed, 2) if elapsed else 0,
        "sentences_per_second": round(sentences / elapsed, 2) if elapsed else 0,
        "max_rss_kb": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
    }, ensure_ascii=False))


if __name__ == "__main__":
    main()
