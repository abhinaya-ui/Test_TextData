# Benchmarking and production readiness

## CPU text benchmark

The bounded-memory benchmark generates multilingual, code-switched input in
chunks:

```bash
python benchmarks/benchmark_streaming_text.py --lines 100000 --chunk-lines 1000
```

It reports elapsed time, lines/sec, sentences/sec, chunk count, and maximum
resident memory. `--lines 10000000` is valid, but it measures only the text
stage and does not prove end-to-end capacity.

## Full pipeline benchmark

Run with the project environment, Redis, Celery workers, and PyMuPDF/Arrow
installed:

1. Prepare small, medium, large, scanned, native-text, table-heavy, and mixed
   PDF/HTML/XML/DOCX/TXT fixtures covering all five target languages and all
   eight domains.
2. Submit controlled batches with fixed document IDs and record upload latency.
3. Poll `/api/v1/metrics` and retain the JSON snapshot with the benchmark run.
4. Compare extraction, OCR, table, normalization, segmentation, deduplication,
   persistence, queue, CPU, memory, and failure metrics.
5. Repeat with 1k, 100k, 1m, and streamed 10m-line workloads.

The benchmark must record actual documents, pages, lines, sentences, exact
duplicates, near-duplicate candidates, failures, retries, and peak memory.
Never extrapolate 10m-line capacity from an application-startup check.

## Production-readiness checklist

- [ ] Redis HA, persistence, memory policy, and connection limits configured.
- [ ] Celery broker/result backend durability and dead-letter handling tested.
- [ ] Worker concurrency capped against OCR and Arrow memory usage.
- [ ] Upload backpressure and maximum document/batch sizes configured.
- [ ] Parquet small-file compaction/retention strategy defined.
- [ ] Metrics exported to the monitoring system with alert thresholds.
- [ ] Queue depth, retry rate, stale jobs, permanent failures, and processing
      latency have alerts.
- [ ] Representative multilingual/layout fixtures have golden outputs.
- [ ] Duplicate and retry idempotency tested under concurrent workers.
- [ ] Backup/restore and replay procedures validated.
- [ ] PII/access-control and log-redaction review completed.
- [ ] Full benchmark completed with production-like Redis, OCR, storage, and
      worker configuration before claiming 10m-line readiness.
