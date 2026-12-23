# AWS deployment profile

This profile keeps Celery and Redis, but separates queues into independently
scalable worker services. Redis is a broker/state dependency, not the source
of truth: committed Parquet manifests in S3 are authoritative.

## Required settings

Set `SOURCE_STORAGE_BACKEND=s3`, `SOURCE_S3_BUCKET`, `SOURCE_S3_PREFIX`, and
the Parquet dataset bucket/storage URI. Every API and worker instance must use
the same bucket and Redis endpoint; `UPLOAD_DIR` is only a local staging area.
Use an ElastiCache Redis replication group with TLS, AUTH/ACLs, private
subnets, security-group ingress limited to application security groups, and
automatic backups appropriate to the recovery point objective.

## Services

Run the API with:

```bash
uvicorn app.main:app --host 0.0.0.0 --port 8000 --workers 2
```

Run one service per queue (each service has its own ECS/EC2 Auto Scaling
policy):

```bash
celery -A app.workers.celery_app:celery_app worker -Q ingestion -n ingestion@%h --loglevel=INFO
celery -A app.workers.celery_app:celery_app worker -Q crawl -n crawl@%h --loglevel=INFO
celery -A app.workers.celery_app:celery_app worker -Q extraction -n extraction@%h --loglevel=INFO
celery -A app.workers.celery_app:celery_app worker -Q ocr -n ocr@%h --loglevel=INFO
celery -A app.workers.celery_app:celery_app worker -Q nlp -n nlp@%h --loglevel=INFO
celery -A app.workers.celery_app:celery_app worker -Q persistence -n persistence@%h --loglevel=INFO
celery -A app.workers.celery_app:celery_app worker -Q compaction,export -n maintenance@%h --loglevel=INFO
celery -A app.workers.celery_app:celery_app worker -Q recovery -n recovery@%h --loglevel=INFO
celery -A app.workers.celery_app:celery_app beat --loglevel=INFO
```

Use the configured soft/hard time limits, `worker_max_tasks_per_child`, and
`worker_max_memory_per_child_mb`. Scale each queue using backlog, oldest task
age, CPU, memory and stage throughput; never use backlog as an unbounded
worker count. Drain a service before termination (`celery control shutdown`)
and allow late-acknowledged tasks to be redelivered after the visibility
timeout.

## IAM and observability

Attach [iam-policy.json](./iam-policy.json) to separate API/worker roles,
granting only required prefixes. Send structured application and Celery logs
to CloudWatch, and export queue depth/age, task duration, retries, failures,
CPU, memory, OCR/NLP throughput and Parquet commit latency to CloudWatch or
Prometheus. Alert on dead-letter jobs, stale heartbeats, Redis failover and
manifest reconciliation failures.

## Benchmark

Run `python benchmarks/worker_scaling.py --queue ingestion --backlog 1,4,8`
on each instance class and record the resulting bounded worker decisions with
the measured stage throughput. Compare one, two and four workers using the
same immutable input manifest; acceptance requires higher throughput without
duplicate/missing manifest records.
