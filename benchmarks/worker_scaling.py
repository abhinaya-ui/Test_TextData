"""Reproducible, side-effect-free worker sizing benchmark.

This records the bounded autoscaling decisions used for a fixed backlog. It is
intended to be paired with an immutable fixture load test; it never mutates
production data or creates workers itself.
"""
from __future__ import annotations

import argparse
import json

from app.workers.autoscaler import scale_decision


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--queue", default="ingestion")
    parser.add_argument("--backlog", default="1,4,8,32")
    parser.add_argument("--vcpus", type=int, default=None)
    parser.add_argument("--ram-mb", type=int, default=None)
    parser.add_argument("--oldest-age", type=float, default=0.0)
    args = parser.parse_args()
    rows = []
    for value in args.backlog.split(","):
        backlog = max(0, int(value.strip()))
        decision = scale_decision(args.queue, backlog=backlog,
                                  oldest_task_age_seconds=args.oldest_age,
                                  vcpus=args.vcpus, available_ram_mb=args.ram_mb)
        rows.append(decision.__dict__)
    print(json.dumps(rows, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
