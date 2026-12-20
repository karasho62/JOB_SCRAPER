"""Report local Prefect queue and execution seconds without exposing run data."""

from __future__ import annotations

import argparse
import json
from datetime import UTC, datetime
from itertools import pairwise
from statistics import median
from urllib.request import ProxyHandler, Request, build_opener

DEPLOYMENTS = (
    "crawl-dispatch",
    "scheduled-automation-dispatch",
    "nas-control",
    "job-enrichment",
    "canonical-employer-enrichment",
    "poll-batch-enrichment-runs",
)
PAGE_SIZE = 101
MAX_RUNS = 10_000


def instant(value):
    stamp = datetime.fromisoformat(value)
    if stamp.utcoffset() is None:
        raise ValueError("Use an ISO timestamp with an explicit offset")
    return stamp.astimezone(UTC)


def summary(samples):
    if not samples:
        return {"count": 0, "median": None, "p95": None}
    return {
        "count": len(samples),
        "median": round(median(samples), 3),
        "p95": round(sorted(samples)[(len(samples) * 95 - 1) // 100], 3),
    }


def _page(opener, deployment, start, end, limit, offset):
    # Prefect uses a POST request to filter runs. No state-changing endpoints.
    query = {
        "deployments": {"name": {"any_": [deployment]}},
        "flow_runs": {
            "start_time": {"after_": start.isoformat(), "before_": end.isoformat()}
        },
        "limit": limit,
        "sort": "START_TIME_DESC",
    }
    if offset:
        query["offset"] = offset
    request = Request(
        "http://127.0.0.1:4200/api/flow_runs/filter",
        data=json.dumps(query).encode(),
        headers={"Content-Type": "application/json"},
    )
    with opener.open(request, timeout=10) as response:
        return json.load(response)


def _window(opener, deployment, start, end, max_runs):
    """Keep only timestamps and outcomes after each bounded response."""
    samples = []
    seen = set()
    offset = 0
    while True:
        limit = min(PAGE_SIZE, max_runs - len(samples) + 1)
        rows = _page(opener, deployment, start, end, limit, offset)
        if not isinstance(rows, list) or len(rows) > limit:
            raise ValueError("Unexpected Prefect page")
        for row in rows:
            if not row.get("start_time"):
                continue
            stamp = instant(row["start_time"])
            if not start <= stamp < end:
                continue
            if row.get("id"):
                if row["id"] in seen:
                    raise ValueError("Overlapping Prefect pages. Retry with a closed time window.")
                seen.add(row["id"])
            if len(samples) == max_runs:
                return samples, True
            samples.append({
                "start_time": stamp,
                "expected_start_time": row.get("expected_start_time"),
                "end_time": row.get("end_time"),
                "total_run_time": row.get("total_run_time"),
                "state_type": row.get("state_type"),
            })
        if len(rows) < limit:
            return samples, False
        offset += len(rows)
        if offset > max_runs + PAGE_SIZE:
            raise ValueError("Too many out-of-window rows. Use a narrower time window.")


def measure(opener, deployment, start, end, *, max_runs=100):
    if not 1 <= max_runs <= MAX_RUNS:
        raise ValueError(f"Expected 1 to {MAX_RUNS} runs")
    samples, truncated = _window(opener, deployment, start, end, max_runs)
    stamps = sorted(row["start_time"] for row in samples)
    gap = max(((b - a).total_seconds() for a, b in pairwise(stamps)), default=None)
    lags = [
        (row["start_time"] - instant(row["expected_start_time"])).total_seconds()
        for row in samples
        if row.get("expected_start_time")
    ]
    durations = [
        row["total_run_time"]
        for row in samples
        if row.get("end_time") and row.get("total_run_time") is not None
    ]
    return {
        "deployment": deployment,
        "started": len(samples),
        "at_limit": truncated,
        "max_start_gap_s": round(gap, 3) if gap is not None else None,
        "completed": sum(row.get("state_type") == "COMPLETED" for row in samples),
        "failed": sum(row.get("state_type") == "FAILED" for row in samples),
        "crashed": sum(row.get("state_type") == "CRASHED" for row in samples),
        "cancelled": sum(row.get("state_type") == "CANCELLED" for row in samples),
        "start_lag_s": summary(lags),
        "execution_s": summary(durations),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("start", type=instant)
    parser.add_argument("end", type=instant)
    parser.add_argument(
        "--max-runs", type=int, default=100,
        help=f"Latest starts per deployment (1–{MAX_RUNS}, default 100)",
    )
    args = parser.parse_args()
    if args.start >= args.end:
        parser.error("Expected start before end")
    if not 1 <= args.max_runs <= MAX_RUNS:
        parser.error(f"Expected 1 to {MAX_RUNS} runs")
    opener = build_opener(ProxyHandler({}))
    for deployment in DEPLOYMENTS:
        print(json.dumps(measure(opener, deployment, args.start, args.end, max_runs=args.max_runs)))


if __name__ == "__main__":
    main()
