"""Report local Prefect queue and execution seconds without exposing run data."""

from __future__ import annotations

import argparse
import json
from datetime import UTC, datetime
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


def measure(opener, deployment, start, end):
    # Prefect uses a POST request to filter runs. No state-changing endpoints.
    query = {
        "deployments": {"name": {"any_": [deployment]}},
        "flow_runs": {
            "start_time": {"after_": start.isoformat(), "before_": end.isoformat()}
        },
        "limit": 101,
        "sort": "START_TIME_DESC",
    }
    request = Request(
        "http://127.0.0.1:4200/api/flow_runs/filter",
        data=json.dumps(query).encode(),
        headers={"Content-Type": "application/json"},
    )
    with opener.open(request, timeout=10) as response:
        rows = json.load(response)
    selected = [
        row
        for row in rows
        if row.get("start_time") and start <= instant(row["start_time"]) < end
    ]
    samples = selected[:100]
    lags = [
        (
            instant(row["start_time"]) - instant(row["expected_start_time"])
        ).total_seconds()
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
        "at_limit": len(rows) >= 101,
        "completed": sum(row.get("state_type") == "COMPLETED" for row in samples),
        "failed": sum(row.get("state_type") == "FAILED" for row in samples),
        "start_lag_s": summary(lags),
        "execution_s": summary(durations),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("start", type=instant)
    parser.add_argument("end", type=instant)
    args = parser.parse_args()
    if args.start >= args.end:
        parser.error("Expected start before end")
    opener = build_opener(ProxyHandler({}))
    for deployment in DEPLOYMENTS:
        print(json.dumps(measure(opener, deployment, args.start, args.end)))


if __name__ == "__main__":
    main()
