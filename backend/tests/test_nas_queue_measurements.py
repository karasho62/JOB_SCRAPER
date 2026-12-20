"""Bounds, half-open windows and disclosure checks for the NAS timing report."""

import io
import json
import os
from pathlib import Path
import runpy
import subprocess
import sys
from unittest.mock import Mock

import pytest

ROOT = Path(__file__).resolve().parents[2]
report = runpy.run_path(str(ROOT / "deploy/nas/measure_queue.py"))
instant = report["instant"]


def test_queue_measurement_keeps_operator_inputs_out_of_the_report():
    with pytest.raises(ValueError):
        instant("2026-12-20T03:00:00")
    start = instant("2026-12-20T11:00:00+08:00")
    end = instant("2026-12-20T04:00:00Z")
    row = {
        "start_time": start.isoformat(),
        "end_time": "2026-12-20T03:01:00Z",
        "expected_start_time": "2026-12-20T02:59:57.500Z",
        "parameters": {"private": "fixture-only"},
        "total_run_time": 4.2,
        "state_type": "COMPLETED",
    }
    rows = [
        row,
        {**row, "start_time": end.isoformat()},
        {**row, "expected_start_time": None, "state_type": "FAILED"},
        {**row, "end_time": None, "state_type": "RUNNING"},
    ]
    client = Mock()
    client.open.return_value = io.BytesIO(json.dumps(rows).encode())
    result = report["measure"](client, "crawl-dispatch", start, end)
    request = client.open.call_args.args[0]
    assert request.full_url == "http://127.0.0.1:4200/api/flow_runs/filter"
    payload = json.loads(request.data)
    assert payload["limit"] == 101 and payload["deployments"] == {
        "name": {"any_": ["crawl-dispatch"]}
    }
    assert payload["flow_runs"]["start_time"] == {
        "after_": start.isoformat(),
        "before_": end.isoformat(),
    }
    assert "fixture-only" not in json.dumps(result)
    assert result["started"] == 3 and result["completed"] == 1 and result["failed"] == 1
    assert result["start_lag_s"] == {"median": 2.5, "count": 2, "p95": 2.5}
    assert result["execution_s"] == {"median": 4.2, "count": 2, "p95": 4.2}
    client.open.return_value = io.BytesIO(json.dumps([row] * 101).encode())
    full = report["measure"](client, "nas-control", start, end)
    assert full["at_limit"] and full["started"] == 100
    assert report["summary"]([]) == {"median": None, "count": 0, "p95": None}
    assert report["summary"](list(range(1, 101)))["p95"] == 95


def test_dependency_cache_precedes_source_copy_and_preserves_read_only_runtime():
    for pool in ("worker", "crawler"):
        image = (ROOT / f"backend/Dockerfile.{pool}").read_text()
        assert (
            image.index("RUN uv sync")
            < image.index("RUN python -m compileall")
            < image.index("COPY . .")
        )
        assert "PYTHONDONTWRITEBYTECODE=1" in image


def test_control_and_crawl_entrypoints_defer_category_discovery_and_generation():
    # Run in a new interpreter. Other tests import the whole API at collection.
    probe = """
import sys
from app.workflows.nas_control import nas_control_flow
from app.workflows.crawl_flows import crawl_dispatch_flow
assert nas_control_flow.name == "nas-control-flow"
assert crawl_dispatch_flow.name == "crawl-dispatch-flow"
for module in ("app.ai.gateway", "app.source_classifications.adapters",
               "app.scraper.ctgoodjobs_browser_page_scraper"):
    assert module not in sys.modules, module

from app import source_classifications as package
from app.source_classifications import CTgoodjobsSourceClassificationAdapter
from app.source_classifications import adapters
assert CTgoodjobsSourceClassificationAdapter is adapters.CTgoodjobsSourceClassificationAdapter
assert all(getattr(package, key) is getattr(adapters, key) for key in package.__all__)
assert not hasattr(package, "unknown")
from app.services.source_classification_registry import build_source_classification_adapters
assert len(build_source_classification_adapters()) == 30
from app.workflows.enrichment_flows import job_enrichment_run_flow
assert job_enrichment_run_flow and "app.ai.gateway" in sys.modules
"""
    subprocess.run(
        [sys.executable, "-c", probe], cwd=ROOT / "backend", timeout=60, check=True,
        env={**os.environ, "PREFECT_SERVER_ANALYTICS_ENABLED": "false", "JOB_SCRAPER_ENV_FILE": ""},
    )
