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


def test_full_window_pages_cover_earlier_failures_and_exclude_exclusive_bound():
    from datetime import timedelta

    start = instant("2026-12-20T00:00:00Z")
    end = start + timedelta(seconds=204)
    rows = [
        {
            "id": f"private-run-{i}",
            "start_time": (start + timedelta(seconds=i)).isoformat(),
            "expected_start_time": start.isoformat(),
            "end_time": end.isoformat(),
            "state_type": {0: "CRASHED", 1: "CANCELLED", 2: "FAILED"}.get(i, "COMPLETED"),
            "total_run_time": i,
            "parameters": {"secret": "never print this"},
        }
        for i in range(204, -1, -1) if i != 42
    ]
    client = Mock()

    def page(request, timeout):
        payload = json.loads(request.data)
        assert timeout == 10 and 1 <= payload["limit"] <= 101
        offset = payload.get("offset", 0)
        return io.BytesIO(json.dumps(rows[offset:offset + payload["limit"]]).encode())

    client.open.side_effect = page
    result = report["measure"](client, "nas-control", start, end, max_runs=203)
    assert client.open.call_count == 3
    assert result["started"] == 203 and not result["at_limit"]
    assert result["completed"] == 200
    assert result["crashed"] == result["cancelled"] == result["failed"] == 1
    assert result["max_start_gap_s"] == 2
    assert result["start_lag_s"] == result["execution_s"] == report["summary"](
        [i for i in range(204) if i != 42]
    )
    assert "private-run" not in json.dumps(result) and "never print" not in json.dumps(result)
    limited = report["measure"](client, "nas-control", start, end, max_runs=202)
    assert limited["at_limit"] and limited["started"] == 202 and limited["crashed"] == 0
    single = report["measure"](client, "nas-control", start, end, max_runs=1)
    assert single["at_limit"] and single["started"] == 1 and single["max_start_gap_s"] is None


def test_queue_report_rejects_overlapping_or_unbounded_responses():
    start = instant("2026-12-20T00:00:00Z")
    end = instant("2026-12-21T00:00:00Z")
    client = Mock()
    for limit in (0, report["MAX_RUNS"] + 1):
        with pytest.raises(ValueError, match="Expected"):
            report["measure"](client, "nas-control", start, end, max_runs=limit)
    client.open.assert_not_called()
    first = [{"id": f"private-{i}", "start_time": start.isoformat()} for i in range(101)]
    client.open.side_effect = [io.BytesIO(json.dumps(rows).encode()) for rows in (first, first[:1])]
    with pytest.raises(ValueError, match="Overlapping") as exc:
        report["measure"](client, "nas-control", start, end, max_runs=200)
    assert "private" not in str(exc.value)
    client.open.side_effect = [io.BytesIO(b"{}")]
    with pytest.raises(ValueError, match="Unexpected"):
        report["measure"](client, "nas-control", start, end)


def test_dependency_cache_precedes_source_copy_and_preserves_read_only_runtime():
    for pool in ("worker", "crawler"):
        image = (ROOT / f"backend/Dockerfile.{pool}").read_text()
        assert (
            image.index("RUN uv sync")
            < image.index("ENV PYTHONPYCACHEPREFIX=/opt/worker-pyc")
            < image.index("RUN python -m compileall")
            < image.index("COPY . .")
            < image.index("--invalidation-mode checked-hash /app/app /app/scripts")
            < image.index("USER ${APP_UID}")
        )
        assert "PYTHONDONTWRITEBYTECODE=1" in image


def test_worker_cache_accepts_code_only_release_with_same_size_and_timestamp(tmp_path: Path):
    prefix = tmp_path / "worker-pyc"
    mount = tmp_path / "mount"
    mount.mkdir()
    source = mount / "mounted_worker.py"
    source.write_text("version = 1\n")
    original = source.stat()
    env = dict(os.environ, PYTHONPYCACHEPREFIX=str(prefix), PYTHONDONTWRITEBYTECODE="1")

    def run(*args: str) -> str:
        return subprocess.check_output(
            [sys.executable, *args], env=env, cwd=mount, text=True
        ).strip()

    run("-m", "compileall", "-q", "-j", "1", "--invalidation-mode", "checked-hash", str(mount))
    probe = "import mounted_worker as m; print(m.version); print(m.__cached__)"
    version, filename = run("-c", probe).splitlines()
    cache = Path(filename)
    assert version == "1" and cache.is_relative_to(prefix)
    compiled = cache.read_bytes()
    assert int.from_bytes(compiled[4:8], "little") == 3  # hash-based, check_source
    source.write_text("version = 2\n")
    os.utime(source, ns=(original.st_atime_ns, original.st_mtime_ns))
    assert source.stat().st_size == original.st_size
    assert run("-c", probe).splitlines() == ["2", filename]
    assert cache.read_bytes() == compiled
    assert not (mount / "__pycache__").exists()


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
