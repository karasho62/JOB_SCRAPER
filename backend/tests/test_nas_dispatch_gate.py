from __future__ import annotations

import subprocess
from datetime import date
from pathlib import Path
from uuid import uuid4

import pytest
from alembic import command
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session

from app.models.unattended import (
    DeferredSchedule,
    JobAutomation,
    JobReservation,
    SourceVerification,
)
from app.services.dispatch_gate import DispatchGateMiddleware, dispatch_permit
from app.utils.time import utc_now
from app.workflows.crawl_flows import scheduled_automation_dispatch_flow


COMMON = Path(__file__).resolve().parents[2] / "deploy/nas/_common.sh"


def _maintenance(repo: Path, action: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [
            "bash",
            "-ec",
            'source "$1"; nas_begin_maintenance "$2"; ' + action,
            "_",
            str(COMMON),
            str(repo),
        ],
        text=True,
        capture_output=True,
    )


def test_maintenance_serializes_dispatch_and_preserves_failed_switch(tmp_path, monkeypatch):
    root = tmp_path / "backend/runtime"
    root.mkdir(parents=True)
    monkeypatch.setenv("NAS_DISPATCH_DIR", str(root))
    with dispatch_permit() as allowed:
        assert allowed
        assert _maintenance(tmp_path, "true").returncode != 0
    marker = root / ".release-maintenance"
    assert not marker.exists()
    assert _maintenance(tmp_path, "nas_cleanup_maintenance").returncode == 0
    assert not marker.exists()
    assert _maintenance(tmp_path, "NAS_GATE_SWITCHED=1; nas_cleanup_maintenance").returncode == 0
    assert marker.exists()

    # A timer, process restart and another failed preflight cannot lift the hold.
    assert _maintenance(tmp_path, "nas_cleanup_maintenance").returncode == 0
    with dispatch_permit() as allowed:
        assert not allowed
    result = scheduled_automation_dispatch_flow.fn(
        str(uuid4()), session_factory=lambda: pytest.fail("dispatch")
    )
    assert result["reason"] == "maintenance"

    app = FastAPI()
    app.add_middleware(DispatchGateMiddleware)
    app.get("/health")(lambda: True)
    app.post("/jobs")(lambda: True)
    with TestClient(app) as client:
        assert client.get("/health").status_code == 200
        assert client.post("/jobs").status_code == 503
        assert _maintenance(tmp_path, "nas_finish_maintenance").returncode == 0
        assert client.post("/jobs").status_code == 200
    marker.write_text("operator\n")
    assert _maintenance(tmp_path, "nas_finish_maintenance").returncode != 0
    assert marker.read_text() == "operator\n"


def test_unreadable_gate_fails_closed(monkeypatch, tmp_path):
    monkeypatch.setenv("NAS_DISPATCH_DIR", str(tmp_path / "missing"))
    with dispatch_permit() as permit:
        assert not permit


def test_compatible_migration_preserves_operator_state_and_rejects_data_loss():
    from scripts.migrate_db import build_alembic_config

    engine = create_engine("sqlite://")
    with engine.begin() as connection:
        config = build_alembic_config(connection=connection)
        command.stamp(config, "0016_ai_pending_perf_indexes")
        command.upgrade(config, "head")
        with Session(connection) as db:
            db.add_all(
                [
                    SourceVerification(
                        source_site="jobsdb", owner_job_id=uuid4(), event_sequence=3
                    ),
                    DeferredSchedule(
                        schedule_id=uuid4(),
                        source_site="jobsdb",
                        crawl_phase="detail",
                        triggered_at=utc_now(),
                    ),
                    JobAutomation(enabled=True, paused=True, daily_limit=112),
                    JobReservation(
                        run_id=str(uuid4()), quota_date=date.today(), reserved=100, recent=70
                    ),
                ]
            )
            db.commit()
        command.upgrade(config, "head")
        with pytest.raises(RuntimeError, match="Preserve populated"):
            command.downgrade(config, "0016_ai_pending_perf_indexes")
        with Session(connection) as db:
            assert db.scalar(select(JobAutomation.paused))
            assert db.scalar(select(JobReservation.reserved)) == 100
            assert db.scalar(select(DeferredSchedule.crawl_phase)) == "detail"
            assert db.scalar(select(SourceVerification.event_sequence)) == 3
