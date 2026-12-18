"""Empty owned PostgreSQL evidence app; no provider, worker or Redis calls."""

from tests.e2e.job_detail_evidence_smoke_api import create_app as create_evidence_app


def create_app():
    # Retain the evidence app's parsed *_test and initially empty-schema guards.
    # Each native case has its own fresh database/process; no reset/delete route.
    return create_evidence_app(seed_evidence=lambda _db: {})
