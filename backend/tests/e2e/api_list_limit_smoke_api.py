"""Owned AI history and governed Skills using production PostgreSQL routes."""

from contextlib import asynccontextmanager

from tests.e2e.ai_run_item_smoke_api import create_app as create_item_app


def create_app():
    app = create_item_app()  # Parsed *_test guard before production imports.
    from app.api.skills import router
    from app.database import SessionLocal
    from tests.e2e.job_detail_evidence_smoke_api import evidence_snapshot
    from tests.test_api_list_limit_validation import seed_skills

    original_lifespan = app.router.lifespan_context

    @asynccontextmanager
    async def lifespan(application):
        async with original_lifespan(application):
            with SessionLocal() as db:
                seed_skills(db)
            yield

    app.router.lifespan_context = lifespan
    app.include_router(router, prefix="/api")

    @app.get("/api/test/list-read-state")
    def state():
        with SessionLocal() as db:
            return evidence_snapshot(
                db,
                (
                    "company_enrichment_runs",
                    "company_enrichment_run_items",
                    "app_runtime_settings",
                    "current_taxonomy_nodes",
                    "current_taxonomy_aliases",
                ),
            )

    return app
