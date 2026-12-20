"""
JobsDB Scraper - FastAPI Backend Application
Main entry point for the backend API service.
"""

import asyncio
import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

from app.api import router
from app.api.ai import router as ai_router
from app.api.category_routes import router as category_router
from app.api.internal_recommendations import (
    router as internal_recommendations_router,
)
from app.api.progress import router as progress_router
from app.api.retrieval import router as retrieval_router
from app.api.stats import router as stats_router
from app.api.source_classifications import router as source_classification_router
from app.config import settings
from app.services.dispatch_gate import DispatchGateMiddleware
from app.database import SessionLocal
from app.logging_config import configure_logging, redact_url
from app.request_monitoring import CORS_EXPOSED_HEADERS, install_request_monitoring
from app.search.meilisearch_service import get_meilisearch_service
from app.server_runtime import run_api_app
from app.services.crawl_job_dispatch_service import CrawlJobDispatchService
from app.services.enrichment_run_service import EnrichmentRunService
from app.services.source_classification_registry import (
    build_source_classification_adapters,
    synchronize_source_classification_adapters,
)
from app.services.offertoday_keyword_catalog import OfferTodayKeywordCatalog
from app.services.offertoday_taxonomy_resolver import OfferTodayTaxonomyResolver
from app.services.skill_taxonomy_bootstrap import synchronize_initial_skill_taxonomy
from app.source_classifications.adapters.offertoday import (
    OfferTodaySourceClassificationAdapter,
)

configure_logging(settings.log_level, settings.scraper_log_level)
logger = logging.getLogger(__name__)


def synchronize_source_classifications_on_startup() -> dict[str, object]:
    startup_db = SessionLocal()
    try:
        adapters = build_source_classification_adapters()
        results: dict[str, object] = dict(
            synchronize_source_classification_adapters(
                startup_db,
                (
                    adapter
                    for source_site, adapter in adapters.items()
                    if source_site != "offertoday"
                ),
            )
        )
        try:
            offertoday_adapter = adapters["offertoday"]
            if (
                isinstance(offertoday_adapter, OfferTodaySourceClassificationAdapter)
                and getattr(offertoday_adapter, "_taxonomy_payload_provider", None) is None
                and float(getattr(offertoday_adapter, "_taxonomy_timeout_seconds", 15.0)) > 5.0
            ):
                offertoday_adapter = OfferTodaySourceClassificationAdapter(
                    live_discovery=True,
                    taxonomy_timeout_seconds=5.0,
                )
            taxonomy = OfferTodayTaxonomyResolver(
                startup_db,
                adapter=(
                    offertoday_adapter
                    if isinstance(offertoday_adapter, OfferTodaySourceClassificationAdapter)
                    else None
                ),
            ).refresh_or_last_verified(
                refresh=True,
                allow_bundled_seed_fallback=True,
            )
            results["offertoday"] = {
                "freshness": taxonomy.freshness,
                "fingerprint": taxonomy.fingerprint,
            }
            OfferTodayKeywordCatalog(startup_db).bootstrap_initial_it_pack()
        except Exception as exc:
            logger.warning(
                "OfferToday startup classification sync failed (%s): %s",
                type(exc).__name__,
                exc,
            )
            results["offertoday"] = type(exc).__name__
        startup_db.commit()
        return results
    finally:
        startup_db.close()


def synchronize_skill_taxonomy_on_startup() -> dict[str, int | bool]:
    startup_db = SessionLocal()
    try:
        result = synchronize_initial_skill_taxonomy(startup_db)
        startup_db.commit()
        return result
    finally:
        startup_db.close()


def reconcile_orphaned_crawl_jobs_on_startup() -> int:
    startup_db = SessionLocal()
    try:
        dispatch_service = CrawlJobDispatchService()
        settled = dispatch_service.reconcile_orphaned_active_jobs(startup_db)
        settled += dispatch_service._reconcile_terminal_cancelling_jobs_only(startup_db)
        settled += EnrichmentRunService(startup_db).reconcile_terminal_stopping_runs()
        return settled
    finally:
        startup_db.close()


def preload_onnx_embeddings_on_startup() -> bool:
    if str(settings.embedding_backend or "").strip().lower() != "onnx":
        return False
    return get_meilisearch_service().preload_vector_provider()


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Run application startup and shutdown lifecycle."""
    logger.info("Starting JobsDB Scraper API")
    logger.info("Debug mode: %s", settings.debug)
    logger.info("Database: %s", redact_url(settings.database_url))

    try:
        classification_summary = await asyncio.to_thread(
            synchronize_source_classifications_on_startup
        )
        logger.info("Source classification sync summary: %s", classification_summary)
    except Exception:
        logger.exception("Source classification startup sync failed")

    try:
        skill_taxonomy_summary = await asyncio.to_thread(
            synchronize_skill_taxonomy_on_startup
        )
        logger.info("Skill taxonomy startup summary: %s", skill_taxonomy_summary)
    except Exception:
        logger.exception("Skill taxonomy startup sync failed")

    try:
        reconciled_count = await asyncio.to_thread(
            reconcile_orphaned_crawl_jobs_on_startup
        )
        logger.info("Orphaned crawl job startup reconciliation: %s settled", reconciled_count)
    except Exception:
        logger.exception("Orphaned crawl job startup reconciliation failed")

    try:
        preloaded = await asyncio.to_thread(preload_onnx_embeddings_on_startup)
        if preloaded:
            logger.info("ONNX query embedding provider preloaded on startup")
    except Exception as exc:  # noqa: BLE001 - search degrades cleanly to lexical/SQL if unavailable
        logger.warning(
            "ONNX query embedding preload skipped on startup (%s): %s",
            type(exc).__name__,
            exc,
        )

    try:
        yield
    finally:
        logger.info("Shutting down JobsDB Scraper API")


# Initialize FastAPI application
app = FastAPI(
    title="JobsDB Scraper API",
    description="Backend API for JobsDB scraper with AI enrichment",
    version="0.1.0",
    docs_url="/docs",
    redoc_url="/redoc",
    lifespan=lifespan,
)

app.add_middleware(DispatchGateMiddleware)

# Configure CORS
cors_origins = [
    origin.strip()
    for origin in str(settings.cors_origins or "").split(",")
    if origin.strip()
]
app.add_middleware(
    CORSMiddleware,
    allow_origins=cors_origins,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
    # Public download metadata; origins, methods and credentials are unchanged.
    expose_headers=list(CORS_EXPOSED_HEADERS),
)

# Include API routes
app.include_router(router)
app.include_router(category_router, prefix="/api")
app.include_router(progress_router, prefix="/api")
app.include_router(ai_router)
app.include_router(stats_router)
app.include_router(retrieval_router, prefix="/api")
app.include_router(internal_recommendations_router, prefix="/api")
app.include_router(source_classification_router, prefix="/api")


class ApiRootResponse(BaseModel):
    message: str
    docs: str


@app.get("/", response_model=ApiRootResponse)
async def root():
    """Root endpoint."""
    return {
        "message": "JobsDB Scraper API",
        "docs": "/docs",
    }


asgi_app = install_request_monitoring(app)


def main() -> None:
    run_api_app("app.main:asgi_app", settings_obj=settings)


if __name__ == "__main__":
    main()
