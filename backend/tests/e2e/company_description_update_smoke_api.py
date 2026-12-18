"""Company description timestamp canary with read-only owned DB snapshots."""

from hashlib import sha256

from sqlalchemy import text
from sqlalchemy.engine import make_url

from tests.e2e.company_description_smoke_api import create_app as create_company_app


def create_app(*, empty_companies=False):
    from app.config import settings

    if not (make_url(settings.database_url).database or "").endswith("_test"):
        raise RuntimeError("Company time evidence requires a dedicated *_test database")
    app = create_company_app(company_seeds=()) if empty_companies else create_company_app()
    from app.database import Base, SessionLocal

    @app.get("/api/test/company-description-state")
    def snapshot():
        with SessionLocal() as db:
            result = {}
            for table in sorted(Base.metadata.tables):
                rows = (
                    db.execute(
                        text(
                            f"SELECT row_to_json(t)::text FROM {table} t ORDER BY row_to_json(t)::text"
                        )
                    )
                    .scalars()
                    .all()
                )
                result[table] = {
                    "rows": len(rows),
                    "sha256": sha256("\n".join(rows).encode()).hexdigest(),
                }
            return result

    return app
