"""Preview or dispatch one bounded, generation-free exact reuse run."""
from __future__ import annotations

import argparse
from collections import Counter
import json
import os

from sqlalchemy import text

from app.database import SessionLocal
from app.services.dispatch_gate import dispatch_permit
from app.services.enrichment_run_service import EnrichmentRunService
from app.services.job_reuse import create_run, preview
from app.sources.registry import SOURCE_SPEC_BY_KEY


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--limit", type=int, default=20, help="1 to 100 jobs, oldest first")
    parser.add_argument("--source", action="append", choices=sorted(SOURCE_SPEC_BY_KEY), default=[])
    parser.add_argument("--apply", action="store_true", help="create one interactive run")
    args = parser.parse_args(argv)
    if not 1 <= args.limit <= 100:
        parser.error("--limit must be between 1 and 100")
    with SessionLocal() as db:
        service = EnrichmentRunService(db)
        if not args.apply:
            if db.get_bind().dialect.name == "postgresql":
                db.execute(text("SET TRANSACTION READ ONLY"))
            rows = preview(service, limit=args.limit, sites=args.source)
            print(json.dumps({"preview": len(rows), "sources": Counter(row.site for row in rows)}))
            return 0
        if not os.environ.get("NAS_DISPATCH_DIR"):
            parser.error("--apply requires the NAS dispatch gate")
        with dispatch_permit() as permitted:
            if not permitted:
                parser.error("NAS release in progress or dispatch gate unavailable")
            run = create_run(service, limit=args.limit, sites=args.source)
            if run is None:
                print(json.dumps({"selected": 0}))
                return 0
            run_id, count = str(run.id), run.total_items
            db.commit()
            # A dispatch timeout is ambiguous. Report the durable ID first and
            # leave retries of this same request to the normal pending poller.
            print(json.dumps({"selected": count, "run_id": run_id}), flush=True)
            sent = service.request_run_execution(run_id, source_service="manual-exact-reuse")
            print(json.dumps({"dispatch_confirmed": sent}))
            return 0 if sent else 1


if __name__ == "__main__":
    raise SystemExit(main())
