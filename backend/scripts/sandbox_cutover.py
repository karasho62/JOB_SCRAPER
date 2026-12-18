#!/usr/bin/env python3
"""One-time sandbox retention cutover."""

from __future__ import annotations

import argparse
from dataclasses import asdict, is_dataclass
import json
from pathlib import Path
import sys
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.database import Base, engine  # noqa: E402
import app.models  # noqa: E402,F401
from app.job_intelligence.sandbox_cutover import (  # noqa: E402
    POST_START_MUTABLE_RETAINED_TABLE_NAMES,
    SandboxCutover,
    clear_database,
    verify_post_cutover_state,
    verify_target_state,
)
from scripts.migrate_db import migrate_database  # noqa: E402


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)

    export = commands.add_parser("export")
    export.add_argument("--output", type=Path, required=True)

    clear_db = commands.add_parser("clear-database")
    clear_db.add_argument("--artifact", type=Path, required=True)
    clear_db.add_argument("--confirm-services-stopped", action="store_true")
    clear_db.add_argument("--confirm-destroy-sandbox", action="store_true", required=True)

    commands.add_parser("bootstrap")

    import_command = commands.add_parser("import")
    import_command.add_argument("--artifact", type=Path, required=True)

    verify = commands.add_parser("verify")
    verify.add_argument("--artifact", type=Path, required=True)

    finalize = commands.add_parser("finalize")
    finalize.add_argument("--artifact", type=Path, required=True)
    return parser


def _cutover() -> SandboxCutover:
    return SandboxCutover(source_engine=engine, metadata=Base.metadata)


def _emit(payload: object) -> None:
    if is_dataclass(payload) and not isinstance(payload, type):
        payload = asdict(payload)
    print(json.dumps(payload, ensure_ascii=False, sort_keys=True, default=str))


def _require_services_stopped(confirmed: bool) -> None:
    if not confirmed:
        raise RuntimeError(
            "Refusing destructive sandbox cleanup until all services are stopped"
        )


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    cutover = _cutover()
    result: Any
    if args.command == "export":
        result = cutover.export_retained(args.output)
    elif args.command == "clear-database":
        _require_services_stopped(args.confirm_services_stopped)
        cutover.validate_artifact(args.artifact)
        clear_database(db_engine=engine, confirmed=args.confirm_destroy_sandbox)
        result = {"cleared": True}
    elif args.command == "bootstrap":
        migrate_database(db_engine=engine)
        result = {"bootstrapped": True}
    elif args.command == "import":
        result = cutover.import_retained(args.artifact, target_engine=engine)
    else:
        retention = cutover.verify_retained(
            args.artifact,
            target_engine=engine,
            ignored_table_names=(
                POST_START_MUTABLE_RETAINED_TABLE_NAMES
                if args.command == "finalize"
                else ()
            ),
        )
        target = (
            verify_post_cutover_state(db_engine=engine, metadata=Base.metadata)
            if args.command == "finalize"
            else verify_target_state(db_engine=engine, metadata=Base.metadata)
        )
        if not retention.matched or not target.clean:
            raise RuntimeError(
                "Sandbox verification failed: "
                + "; ".join((*retention.mismatches, *target.issues))
            )
        if args.command == "finalize":
            cutover.delete_artifact_after_verification(args.artifact, retention)
        result = {
            "retention": asdict(retention),
            "target": asdict(target),
            "artifact_deleted": args.command == "finalize",
        }
    _emit(result)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
