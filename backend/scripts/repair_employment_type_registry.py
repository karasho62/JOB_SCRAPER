#!/usr/bin/env python3
"""Repair the governed Employment Type rows in an existing database."""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from pathlib import Path
import sys

from sqlalchemy import Engine, inspect

sys.path.insert(0, str(Path(__file__).parent.parent))

from app.database import engine  # noqa: E402
from app.job_intelligence.source_attributes import (  # noqa: E402
    EmploymentTypeRegistrySyncResult,
    reconcile_employment_type_registry,
)


class EmploymentTypeRegistryRepairError(RuntimeError):
    """Raised when the target is not eligible for registry-only repair."""


def build_parser() -> argparse.ArgumentParser:
    """Build the CLI argument parser for registry repair."""

    parser = argparse.ArgumentParser(
        description="Repair the governed Employment Type rows in an existing database.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Reconcile within a rolled-back transaction without persisting changes.",
    )
    return parser


def repair_employment_type_registry(
    *,
    db_engine: Engine | None = None,
    dry_run: bool = False,
) -> EmploymentTypeRegistrySyncResult:
    """Repair registry data without creating or changing schema objects."""

    target_engine = engine if db_engine is None else db_engine
    with target_engine.connect() as connection:
        transaction = connection.begin()
        try:
            if "employment_types" not in set(inspect(connection).get_table_names()):
                raise EmploymentTypeRegistryRepairError(
                    "Employment Type repair requires the existing employment_types table"
                )
            result = reconcile_employment_type_registry(
                connection,
                allow_unknown_codes=True,
            )
            if dry_run:
                transaction.rollback()
            else:
                transaction.commit()
            return result
        except Exception:
            if transaction.is_active:
                transaction.rollback()
            raise


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for repairing Employment Type registry rows."""

    args = build_parser().parse_args(argv)
    result = repair_employment_type_registry(dry_run=args.dry_run)
    prefix = "[dry-run] " if args.dry_run else ""
    print(
        f"{prefix}Employment Type registry repaired: "
        f"inserted={len(result.inserted_codes)} "
        f"updated={len(result.updated_codes)} "
        f"unchanged={len(result.unchanged_codes)}"
    )
    if result.unknown_codes:
        print(f"{prefix}Unknown codes preserved: " + ", ".join(result.unknown_codes))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
