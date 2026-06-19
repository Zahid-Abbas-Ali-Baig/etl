#!/usr/bin/env python3
"""
CLI entry point for the ETL pipeline.

Usage:
    python run.py          # create PG_TARGET_SCHEMA + run full sync (default)
    python run.py init     # create PG_TARGET_SCHEMA only
    python run.py sync     # full sync only
"""

import sys

from dotenv import load_dotenv

load_dotenv()

from etl.pipeline.runner import run_full_sync
from etl.schema_init import initialize_schema


def _print_results(results: list) -> None:
    for r in results:
        if r.status == "success":
            print(
                f"[OK] {r.source_name}.{r.entity_name}: "
                f"{r.rows_processed} rows"
            )
        elif r.status == "skipped":
            print(f"[SKIP] {r.source_name}.{r.entity_name}: {r.skip_reason}")
        else:
            print(f"[FAILED] {r.source_name}.{r.entity_name}: {r.error}")


def _print_summary(results: list) -> None:
    succeeded = sum(1 for r in results if r.status == "success")
    failed = sum(1 for r in results if r.status == "failed")
    skipped = sum(1 for r in results if r.status == "skipped")
    print(f"\nSummary: {succeeded} succeeded, {failed} failed, {skipped} skipped")


def main() -> int:
    command = sys.argv[1] if len(sys.argv) > 1 else "run"

    if command in ("run", "all"):
        initialize_schema()
        results = run_full_sync()
        _print_results(results)
        _print_summary(results)
        return 1 if any(r.status == "failed" for r in results) else 0

    if command == "init":
        initialize_schema()
        print("Schema initialized successfully")
        return 0

    if command == "sync":
        initialize_schema()
        results = run_full_sync()
        _print_results(results)
        _print_summary(results)
        return 1 if any(r.status == "failed" for r in results) else 0

    print(f"Unknown command: {command}")
    print("Usage: python run.py [run|init|sync]")
    return 1


if __name__ == "__main__":
    sys.exit(main())
