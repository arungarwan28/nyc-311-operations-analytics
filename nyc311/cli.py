"""Command-line entry points for local ingestion and planning."""

from __future__ import annotations

import argparse
import json
import logging
import os
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Sequence

from .backfill import (
    DEFAULT_BACKFILL_MONTHS,
    plan_backfill,
    validate_full_backfill_shape,
)
from .backfill_run import (
    SnapshotPlan,
    execute_backfill,
    initialize_checkpoint,
)
from .config import MAX_SOCRATA_PAGE_SIZE, Settings
from .contract import verify_contract
from .errors import NYC311Error, SchemaError
from .ingest import fetch_sample, probe_dataset, verify_window
from .paths import DataPaths
from .periods import nyc_today
from .schema import load_manifest
from .socrata import SocrataClient


def _configure_logging() -> None:
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )


def _print_json(payload: object) -> None:
    print(json.dumps(payload, indent=2, default=str))


def _aware_datetime(value: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise argparse.ArgumentTypeError(
            f"Invalid ISO-8601 timestamp: {value!r}"
        ) from exc
    if parsed.tzinfo is None:
        raise argparse.ArgumentTypeError(
            "Timestamp must include an offset, for example 2026-11-30T02:38:26Z"
        )
    return parsed


def _date(value: str) -> date:
    try:
        return date.fromisoformat(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(
            f"Invalid ISO date: {value!r}"
        ) from exc


def _page_size(value: str) -> int:
    try:
        parsed = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(
            f"Invalid page size: {value!r}"
        ) from exc
    if not 1 <= parsed <= MAX_SOCRATA_PAGE_SIZE:
        raise argparse.ArgumentTypeError(
            f"Page size must be between 1 and {MAX_SOCRATA_PAGE_SIZE}"
        )
    return parsed


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m nyc311.cli",
        description="NYC 311 local ingestion and planning utilities.",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    subparsers.add_parser(
        "probe",
        help="Read dataset metadata and verify :id/:updated_at without writing data.",
    )

    sample = subparsers.add_parser(
        "fetch-sample",
        help="Fetch one bounded :updated_at window and write local Parquet.",
    )
    sample.add_argument(
        "--hours",
        type=int,
        default=6,
        help="Hours before the source update time to inspect (default: 6).",
    )
    sample.add_argument(
        "--limit",
        type=int,
        default=5_000,
        help="Maximum rows to fetch (default: 5000, maximum: 50000).",
    )

    verify = subparsers.add_parser(
        "verify-window",
        help="Fetch a bounded window to exhaustion and reconcile it with the source count.",
    )
    verify.add_argument("--start", required=True, type=_aware_datetime)
    verify.add_argument("--end", required=True, type=_aware_datetime)
    verify.add_argument(
        "--page-size",
        type=int,
        default=500,
        help="Rows per request for the verification (default: 500).",
    )

    backfill = subparsers.add_parser(
        "backfill",
        help="Run or print the monthly detail backfill plan.",
    )
    backfill.add_argument(
        "--dry-run",
        action="store_true",
        help="Print the plan without fetching or writing.",
    )
    backfill.add_argument(
        "--as-of",
        type=_date,
        default=None,
        help="NYC-local planning date in YYYY-MM-DD form (default: today).",
    )
    backfill.add_argument(
        "--months",
        type=int,
        default=DEFAULT_BACKFILL_MONTHS,
        help="Number of detail months to plan (default: 24).",
    )
    backfill.add_argument(
        "--data-dir",
        type=Path,
        default=None,
        help="Data directory for planned paths (default: NYC311_DATA_DIR or data).",
    )
    backfill.add_argument(
        "--page-size",
        type=_page_size,
        default=MAX_SOCRATA_PAGE_SIZE,
        help=f"CSV rows per request (default: {MAX_SOCRATA_PAGE_SIZE}).",
    )
    backfill.add_argument(
        "--skip-open-snapshot",
        action="store_true",
        help="Skip the pre-window snapshot for a reduced smoke run.",
    )

    subparsers.add_parser(
        "show-config",
        help="Show resolved non-secret configuration.",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    _configure_logging()
    parser = build_parser()
    args = parser.parse_args(argv)

    try:
        settings = Settings.from_env()
        if args.command == "probe":
            result = probe_dataset(settings)
            _print_json(result)
            if not result["schema_ok"] or not result["system_fields_ok"]:
                return 1
            if not result["source_updated_at_utc"]:
                return 1
            return 0

        if args.command == "fetch-sample":
            summary = fetch_sample(
                settings,
                hours=args.hours,
                limit=args.limit,
            )
            _print_json(summary)
            return 0

        if args.command == "verify-window":
            result = verify_window(
                settings,
                start=args.start,
                end=args.end,
                page_size=args.page_size,
            )
            _print_json(result)
            return 0 if result["ok"] else 1

        if args.command == "backfill":
            run_started_at = datetime.now(timezone.utc)
            data_root = args.data_dir or settings.data_dir
            plan = plan_backfill(
                settings.dataset_id,
                args.as_of or nyc_today(),
                run_started_at,
                months=args.months,
                data_root=data_root,
            )
            if args.dry_run:
                _print_json(plan.to_dict())
                return 0

            if not args.skip_open_snapshot:
                validate_full_backfill_shape(
                    plan.months,
                    plan.detail_start,
                    plan.history_start,
                )

            snapshot = None
            if not args.skip_open_snapshot:
                snapshot = SnapshotPlan(
                    months=tuple(
                        date.fromisoformat(f"{key}-01")
                        for key in plan.snapshot_months
                    ),
                    history_start=plan.history_start,
                    detail_start=plan.detail_start,
                )

            manifest = load_manifest()
            client = SocrataClient(settings)
            contract = verify_contract(settings, manifest, client)
            if not contract.schema.ok or not contract.system.ok:
                errors = contract.schema.errors + contract.system.errors
                raise SchemaError(
                    "; ".join(errors) or "source contract check failed"
                )

            source_updated_at = client.source_updated_at(contract.metadata)
            paths = DataPaths(data_root)
            checkpoint = initialize_checkpoint(
                paths,
                dataset_id=settings.dataset_id,
                schema_hash=contract.schema.schema_hash,
                detail_start=plan.detail_start,
                run_started_at=run_started_at,
            )
            result = execute_backfill(
                client,
                checkpoint,
                paths,
                plan.months,
                select_fields=manifest["selected_fields"],
                page_size=args.page_size,
                started_at=run_started_at,
                source_updated_at=source_updated_at,
                snapshot=snapshot,
                catch_up=not args.skip_open_snapshot,
                overlap_minutes=settings.overlap_minutes,
                catchup_memory_limit_mb=settings.catchup_memory_limit_mb,
            )
            _print_json(
                {
                    "mode": "live",
                    "run_id": result.run_id,
                    "months_run": [item.month for item in result.completed],
                    "months_skipped": list(result.skipped),
                    "fetched_rows": sum(
                        item.fetched_rows for item in result.completed
                    ),
                    "rows_written": sum(
                        item.rows_written for item in result.completed
                    ),
                    "snapshot_status": checkpoint.snapshot_status,
                    "snapshot_path": str(plan.snapshot_path),
                    "snapshot_months_run": (
                        result.snapshot.months_run
                        if result.snapshot is not None
                        else 0
                    ),
                    "snapshot_rows_written": (
                        result.snapshot.rows_written
                        if result.snapshot is not None
                        else 0
                    ),
                    "backfill_status": checkpoint.backfill_status,
                    "incremental_watermark": (
                        checkpoint.incremental_watermark.isoformat()
                        if checkpoint.incremental_watermark is not None
                        else None
                    ),
                    "catchup_status": (
                        "skipped"
                        if args.skip_open_snapshot
                        else "complete"
                        if checkpoint.backfill_status == "complete"
                        else "failed"
                    ),
                    "catchup_window_start": (
                        result.catchup.window_start.isoformat()
                        if result.catchup is not None
                        else None
                    ),
                    "catchup_window_end": (
                        result.catchup.window_end.isoformat()
                        if result.catchup is not None
                        else None
                    ),
                    "catchup_expected_rows": (
                        result.catchup.expected_rows
                        if result.catchup is not None
                        else 0
                    ),
                    "catchup_fetched_rows": (
                        result.catchup.fetched_rows
                        if result.catchup is not None
                        else 0
                    ),
                    "catchup_unique_ids": (
                        result.catchup.unique_ids
                        if result.catchup is not None
                        else 0
                    ),
                    "catchup_quarantined": (
                        result.catchup.quarantined
                        if result.catchup is not None
                        else 0
                    ),
                    "checkpoint_path": str(
                        paths.state_dir / "checkpoint.json"
                    ),
                    "runs_path": str(paths.state_dir / "runs.json"),
                }
            )
            return 0

        if args.command == "show-config":
            _print_json(
                {
                    "dataset_id": settings.dataset_id,
                    "api_base": settings.api_base,
                    "data_dir": str(settings.data_dir),
                    "raw_dir": str(settings.raw_dir),
                    "page_size": settings.page_size,
                    "timeout_seconds": settings.timeout_seconds,
                    "max_retries": settings.max_retries,
                    "app_token_configured": bool(settings.app_token),
                }
            )
            return 0

        parser.error(f"Unknown command: {args.command}")
        return 2
    except NYC311Error as exc:
        logging.getLogger("nyc311").error("%s", exc)
        return 1
    except ValueError as exc:
        logging.getLogger("nyc311").error("%s", exc)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
