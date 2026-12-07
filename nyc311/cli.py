"""Command-line entry points for local ingestion and planning."""

from __future__ import annotations

import argparse
import json
import logging
import os
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Sequence

import pyarrow as pa
import pyarrow.parquet as pq

from .backfill import (
    DEFAULT_BACKFILL_MONTHS,
    HISTORY_START,
    plan_backfill,
    validate_full_backfill_shape,
)
from .analysis import export_status, run_analysis
from .backfill_run import (
    SnapshotPlan,
    execute_backfill,
    initialize_checkpoint,
)
from .checkpoint import Checkpoint, RunHistory, RunRecord
from .config import MAX_SOCRATA_PAGE_SIZE, Settings
from .contract import verify_contract
from .errors import IngestError, NYC311Error, SchemaError
from .incremental import (
    require_update_ready,
    resolve_update_window,
    run_update,
)
from .ingest import fetch_sample, probe_dataset, verify_window
from .marts import MART_COLUMNS
from .metrics import DEFAULT_TOP_N, MIN_SAMPLE
from .paths import DataPaths
from .periods import nyc_today
from .schema import load_manifest
from .socrata import SocrataClient
from .store import validate_store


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


def _non_negative_int(value: str) -> int:
    try:
        parsed = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(
            f"Invalid integer: {value!r}"
        ) from exc
    if parsed < 0:
        raise argparse.ArgumentTypeError(
            "Value must not be negative"
        )
    return parsed


def _positive_int(value: str) -> int:
    try:
        parsed = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(
            f"Invalid integer: {value!r}"
        ) from exc
    if parsed < 1:
        raise argparse.ArgumentTypeError("Value must be positive")
    return parsed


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

    update = subparsers.add_parser(
        "update",
        help="Apply one fixed incremental update and rebuild the smoke mart.",
    )
    update.add_argument(
        "--dry-run",
        action="store_true",
        help="Print the resolved window without writing anything.",
    )
    update.add_argument(
        "--data-dir",
        type=Path,
        default=None,
        help="Data directory (default: NYC311_DATA_DIR or data).",
    )
    update.add_argument(
        "--page-size",
        type=_page_size,
        default=5_000,
        help="JSON rows per request for the update (default: 5000).",
    )
    update.add_argument(
        "--raw-retention-days",
        type=_non_negative_int,
        default=None,
        help="Days to keep successful raw batches (default: 60).",
    )

    status = subparsers.add_parser(
        "status",
        help="Print checkpoint, store, mart, and run-history state without writing.",
    )
    status.add_argument(
        "--data-dir",
        type=Path,
        default=None,
        help="Data directory (default: NYC311_DATA_DIR or data).",
    )

    analyze = subparsers.add_parser(
        "analyze",
        help="Build the Phase 3 mart pack and dashboard/status JSON.",
    )
    analyze.add_argument(
        "--data-dir",
        type=Path,
        default=None,
        help="Data directory (default: NYC311_DATA_DIR or data).",
    )
    analyze.add_argument(
        "--out-dir",
        type=Path,
        default=Path("site-data"),
        help="Directory for dashboard.json, status.json, and insights.json.",
    )
    analyze.add_argument(
        "--as-of",
        type=_date,
        default=None,
        help="As-of date for open aging (default: NYC today).",
    )
    analyze.add_argument(
        "--min-n",
        type=_positive_int,
        default=MIN_SAMPLE,
        help=f"Minimum timed closures before a percentile is published (default: {MIN_SAMPLE}).",
    )
    analyze.add_argument(
        "--top-n",
        type=_positive_int,
        default=DEFAULT_TOP_N,
        help=f"Rows per ranked dashboard list (default: {DEFAULT_TOP_N}).",
    )

    export = subparsers.add_parser(
        "export-status",
        help=(
            "Write status.json without building marts; an existing failed "
            "state is preserved."
        ),
    )
    export.add_argument(
        "--data-dir",
        type=Path,
        default=None,
        help="Data directory (default: NYC311_DATA_DIR or data).",
    )
    export.add_argument(
        "--out-dir",
        type=Path,
        default=Path("site-data"),
        help="Directory for status.json.",
    )
    export.add_argument(
        "--failure",
        default=None,
        help=(
            "Force a failed state with this error; used by the refresh "
            "workflow when an earlier step failed."
        ),
    )

    subparsers.add_parser(
        "show-config",
        help="Show resolved non-secret configuration.",
    )
    return parser


def _run_summary(record: RunRecord | None) -> dict | None:
    if record is None:
        return None
    return {
        "run_id": record.run_id,
        "command": record.command,
        "status": record.status,
        "finished_at": (
            record.finished_at.isoformat()
            if record.finished_at is not None
            else None
        ),
    }


def _mart_schema_problem(schema: pa.Schema) -> str | None:
    if not set(MART_COLUMNS) <= set(schema.names):
        return "monthly-volume mart is missing required columns"
    types = {name: schema.field(name).type for name in MART_COLUMNS}
    strings = ("agency", "complaint_type", "borough")
    integers = ("requests", "open_requests", "closed_requests")
    if not (
        pa.types.is_timestamp(types["created_month"])
        and all(
            pa.types.is_string(types[name])
            or pa.types.is_large_string(types[name])
            for name in strings
        )
        and all(pa.types.is_integer(types[name]) for name in integers)
        and pa.types.is_floating(types["open_share"])
        and pa.types.is_timestamp(types["_built_at"])
    ):
        return "monthly-volume mart has invalid column types"
    return None


def _try_parquet_rows(path: Path) -> int | None:
    try:
        return int(pq.ParquetFile(path).metadata.num_rows)
    except Exception:  # noqa: BLE001 - status reports, it does not fail
        return None


def _parquet_rows(path: Path) -> int:
    rows = _try_parquet_rows(path)
    return 0 if rows is None else rows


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

        if args.command == "update":
            paths = DataPaths(args.data_dir or settings.data_dir)
            checkpoint = Checkpoint.load(
                paths.state_dir / "checkpoint.json"
            )
            if checkpoint is None:
                raise IngestError(
                    "No checkpoint found under "
                    f"{paths.state_dir}; run a full backfill first"
                )
            require_update_ready(checkpoint, paths)
            manifest = load_manifest()
            client = SocrataClient(settings)
            contract = verify_contract(settings, manifest, client)
            if not contract.schema.ok or not contract.system.ok:
                raise SchemaError(
                    "; ".join(
                        contract.schema.errors + contract.system.errors
                    )
                    or "source contract check failed"
                )
            checkpoint.require_compatible(
                dataset_id=settings.dataset_id,
                schema_hash=contract.schema.schema_hash,
                detail_start=checkpoint.detail_start,
            )
            retention_days = (
                settings.raw_retention_days
                if args.raw_retention_days is None
                else args.raw_retention_days
            )
            if args.dry_run:
                start, end = resolve_update_window(
                    client,
                    checkpoint,
                    overlap_minutes=settings.overlap_minutes,
                )
                _print_json(
                    {
                        "mode": "dry_run",
                        "writes": False,
                        "window_start": start.isoformat(),
                        "window_end": end.isoformat(),
                        "watermark": (
                            checkpoint.incremental_watermark.isoformat()
                            if checkpoint.incremental_watermark
                            else None
                        ),
                        "raw_retention_days": retention_days,
                    }
                )
                return 0

            result = run_update(
                client,
                checkpoint,
                paths,
                dataset_id=settings.dataset_id,
                schema_hash=contract.schema.schema_hash,
                select_fields=manifest["selected_fields"],
                overlap_minutes=settings.overlap_minutes,
                page_size=args.page_size,
                memory_limit_mb=settings.catchup_memory_limit_mb,
                raw_retention_days=retention_days,
            )
            _print_json(
                {
                    "mode": "live",
                    "run_id": result.run_id,
                    "window_start": result.window_start.isoformat(),
                    "window_end": result.window_end.isoformat(),
                    "watermark": result.watermark.isoformat(),
                    "expected_rows": result.expected_rows,
                    "fetched_rows": result.fetched_rows,
                    "unique_ids": result.unique_ids,
                    "duplicates_removed": result.duplicates_removed,
                    "partitions": [
                        str(item.path) for item in result.partitions
                    ],
                    "snapshot_after": result.snapshot_after,
                    "quarantined": result.quarantined,
                    "raw_path": (
                        str(result.raw_path)
                        if result.raw_path is not None
                        else None
                    ),
                    "mart_path": str(result.mart.path),
                    "mart_rows": result.mart.rows,
                    "store_ok": result.store.ok,
                    "warnings": list(result.warnings),
                    "checkpoint_path": str(
                        paths.state_dir / "checkpoint.json"
                    ),
                    "runs_path": str(paths.state_dir / "runs.json"),
                }
            )
            return 0

        if args.command == "analyze":
            paths = DataPaths(args.data_dir or settings.data_dir)
            result = run_analysis(
                paths,
                out_dir=args.out_dir,
                as_of=args.as_of,
                min_n=args.min_n,
                top_n=args.top_n,
            )
            _print_json(
                {
                    "mode": "analyze",
                    "run_id": result.run_id,
                    "detail_rows": result.marts.detail_rows,
                    "snapshot_rows": result.marts.snapshot_rows,
                    "open_requests": result.marts.open_requests,
                    "quality_status": result.quality.status,
                    "quality_warnings": len(result.quality.warnings),
                    "marts": {
                        name: mart.rows
                        for name, mart in result.marts.by_name.items()
                    },
                    "dashboard_path": str(result.dashboard_path),
                    "status_path": str(result.status_path),
                    "insights_path": str(result.insights_path),
                }
            )
            return 0

        if args.command == "export-status":
            paths = DataPaths(args.data_dir or settings.data_dir)
            path = export_status(
                paths,
                out_dir=args.out_dir,
                failure=args.failure,
            )
            _print_json({"mode": "export_status", "status_path": str(path)})
            return 0

        if args.command == "status":
            paths = DataPaths(args.data_dir or settings.data_dir)
            checkpoint = Checkpoint.load(
                paths.state_dir / "checkpoint.json"
            )
            history = RunHistory.load(paths.state_dir / "runs.json")
            partitions = sorted(paths.requests_dir.glob("*.parquet"))
            partition_rows = sum(
                _parquet_rows(path) for path in partitions
            )
            snapshot_rows = (
                _parquet_rows(paths.open_snapshot)
                if paths.open_snapshot.exists()
                else 0
            )
            quarantine_rows = (
                _parquet_rows(paths.quarantine)
                if paths.quarantine.exists()
                else 0
            )
            mart_path = paths.mart_dir / "monthly_volume.parquet"
            mart_rows = _try_parquet_rows(mart_path)
            mart_columns: list[str] = []
            mart_problem: str | None = None
            if not mart_path.is_file():
                mart_problem = "monthly-volume mart is missing"
            elif mart_rows is None:
                mart_problem = "monthly-volume mart is not readable"
            else:
                try:
                    mart_schema = pq.ParquetFile(mart_path).schema_arrow
                    mart_columns = list(mart_schema.names)
                except Exception:  # noqa: BLE001
                    mart_problem = "monthly-volume mart is not readable"
                else:
                    if mart_rows == 0:
                        mart_problem = "monthly-volume mart is empty"
                    else:
                        mart_problem = _mart_schema_problem(mart_schema)
            mart = {
                "path": str(mart_path),
                "found": mart_path.is_file(),
                "readable": mart_rows is not None,
                "rows": 0 if mart_rows is None else mart_rows,
                "columns": mart_columns,
                "valid": mart_problem is None and bool(mart_rows),
                "problem": mart_problem,
                "modified_at": (
                    datetime.fromtimestamp(
                        mart_path.stat().st_mtime, tz=timezone.utc
                    ).isoformat()
                    if mart_path.is_file()
                    else None
                ),
            }
            validation = {
                "ok": False,
                "problems": ["checkpoint is missing"],
                "duplicate_keys": 0,
                "overlap_keys": 0,
            }
            if checkpoint is not None:
                try:
                    checked = validate_store(
                        paths,
                        checkpoint.detail_start,
                        HISTORY_START,
                    )
                except Exception as exc:  # noqa: BLE001
                    validation = {
                        "ok": False,
                        "problems": [str(exc)],
                        "duplicate_keys": 0,
                        "overlap_keys": 0,
                    }
                else:
                    validation = {
                        "ok": checked.ok,
                        "problems": list(checked.problems),
                        "duplicate_keys": checked.duplicate_keys,
                        "overlap_keys": checked.overlap_keys,
                    }
            if (
                mart_problem is None
                and checkpoint is not None
                and validation["ok"]
            ):
                try:
                    mart_requests = int(
                        pq.read_table(mart_path, columns=["requests"])
                        .column("requests")
                        .to_pandas()
                        .sum()
                    )
                except Exception:  # noqa: BLE001
                    mart_problem = "monthly-volume mart is not readable"
                else:
                    if mart_requests != partition_rows:
                        mart_problem = (
                            "monthly-volume mart does not match current detail"
                        )
                mart["valid"] = mart_problem is None
                mart["problem"] = mart_problem
            records = history.records
            last_success = next(
                (
                    record
                    for record in reversed(records)
                    if record.status == "succeeded"
                ),
                None,
            )
            last_failed = next(
                (
                    record
                    for record in reversed(records)
                    if record.status == "failed"
                ),
                None,
            )
            _print_json(
                {
                    "data_dir": str(paths.root),
                    "checkpoint_path": str(
                        paths.state_dir / "checkpoint.json"
                    ),
                    "checkpoint_found": checkpoint is not None,
                    "backfill_status": (
                        checkpoint.backfill_status
                        if checkpoint is not None
                        else None
                    ),
                    "snapshot_status": (
                        checkpoint.snapshot_status
                        if checkpoint is not None
                        else None
                    ),
                    "detail_start": (
                        checkpoint.detail_start.isoformat()
                        if checkpoint is not None
                        else None
                    ),
                    "watermark": (
                        checkpoint.incremental_watermark.isoformat()
                        if checkpoint is not None
                        and checkpoint.incremental_watermark is not None
                        else None
                    ),
                    "completed_months": (
                        list(checkpoint.completed_months)
                        if checkpoint is not None
                        else []
                    ),
                    "partition_count": len(partitions),
                    "partition_rows": partition_rows,
                    "snapshot_rows": snapshot_rows,
                    "quarantine_rows": quarantine_rows,
                    "mart": mart,
                    "last_run": _run_summary(
                        records[-1] if records else None
                    ),
                    "last_successful_run": _run_summary(last_success),
                    "last_failed_run": _run_summary(last_failed),
                    "validation": validation,
                }
            )
            complete = (
                checkpoint is not None
                and checkpoint.backfill_status == "complete"
            )
            return 0 if complete and validation["ok"] and mart["valid"] else 1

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
                    "overlap_minutes": settings.overlap_minutes,
                    "catchup_memory_limit_mb": (
                        settings.catchup_memory_limit_mb
                    ),
                    "raw_retention_days": settings.raw_retention_days,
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
