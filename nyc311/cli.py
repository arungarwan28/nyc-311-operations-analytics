"""Command-line entry points for Phase 1."""

from __future__ import annotations

import argparse
import json
import logging
import os
from datetime import datetime
from typing import Sequence

from .config import Settings
from .errors import NYC311Error
from .ingest import fetch_sample, probe_dataset, verify_window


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


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m nyc311.cli",
        description="NYC 311 local ingestion utilities (Phase 1).",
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

        if args.command == "show-config":
            _print_json(
                {
                    "dataset_id": settings.dataset_id,
                    "api_base": settings.api_base,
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
