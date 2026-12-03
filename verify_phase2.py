"""Read-only Phase 2 acceptance check for the local data directory.

Usage:
    python verify_phase2.py [DATA_DIR]      # default: data

Requires a complete backfill and snapshot. Reuses the pipeline's own curated
state validation, then adds the partition set, cross-partition key
uniqueness, and run-history checks. Exits non-zero on any problem.
"""

from __future__ import annotations

import json
import sys
from datetime import date
from pathlib import Path

# Allow running this file from anywhere inside the repository.
for candidate in [Path(__file__).resolve(), *Path(__file__).resolve().parents]:
    if (candidate / "nyc311").is_dir():
        sys.path.insert(0, str(candidate))
        break

import duckdb

from nyc311.backfill import DEFAULT_BACKFILL_MONTHS, HISTORY_START, MonthPlan

# Private on purpose: reuse the pipeline's exact curated-state checker.
from nyc311.backfill_run import _verify_complete_curated_state
from nyc311.checkpoint import Checkpoint
from nyc311.paths import DataPaths
from nyc311.periods import add_months, month_bounds
from nyc311.store import read_partition, read_snapshot

PLANNED_MONTHS = DEFAULT_BACKFILL_MONTHS


def _planned_months(paths: DataPaths, detail_start: date) -> list[MonthPlan]:
    plans: list[MonthPlan] = []
    for offset in range(PLANNED_MONTHS):
        month = add_months(detail_start, offset)
        start, end = month_bounds(month)
        plans.append(
            MonthPlan(
                month=month,
                partition_path=paths.request_partition(month),
                count_start=start,
                count_end=end,
            )
        )
    return plans


def main() -> int:
    root = Path(sys.argv[1] if len(sys.argv) > 1 else "data")
    paths = DataPaths(root)
    problems: list[str] = []

    try:
        checkpoint = Checkpoint.load(paths.state_dir / "checkpoint.json")
    except Exception as exc:
        print("FAIL: checkpoint unreadable:", exc)
        return 1
    if checkpoint is None:
        print("FAIL: no checkpoint at", paths.state_dir / "checkpoint.json")
        return 1

    print("backfill_status:", checkpoint.backfill_status)
    print("snapshot_status:", checkpoint.snapshot_status)
    print("detail_start:", checkpoint.detail_start)
    print("completed_months:", len(checkpoint.completed_months))
    print("catchup:", checkpoint.catchup_start, "->", checkpoint.catchup_end)
    print("watermark:", checkpoint.incremental_watermark)

    complete = checkpoint.backfill_status == "complete"
    plans = _planned_months(paths, checkpoint.detail_start)
    if not complete:
        problems.append("backfill is not complete")
    if checkpoint.snapshot_status != "complete":
        problems.append("snapshot is not complete")

    if complete:
        if len(checkpoint.completed_months) != PLANNED_MONTHS:
            problems.append(
                f"expected {PLANNED_MONTHS} completed months, found "
                f"{len(checkpoint.completed_months)}"
            )
        if checkpoint.incremental_watermark != checkpoint.catchup_end:
            problems.append("watermark does not equal catchup_end")
        try:
            _verify_complete_curated_state(
                paths,
                checkpoint,
                plans,
                HISTORY_START,
            )
        except Exception as exc:
            problems.append(f"curated state invalid: {exc}")
        else:
            print("curated state: all planned partitions and the snapshot parse")
    else:
        for key in checkpoint.completed_months:
            month = date.fromisoformat(f"{key}-01")
            path = paths.request_partition(month)
            if not path.is_file():
                problems.append(f"{key}: missing {path}")
                continue
            try:
                read_partition(path, month)
            except Exception as exc:
                problems.append(f"{key}: unreadable or invalid: {exc}")
            else:
                print(f"  {key}: schema and month OK")

    # Catch-up may add partitions for months after the planned range; any
    # other extra partition is stale or misnamed.
    planned_keys = {plan.month.strftime("%Y-%m") for plan in plans}
    last_planned = plans[-1].month
    for path in sorted(paths.requests_dir.glob("*.parquet")):
        key = path.stem
        try:
            month = date.fromisoformat(f"{key}-01")
        except ValueError:
            problems.append(f"{key}: not a YYYY-MM partition name")
            continue
        if key in planned_keys:
            continue
        if month <= last_planned:
            problems.append(
                f"{key}: extra partition is not planned "
                "(only later catch-up months may be added)"
            )
            continue
        try:
            read_partition(path, month)
        except Exception as exc:
            problems.append(f"{key}: extra partition unreadable or invalid: {exc}")
        else:
            print(f"  extra partition {key}: schema and month OK")

    if not paths.open_snapshot.is_file():
        problems.append("open snapshot is missing")
    else:
        try:
            snapshot = read_snapshot(
                paths, checkpoint.detail_start, HISTORY_START
            )
        except Exception as exc:
            problems.append(f"open snapshot invalid: {exc}")
        else:
            print("snapshot rows:", 0 if snapshot is None else len(snapshot))

    pattern = str(paths.requests_dir / "*.parquet")
    try:
        connection = duckdb.connect()
        try:
            rows, keys = connection.execute(
                "select count(*), count(distinct unique_key) "
                "from read_parquet(?)",
                [pattern],
            ).fetchone()
        finally:
            connection.close()
    except Exception as exc:
        problems.append(f"could not scan the request partitions: {exc}")
    else:
        print("detail rows:", rows, "distinct keys:", keys)
        if rows != keys:
            problems.append(
                f"{rows - keys} duplicate unique_key row(s) across partitions"
            )

    history_path = paths.state_dir / "runs.json"
    try:
        records = json.loads(history_path.read_text(encoding="utf-8"))
    except Exception as exc:
        problems.append(f"run history unreadable: {exc}")
    else:
        if not records:
            problems.append("run history is empty")
        else:
            last = records[-1]
            print("last run:", last.get("run_id"), last.get("status"))
            if last.get("status") != "succeeded":
                problems.append("last run is not succeeded")
            if last.get("errors"):
                print("last run errors:", last["errors"])
            running = [
                record.get("run_id")
                for record in records
                if record.get("status") == "running"
            ]
            if running:
                problems.append(
                    f"{len(running)} run record(s) still running: {running}"
                )
            if complete:
                start, end = checkpoint.catchup_start, checkpoint.catchup_end
                if start is None or end is None:
                    problems.append("complete checkpoint has no catch-up window")
                elif not end > start:
                    problems.append("complete checkpoint has an empty catch-up window")
                catchups = [
                    record
                    for record in records
                    if "catchup_expected_rows" in (record.get("counts") or {})
                ]
                if not catchups:
                    problems.append("no run record has catch-up counts")
                else:
                    catchup = catchups[-1]
                    if catchup.get("status") != "succeeded":
                        problems.append("most recent catch-up run did not succeed")
                    counts = catchup["counts"]
                    if not (
                        counts.get("catchup_expected_rows")
                        == counts.get("catchup_fetched_rows")
                        == counts.get("catchup_unique_ids")
                    ):
                        problems.append(
                            "catch-up counts differ: expected={} fetched={} unique={}".format(
                                counts.get("catchup_expected_rows"),
                                counts.get("catchup_fetched_rows"),
                                counts.get("catchup_unique_ids"),
                            )
                        )

    if problems:
        print("\nPROBLEMS:")
        for item in problems:
            print(" -", item)
        return 1
    print("\nOK: checkpoint, planned partitions, snapshot, keys, and last run agree")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
