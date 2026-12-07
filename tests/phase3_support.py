"""Shared fixtures for the Phase 3 tests."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from nyc311.backfill_run import initialize_checkpoint
from nyc311.checkpoint import RunHistory, RunRecord
from nyc311.paths import DataPaths
from nyc311.periods import add_months
from nyc311.store import (
    atomic_write_parquet,
    replace_snapshot,
    upsert_partition,
)
from nyc311.validate import clean_page, normalize_rows

NOW = datetime(2026, 12, 3, 12, tzinfo=timezone.utc)
DETAIL_START = date(2024, 12, 1)
HISTORY_START = date(2020, 1, 1)
PLANNED_MONTHS = 24
RUN_ID = "20261203T120000Z-aaaaaaaa"


def make_row(
    key: str,
    *,
    created: str,
    closed: str | None = None,
    agency: str = "DSNY",
    complaint_type: str = "Noise",
    borough: str = "MANHATTAN",
    incident_zip: str = "10001",
    community_board: str = "1",
) -> dict[str, str]:
    return {
        ":id": key,
        ":updated_at": "2026-12-03T00:00:00.000",
        "unique_key": key,
        "created_date": created,
        "closed_date": closed,
        "agency": agency,
        "complaint_type": complaint_type,
        "descriptor": "Loud",
        "borough": borough,
        "status": "Closed" if closed else "Open",
        "incident_zip": incident_zip,
        "community_board": community_board,
        "resolution_action_updated_date": created,
        "latitude": "40.7",
        "longitude": "-74.0",
    }


def make_store(
    root: Path,
    manifest: dict,
    rows: list[dict[str, str]],
    *,
    snapshot_rows: list[dict[str, str]] | None = None,
    history: list[RunRecord] | None = None,
) -> DataPaths:
    """Create a complete checkpoint/store with one partition per row month."""

    paths = DataPaths(root / "data")
    checkpoint = initialize_checkpoint(
        paths,
        dataset_id="erm2-nwe9",
        schema_hash="hash",
        detail_start=DETAIL_START,
        run_started_at=NOW,
    )

    planned = [add_months(DETAIL_START, offset) for offset in range(PLANNED_MONTHS)]
    for month in planned:
        checkpoint.mark_month_complete(month, updated_at=NOW)

    months = sorted(
        {
            date(
                int(row["created_date"][:4]),
                int(row["created_date"][5:7]),
                1,
            )
            for row in rows
        }
    )
    checkpoint.mark_snapshot_complete(updated_at=NOW)
    checkpoint.mark_catchup(
        NOW - timedelta(hours=2),
        NOW - timedelta(hours=1),
        updated_at=NOW,
    )
    checkpoint.mark_incremental(
        NOW - timedelta(hours=1),
        RUN_ID,
        updated_at=NOW,
    )
    checkpoint.mark_backfill_complete(updated_at=NOW)
    checkpoint.save(paths.state_dir / "checkpoint.json")

    empty = normalize_rows(
        [],
        manifest["selected_fields"],
        ingested_at=NOW,
    )
    for month in planned:
        atomic_write_parquet(empty, paths.request_partition(month))

    snapshot_frame = normalize_rows(
        snapshot_rows or [],
        manifest["selected_fields"],
        ingested_at=NOW,
    )
    replace_snapshot(paths, snapshot_frame, DETAIL_START, HISTORY_START)

    detail, detail_result = clean_page(
        rows,
        manifest["selected_fields"],
        ingested_at=NOW,
    )
    assert detail_result.ok, detail_result.errors
    for month in months:
        month_rows = detail.loc[
            (detail["created_date"].dt.year == month.year)
            & (detail["created_date"].dt.month == month.month)
        ]
        upsert_partition(paths, month, month_rows)

    if history is not None:
        RunHistory(records=history).save(paths.state_dir / "runs.json")
    return paths


def success_record(
    *,
    run_id: str = RUN_ID,
    command: str = "update",
    finished_at: datetime | None = None,
    source_updated_at: datetime | None = None,
) -> RunRecord:
    return RunRecord(
        run_id=run_id,
        command=command,
        status="succeeded",
        started_at=(finished_at or NOW) - timedelta(hours=1),
        finished_at=finished_at or NOW,
        source_updated_at=source_updated_at or (NOW - timedelta(hours=1)),
        counts={"detail_rows": 1},
    )


def failed_record(*, run_id: str = "20261203T130000Z-bbbbbbbb") -> RunRecord:
    return RunRecord(
        run_id=run_id,
        command="update",
        status="failed",
        started_at=NOW + timedelta(hours=1),
        finished_at=NOW + timedelta(hours=2),
        errors=["IngestError: source unavailable"],
    )

