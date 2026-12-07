"""Build a synthetic 24-month store and publish the dashboard JSON.

This exists so the static dashboard and the analysis exports can be reviewed
without a live Phase 2 acceptance run.  Every row is generated here; the
published dashboard is marked ``demo: true`` and the site shows a banner.

    python scripts/build_demo_data.py

Options:

    --data-dir demo-data     synthetic store (ignored by Git)
    --out-dir site/data      published JSON read by site/
    --as-of 2026-12-03       analysis as-of date
"""

from __future__ import annotations

import argparse
import json
import random
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from nyc311.analysis import run_analysis  # noqa: E402
from nyc311.backfill_run import initialize_checkpoint  # noqa: E402
from nyc311.checkpoint import RunHistory, RunRecord  # noqa: E402
from nyc311.exports import atomic_write_json  # noqa: E402
from nyc311.paths import DataPaths  # noqa: E402
from nyc311.periods import add_months  # noqa: E402
from nyc311.schema import load_manifest  # noqa: E402
from nyc311.store import (  # noqa: E402
    atomic_write_parquet,
    replace_snapshot,
    upsert_partition,
)
from nyc311.validate import clean_page, normalize_rows  # noqa: E402

DETAIL_START = date(2024, 12, 1)
HISTORY_START = date(2020, 1, 1)
PLANNED_MONTHS = 24
SEED = 311
NOW = datetime(2026, 12, 3, 12, tzinfo=timezone.utc)
RUN_ID = "20261203T120000Z-demo0001"

AGENCIES = {
    "DSNY": (["Noise", "Dirty Condition", "Illegal Dumping"], 36.0),
    "NYPD": (["Noise - Residential", "Blocked Driveway", "Illegal Parking"], 28.0),
    "HPD": (["HEAT/HOT WATER", "Unsanitary Condition", "Plumbing"], 118.0),
    "DOT": (["Street Condition", "Traffic Signal Condition", "Sidewalk Condition"], 210.0),
    "DEP": (["Water Quality", "Sewer", "Air Quality"], 150.0),
    "DOB": (["Unsanitary Condition", "Elevator", "Building Condition"], 290.0),
}

# Shared complaint types plus a slower closure rate for DOT/DOB make the
# mix-adjusted comparison visible in the synthetic data.
CLOSE_FACTOR = {
    "DSNY": 1.0,
    "NYPD": 1.0,
    "HPD": 0.98,
    "DOT": 0.82,
    "DEP": 0.92,
    "DOB": 0.74,
}

BOROUGHS = {
    "MANHATTAN": ["10001", "10002", "10011", "10025", "10032"],
    "BROOKLYN": ["11201", "11205", "11215", "11221", "11234"],
    "QUEENS": ["11354", "11368", "11375", "11432", "11691"],
    "BRONX": ["10451", "10457", "10467", "10472", "10473"],
    "STATEN ISLAND": ["10301", "10304", "10306", "10312", "10314"],
}

WEIGHTS = {
    "DSNY": 0.26,
    "NYPD": 0.24,
    "HPD": 0.20,
    "DOT": 0.12,
    "DEP": 0.10,
    "DOB": 0.08,
}

MONTH_VOLUME = {
    1: 1.06, 2: 0.98, 3: 1.02, 4: 1.00, 5: 1.04, 6: 1.08,
    7: 1.12, 8: 1.05, 9: 0.97, 10: 0.99, 11: 1.01, 12: 0.96,
}


def _row(
    key: str,
    created: datetime,
    closed: datetime | None,
    agency: str,
    complaint_type: str,
    borough: str,
    incident_zip: str,
    board: str,
) -> dict[str, str]:
    return {
        ":id": key,
        ":updated_at": "2026-12-03T00:00:00.000",
        "unique_key": key,
        "created_date": created.strftime("%Y-%m-%dT%H:%M:%S"),
        "closed_date": closed.strftime("%Y-%m-%dT%H:%M:%S") if closed else None,
        "agency": agency,
        "complaint_type": complaint_type,
        "descriptor": complaint_type,
        "borough": borough,
        "status": "Closed" if closed else "Open",
        "incident_zip": incident_zip,
        "community_board": board,
        "resolution_action_updated_date": created.strftime("%Y-%m-%dT%H:%M:%S"),
        "latitude": "40.7",
        "longitude": "-74.0",
    }


def _detail_rows(rng: random.Random) -> list[dict[str, str]]:
    rows: list[dict[str, str]] = []
    counter = 0
    for offset in range(PLANNED_MONTHS):
        month = add_months(DETAIL_START, offset)
        months_before_as_of = (NOW.date().year - month.year) * 12 + (
            NOW.date().month - month.month
        )
        base_close = 0.94 if months_before_as_of > 8 else (
            0.82 if months_before_as_of > 3 else 0.55
        )
        volume = int(260 * MONTH_VOLUME[month.month] * rng.uniform(0.92, 1.08))
        for _ in range(volume):
            counter += 1
            agency = rng.choices(
                list(WEIGHTS), weights=[WEIGHTS[name] for name in WEIGHTS]
            )[0]
            close_probability = base_close * CLOSE_FACTOR[agency]
            complaint_type = rng.choice(AGENCIES[agency][0])
            borough = rng.choice(list(BOROUGHS))
            incident_zip = rng.choice(BOROUGHS[borough])
            board = f"{rng.randint(1, 18):02d} {borough.title()}"
            created = datetime(month.year, month.month, 1) + timedelta(
                days=rng.randint(0, 27), hours=rng.randint(0, 23)
            )
            closed = None
            if rng.random() < close_probability:
                mean_hours = AGENCIES[agency][1]
                hours = rng.expovariate(1.0 / mean_hours)
                if rng.random() < 0.004:
                    hours = -hours
                closed = created + timedelta(hours=hours)
            rows.append(
                _row(
                    f"demo-{counter:06d}",
                    created,
                    closed,
                    agency,
                    complaint_type,
                    borough,
                    incident_zip,
                    board,
                )
            )
    return rows


def _snapshot_rows(rng: random.Random) -> list[dict[str, str]]:
    rows: list[dict[str, str]] = []
    for index in range(320):
        agency = rng.choices(
            list(WEIGHTS), weights=[WEIGHTS[name] for name in WEIGHTS]
        )[0]
        borough = rng.choice(list(BOROUGHS))
        created = datetime(2023, 1, 1) + timedelta(
            days=rng.randint(0, 690), hours=rng.randint(0, 23)
        )
        rows.append(
            _row(
                f"demo-snapshot-{index:05d}",
                created,
                None,
                agency,
                rng.choice(AGENCIES[agency][0]),
                borough,
                rng.choice(BOROUGHS[borough]),
                f"{rng.randint(1, 18):02d} {borough.title()}",
            )
        )
    return rows


def build_store(data_root: Path, manifest: dict) -> DataPaths:
    rng = random.Random(SEED)
    paths = DataPaths(data_root)
    checkpoint = initialize_checkpoint(
        paths,
        dataset_id="erm2-nwe9",
        schema_hash="demo",
        detail_start=DETAIL_START,
        run_started_at=NOW,
    )
    planned = [add_months(DETAIL_START, offset) for offset in range(PLANNED_MONTHS)]
    for month in planned:
        checkpoint.mark_month_complete(month, updated_at=NOW)

    empty = normalize_rows([], manifest["selected_fields"], ingested_at=NOW)
    for month in planned:
        atomic_write_parquet(empty, paths.request_partition(month))

    snapshot = normalize_rows(
        _snapshot_rows(rng), manifest["selected_fields"], ingested_at=NOW
    )
    replace_snapshot(paths, snapshot, DETAIL_START, HISTORY_START)

    detail, result = clean_page(
        _detail_rows(rng), manifest["selected_fields"], ingested_at=NOW
    )
    if not result.ok:
        raise SystemExit("synthetic rows failed validation: " + "; ".join(result.errors))

    for month in planned:
        month_rows = detail.loc[
            (detail["created_date"].dt.year == month.year)
            & (detail["created_date"].dt.month == month.month)
        ]
        upsert_partition(paths, month, month_rows)

    checkpoint.mark_snapshot_complete(updated_at=NOW)
    checkpoint.mark_catchup(
        NOW - timedelta(hours=3), NOW - timedelta(hours=1), updated_at=NOW
    )
    checkpoint.mark_incremental(
        NOW - timedelta(hours=1), RUN_ID, updated_at=NOW
    )
    checkpoint.mark_backfill_complete(updated_at=NOW)
    checkpoint.save(paths.state_dir / "checkpoint.json")

    RunHistory(
        records=[
            RunRecord(
                run_id=RUN_ID,
                command="update",
                status="succeeded",
                started_at=NOW - timedelta(hours=1),
                finished_at=NOW,
                source_updated_at=NOW - timedelta(hours=1),
                counts={"detail_rows": int(len(detail))},
            )
        ]
    ).save(paths.state_dir / "runs.json")
    return paths


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=ROOT / "demo-data")
    parser.add_argument("--out-dir", type=Path, default=ROOT / "site" / "data")
    parser.add_argument("--as-of", type=date.fromisoformat, default=NOW.date())
    args = parser.parse_args(argv)

    manifest = load_manifest()
    paths = build_store(args.data_dir, manifest)
    result = run_analysis(
        paths,
        out_dir=args.out_dir,
        as_of=args.as_of,
        generated_at=NOW,
        min_n=30,
        top_n=10,
    )

    for name in ("dashboard.json", "status.json"):
        path = args.out_dir / name
        payload = json.loads(path.read_text(encoding="utf-8"))
        if name == "dashboard.json":
            payload["meta"]["demo"] = True
        payload["demo"] = True
        atomic_write_json(path, payload)

    print(
        json.dumps(
            {
                "mode": "demo",
                "detail_rows": result.marts.detail_rows,
                "snapshot_rows": result.marts.snapshot_rows,
                "quality_status": result.quality.status,
                "marts": {
                    name: mart.rows for name, mart in result.marts.by_name.items()
                },
                "out_dir": str(args.out_dir),
            },
            indent=2,
        )
    )
    print(
        "Synthetic demo data. Serve the site with: "
        f"python -m http.server 3000 --directory {ROOT / 'site'} --bind 0.0.0.0"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
