from __future__ import annotations

from datetime import date, datetime, timezone
from pathlib import Path

import pandas as pd
import pytest

from nyc311.marts import MART_COLUMNS, build_monthly_volume
from nyc311.paths import DataPaths
from nyc311.store import upsert_partition
from nyc311.validate import clean_page

NOW = datetime(2026, 12, 3, 12, tzinfo=timezone.utc)


def make_row(
    key: str,
    *,
    created: str,
    closed: str | None = None,
) -> dict:
    return {
        ":id": key,
        ":updated_at": "2026-12-03T00:00:00.000",
        "unique_key": key,
        "created_date": created,
        "closed_date": closed,
        "agency": "DSNY",
        "complaint_type": "Noise",
        "descriptor": "Loud",
        "borough": "MANHATTAN",
        "status": "Closed" if closed else "Open",
        "incident_zip": "10001",
        "community_board": "1",
        "resolution_action_updated_date": created,
        "latitude": "40.7",
        "longitude": "-74.0",
    }


def write_month(
    paths: DataPaths,
    manifest: dict,
    month: date,
    rows: list[dict],
) -> None:
    frame, result = clean_page(
        rows,
        manifest["selected_fields"],
        ingested_at=NOW,
    )
    assert result.ok, result.errors
    upsert_partition(paths, month, frame)


def test_monthly_volume_counts_open_and_closed_rows(
    tmp_path: Path,
    manifest: dict,
) -> None:
    paths = DataPaths(tmp_path / "data")
    write_month(
        paths,
        manifest,
        date(2026, 11, 1),
        [
            make_row("open", created="2026-11-02T10:00:00"),
            make_row(
                "closed",
                created="2026-11-03T10:00:00",
                closed="2026-11-04T10:00:00",
            ),
        ],
    )
    write_month(
        paths,
        manifest,
        date(2026, 12, 1),
        [make_row("december", created="2026-12-01T10:00:00")],
    )

    result = build_monthly_volume(paths, built_at=NOW)

    assert result.rows == 2
    assert result.population_rows == 3
    assert result.path.name == "monthly_volume.parquet"
    mart = pd.read_parquet(result.path)
    assert list(mart.columns) == list(MART_COLUMNS)
    assert len(mart) == 2

    november = mart.loc[mart["created_month"] == pd.Timestamp("2026-11-01")].iloc[0]
    assert november["requests"] == 2
    assert november["open_requests"] == 1
    assert november["closed_requests"] == 1
    assert november["open_share"] == pytest.approx(0.5)

    december = mart.loc[mart["created_month"] == pd.Timestamp("2026-12-01")].iloc[0]
    assert december["requests"] == 1
    assert december["open_requests"] == 1
    assert december["open_share"] == pytest.approx(1.0)


def test_monthly_volume_deduplicates_across_partitions(
    tmp_path: Path,
    manifest: dict,
) -> None:
    paths = DataPaths(tmp_path / "data")
    write_month(
        paths,
        manifest,
        date(2026, 11, 1),
        [make_row("same", created="2026-11-02T10:00:00")],
    )
    # The same key in a second partition is a store fault, but the mart must
    # still compute one row per request rather than double count it.
    write_month(
        paths,
        manifest,
        date(2026, 10, 1),
        [make_row("same", created="2026-10-02T10:00:00")],
    )

    result = build_monthly_volume(paths, built_at=NOW)

    mart = pd.read_parquet(result.path)
    assert result.population_rows == 1
    assert int(mart["requests"].sum()) == 1


def test_monthly_volume_is_empty_when_no_partitions_exist(
    tmp_path: Path,
) -> None:
    paths = DataPaths(tmp_path / "data")

    result = build_monthly_volume(paths, built_at=NOW)

    assert result.rows == 0
    assert result.population_rows == 0
    assert result.path.is_file()
    mart = pd.read_parquet(result.path)
    assert list(mart.columns) == list(MART_COLUMNS)
    assert mart.empty


def test_monthly_volume_requires_aware_build_time(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="timezone-aware"):
        build_monthly_volume(
            DataPaths(tmp_path / "data"),
            built_at=datetime(2026, 12, 3, 12),
        )
