from __future__ import annotations

from datetime import date
from pathlib import Path

import pandas as pd
import pytest

from nyc311.errors import ValidationError
from nyc311.marts import build_mart_pack
from nyc311.quality import run_quality_checks
from phase3_support import NOW, make_row, make_store


def phase3_rows() -> list[dict[str, str]]:
    return [
        make_row(
            "a",
            created="2026-11-01T10:00:00",
            closed="2026-11-01T12:00:00",
            agency="DSNY",
            complaint_type="Noise",
            borough="MANHATTAN",
        ),
        make_row(
            "b",
            created="2026-11-02T10:00:00",
            closed="2026-11-02T14:00:00",
            agency="DSNY",
            complaint_type="Noise",
            borough="MANHATTAN",
        ),
        make_row(
            "c",
            created="2026-11-03T10:00:00",
            agency="DSNY",
            complaint_type="Noise",
            borough="MANHATTAN",
        ),
        make_row(
            "d",
            created="2026-11-04T10:00:00",
            closed="2026-11-04T20:00:00",
            agency="DOB",
            complaint_type="Elevator",
            borough="BROOKLYN",
        ),
        make_row(
            "e",
            created="2026-11-05T10:00:00",
            agency="DOB",
            complaint_type="Elevator",
            borough="BROOKLYN",
        ),
    ]


def snapshot_rows() -> list[dict[str, str]]:
    return [
        make_row(
            "snapshot",
            created="2024-06-01T10:00:00",
            agency="DOB",
            complaint_type="Elevator",
            borough="BROOKLYN",
        )
    ]


def test_build_pack_reconciles_marts_and_ages_the_open_population(
    tmp_path: Path, manifest: dict
) -> None:
    paths = make_store(
        tmp_path,
        manifest,
        phase3_rows(),
        snapshot_rows=snapshot_rows(),
    )
    quality = run_quality_checks(
        paths,
        detail_start=date(2024, 12, 1),
        history_start=date(2020, 1, 1),
        as_of=date(2026, 12, 3),
        generated_at=NOW,
        expected_months=["2026-11"],
    )

    pack = build_mart_pack(
        paths,
        as_of=date(2026, 12, 3),
        built_at=NOW,
        min_n=2,
        quality_report=quality,
    )

    assert len(pack.results) == 10
    assert pack.detail_rows == 5
    assert pack.snapshot_rows == 1
    assert pack.open_requests == 3

    resolution = pd.read_parquet(pack.resolution_summary.path)
    assert int(resolution["requests"].sum()) == 5
    assert int(resolution["open_requests"].sum()) == 2
    assert int(resolution["timed_closed"].sum()) == 3
    assert resolution["p50"].iloc[0] == pytest.approx(4.0)

    monthly = pd.read_parquet(pack.monthly_summary.path)
    assert len(monthly) == 1
    assert monthly["created_month"].iloc[0] == pd.Timestamp("2026-11-01")

    aging = pd.read_parquet(pack.open_aging.path)
    assert int(aging["open_requests"].sum()) == 3
    assert int(aging.loc[aging["age_band"] == "91+", "open_requests"].sum()) == 1
    assert aging["share_of_open"].sum() == pytest.approx(1.0)

    mix = pd.read_parquet(pack.complaint_mix.path)
    assert mix["share"].sum() == pytest.approx(1.0)

    assert len(pd.read_parquet(pack.data_quality.path)) == len(quality.checks)


def test_minimum_sample_suppresses_percentiles_without_hiding_counts(
    tmp_path: Path, manifest: dict
) -> None:
    paths = make_store(tmp_path, manifest, phase3_rows())

    pack = build_mart_pack(
        paths,
        as_of=date(2026, 12, 3),
        built_at=NOW,
        min_n=4,
    )

    resolution = pd.read_parquet(pack.resolution_summary.path)
    assert bool(resolution["insufficient_data"].iloc[0])
    assert pd.isna(resolution["p50"].iloc[0])
    assert pd.isna(resolution["p90"].iloc[0])
    assert int(resolution["requests"].iloc[0]) == 5
    assert int(resolution["timed_closed"].iloc[0]) == 3

    agency = pd.read_parquet(pack.agency_summary.path)
    assert agency["insufficient_data"].all()
    assert agency["p50"].isna().all()


def test_mature_cohort_publishes_a_30_day_rate(
    tmp_path: Path, manifest: dict
) -> None:
    paths = make_store(
        tmp_path,
        manifest,
        [
            make_row(
                "old",
                created="2026-09-01T10:00:00",
                closed="2026-09-02T10:00:00",
            ),
            make_row("new", created="2026-11-20T10:00:00"),
        ],
    )

    pack = build_mart_pack(
        paths,
        as_of=date(2026, 12, 3),
        built_at=NOW,
        min_n=1,
    )

    monthly = pd.read_parquet(pack.monthly_summary.path).set_index(
        "created_month"
    )
    old = monthly.loc[pd.Timestamp("2026-09-01")]
    new = monthly.loc[pd.Timestamp("2026-11-01")]
    assert bool(old["mature_30d"]) is True
    assert int(old["closed_within_30d"]) == 1
    assert old["closed_30d_rate"] == pytest.approx(1.0)
    assert bool(new["mature_30d"]) is False
    assert pd.isna(new["closed_30d_rate"])


def test_agency_open_rate_is_compared_with_its_complaint_mix(
    tmp_path: Path, manifest: dict
) -> None:
    rows = [
        make_row("ax1", created="2026-11-01T10:00:00", agency="A", complaint_type="X"),
        make_row("ax2", created="2026-11-02T10:00:00", agency="A", complaint_type="X"),
        make_row(
            "ay1",
            created="2026-11-03T10:00:00",
            closed="2026-11-03T12:00:00",
            agency="A",
            complaint_type="Y",
        ),
        make_row(
            "ay2",
            created="2026-11-04T10:00:00",
            closed="2026-11-04T12:00:00",
            agency="A",
            complaint_type="Y",
        ),
        make_row(
            "bx1",
            created="2026-11-05T10:00:00",
            closed="2026-11-05T12:00:00",
            agency="B",
            complaint_type="X",
        ),
        make_row(
            "bx2",
            created="2026-11-06T10:00:00",
            closed="2026-11-06T12:00:00",
            agency="B",
            complaint_type="X",
        ),
        make_row(
            "by1",
            created="2026-11-07T10:00:00",
            closed="2026-11-07T12:00:00",
            agency="B",
            complaint_type="Y",
        ),
        make_row(
            "by2",
            created="2026-11-08T10:00:00",
            closed="2026-11-08T12:00:00",
            agency="B",
            complaint_type="Y",
        ),
    ]
    paths = make_store(tmp_path, manifest, rows)

    pack = build_mart_pack(
        paths,
        as_of=date(2026, 12, 3),
        built_at=NOW,
        min_n=1,
    )

    agencies = pd.read_parquet(pack.agency_summary.path).set_index("agency")
    assert agencies.loc["A", "open_rate"] == pytest.approx(0.5)
    assert agencies.loc["A", "expected_open_rate"] == pytest.approx(0.25)
    assert agencies.loc["A", "open_rate_gap_vs_mix"] == pytest.approx(0.25)
    assert agencies.loc["B", "expected_open_rate"] == pytest.approx(0.25)

    boroughs = pd.read_parquet(pack.borough_summary.path).set_index("borough")
    assert boroughs.loc["MANHATTAN", "open_rate"] == pytest.approx(0.25)
    assert boroughs.loc["MANHATTAN", "expected_open_rate"] == pytest.approx(
        0.25
    )
    assert boroughs.loc["MANHATTAN", "open_rate_gap_vs_mix"] == pytest.approx(
        0.0
    )


def test_pack_requires_the_open_snapshot(
    tmp_path: Path, manifest: dict
) -> None:
    paths = make_store(
        tmp_path,
        manifest,
        [make_row("one", created="2026-11-02T10:00:00")],
    )
    paths.open_snapshot.unlink()

    with pytest.raises(ValidationError, match="open snapshot"):
        build_mart_pack(
            paths,
            as_of=date(2026, 12, 3),
            built_at=NOW,
            min_n=1,
        )


def test_pack_requires_detail_and_a_positive_minimum(tmp_path: Path) -> None:
    from nyc311.paths import DataPaths

    with pytest.raises(ValueError, match="min_n"):
        build_mart_pack(
            DataPaths(tmp_path / "empty"),
            as_of=date(2026, 12, 3),
            built_at=NOW,
            min_n=0,
        )
