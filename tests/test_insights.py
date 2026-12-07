from __future__ import annotations

import json
from datetime import date
from pathlib import Path

from nyc311.insights import build_insights
from nyc311.marts import build_mart_pack
from nyc311.quality import run_quality_checks
from phase3_support import NOW, make_row, make_store


def test_insights_are_backed_by_the_marts(tmp_path: Path, manifest: dict) -> None:
    rows = [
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
    paths = make_store(
        tmp_path,
        manifest,
        rows,
        snapshot_rows=[
            make_row(
                "snapshot",
                created="2024-06-01T10:00:00",
                agency="DOB",
                complaint_type="Elevator",
                borough="BROOKLYN",
            )
        ],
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
        min_n=1,
        quality_report=quality,
    )

    insights = build_insights(pack, quality, min_n=1)
    by_id = {item["id"]: item for item in insights}

    assert by_id["top_complaint_type"]["value"] == 3
    assert "Noise" in by_id["top_complaint_type"]["detail"]
    assert by_id["slowest_agency_median"]["value"] == 10.0
    assert "DOB" in by_id["slowest_agency_median"]["detail"]
    assert by_id["highest_agency_open_rate"]["value"] == 0.5
    assert by_id["long_open_backlog"]["value"] == 1
    assert by_id["peak_month"]["value"] == 5
    assert by_id["top_zip"]["value"] == 5
    assert "data_quality" not in by_id
    json.dumps(insights)


def test_insight_quality_warning_is_explicit(tmp_path: Path, manifest: dict) -> None:
    paths = make_store(
        tmp_path,
        manifest,
        [
            make_row(
                "negative",
                created="2026-11-02T10:00:00",
                closed="2026-11-01T10:00:00",
            )
        ],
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
        min_n=1,
        quality_report=quality,
    )

    insights = build_insights(pack, quality)
    quality_insight = next(
        item for item in insights if item["id"] == "data_quality"
    )

    assert quality_insight["value"] >= 1
    assert "warn" in quality_insight["detail"]
