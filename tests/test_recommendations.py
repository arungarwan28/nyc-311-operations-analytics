from __future__ import annotations

from datetime import date
from pathlib import Path

from nyc311.marts import build_mart_pack
from nyc311.quality import run_quality_checks
from nyc311.recommendations import build_recommendations
from phase3_support import NOW, make_row, make_store


def _pack(paths):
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
    return quality, pack


def test_recommendations_follow_the_mart_values(
    tmp_path: Path, manifest: dict
) -> None:
    rows = [
        make_row(
            f"closed-{index}",
            created="2026-11-01T10:00:00",
            closed="2026-11-01T18:00:00",
            agency="HPD",
            complaint_type="Noise",
            borough="MANHATTAN",
            incident_zip="10001",
        )
        for index in range(30)
    ]
    rows += [
        make_row(
            f"open-{index}",
            created="2026-11-02T10:00:00",
            agency="DSNY",
            complaint_type="Noise",
            borough="BROOKLYN",
            incident_zip="11201",
        )
        for index in range(5)
    ]
    paths = make_store(
        tmp_path,
        manifest,
        rows,
        snapshot_rows=[
            make_row(
                f"snapshot-{index}",
                created="2024-01-01T10:00:00",
                agency="DOT",
                complaint_type="Street Condition",
                borough="QUEENS",
                incident_zip="11354",
            )
            for index in range(3)
        ],
    )
    quality, pack = _pack(paths)

    recommendations = build_recommendations(pack, quality, min_n=1)

    ids = [item["id"] for item in recommendations]
    assert ids == list(dict.fromkeys(ids))
    assert "mix_adjusted_agency_open_rate" in ids
    assert "long_open_backlog" in ids
    assert all(item["priority"] in {"high", "medium", "low"} for item in recommendations)
    assert all(item["evidence"] and item["caveat"] for item in recommendations)
    priorities = [item["priority"] for item in recommendations]
    order = {"high": 0, "medium": 1, "low": 2}
    assert priorities == sorted(priorities, key=order.get)
    agency = next(
        item for item in recommendations
        if item["id"] == "mix_adjusted_agency_open_rate"
    )
    assert "DSNY" in agency["evidence"]
    assert agency["value"] >= 0.05


def test_recommendations_are_empty_for_a_clean_store(
    tmp_path: Path, manifest: dict
) -> None:
    rows = [
        make_row(
            f"closed-{index}",
            created="2026-11-01T10:00:00",
            closed="2026-11-01T12:00:00",
            agency="DSNY",
            complaint_type="Noise",
            borough="MANHATTAN",
            incident_zip="10001",
        )
        for index in range(10)
    ]
    paths = make_store(tmp_path, manifest, rows)
    quality, pack = _pack(paths)

    assert quality.status == "pass"
    assert build_recommendations(pack, quality, min_n=1) == []
