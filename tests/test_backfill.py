from __future__ import annotations

from datetime import date, datetime, timezone
from pathlib import Path

import pytest

from nyc311.backfill import (
    DEFAULT_BACKFILL_MONTHS,
    HISTORY_START,
    plan_backfill,
    validate_full_backfill_shape,
)

AS_OF = date(2026, 11, 30)
RUN_AT = datetime(2026, 11, 30, 15, 0, tzinfo=timezone.utc)


def make_plan(tmp_path: Path):
    return plan_backfill(
        "erm2-nwe9",
        AS_OF,
        RUN_AT,
        data_root=tmp_path / "data",
    )


def test_plan_has_24_months_and_fixed_windows(tmp_path: Path) -> None:
    plan = make_plan(tmp_path)

    assert len(plan.months) == DEFAULT_BACKFILL_MONTHS
    assert plan.detail_start == date(2024, 12, 1)
    assert plan.detail_end_nyc == datetime(2026, 11, 30, 10, 0)
    assert plan.snapshot_cutoff_nyc == datetime(2024, 12, 1)
    assert plan.snapshot_month_count == 59
    assert plan.history_start == HISTORY_START
    assert plan.months[0].month == date(2024, 12, 1)
    assert plan.months[-1].month == date(2026, 11, 1)
    assert plan.months[0].count_start == datetime(2024, 12, 1)
    assert plan.months[0].count_end == datetime(2025, 1, 1)
    assert plan.months[-2].count_end == datetime(2026, 11, 1)
    assert plan.months[-1].count_end == plan.detail_end_nyc
    assert plan.months[-1].partition_path == (
        tmp_path / "data" / "curated" / "requests" / "2026-11.parquet"
    )


def test_plan_serializes_as_no_write_dry_run(tmp_path: Path) -> None:
    payload = make_plan(tmp_path).to_dict()

    assert payload["mode"] == "dry_run"
    assert payload["writes"] is False
    assert payload["month_count"] == 24
    assert payload["snapshot_month_count"] == 59
    assert len(payload["snapshot_months"]) == 59
    assert payload["snapshot_months"][0] == "2020-01"
    assert payload["snapshot_months"][-1] == "2024-11"
    assert payload["snapshot_path"].endswith(
        "data/curated/open_requests.parquet"
    )
    assert len(payload["months"]) == 24
    assert payload["months"][0]["month"] == "2024-12"
    assert payload["checkpoint_path"].endswith(
        "data/state/checkpoint.json"
    )
    assert "backfill --dry-run" in payload["expected_commands"][0]


def test_planner_makes_no_files(tmp_path: Path) -> None:
    make_plan(tmp_path)

    assert not list(tmp_path.iterdir())


def test_plan_uses_nyc_date_at_utc_boundary(tmp_path: Path) -> None:
    plan = plan_backfill(
        "erm2-nwe9",
        date(2026, 11, 30),
        datetime(2026, 12, 1, 2, 0, tzinfo=timezone.utc),
        months=2,
        data_root=tmp_path,
    )

    assert plan.detail_end_nyc == datetime(2026, 11, 30, 21, 0)
    assert plan.months[-1].count_end == plan.detail_end_nyc


@pytest.mark.parametrize("months", [0, -1, 121])
def test_plan_rejects_invalid_month_count(
    tmp_path: Path, months: int
) -> None:
    with pytest.raises(ValueError, match="between 1 and 120"):
        plan_backfill("erm2-nwe9", AS_OF, RUN_AT, months=months, data_root=tmp_path)


def test_plan_rejects_more_months_than_history_allows(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="between 1 and 82"):
        plan_backfill("erm2-nwe9", AS_OF, RUN_AT, months=83, data_root=tmp_path)


def test_expected_command_quotes_data_path(tmp_path: Path) -> None:
    plan = plan_backfill(
        "erm2-nwe9",
        AS_OF,
        RUN_AT,
        months=2,
        data_root=tmp_path / "data with spaces",
    )

    assert "data with spaces" in plan.expected_commands[0]
    assert "'" in plan.expected_commands[0]


def test_plan_rejects_naive_run_start(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="timezone-aware"):
        plan_backfill(
            "erm2-nwe9",
            AS_OF,
            datetime(2026, 11, 30, 15, 0),
            data_root=tmp_path,
        )


def test_plan_rejects_run_before_as_of_month(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="as-of month"):
        plan_backfill(
            "erm2-nwe9",
            AS_OF,
            datetime(2026, 10, 31, 23, 0, tzinfo=timezone.utc),
            data_root=tmp_path,
        )


def test_plan_rejects_run_before_planned_window(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="after detail_start"):
        plan_backfill(
            "erm2-nwe9",
            date(2024, 12, 1),
            datetime(2024, 11, 30, 23, 0, tzinfo=timezone.utc),
            months=1,
            data_root=tmp_path,
        )


def test_full_shape_accepts_the_approved_plan(tmp_path: Path) -> None:
    plan = make_plan(tmp_path)

    validate_full_backfill_shape(
        plan.months,
        plan.detail_start,
        plan.history_start,
    )


def test_full_shape_rejects_partial_months(tmp_path: Path) -> None:
    plan = make_plan(tmp_path)

    with pytest.raises(ValueError, match="exactly 24"):
        validate_full_backfill_shape(
            plan.months[:-1],
            plan.detail_start,
            plan.history_start,
        )


def test_full_shape_rejects_non_approved_history_start(tmp_path: Path) -> None:
    plan = make_plan(tmp_path)

    with pytest.raises(ValueError, match="approved"):
        validate_full_backfill_shape(
            plan.months,
            plan.detail_start,
            date(2024, 1, 1),
        )
