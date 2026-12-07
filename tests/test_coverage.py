from __future__ import annotations

from datetime import date
from pathlib import Path

from nyc311.coverage import check_coverage, planned_detail_months
from phase3_support import DETAIL_START, make_row, make_store


def test_planned_months_are_twenty_four_contiguous_months() -> None:
    planned = planned_detail_months(DETAIL_START)

    assert len(planned) == 24
    assert planned[0] == "2024-12"
    assert planned[-1] == "2026-11"


def test_complete_store_allows_later_catchup_partition(
    tmp_path: Path, manifest: dict
) -> None:
    paths = make_store(
        tmp_path,
        manifest,
        [make_row("late", created="2026-12-02T10:00:00")],
    )

    report = check_coverage(
        paths, DETAIL_START, list(planned_detail_months(DETAIL_START))
    )

    assert report.ok is True
    assert report.extra_later == ("2026-12",)

    duplicates = check_coverage(paths, DETAIL_START, ["2024-12"] * 24)
    assert duplicates.ok is False
    assert any("duplicates" in problem for problem in duplicates.problems)


def test_accepted_shape_passes_and_missing_planned_month_fails(
    tmp_path: Path, manifest: dict
) -> None:
    paths = make_store(
        tmp_path,
        manifest,
        [make_row("late", created="2026-12-02T10:00:00")],
    )
    planned = planned_detail_months(DETAIL_START)

    ok = check_coverage(paths, DETAIL_START, list(planned))
    assert ok.ok is True
    assert ok.extra_later == ("2026-12",)

    paths.request_partition(date(2025, 1, 1)).unlink()
    missing = check_coverage(paths, DETAIL_START, list(planned))

    assert missing.ok is False
    assert missing.missing_planned == ("2025-01",)


def test_corrupt_planned_partition_fails_coverage(
    tmp_path: Path, manifest: dict
) -> None:
    paths = make_store(
        tmp_path,
        manifest,
        [make_row("late", created="2026-12-02T10:00:00")],
    )
    paths.request_partition(date(2025, 1, 1)).write_bytes(b"not parquet")

    report = check_coverage(
        paths, DETAIL_START, planned_detail_months(DETAIL_START)
    )

    assert report.ok is False
    assert any("2025-01" in problem for problem in report.problems)


def test_unexpected_partition_inside_planned_range_fails(
    tmp_path: Path, manifest: dict
) -> None:
    paths = make_store(
        tmp_path,
        manifest,
        [make_row("late", created="2026-12-02T10:00:00")],
    )
    # Put a valid named partition inside the planned range but outside the
    # fixed contiguous set by adding a pre-detail month.
    paths.request_partition(date(2024, 11, 1)).parent.mkdir(
        parents=True, exist_ok=True
    )
    source = paths.request_partition(date(2024, 12, 1))
    paths.request_partition(date(2024, 11, 1)).write_bytes(
        source.read_bytes()
    )

    report = check_coverage(
        paths, DETAIL_START, planned_detail_months(DETAIL_START)
    )

    assert report.ok is False
    assert "2024-11" in report.unexpected_partitions
