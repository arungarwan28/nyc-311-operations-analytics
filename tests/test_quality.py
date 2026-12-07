from __future__ import annotations

from datetime import date
from pathlib import Path

from nyc311.quality import QUALITY_COLUMNS, QualityCheck, quality_frame, run_quality_checks
from phase3_support import NOW, make_row, make_store


def test_quality_flags_negative_future_and_missing_fields(
    tmp_path: Path, manifest: dict
) -> None:
    rows = [
        make_row(
            "negative",
            created="2026-11-02T10:00:00",
            closed="2026-11-01T10:00:00",
        ),
        make_row(
            "missing-borough",
            created="2026-11-03T10:00:00",
            borough="",
        ),
        make_row(
            "future",
            created="2026-12-10T10:00:00",
        ),
        make_row(
            "same-day",
            created="2026-12-03T10:00:00",
        ),
    ]
    paths = make_store(tmp_path, manifest, rows)

    report = run_quality_checks(
        paths,
        detail_start=date(2024, 12, 1),
        history_start=date(2020, 1, 1),
        as_of=date(2026, 12, 3),
        generated_at=NOW,
        expected_months=["2026-11", "2026-12"],
    )

    checks = {check.check: check for check in report.checks}
    assert checks["negative_durations"].count == 1
    assert checks["missing_borough"].count == 1
    assert checks["future_created_dates"].count == 1
    assert checks["missing_partitions"].count == 0
    assert report.status == "warn"
    assert report.warnings


def test_missing_completed_month_is_a_critical_failure(
    tmp_path: Path, manifest: dict
) -> None:
    paths = make_store(
        tmp_path,
        manifest,
        [make_row("one", created="2026-11-02T10:00:00")],
    )
    paths.request_partition(date(2025, 1, 1)).unlink()

    report = run_quality_checks(
        paths,
        detail_start=date(2024, 12, 1),
        history_start=date(2020, 1, 1),
        as_of=date(2026, 12, 3),
        generated_at=NOW,
        expected_months=["2025-01"],
    )

    missing = next(check for check in report.checks if check.check == "missing_partitions")
    assert missing.count == 1
    assert missing.status == "fail"
    assert report.status == "fail"


def test_quality_frame_has_the_declared_schema(tmp_path: Path, manifest: dict) -> None:
    paths = make_store(
        tmp_path,
        manifest,
        [make_row("one", created="2026-11-02T10:00:00")],
    )
    report = run_quality_checks(
        paths,
        detail_start=date(2024, 12, 1),
        history_start=date(2020, 1, 1),
        as_of=date(2026, 12, 3),
        generated_at=NOW,
        expected_months=["2026-11"],
    )

    frame = quality_frame(report)

    assert list(frame.columns) == list(QUALITY_COLUMNS)
    assert len(frame) == len(report.checks)
    assert frame["count"].dtype == "int64"
    assert frame["as_of"].notna().all()


def test_check_status_distinguishes_warning_and_critical() -> None:
    warning = QualityCheck(
        check="w",
        label="Warning",
        severity="warning",
        count=1,
        denominator=10,
        share=0.1,
        detail="warning detail",
    )
    critical = QualityCheck(
        check="c",
        label="Critical",
        severity="critical",
        count=1,
        denominator=10,
        share=0.1,
        detail="critical detail",
    )

    assert warning.status == "warn"
    assert critical.status == "fail"
