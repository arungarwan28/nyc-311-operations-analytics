from __future__ import annotations

from datetime import datetime, timezone

import pandas as pd
import pytest

from nyc311.validate import (
    clean_page,
    dedupe_latest,
    normalize_rows,
    validate_batch,
)


def test_normalize_rows_types_and_derived_fields(
    sample_rows: list[dict], manifest: dict
) -> None:
    frame = normalize_rows(
        sample_rows,
        manifest["selected_fields"],
        ingested_at=datetime(2026, 11, 30, tzinfo=timezone.utc),
    )

    assert len(frame) == 5
    assert "socrata_id" in frame.columns
    assert "source_updated_at" in frame.columns
    assert frame["source_updated_at"].dt.tz is not None
    assert frame["created_date"].dt.tz is None
    assert frame["is_open"].sum() == 2
    assert frame["negative_duration"].sum() == 1
    assert frame["resolution_hours"].notna().sum() == 3


def test_dedupe_keeps_newest_source_version(
    sample_rows: list[dict], manifest: dict
) -> None:
    frame = normalize_rows(sample_rows, manifest["selected_fields"])
    deduped, removed = dedupe_latest(frame)

    assert removed == 1
    assert deduped["unique_key"].is_unique
    latest_1001 = deduped.loc[deduped["unique_key"] == "1001"].iloc[0]
    assert latest_1001["closed_date"] == pd.Timestamp("2026-11-22T09:00:00")
    assert latest_1001["socrata_id"] == "row-4"


def test_clean_page_reports_warnings_without_failing(
    sample_rows: list[dict], manifest: dict
) -> None:
    frame, result = clean_page(sample_rows, manifest["selected_fields"])

    assert result.ok
    assert result.rows_in == 5
    assert result.rows_out == 4
    assert result.duplicates_removed == 1
    assert result.open_rows == 2
    assert result.negative_durations == 1
    assert result.missing_created_date == 1
    assert len(frame) == 4


def test_clean_page_rejects_unparseable_local_timestamps(
    sample_rows: list[dict], manifest: dict
) -> None:
    bad_row = dict(sample_rows[0])
    bad_row["created_date"] = "not-a-date"
    bad_row[":id"] = "row-bad-date"
    bad_row[":updated_at"] = "2026-11-22T11:00:00.000"

    _, result = clean_page([bad_row], manifest["selected_fields"])

    assert not result.ok
    assert any("unparseable created_date" in error for error in result.errors)


def test_clean_page_rejects_unparseable_closed_date(
    sample_rows: list[dict], manifest: dict
) -> None:
    bad_row = dict(sample_rows[0])
    bad_row["closed_date"] = "not-a-date"
    bad_row[":id"] = "row-bad-closed-date"
    bad_row[":updated_at"] = "2026-11-22T11:00:00.000"

    _, result = clean_page([bad_row], manifest["selected_fields"])

    assert not result.ok
    assert any("unparseable closed_date" in error for error in result.errors)


def test_blank_local_timestamps_are_missing_not_malformed(
    sample_rows: list[dict], manifest: dict
) -> None:
    row = dict(sample_rows[0])
    row["closed_date"] = ""
    row["resolution_action_updated_date"] = "   "
    row[":id"] = "row-blank-dates"
    row[":updated_at"] = "2026-11-22T11:00:00.000"

    frame, result = clean_page([row], manifest["selected_fields"])

    assert result.ok
    assert pd.isna(frame.iloc[0]["closed_date"])
    assert pd.isna(frame.iloc[0]["resolution_action_updated_date"])
    assert not any("unparseable" in error for error in result.errors)


def test_null_unique_key_is_critical(
    sample_rows: list[dict], manifest: dict
) -> None:
    bad_row = dict(sample_rows[0])
    bad_row["unique_key"] = ""
    bad_row[":id"] = "row-bad"
    bad_row[":updated_at"] = "2026-11-22T11:00:00.000"

    _, result = clean_page(
        [bad_row, sample_rows[1]], manifest["selected_fields"]
    )

    assert not result.ok
    assert any("unique_key" in error for error in result.errors)


def test_missing_source_updated_at_fails(
    sample_rows: list[dict], manifest: dict
) -> None:
    frame = normalize_rows(sample_rows, manifest["selected_fields"])
    frame.loc[0, "source_updated_at"] = pd.NaT

    result = validate_batch(frame, rows_in=len(frame))

    assert not result.ok
    assert any(":updated_at" in error for error in result.errors)


def test_empty_frame_fails() -> None:
    frame = pd.DataFrame()

    result = validate_batch(frame, rows_in=0)

    assert not result.ok
    assert any("No rows" in error for error in result.errors)
