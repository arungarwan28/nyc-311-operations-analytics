from __future__ import annotations

from datetime import date, datetime, timezone
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq
import pytest

from nyc311.errors import ValidationError
from nyc311.store import (
    CANONICAL_COLUMNS,
    DataPaths,
    apply_changes,
    atomic_write_parquet,
    merge_latest,
    read_partition,
    read_snapshot,
    replace_snapshot,
    upsert_partition,
    validate_frame,
)
from nyc311.validate import clean_page

MONTH = date(2026, 11, 1)


def clean_rows(
    rows: list[dict],
    manifest: dict,
    ingested_at: datetime,
) -> pd.DataFrame:
    frame, result = clean_page(
        rows,
        manifest["selected_fields"],
        ingested_at=ingested_at,
    )
    assert result.ok, result.errors
    assert frame["created_date"].notna().all()
    return frame


def clean_all_rows(
    rows: list[dict],
    manifest: dict,
    ingested_at: datetime,
) -> pd.DataFrame:
    frame, result = clean_page(
        rows,
        manifest["selected_fields"],
        ingested_at=ingested_at,
    )
    assert result.ok, result.errors
    return frame


def pre_window_open_row(sample_rows: list[dict]) -> dict:
    row = dict(sample_rows[1])
    row.update(
        {
            "unique_key": "2001",
            ":id": "pre-open",
            ":updated_at": "2026-10-15T12:00:00.000",
            "created_date": "2026-10-15T09:00:00.000",
            "closed_date": None,
        }
    )
    return row


def pre_window_closed_row(sample_rows: list[dict]) -> dict:
    row = dict(sample_rows[0])
    row.update(
        {
            "unique_key": "2002",
            ":id": "pre-closed",
            ":updated_at": "2026-10-15T12:00:00.000",
            "created_date": "2026-10-15T09:00:00.000",
        }
    )
    return row


def frame_from_rows(
    rows: list[dict],
    manifest: dict,
    ingested_at: datetime,
) -> pd.DataFrame:
    return clean_rows(
        [row for row in rows if row.get("created_date") is not None],
        manifest,
        ingested_at,
    )


def updated_row(row: dict, *, updated_at: str, row_id: str) -> dict:
    result = dict(row)
    result[":updated_at"] = updated_at
    result[":id"] = row_id
    return result


def test_data_paths_use_monthly_partition_keys(tmp_path: Path) -> None:
    paths = DataPaths(tmp_path / "data")

    assert paths.request_partition(date(2026, 11, 30)) == (
        tmp_path / "data" / "curated" / "requests" / "2026-11.parquet"
    )
    assert paths.open_snapshot == (
        tmp_path / "data" / "curated" / "open_requests.parquet"
    )
    assert paths.quarantine.name == "missing_created_date.parquet"


def test_upsert_partition_writes_and_updates_newest_version(
    tmp_path: Path,
    manifest: dict,
    sample_rows: list[dict],
) -> None:
    paths = DataPaths(tmp_path / "data")
    original = frame_from_rows(
        sample_rows[:3],
        manifest,
        datetime(2026, 11, 22, 12, tzinfo=timezone.utc),
    )

    first = upsert_partition(paths, MONTH, original)

    assert first.rows_before == 0
    assert first.rows_incoming == 3
    assert first.rows_after == 3
    assert first.path.exists()

    newer_row = updated_row(
        sample_rows[0],
        updated_at="2026-11-23T12:00:00.000",
        row_id="row-1-newer",
    )
    newer = frame_from_rows(
        [newer_row],
        manifest,
        datetime(2026, 11, 23, 12, tzinfo=timezone.utc),
    )
    second = upsert_partition(paths, MONTH, newer)

    stored = pd.read_parquet(first.path)
    stored_row = stored.loc[stored["unique_key"] == "1001"].iloc[0]
    assert second.rows_before == 3
    assert second.rows_incoming == 1
    assert second.rows_after == 3
    assert second.rows_collapsed == 1
    assert len(stored) == 3
    assert stored_row["socrata_id"] == "row-1-newer"
    assert stored["unique_key"].is_unique


def test_upsert_partition_ignores_older_version(
    tmp_path: Path,
    manifest: dict,
    sample_rows: list[dict],
) -> None:
    paths = DataPaths(tmp_path / "data")
    current = updated_row(
        sample_rows[0],
        updated_at="2026-11-24T12:00:00.000",
        row_id="row-current",
    )
    older = updated_row(
        sample_rows[0],
        updated_at="2026-11-23T12:00:00.000",
        row_id="row-older",
    )
    current_frame = frame_from_rows(
        [current],
        manifest,
        datetime(2026, 11, 24, 12, tzinfo=timezone.utc),
    )
    older_frame = frame_from_rows(
        [older],
        manifest,
        datetime(2026, 11, 24, 13, tzinfo=timezone.utc),
    )

    upsert_partition(paths, MONTH, current_frame)
    result = upsert_partition(paths, MONTH, older_frame)

    stored = pd.read_parquet(result.path)
    assert len(stored) == 1
    assert stored.loc[0, "socrata_id"] == "row-current"
    assert result.rows_collapsed == 1


def test_upsert_partition_is_idempotent(
    tmp_path: Path,
    manifest: dict,
    sample_rows: list[dict],
) -> None:
    paths = DataPaths(tmp_path / "data")
    frame = frame_from_rows(
        sample_rows[:2],
        manifest,
        datetime(2026, 11, 22, 12, tzinfo=timezone.utc),
    )

    upsert_partition(paths, MONTH, frame)
    result = upsert_partition(paths, MONTH, frame)

    assert result.rows_before == 2
    assert result.rows_after == 2
    assert len(pd.read_parquet(result.path)) == 2


def test_upsert_partition_uses_ingest_time_as_tiebreaker(
    tmp_path: Path,
    manifest: dict,
    sample_rows: list[dict],
) -> None:
    paths = DataPaths(tmp_path / "data")
    existing = frame_from_rows(
        [sample_rows[0]],
        manifest,
        datetime(2026, 11, 22, 12, tzinfo=timezone.utc),
    )
    incoming = existing.copy()
    incoming["socrata_id"] = "row-1-later-ingest"
    incoming["_ingested_at"] = pd.Timestamp("2026-11-22T13:00:00Z")

    upsert_partition(paths, MONTH, existing)
    result = upsert_partition(paths, MONTH, incoming)

    stored = pd.read_parquet(result.path)
    assert stored.loc[0, "socrata_id"] == "row-1-later-ingest"


def test_upsert_partition_rejects_rows_outside_the_partition_month(
    tmp_path: Path,
    manifest: dict,
    sample_rows: list[dict],
) -> None:
    frame = frame_from_rows(
        [sample_rows[0]],
        manifest,
        datetime(2026, 11, 22, 12, tzinfo=timezone.utc),
    )
    frame["created_date"] = pd.Timestamp("2026-12-01T08:00:00")

    with pytest.raises(ValidationError, match="do not belong to 2026-11"):
        upsert_partition(DataPaths(tmp_path / "data"), MONTH, frame)


def test_upsert_partition_rejects_missing_created_date(
    tmp_path: Path,
    manifest: dict,
    sample_rows: list[dict],
) -> None:
    frame = frame_from_rows(
        [sample_rows[0]],
        manifest,
        datetime(2026, 11, 22, 12, tzinfo=timezone.utc),
    )
    frame["created_date"] = pd.NaT

    with pytest.raises(ValidationError, match="missing created_date"):
        upsert_partition(DataPaths(tmp_path / "data"), MONTH, frame)


def test_upsert_partition_rejects_missing_unique_key(
    tmp_path: Path,
    manifest: dict,
    sample_rows: list[dict],
) -> None:
    frame = frame_from_rows(
        [sample_rows[0]],
        manifest,
        datetime(2026, 11, 22, 12, tzinfo=timezone.utc),
    )
    frame["unique_key"] = pd.NA

    with pytest.raises(ValidationError, match="null/blank unique_key"):
        upsert_partition(DataPaths(tmp_path / "data"), MONTH, frame)


def test_validate_frame_rejects_wrong_schema(
    manifest: dict, sample_rows: list[dict]
) -> None:
    frame = frame_from_rows(
        [sample_rows[0]],
        manifest,
        datetime(2026, 11, 22, 12, tzinfo=timezone.utc),
    )

    with pytest.raises(ValueError, match="canonical partition schema"):
        validate_frame(frame.drop(columns=["descriptor"]))


def test_upsert_partition_rejects_wrong_dtype_without_writing(
    tmp_path: Path,
    manifest: dict,
    sample_rows: list[dict],
) -> None:
    paths = DataPaths(tmp_path / "data")
    frame = frame_from_rows(
        [sample_rows[0]],
        manifest,
        datetime(2026, 11, 22, 12, tzinfo=timezone.utc),
    )
    frame["latitude"] = frame["latitude"].astype("string")

    with pytest.raises(ValidationError, match="latitude must be float"):
        upsert_partition(paths, MONTH, frame)

    assert not paths.request_partition(MONTH).exists()


def test_upsert_partition_rejects_duplicate_keys(
    tmp_path: Path,
    manifest: dict,
    sample_rows: list[dict],
) -> None:
    paths = DataPaths(tmp_path / "data")
    frame = frame_from_rows(
        [sample_rows[0]],
        manifest,
        datetime(2026, 11, 22, 12, tzinfo=timezone.utc),
    )
    duplicate = pd.concat([frame, frame], ignore_index=True)

    with pytest.raises(ValidationError, match="duplicate unique_key"):
        upsert_partition(paths, MONTH, duplicate)

    assert not paths.request_partition(MONTH).exists()


def test_upsert_partition_rejects_existing_wrong_month(
    tmp_path: Path,
    manifest: dict,
    sample_rows: list[dict],
) -> None:
    paths = DataPaths(tmp_path / "data")
    wrong_month = frame_from_rows(
        [sample_rows[1]],
        manifest,
        datetime(2026, 11, 22, 12, tzinfo=timezone.utc),
    )
    wrong_month["created_date"] = pd.Timestamp("2026-12-01T09:00:00")
    path = paths.request_partition(MONTH)
    atomic_write_parquet(wrong_month, path)
    old_bytes = path.read_bytes()

    incoming = frame_from_rows(
        [sample_rows[0]],
        manifest,
        datetime(2026, 11, 22, 13, tzinfo=timezone.utc),
    )

    with pytest.raises(ValidationError, match="do not belong to 2026-11"):
        upsert_partition(paths, MONTH, incoming)

    assert path.read_bytes() == old_bytes


def test_validate_frame_rejects_inconsistent_is_open(
    manifest: dict, sample_rows: list[dict]
) -> None:
    frame = frame_from_rows(
        [sample_rows[0]],
        manifest,
        datetime(2026, 11, 22, 12, tzinfo=timezone.utc),
    )
    frame["is_open"] = True

    with pytest.raises(ValidationError, match="is_open/closed_date"):
        validate_frame(frame)


@pytest.mark.parametrize("column", ["is_open", "negative_duration"])
def test_validate_frame_rejects_nullable_booleans(
    manifest: dict, sample_rows: list[dict], column: str
) -> None:
    frame = frame_from_rows(
        [sample_rows[0]],
        manifest,
        datetime(2026, 11, 22, 12, tzinfo=timezone.utc),
    )
    frame[column] = pd.array([pd.NA], dtype="boolean")

    with pytest.raises(ValidationError, match=f"null {column}"):
        validate_frame(frame)


def test_read_partition_rejects_nullable_is_open(
    tmp_path: Path,
    manifest: dict,
    sample_rows: list[dict],
) -> None:
    paths = DataPaths(tmp_path / "data")
    frame = frame_from_rows(
        [sample_rows[0]],
        manifest,
        datetime(2026, 11, 22, 12, tzinfo=timezone.utc),
    )
    frame["is_open"] = pd.array([pd.NA], dtype="boolean")
    path = paths.request_partition(MONTH)
    path.parent.mkdir(parents=True, exist_ok=True)
    frame.to_parquet(path, index=False)

    with pytest.raises(ValidationError, match="null is_open"):
        read_partition(path, MONTH)


def test_apply_changes_rejects_unparseable_created_date_without_quarantine(
    tmp_path: Path,
    manifest: dict,
    sample_rows: list[dict],
) -> None:
    paths = DataPaths(tmp_path / "data")
    frame = frame_from_rows(
        [sample_rows[0]],
        manifest,
        datetime(2026, 11, 22, 12, tzinfo=timezone.utc),
    )
    frame["created_date"] = frame["created_date"].astype(object)
    frame.loc[0, "created_date"] = "not-a-date"

    with pytest.raises(ValidationError, match="created_date must be local_datetime"):
        apply_changes(paths, frame, MONTH)

    assert not paths.root.exists()


def test_merge_latest_accepts_only_canonical_columns(
    manifest: dict, sample_rows: list[dict]
) -> None:
    frame = frame_from_rows(
        [sample_rows[0]],
        manifest,
        datetime(2026, 11, 22, 12, tzinfo=timezone.utc),
    )

    assert list(frame.columns) == list(CANONICAL_COLUMNS)
    assert len(merge_latest(None, frame)) == 1
    assert read_partition(Path("/does/not/exist.parquet")) is None


def test_atomic_write_keeps_old_partition_when_write_fails(
    tmp_path: Path,
    manifest: dict,
    sample_rows: list[dict],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths = DataPaths(tmp_path / "data")
    original = frame_from_rows(
        [sample_rows[0]],
        manifest,
        datetime(2026, 11, 22, 12, tzinfo=timezone.utc),
    )
    upsert_partition(paths, MONTH, original)
    path = paths.request_partition(MONTH)
    old_bytes = path.read_bytes()

    def fail_write(*args, **kwargs):
        raise RuntimeError("simulated parquet failure")

    monkeypatch.setattr(pd.DataFrame, "to_parquet", fail_write)
    newer = original.copy()
    newer["_ingested_at"] = pd.Timestamp("2026-11-23T12:00:00Z")

    with pytest.raises(RuntimeError, match="simulated parquet failure"):
        upsert_partition(paths, MONTH, newer)

    assert path.read_bytes() == old_bytes
    assert not list(path.parent.glob("*.tmp"))


def test_atomic_write_creates_parent_directory(tmp_path: Path) -> None:
    path = tmp_path / "nested" / "part.parquet"
    frame = pd.DataFrame({"value": [1]})

    atomic_write_parquet(frame, path)

    assert path.exists()
    assert pd.read_parquet(path)["value"].tolist() == [1]
    compression = pq.ParquetFile(path).metadata.row_group(0).column(0).compression
    assert compression == "ZSTD"


def test_atomic_write_keeps_old_partition_when_readback_fails(
    tmp_path: Path,
    manifest: dict,
    sample_rows: list[dict],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths = DataPaths(tmp_path / "data")
    original = frame_from_rows(
        [sample_rows[0]],
        manifest,
        datetime(2026, 11, 22, 12, tzinfo=timezone.utc),
    )
    upsert_partition(paths, MONTH, original)
    path = paths.request_partition(MONTH)
    old_bytes = path.read_bytes()

    real_read_parquet = pd.read_parquet

    def corrupt_temp_read(path, *args, **kwargs):
        frame = real_read_parquet(path, *args, **kwargs)
        if str(path).endswith(".tmp"):
            return frame.iloc[0:0]
        return frame

    monkeypatch.setattr(pd, "read_parquet", corrupt_temp_read)
    newer = original.copy()
    newer["_ingested_at"] = pd.Timestamp("2026-11-23T12:00:00Z")

    with pytest.raises(ValidationError, match="read-back"):
        upsert_partition(paths, MONTH, newer)

    assert path.read_bytes() == old_bytes
    assert not list(path.parent.glob("*.tmp"))


def test_read_snapshot_rejects_detail_window_rows(
    tmp_path: Path,
    manifest: dict,
    sample_rows: list[dict],
) -> None:
    paths = DataPaths(tmp_path / "data")
    detail_row = frame_from_rows(
        [sample_rows[1]],
        manifest,
        datetime(2026, 11, 22, 12, tzinfo=timezone.utc),
    )
    atomic_write_parquet(detail_row, paths.open_snapshot)

    with pytest.raises(ValidationError, match="detail-window"):
        read_snapshot(paths, MONTH)


def test_read_snapshot_rejects_nullable_boolean(
    tmp_path: Path,
    manifest: dict,
    sample_rows: list[dict],
) -> None:
    paths = DataPaths(tmp_path / "data")
    frame = frame_from_rows(
        [pre_window_open_row(sample_rows)],
        manifest,
        datetime(2026, 10, 15, 13, tzinfo=timezone.utc),
    )
    frame["negative_duration"] = pd.array([pd.NA], dtype="boolean")
    paths.open_snapshot.parent.mkdir(parents=True, exist_ok=True)
    frame.to_parquet(paths.open_snapshot, index=False)

    with pytest.raises(ValidationError, match="null negative_duration"):
        read_snapshot(paths, MONTH)


def test_apply_changes_routes_detail_snapshot_and_quarantine(
    tmp_path: Path,
    manifest: dict,
    sample_rows: list[dict],
) -> None:
    paths = DataPaths(tmp_path / "data")
    frame = clean_all_rows(
        [
            sample_rows[0],
            pre_window_open_row(sample_rows),
            pre_window_closed_row(sample_rows),
            sample_rows[4],
        ],
        manifest,
        datetime(2026, 10, 15, 13, tzinfo=timezone.utc),
    )

    result = apply_changes(paths, frame, date(2026, 11, 1))

    assert len(result.partitions) == 1
    assert result.partitions[0].path.name == "2026-11.parquet"
    assert len(pd.read_parquet(result.partitions[0].path)) == 1
    assert result.snapshot_before == 0
    assert result.snapshot_after == 1
    assert result.snapshot_incoming == 1
    assert result.snapshot_closed == 0
    assert result.quarantined == 1

    snapshot = read_snapshot(paths)
    assert snapshot is not None
    assert snapshot["unique_key"].tolist() == ["2001"]
    assert snapshot["closed_date"].isna().all()
    assert pd.read_parquet(paths.quarantine)["unique_key"].tolist() == ["1004"]


def test_apply_changes_updates_then_removes_closed_snapshot_row(
    tmp_path: Path,
    manifest: dict,
    sample_rows: list[dict],
) -> None:
    paths = DataPaths(tmp_path / "data")
    initial = clean_all_rows(
        [pre_window_open_row(sample_rows)],
        manifest,
        datetime(2026, 10, 15, 13, tzinfo=timezone.utc),
    )
    apply_changes(paths, initial, date(2026, 11, 1))

    newer_row = pre_window_open_row(sample_rows)
    newer_row.update(
        {
            ":id": "pre-open-newer",
            ":updated_at": "2026-10-16T12:00:00.000",
            "descriptor": "Updated while open",
        }
    )
    newer = clean_all_rows(
        [newer_row],
        manifest,
        datetime(2026, 10, 16, 13, tzinfo=timezone.utc),
    )
    updated = apply_changes(paths, newer, date(2026, 11, 1))

    snapshot = read_snapshot(paths)
    assert snapshot is not None
    assert snapshot.loc[0, "descriptor"] == "Updated while open"
    assert updated.snapshot_before == 1
    assert updated.snapshot_after == 1
    assert updated.snapshot_incoming == 1
    assert updated.snapshot_closed == 0

    older_closed = pre_window_open_row(sample_rows)
    older_closed.update(
        {
            ":id": "pre-open-old-closed",
            ":updated_at": "2026-10-15T12:00:00.000",
            "closed_date": "2026-10-15T11:00:00.000",
        }
    )
    older = clean_all_rows(
        [older_closed],
        manifest,
        datetime(2026, 10, 17, 13, tzinfo=timezone.utc),
    )
    stale = apply_changes(paths, older, date(2026, 11, 1))

    still_open = read_snapshot(paths)
    assert still_open is not None
    assert still_open.loc[0, "descriptor"] == "Updated while open"
    assert stale.snapshot_before == 1
    assert stale.snapshot_after == 1
    assert stale.snapshot_closed == 0

    closed_row = pre_window_open_row(sample_rows)
    closed_row.update(
        {
            ":id": "pre-open-closed",
            ":updated_at": "2026-10-17T12:00:00.000",
            "closed_date": "2026-10-17T11:00:00.000",
        }
    )
    closed = clean_all_rows(
        [closed_row],
        manifest,
        datetime(2026, 10, 17, 13, tzinfo=timezone.utc),
    )
    removed = apply_changes(paths, closed, date(2026, 11, 1))

    final_snapshot = read_snapshot(paths)
    assert final_snapshot is not None
    assert final_snapshot.empty
    assert removed.snapshot_before == 1
    assert removed.snapshot_after == 0
    assert removed.snapshot_closed == 1


def test_apply_changes_quarantines_null_created_rows_without_partition(
    tmp_path: Path,
    manifest: dict,
    sample_rows: list[dict],
) -> None:
    paths = DataPaths(tmp_path / "data")
    frame = clean_all_rows(
        [sample_rows[4]],
        manifest,
        datetime(2026, 11, 22, 13, tzinfo=timezone.utc),
    )

    result = apply_changes(paths, frame, date(2026, 11, 1))

    assert result.quarantined == 1
    assert result.partitions == ()
    assert not paths.request_partition(MONTH).exists()
    assert read_snapshot(paths) is None
    assert pd.read_parquet(paths.quarantine)["unique_key"].tolist() == ["1004"]


def test_apply_changes_routes_multiple_detail_months(
    tmp_path: Path,
    manifest: dict,
    sample_rows: list[dict],
) -> None:
    december_row = dict(sample_rows[1])
    december_row.update(
        {
            "unique_key": "2003",
            ":id": "row-december",
            "created_date": "2026-12-01T09:00:00.000",
        }
    )
    frame = clean_rows(
        [sample_rows[0], december_row],
        manifest,
        datetime(2026, 12, 1, 13, tzinfo=timezone.utc),
    )

    result = apply_changes(DataPaths(tmp_path / "data"), frame, MONTH)

    assert [item.path.name for item in result.partitions] == [
        "2026-11.parquet",
        "2026-12.parquet",
    ]
    assert all(item.rows_after == 1 for item in result.partitions)


def test_apply_changes_keeps_detail_open_row_out_of_snapshot(
    tmp_path: Path,
    manifest: dict,
    sample_rows: list[dict],
) -> None:
    paths = DataPaths(tmp_path / "data")
    frame = clean_rows(
        [sample_rows[1]],
        manifest,
        datetime(2026, 11, 22, 13, tzinfo=timezone.utc),
    )

    result = apply_changes(paths, frame, MONTH)

    assert len(result.partitions) == 1
    assert result.snapshot_after == 0
    assert read_snapshot(paths) is None


def test_apply_changes_rejects_non_month_detail_start(
    tmp_path: Path,
    manifest: dict,
    sample_rows: list[dict],
) -> None:
    frame = clean_rows(
        [sample_rows[0]],
        manifest,
        datetime(2026, 11, 22, 12, tzinfo=timezone.utc),
    )
    paths = DataPaths(tmp_path / "data")

    with pytest.raises(ValueError, match="first day of a month"):
        apply_changes(paths, frame, date(2026, 11, 2))

    assert not paths.root.exists()


def test_apply_changes_empty_frame_makes_no_writes(
    tmp_path: Path, manifest: dict
) -> None:
    paths = DataPaths(tmp_path / "data")
    empty, _ = clean_page(
        [],
        manifest["selected_fields"],
        ingested_at=datetime(2026, 11, 22, 12, tzinfo=timezone.utc),
    )

    result = apply_changes(paths, empty, MONTH)

    assert result.partitions == ()
    assert result.quarantined == 0
    assert not paths.root.exists()


def test_replace_snapshot_rejects_pre_history_open_row(
    tmp_path: Path,
    manifest: dict,
    sample_rows: list[dict],
) -> None:
    paths = DataPaths(tmp_path / "data")
    frame = clean_rows(
        [pre_window_open_row(sample_rows)],
        manifest,
        datetime(2026, 11, 22, 12, tzinfo=timezone.utc),
    )

    with pytest.raises(ValidationError, match="pre-history"):
        replace_snapshot(
            paths,
            frame,
            MONTH,
            history_start=MONTH,
        )

    assert not paths.open_snapshot.exists()


def test_apply_changes_prevalidates_snapshot_before_writes(
    tmp_path: Path,
    manifest: dict,
    sample_rows: list[dict],
) -> None:
    paths = DataPaths(tmp_path / "data")
    corrupt = clean_rows(
        [pre_window_open_row(sample_rows)],
        manifest,
        datetime(2026, 11, 22, 12, tzinfo=timezone.utc),
    )
    replace_snapshot(paths, corrupt, MONTH)
    changes = clean_rows(
        [sample_rows[0]],
        manifest,
        datetime(2026, 11, 22, 13, tzinfo=timezone.utc),
    )
    detail_start = date(2026, 12, 1)

    with pytest.raises(ValidationError, match="pre-history"):
        apply_changes(
            paths,
            changes,
            detail_start,
            history_start=date(2026, 11, 1),
        )

    assert not paths.request_partition(detail_start).exists()



def test_prune_raw_increments_keeps_unmarked_and_current_batches(
    tmp_path: Path,
) -> None:
    from nyc311.store import prune_raw_increments

    paths = DataPaths(tmp_path / "data")
    old = paths.raw_increments / "20260101T000000Z-aaaaaaaa"
    failed = paths.raw_increments / "20260101T000000Z-bbbbbbbb"
    current = paths.raw_increments / "20260101T000000Z-cccccccc"
    for directory in (old, failed, current):
        directory.mkdir(parents=True)
        (directory / "changes.parquet").write_bytes(b"stale")
    (old / "_SUCCESS").write_text("ok\n", encoding="utf-8")
    (current / "_SUCCESS").write_text("ok\n", encoding="utf-8")
    old_time = datetime(2026, 1, 1, tzinfo=timezone.utc).timestamp()
    for marker in (old / "_SUCCESS", current / "_SUCCESS"):
        import os

        os.utime(marker, (old_time, old_time))

    result = prune_raw_increments(
        paths,
        retention_days=60,
        current_run_id=current.name,
        now=datetime(2026, 12, 3, tzinfo=timezone.utc),
    )

    assert result.pruned == (old,)
    assert set(result.retained) == {failed, current}
    assert result.errors == ()
    assert not old.exists()
    assert failed.exists()
    assert current.exists()


def test_prune_raw_increments_rejects_negative_retention(
    tmp_path: Path,
) -> None:
    from nyc311.store import prune_raw_increments

    with pytest.raises(ValueError, match="retention_days"):
        prune_raw_increments(
            DataPaths(tmp_path / "data"),
            retention_days=-1,
        )


def test_validate_store_accepts_disjoint_detail_and_snapshot(
    tmp_path: Path,
    manifest: dict,
    sample_rows: list[dict],
) -> None:
    from nyc311.store import validate_store

    paths = DataPaths(tmp_path / "data")
    detail = frame_from_rows(
        [sample_rows[0]],
        manifest,
        datetime(2026, 11, 22, 12, tzinfo=timezone.utc),
    )
    upsert_partition(paths, MONTH, detail)
    snapshot = frame_from_rows(
        [pre_window_open_row(sample_rows)],
        manifest,
        datetime(2026, 10, 15, 12, tzinfo=timezone.utc),
    )
    replace_snapshot(paths, snapshot, MONTH, history_start=date(2020, 1, 1))

    result = validate_store(paths, MONTH, date(2020, 1, 1))

    assert result.ok, result.problems
    assert result.partition_rows == 1
    assert result.snapshot_rows == 1
    assert result.duplicate_keys == 0
    assert result.overlap_keys == 0


def test_validate_store_reports_overlap_and_duplicates(
    tmp_path: Path,
    manifest: dict,
    sample_rows: list[dict],
) -> None:
    from nyc311.store import validate_store

    paths = DataPaths(tmp_path / "data")
    detail = frame_from_rows(
        [sample_rows[0]],
        manifest,
        datetime(2026, 11, 22, 12, tzinfo=timezone.utc),
    )
    upsert_partition(paths, MONTH, detail)

    snapshot_row = pre_window_open_row(sample_rows)
    snapshot_row["unique_key"] = detail.loc[0, "unique_key"]
    snapshot_row[":id"] = "overlap"
    snapshot = frame_from_rows(
        [snapshot_row],
        manifest,
        datetime(2026, 10, 15, 12, tzinfo=timezone.utc),
    )
    atomic_write_parquet(snapshot, paths.open_snapshot)

    duplicate = detail.copy()
    older_month = date(2026, 10, 1)
    duplicate["created_date"] = pd.Timestamp("2026-10-02T10:00:00")
    upsert_partition(paths, older_month, duplicate)

    paths.request_partition(MONTH).parent.joinpath(".leftover.tmp").write_text(
        "temp", encoding="utf-8"
    )

    result = validate_store(paths, MONTH, date(2020, 1, 1))

    assert not result.ok
    assert result.overlap_keys == 1
    assert result.duplicate_keys == 1
    assert any("both detail and the open snapshot" in item for item in result.problems)
    assert any("duplicate unique_key" in item for item in result.problems)
    assert any("temporary write file" in item for item in result.problems)


def test_validate_store_reports_missing_store(tmp_path: Path) -> None:
    from nyc311.store import validate_store

    result = validate_store(
        DataPaths(tmp_path / "data"),
        MONTH,
        date(2020, 1, 1),
    )

    assert not result.ok
    assert "no detail partitions found" in result.problems
    assert "open snapshot is missing" in result.problems


def test_validate_store_rejects_partitions_before_detail_start(
    tmp_path: Path,
    manifest: dict,
    sample_rows: list[dict],
) -> None:
    from nyc311.store import validate_store

    paths = DataPaths(tmp_path / "data")
    frame = frame_from_rows(
        [sample_rows[0]],
        manifest,
        datetime(2026, 10, 2, 12, tzinfo=timezone.utc),
    )
    frame["created_date"] = pd.Timestamp("2026-10-02T10:00:00")
    upsert_partition(paths, date(2026, 10, 1), frame)

    result = validate_store(paths, MONTH, date(2020, 1, 1))

    assert not result.ok
    assert any(
        "before detail_start" in problem for problem in result.problems
    )
