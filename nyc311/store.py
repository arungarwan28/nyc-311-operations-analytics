"""DuckDB-backed Parquet store primitives for monthly request partitions."""

from __future__ import annotations

import os
import shutil
import tempfile
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import duckdb
import pandas as pd
from pandas.api.types import (
    is_bool_dtype,
    is_datetime64_any_dtype,
    is_float_dtype,
    is_string_dtype,
)

from .errors import ValidationError
from .paths import DataPaths
from .periods import month_key, month_start

CANONICAL_COLUMNS = (
    "socrata_id",
    "source_updated_at",
    "unique_key",
    "created_date",
    "closed_date",
    "agency",
    "complaint_type",
    "descriptor",
    "borough",
    "status",
    "incident_zip",
    "community_board",
    "resolution_action_updated_date",
    "latitude",
    "longitude",
    "is_open",
    "resolution_hours",
    "negative_duration",
    "_ingested_at",
)

CANONICAL_DTYPES = {
    "socrata_id": "string",
    "source_updated_at": "utc_datetime",
    "unique_key": "string",
    "created_date": "local_datetime",
    "closed_date": "local_datetime",
    "agency": "string",
    "complaint_type": "string",
    "descriptor": "string",
    "borough": "string",
    "status": "string",
    "incident_zip": "string",
    "community_board": "string",
    "resolution_action_updated_date": "local_datetime",
    "latitude": "float",
    "longitude": "float",
    "is_open": "boolean",
    "resolution_hours": "float",
    "negative_duration": "boolean",
    "_ingested_at": "utc_datetime",
}


@dataclass(frozen=True)
class UpsertResult:
    """Counts from one atomic partition merge."""

    path: Path
    rows_before: int
    rows_incoming: int
    rows_after: int

    @property
    def rows_collapsed(self) -> int:
        return self.rows_before + self.rows_incoming - self.rows_after


@dataclass(frozen=True)
class _SnapshotResult:
    before: int
    after: int
    incoming: int
    closed: int


@dataclass(frozen=True)
class ApplyResult:
    """Outcome of routing one cleaned batch into the store."""

    partitions: tuple[UpsertResult, ...]
    snapshot_before: int
    snapshot_after: int
    snapshot_incoming: int
    snapshot_closed: int
    quarantined: int


def _is_utc_datetime(series: pd.Series) -> bool:
    dtype = series.dtype
    if not is_datetime64_any_dtype(dtype):
        return False
    timezone = getattr(dtype, "tz", None)
    return timezone is not None and timezone.utcoffset(None) == timedelta(0)


def _is_local_datetime(series: pd.Series) -> bool:
    return is_datetime64_any_dtype(series.dtype) and getattr(
        series.dtype, "tz", None
    ) is None


def _is_string_column(series: pd.Series) -> bool:
    if not is_string_dtype(series.dtype):
        return False
    return all(isinstance(value, str) for value in series.dropna())


def _dtype_matches(series: pd.Series, expected: str) -> bool:
    if expected == "string":
        return _is_string_column(series)
    if expected == "utc_datetime":
        return _is_utc_datetime(series)
    if expected == "local_datetime":
        return _is_local_datetime(series)
    if expected == "float":
        return is_float_dtype(series.dtype)
    if expected == "boolean":
        return is_bool_dtype(series.dtype)
    raise AssertionError(f"Unknown canonical dtype: {expected}")


def validate_frame(
    frame: pd.DataFrame,
    *,
    require_non_empty: bool = True,
    require_created_date: bool = True,
) -> None:
    """Fail closed when a cleaned frame cannot be stored as a partition."""

    if list(frame.columns) != list(CANONICAL_COLUMNS):
        missing = sorted(set(CANONICAL_COLUMNS) - set(frame.columns))
        unexpected = sorted(set(frame.columns) - set(CANONICAL_COLUMNS))
        raise ValueError(
            "Frame does not match the canonical partition schema; "
            f"missing={missing}, unexpected={unexpected}"
        )
    if frame.empty:
        if require_non_empty:
            raise ValueError("Cannot store an empty incoming partition")
        # Empty frames have no values; their dtype metadata is not meaningful.
        return

    dtype_errors = [
        f"{column} must be {expected}, got {frame[column].dtype}"
        for column, expected in CANONICAL_DTYPES.items()
        if not _dtype_matches(frame[column], expected)
    ]
    if dtype_errors:
        raise ValidationError(
            "Partition schema mismatch: " + "; ".join(dtype_errors)
        )

    keys = frame["unique_key"].astype("string").str.strip()
    if keys.isna().any() or keys.eq("").any():
        raise ValidationError("Partition contains a null/blank unique_key")
    if keys.duplicated().any():
        raise ValidationError("Partition contains duplicate unique_key values")
    if frame["source_updated_at"].isna().any():
        raise ValidationError("Partition contains a missing source_updated_at")
    if require_created_date and frame["created_date"].isna().any():
        raise ValidationError("Partition contains a missing created_date")
    for column in ("is_open", "negative_duration"):
        if frame[column].isna().any():
            raise ValidationError(f"Partition contains a null {column}")
    if (frame["is_open"] != frame["closed_date"].isna()).any():
        raise ValidationError(
            "Partition has inconsistent is_open/closed_date values"
        )


def _naive_created_dates(frame: pd.DataFrame) -> pd.Series:
    raw = frame["created_date"]
    created = pd.to_datetime(raw, errors="coerce")
    if (raw.notna() & created.isna()).any():
        raise ValidationError("Partition contains an unparseable created_date")
    if getattr(created.dt, "tz", None) is not None:
        raise ValidationError("created_date must be a naive NYC wall-clock timestamp")
    return created


def _normalize_canonical(frame: pd.DataFrame) -> pd.DataFrame:
    """Restore pandas dtypes after DuckDB returns object/UTC-resolved columns."""

    result = frame.copy()
    for column in CANONICAL_COLUMNS:
        expected = CANONICAL_DTYPES[column]
        if expected == "string":
            result[column] = result[column].astype("string")
        elif expected == "utc_datetime":
            result[column] = pd.to_datetime(result[column], utc=True)
        elif expected == "local_datetime":
            result[column] = pd.to_datetime(result[column])
        elif expected == "float":
            result[column] = pd.to_numeric(result[column], errors="coerce").astype(
                "float64"
            )
        elif expected == "boolean":
            result[column] = result[column].astype(bool)
    return result.loc[:, list(CANONICAL_COLUMNS)]


def _read_canonical(
    path: Path,
    *,
    require_created_date: bool = True,
) -> pd.DataFrame | None:
    if not path.exists():
        return None
    frame = pd.read_parquet(path)
    validate_frame(
        frame,
        require_non_empty=False,
        require_created_date=require_created_date,
    )
    return frame


def _month_from_partition_path(path: Path) -> date | None:
    try:
        year_text, month_text = path.stem.split("-")
        return date(int(year_text), int(month_text), 1)
    except (TypeError, ValueError):
        return None


def read_partition(path: Path, month: date | None = None) -> pd.DataFrame | None:
    """Read an existing partition and validate its filename month when known."""

    frame = _read_canonical(path)
    if frame is not None:
        partition_month = month or _month_from_partition_path(path)
        if partition_month is not None:
            _validate_month(frame, partition_month)
    return frame


def read_snapshot(
    paths: DataPaths,
    detail_start: date | None = None,
    history_start: date | None = None,
) -> pd.DataFrame | None:
    """Read the open snapshot, optionally validating its pre-window invariant."""

    frame = _read_canonical(paths.open_snapshot)
    if frame is not None and detail_start is not None:
        _validate_snapshot(frame, detail_start, history_start)
    return frame


def _read_quarantine(paths: DataPaths) -> pd.DataFrame | None:
    return _read_canonical(
        paths.quarantine,
        require_created_date=False,
    )


def _validate_month(frame: pd.DataFrame, month: date) -> None:
    created = _naive_created_dates(frame)
    if created.isna().any():
        raise ValidationError("Partition contains an unparseable created_date")
    in_month = (created.dt.year == month.year) & (created.dt.month == month.month)
    if not in_month.all():
        raise ValidationError(
            f"Partition rows do not belong to {month_key(month)}"
        )


def _validate_snapshot(
    frame: pd.DataFrame,
    detail_start: date,
    history_start: date | None = None,
) -> None:
    validate_frame(frame, require_non_empty=False)
    if frame["closed_date"].notna().any():
        raise ValidationError("Open snapshot contains a closed request")
    created = _naive_created_dates(frame)
    if created.isna().any():
        raise ValidationError("Open snapshot contains a missing created_date")
    if (created >= pd.Timestamp(detail_start)).any():
        raise ValidationError("Open snapshot contains a detail-window request")
    if history_start is not None:
        if history_start != month_start(history_start):
            raise ValueError("history_start must be the first day of a month")
        if (created < pd.Timestamp(history_start)).any():
            raise ValidationError(
                "Open snapshot contains a pre-history request"
            )


def replace_snapshot(
    paths: DataPaths,
    frame: pd.DataFrame,
    detail_start: date,
    history_start: date | None = None,
) -> Path:
    """Validate and atomically replace the pre-window open snapshot."""

    _validate_snapshot(frame, detail_start, history_start)
    atomic_write_parquet(frame, paths.open_snapshot)
    return paths.open_snapshot


def merge_latest(
    existing: pd.DataFrame | None,
    incoming: pd.DataFrame,
    *,
    require_created_date: bool = True,
) -> pd.DataFrame:
    """Deduplicate existing and incoming rows with DuckDB.

    The newest ``source_updated_at`` wins; ``_ingested_at`` is the tie-breaker.
    No persistent DuckDB file is created.
    """

    validate_frame(
        incoming,
        require_created_date=require_created_date,
    )
    if existing is not None:
        validate_frame(
            existing,
            require_non_empty=False,
            require_created_date=require_created_date,
        )

    columns = ", ".join(f'"{column}"' for column in CANONICAL_COLUMNS)
    if existing is None or existing.empty:
        source_sql = "incoming"
    else:
        source_sql = "(SELECT * FROM existing UNION ALL SELECT * FROM incoming)"

    connection = duckdb.connect()
    try:
        connection.register("incoming", incoming)
        if existing is not None and not existing.empty:
            connection.register("existing", existing)
        query = f"""
            SELECT {columns}
            FROM {source_sql}
            QUALIFY row_number() OVER (
                PARTITION BY "unique_key"
                ORDER BY "source_updated_at" DESC NULLS LAST,
                         "_ingested_at" DESC NULLS LAST
            ) = 1
        """
        result = connection.execute(query).df()
    finally:
        connection.close()

    normalized = _normalize_canonical(result)
    validate_frame(
        normalized,
        require_non_empty=False,
        require_created_date=require_created_date,
    )
    return normalized


def atomic_write_parquet(frame: pd.DataFrame, path: Path) -> None:
    """Write, read back, and atomically replace a Parquet file."""

    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temp_name = tempfile.mkstemp(
        prefix=f".{path.name}.",
        suffix=".tmp",
        dir=path.parent,
    )
    os.close(fd)
    temp_path = Path(temp_name)
    try:
        frame.to_parquet(temp_path, index=False, compression="zstd")
        written = pd.read_parquet(temp_path)
        if list(written.columns) != list(frame.columns) or len(written) != len(frame):
            raise ValidationError(
                "Parquet read-back check failed before atomic replace"
            )
        if list(written.columns) == list(CANONICAL_COLUMNS):
            validate_frame(
                written,
                require_non_empty=False,
                require_created_date=not frame["created_date"].isna().any(),
            )
        os.replace(temp_path, path)
    finally:
        temp_path.unlink(missing_ok=True)


def upsert_partition(
    paths: DataPaths,
    month: date,
    incoming: pd.DataFrame,
) -> UpsertResult:
    """Merge a cleaned batch into one monthly partition atomically."""

    validate_frame(incoming)
    _validate_month(incoming, month)

    path = paths.request_partition(month)
    existing = read_partition(path, month)
    rows_before = 0 if existing is None else len(existing)
    merged = merge_latest(existing, incoming)
    atomic_write_parquet(merged, path)

    return UpsertResult(
        path=path,
        rows_before=rows_before,
        rows_incoming=len(incoming),
        rows_after=len(merged),
    )


def _upsert_quarantine(paths: DataPaths, incoming: pd.DataFrame) -> None:
    existing = _read_quarantine(paths)
    if existing is None or existing.empty:
        merged = incoming.copy()
    else:
        merged = merge_latest(
            existing,
            incoming,
            require_created_date=False,
        )
    validate_frame(
        merged,
        require_non_empty=False,
        require_created_date=False,
    )
    atomic_write_parquet(merged, paths.quarantine)


def _newer_closed_keys(
    existing: pd.DataFrame | None,
    closed_rows: pd.DataFrame,
) -> set[str]:
    if existing is None or existing.empty or closed_rows.empty:
        return set()

    existing_versions = existing[
        ["unique_key", "source_updated_at", "_ingested_at"]
    ].copy()
    existing_versions["_closed"] = False
    closed_versions = closed_rows[
        ["unique_key", "source_updated_at", "_ingested_at"]
    ].copy()
    closed_versions["_closed"] = True
    versions = pd.concat([existing_versions, closed_versions], ignore_index=True)
    versions = versions.sort_values(
        ["unique_key", "source_updated_at", "_ingested_at", "_closed"],
        ascending=[True, False, False, True],
        na_position="last",
    )
    latest = versions.drop_duplicates(subset=["unique_key"], keep="first")
    existing_keys = set(existing["unique_key"].astype(str))
    removable = latest.loc[
        latest["_closed"] & latest["unique_key"].astype(str).isin(existing_keys)
    ]
    return set(removable["unique_key"].astype(str))


def _apply_snapshot(
    paths: DataPaths,
    detail_start: date,
    incoming_open: pd.DataFrame,
    closed_rows: pd.DataFrame,
    history_start: date | None = None,
) -> _SnapshotResult:
    existing = read_snapshot(paths, detail_start, history_start)
    before = 0 if existing is None else len(existing)
    closed = _newer_closed_keys(existing, closed_rows)
    filtered = existing
    removed = 0
    if existing is not None and closed:
        closed_mask = existing["unique_key"].isin(closed)
        removed = int(closed_mask.sum())
        filtered = existing.loc[~closed_mask].copy()

    if not incoming_open.empty:
        _validate_snapshot(incoming_open, detail_start, history_start)

    if existing is None and incoming_open.empty:
        return _SnapshotResult(before, before, 0, 0)
    if not closed and incoming_open.empty:
        return _SnapshotResult(before, before, 0, 0)

    if incoming_open.empty:
        merged = filtered
    else:
        base = filtered if filtered is not None and not filtered.empty else None
        merged = merge_latest(base, incoming_open)

    assert merged is not None
    _validate_snapshot(merged, detail_start, history_start)
    atomic_write_parquet(merged, paths.open_snapshot)
    return _SnapshotResult(before, len(merged), len(incoming_open), removed)


def apply_changes(
    paths: DataPaths,
    changes: pd.DataFrame,
    detail_start: date,
    *,
    history_start: date | None = None,
) -> ApplyResult:
    """Route cleaned changes to monthly detail, the open snapshot, or quarantine."""

    if detail_start != month_start(detail_start):
        raise ValueError("detail_start must be the first day of a month")
    if history_start is not None:
        if history_start != month_start(history_start):
            raise ValueError("history_start must be the first day of a month")
        if history_start >= detail_start:
            raise ValueError("history_start must be before detail_start")

    validate_frame(
        changes,
        require_non_empty=False,
        require_created_date=False,
    )
    if history_start is not None and not changes.empty:
        created = _naive_created_dates(changes)
        pre_history_open = (created < pd.Timestamp(history_start)) & (
            changes["closed_date"].isna()
        )
        if pre_history_open.any():
            raise ValidationError(
                "Change batch contains a pre-history open request"
            )

    if changes.empty:
        existing = read_snapshot(paths, detail_start, history_start)
        before = 0 if existing is None else len(existing)
        return ApplyResult(
            partitions=(),
            snapshot_before=before,
            snapshot_after=before,
            snapshot_incoming=0,
            snapshot_closed=0,
            quarantined=0,
        )

    if history_start is not None:
        read_snapshot(paths, detail_start, history_start)

    created = _naive_created_dates(changes)
    cutoff = pd.Timestamp(detail_start)
    detail_mask = created >= cutoff
    pre_mask = created.notna() & ~detail_mask
    missing_mask = created.isna()

    detail = changes.loc[detail_mask].copy()
    pre_window = changes.loc[pre_mask].copy()
    missing = changes.loc[missing_mask].copy()

    quarantined = len(missing)
    if quarantined:
        _upsert_quarantine(paths, missing)

    partition_results: list[UpsertResult] = []
    if not detail.empty:
        periods = detail["created_date"].dt.to_period("M")
        for period in sorted(periods.unique()):
            month_frame = detail.loc[periods == period].copy()
            partition_results.append(
                upsert_partition(
                    paths,
                    date(period.year, period.month, 1),
                    month_frame,
                )
            )

    if pre_window.empty:
        existing = read_snapshot(paths, detail_start, history_start)
        before = 0 if existing is None else len(existing)
        snapshot = _SnapshotResult(before, before, 0, 0)
    else:
        open_rows = pre_window.loc[pre_window["closed_date"].isna()]
        closed_rows = pre_window.loc[pre_window["closed_date"].notna()]
        snapshot = _apply_snapshot(
            paths,
            detail_start,
            open_rows,
            closed_rows,
            history_start,
        )

    existing = read_snapshot(paths, detail_start, history_start)
    if existing is not None:
        _validate_snapshot(existing, detail_start, history_start)

    return ApplyResult(
        partitions=tuple(partition_results),
        snapshot_before=snapshot.before,
        snapshot_after=snapshot.after,
        snapshot_incoming=snapshot.incoming,
        snapshot_closed=snapshot.closed,
        quarantined=quarantined,
    )


@dataclass(frozen=True)
class StoreValidation:
    """Read-only cross-partition and snapshot invariants."""

    partitions: tuple[str, ...]
    partition_rows: int
    detail_rows: int
    duplicate_keys: int
    snapshot_rows: int
    overlap_keys: int
    quarantine_rows: int
    problems: tuple[str, ...]

    @property
    def ok(self) -> bool:
        return not self.problems


def validate_store(
    paths: DataPaths,
    detail_start: date,
    history_start: date | None = None,
) -> StoreValidation:
    """Check the whole store without writing anything.

    Reports problems instead of raising so ``status`` can describe an empty or
    incomplete directory. Callers that need to fail closed check ``ok``.
    """

    problems: list[str] = []
    partition_paths = sorted(paths.requests_dir.glob("*.parquet"))
    partition_rows = 0
    partition_errors = 0
    for path in partition_paths:
        try:
            frame = read_partition(path)
        except Exception as exc:  # noqa: BLE001 - report, do not abort the scan
            partition_errors += 1
            problems.append(f"{path.name}: {exc}")
        else:
            partition_rows += 0 if frame is None else len(frame)
    if not partition_paths:
        problems.append("no detail partitions found")
    for path in partition_paths:
        partition_month = _month_from_partition_path(path)
        if partition_month is not None and partition_month < detail_start:
            problems.append(
                f"{path.name} is before detail_start "
                f"{detail_start.isoformat()}"
            )

    detail_rows = 0
    duplicate_keys = 0
    pattern = str(paths.requests_dir / "*.parquet")
    if partition_paths:
        try:
            connection = duckdb.connect()
            try:
                detail_rows, distinct_keys = connection.execute(
                    "SELECT count(*), count(DISTINCT unique_key) "
                    "FROM read_parquet(?)",
                    [pattern],
                ).fetchone()
            finally:
                connection.close()
        except Exception as exc:  # noqa: BLE001
            problems.append(f"could not scan detail partitions: {exc}")
        else:
            duplicate_keys = int(detail_rows) - int(distinct_keys)
            if duplicate_keys:
                problems.append(
                    f"{duplicate_keys} duplicate unique_key row(s) "
                    "across detail partitions"
                )
            if not partition_errors and detail_rows != partition_rows:
                problems.append(
                    f"partition scan found {detail_rows} rows but reads "
                    f"found {partition_rows}"
                )

    snapshot_rows = 0
    overlap_keys = 0
    if not paths.open_snapshot.exists():
        problems.append("open snapshot is missing")
    else:
        try:
            snapshot = read_snapshot(paths, detail_start, history_start)
        except Exception as exc:  # noqa: BLE001
            problems.append(f"open snapshot: {exc}")
        else:
            snapshot_rows = 0 if snapshot is None else len(snapshot)
            if partition_paths and snapshot_rows:
                try:
                    connection = duckdb.connect()
                    try:
                        overlap_keys = int(
                            connection.execute(
                                "SELECT count(*) FROM ("
                                "SELECT unique_key FROM read_parquet(?) "
                                "INTERSECT "
                                "SELECT unique_key FROM read_parquet(?))",
                                [pattern, str(paths.open_snapshot)],
                            ).fetchone()[0]
                        )
                    finally:
                        connection.close()
                except Exception as exc:  # noqa: BLE001
                    problems.append(
                        f"could not check detail/snapshot overlap: {exc}"
                    )
                else:
                    if overlap_keys:
                        problems.append(
                            f"{overlap_keys} unique_key value(s) appear in "
                            "both detail and the open snapshot"
                        )

    quarantine_rows = 0
    if paths.quarantine.exists():
        try:
            quarantine = _read_quarantine(paths)
        except Exception as exc:  # noqa: BLE001
            problems.append(f"quarantine: {exc}")
        else:
            quarantine_rows = 0 if quarantine is None else len(quarantine)

    for directory in (paths.requests_dir, paths.root / "curated"):
        if not directory.exists():
            continue
        leftovers = list(directory.glob("*.tmp")) + list(
            directory.glob(".*.tmp")
        )
        if leftovers:
            problems.append(
                "temporary write file(s) remain: "
                + ", ".join(sorted(path.name for path in leftovers))
            )

    return StoreValidation(
        partitions=tuple(path.stem for path in partition_paths),
        partition_rows=partition_rows,
        detail_rows=int(detail_rows),
        duplicate_keys=duplicate_keys,
        snapshot_rows=snapshot_rows,
        overlap_keys=overlap_keys,
        quarantine_rows=quarantine_rows,
        problems=tuple(problems),
    )


@dataclass(frozen=True)
class PruneResult:
    """Raw increment directories removed or deliberately retained."""

    pruned: tuple[Path, ...]
    retained: tuple[Path, ...]
    errors: tuple[str, ...]


def prune_raw_increments(
    paths: DataPaths,
    *,
    retention_days: int,
    current_run_id: str | None = None,
    now: datetime | None = None,
) -> PruneResult:
    """Delete marked raw increment batches older than the retention window.

    Only directories with a ``_SUCCESS`` marker are eligible, the current run
    is always retained, and an unmarked (failed or interrupted) batch is never
    deleted. A per-directory failure is reported, not raised.
    """

    if retention_days < 0:
        raise ValueError("retention_days must not be negative")
    moment = now or datetime.now(timezone.utc)
    if moment.tzinfo is None:
        raise ValueError("now must be timezone-aware")
    base = paths.raw_increments
    if not base.exists():
        return PruneResult((), (), ())

    cutoff = moment - timedelta(days=retention_days)
    pruned: list[Path] = []
    retained: list[Path] = []
    errors: list[str] = []
    for directory in sorted(path for path in base.iterdir() if path.is_dir()):
        if current_run_id is not None and directory.name == current_run_id:
            retained.append(directory)
            continue
        marker = directory / "_SUCCESS"
        if not marker.is_file():
            retained.append(directory)
            continue
        try:
            marker_time = datetime.fromtimestamp(
                marker.stat().st_mtime, tz=timezone.utc
            )
        except OSError as exc:
            errors.append(f"could not inspect {directory.name}: {exc}")
            retained.append(directory)
            continue
        if marker_time >= cutoff:
            retained.append(directory)
            continue
        try:
            shutil.rmtree(directory)
        except OSError as exc:
            errors.append(f"could not prune {directory.name}: {exc}")
            retained.append(directory)
        else:
            pruned.append(directory)

    return PruneResult(tuple(pruned), tuple(retained), tuple(errors))
