"""Normalization, deduplication, and batch validation for 311 pages."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Sequence

import pandas as pd

NYC_LOCAL_TIMESTAMP_FIELDS = (
    "created_date",
    "closed_date",
    "resolution_action_updated_date",
)
STRING_FIELDS = (
    "unique_key",
    "agency",
    "complaint_type",
    "descriptor",
    "borough",
    "status",
    "incident_zip",
    "community_board",
    "socrata_id",
)
NUMERIC_FIELDS = ("latitude", "longitude")


@dataclass
class ValidationResult:
    """Outcome of a single cleaned batch."""

    ok: bool
    errors: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    rows_in: int = 0
    rows_out: int = 0
    duplicates_removed: int = 0
    open_rows: int = 0
    negative_durations: int = 0
    missing_created_date: int = 0


def _parse_local_timestamps(series: pd.Series) -> pd.Series:
    """Parse floating timestamps as NYC wall-clock values.

    Socrata returns 311 created/closed dates without a timezone. Subtracting
    two wall-clock values gives the operational duration users expect. The
    source's hidden ``:updated_at`` is separate and is parsed as UTC.
    """

    parsed = pd.to_datetime(series, errors="coerce")
    try:
        if parsed.dt.tz is not None:
            parsed = parsed.dt.tz_convert("America/New_York").dt.tz_localize(None)
    except AttributeError:
        pass
    return parsed


def _malformed_local_timestamp_counts(
    rows: list[dict[str, Any]],
    selected_fields: Sequence[str],
) -> dict[str, int]:
    counts: dict[str, int] = {}
    for field_name in NYC_LOCAL_TIMESTAMP_FIELDS:
        if field_name not in selected_fields:
            continue
        values = pd.Series([row.get(field_name) for row in rows])
        non_null = values.notna()
        if not non_null.any():
            continue
        # CSV represents a null calendar_date as an empty field. A blank is a
        # missing value, not a malformed one; normalize_rows already parses it
        # to NaT, so only non-empty values should be checked here.
        non_null &= values.astype("string").str.strip().ne("")
        if not non_null.any():
            continue
        parsed = pd.to_datetime(values, errors="coerce")
        malformed = int((non_null & parsed.isna()).sum())
        if malformed:
            counts[field_name] = malformed
    return counts


def normalize_rows(
    rows: list[dict[str, Any]],
    selected_fields: Sequence[str],
    ingested_at: datetime | None = None,
) -> pd.DataFrame:
    """Return a typed frame with stable column names and derived fields."""

    frame = pd.DataFrame(rows)
    for field_name in selected_fields:
        if field_name not in frame.columns:
            frame[field_name] = pd.NA
    frame = frame.loc[:, list(selected_fields)].copy()
    frame = frame.rename(
        columns={":id": "socrata_id", ":updated_at": "source_updated_at"}
    )

    if "source_updated_at" in frame.columns:
        frame["source_updated_at"] = pd.to_datetime(
            frame["source_updated_at"], utc=True, errors="coerce"
        )
    for field_name in NYC_LOCAL_TIMESTAMP_FIELDS:
        if field_name in frame.columns:
            frame[field_name] = _parse_local_timestamps(frame[field_name])

    for field_name in STRING_FIELDS:
        if field_name in frame.columns:
            frame[field_name] = frame[field_name].astype("string").str.strip()

    if "unique_key" in frame.columns:
        frame["unique_key"] = frame["unique_key"].replace("", pd.NA)

    for field_name in NUMERIC_FIELDS:
        if field_name in frame.columns:
            frame[field_name] = pd.to_numeric(frame[field_name], errors="coerce")

    if {"created_date", "closed_date"}.issubset(frame.columns):
        frame["is_open"] = frame["closed_date"].isna()
        duration = frame["closed_date"] - frame["created_date"]
        frame["resolution_hours"] = duration.dt.total_seconds() / 3600
    else:
        frame["is_open"] = pd.Series([True] * len(frame), dtype=bool)
        frame["resolution_hours"] = pd.Series([pd.NA] * len(frame), dtype="Float64")

    frame["negative_duration"] = (
        frame["resolution_hours"].lt(0).fillna(False).astype(bool)
    )

    ingested = (
        pd.Timestamp(ingested_at)
        if ingested_at is not None
        else pd.Timestamp.now(tz="UTC")
    )
    if ingested.tzinfo is None:
        ingested = ingested.tz_localize("UTC")
    frame["_ingested_at"] = ingested

    return frame.reset_index(drop=True)


def dedupe_latest(frame: pd.DataFrame) -> tuple[pd.DataFrame, int]:
    """Keep the newest source version for each unique request id."""

    if frame.empty:
        return frame.copy(), 0

    working = frame.copy()
    working = working.sort_values(
        ["source_updated_at", "_ingested_at"],
        ascending=[False, False],
        na_position="last",
    )
    deduped = working.drop_duplicates(subset=["unique_key"], keep="first")
    removed = len(working) - len(deduped)
    return deduped.reset_index(drop=True), removed


def validate_batch(
    frame: pd.DataFrame,
    rows_in: int | None = None,
    duplicates_removed: int = 0,
) -> ValidationResult:
    """Check critical fields while reporting analytical caveats as warnings."""

    errors: list[str] = []
    warnings: list[str] = []
    total_in = len(frame) if rows_in is None else rows_in

    if frame.empty:
        errors.append("No rows remain after cleaning")

    if not frame.empty and "source_updated_at" in frame.columns:
        missing_source = int(frame["source_updated_at"].isna().sum())
        if missing_source:
            errors.append(
                f"{missing_source} row(s) are missing the :updated_at system field"
            )
    elif not frame.empty:
        errors.append("Cleaned batch is missing source_updated_at")

    if not frame.empty and "unique_key" in frame.columns:
        null_keys = int(frame["unique_key"].isna().sum())
        if null_keys:
            errors.append(f"{null_keys} row(s) have a null/blank unique_key")
    elif not frame.empty:
        errors.append("Cleaned batch is missing unique_key")

    missing_created = 0
    negative_durations = 0
    open_rows = 0
    if not frame.empty:
        if "created_date" in frame.columns:
            missing_created = int(frame["created_date"].isna().sum())
        if "negative_duration" in frame.columns:
            negative_durations = int(frame["negative_duration"].sum())
        if "is_open" in frame.columns:
            open_rows = int(frame["is_open"].sum())

    if missing_created:
        warnings.append(f"{missing_created} row(s) have no created_date")
    if negative_durations:
        warnings.append(
            f"{negative_durations} row(s) closed before they were created; "
            "exclude them from duration metrics"
        )
    if open_rows:
        warnings.append(f"{open_rows} row(s) are currently open")
    if duplicates_removed:
        warnings.append(
            f"{duplicates_removed} duplicate unique_key row(s) collapsed; "
            "the newest :updated_at version was kept"
        )

    return ValidationResult(
        ok=not errors,
        errors=errors,
        warnings=warnings,
        rows_in=total_in,
        rows_out=len(frame),
        duplicates_removed=duplicates_removed,
        open_rows=open_rows,
        negative_durations=negative_durations,
        missing_created_date=missing_created,
    )


def clean_page(
    rows: list[dict[str, Any]],
    selected_fields: Sequence[str],
    ingested_at: datetime | None = None,
) -> tuple[pd.DataFrame, ValidationResult]:
    """Normalize, remove unusable keys, deduplicate, and validate one batch."""

    frame = normalize_rows(rows, selected_fields, ingested_at=ingested_at)
    rows_in = len(frame)
    null_keys = 0
    if not frame.empty and "unique_key" in frame.columns:
        null_keys = int(frame["unique_key"].isna().sum())
        if null_keys:
            frame = frame.loc[frame["unique_key"].notna()].copy()

    deduped, duplicates_removed = dedupe_latest(frame)
    result = validate_batch(
        deduped, rows_in=rows_in, duplicates_removed=duplicates_removed
    )
    malformed = _malformed_local_timestamp_counts(rows, selected_fields)
    for field_name, count in malformed.items():
        result.errors.append(
            f"{count} row(s) have an unparseable {field_name}"
        )
    if malformed:
        result.ok = False
    if null_keys:
        result.errors.append(
            f"{null_keys} row(s) were dropped because unique_key was null/blank"
        )
        result.ok = False
    return deduped, result
