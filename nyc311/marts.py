"""DuckDB analytical marts over the curated detail partitions."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import pandas as pd

from .errors import ValidationError
from .paths import DataPaths
from .store import atomic_write_parquet

MONTHLY_VOLUME_FILENAME = "monthly_volume.parquet"

MART_COLUMNS = (
    "created_month",
    "agency",
    "complaint_type",
    "borough",
    "requests",
    "open_requests",
    "closed_requests",
    "open_share",
    "_built_at",
)


@dataclass(frozen=True)
class MartResult:
    """Outcome of one deterministic mart build."""

    path: Path
    rows: int
    population_rows: int
    built_at: datetime


def _empty_frame(built_at: datetime) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "created_month": pd.Series([], dtype="datetime64[ns]"),
            "agency": pd.Series([], dtype="object"),
            "complaint_type": pd.Series([], dtype="object"),
            "borough": pd.Series([], dtype="object"),
            "requests": pd.Series([], dtype="int64"),
            "open_requests": pd.Series([], dtype="int64"),
            "closed_requests": pd.Series([], dtype="int64"),
            "open_share": pd.Series([], dtype="float64"),
            "_built_at": pd.Series(
                [], dtype="datetime64[ns, UTC]"
            ),
        }
    )


def build_monthly_volume(
    paths: DataPaths,
    *,
    built_at: datetime | None = None,
) -> MartResult:
    """Build the monthly-volume smoke mart from detail partitions only.

    Rows are deduplicated globally by ``unique_key`` with the newest
    ``source_updated_at`` winning. The mart is written atomically; the build
    fails rather than writing a mart whose totals do not reconcile.
    """

    timestamp = built_at or datetime.now(timezone.utc)
    if timestamp.tzinfo is None:
        raise ValueError("built_at must be timezone-aware")

    files = sorted(paths.requests_dir.glob("*.parquet"))
    mart_path = paths.mart_dir / MONTHLY_VOLUME_FILENAME
    if not files:
        frame = _empty_frame(timestamp)
        atomic_write_parquet(frame, mart_path)
        return MartResult(
            path=mart_path,
            rows=0,
            population_rows=0,
            built_at=timestamp,
        )

    file_paths = [str(path) for path in files]
    connection = duckdb.connect()
    try:
        population = """
            SELECT *
            FROM read_parquet(?)
            QUALIFY row_number() OVER (
                PARTITION BY "unique_key"
                ORDER BY "source_updated_at" DESC NULLS LAST,
                         "_ingested_at" DESC NULLS LAST
            ) = 1
        """
        raw_rows, distinct_keys = connection.execute(
            "SELECT count(*), count(DISTINCT unique_key) "
            "FROM read_parquet(?)",
            [file_paths],
        ).fetchone()
        frame = connection.execute(
            f"""
            SELECT
                CAST(date_trunc('month', "created_date") AS DATE)
                    AS created_month,
                "agency",
                "complaint_type",
                "borough",
                count(*) AS requests,
                sum(CASE WHEN "closed_date" IS NULL THEN 1 ELSE 0 END)
                    AS open_requests,
                sum(CASE WHEN "closed_date" IS NULL THEN 0 ELSE 1 END)
                    AS closed_requests,
                avg(CASE WHEN "closed_date" IS NULL THEN 1.0 ELSE 0.0 END)
                    AS open_share
            FROM ({population})
            GROUP BY 1, 2, 3, 4
            ORDER BY 1, 2, 3, 4
            """,
            [file_paths],
        ).df()
    finally:
        connection.close()

    if frame.empty:
        raise ValidationError(
            f"{raw_rows} detail row(s) produced an empty monthly-volume mart"
        )
    frame["created_month"] = pd.to_datetime(frame["created_month"])
    for column in ("requests", "open_requests", "closed_requests"):
        frame[column] = frame[column].astype("int64")
    frame["open_share"] = frame["open_share"].astype("float64")
    frame["_built_at"] = pd.Timestamp(timestamp)

    total_requests = int(frame["requests"].sum())
    if total_requests != int(distinct_keys):
        raise ValidationError(
            "monthly-volume mart does not reconcile: "
            f"{total_requests} grouped requests vs {distinct_keys} "
            "distinct detail keys"
        )
    if (frame["requests"] <= 0).any():
        raise ValidationError("monthly-volume mart contains a non-positive count")
    if (
        frame["open_requests"] + frame["closed_requests"]
        != frame["requests"]
    ).any():
        raise ValidationError(
            "monthly-volume mart has inconsistent open/closed counts"
        )
    if (
        (frame["open_share"] < 0) | (frame["open_share"] > 1)
    ).any():
        raise ValidationError("monthly-volume mart has a share outside [0, 1]")
    atomic_write_parquet(frame.loc[:, list(MART_COLUMNS)], mart_path)
    return MartResult(
        path=mart_path,
        rows=len(frame),
        population_rows=int(distinct_keys),
        built_at=timestamp,
    )
