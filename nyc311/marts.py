"""DuckDB analytical marts over the curated detail partitions."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path

import duckdb
import pandas as pd

from .duckdb_utils import scalar as _scalar
from .duckdb_utils import sql_path_list as _sql_path_list
from .errors import ValidationError
from .metrics import (
    MIN_SAMPLE,
    aging_band_order_sql,
    aging_band_sql,
)
from .paths import DataPaths
from .quality import QUALITY_COLUMNS, QualityReport, quality_frame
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


RESOLUTION_SUMMARY_FILENAME = "resolution_summary.parquet"
MONTHLY_SUMMARY_FILENAME = "monthly_summary.parquet"
AGENCY_SUMMARY_FILENAME = "agency_summary.parquet"
AGENCY_TYPE_FILENAME = "agency_complaint_type.parquet"
BOROUGH_SUMMARY_FILENAME = "borough_summary.parquet"
COMPLAINT_MIX_FILENAME = "complaint_mix.parquet"
GEOGRAPHY_FILENAME = "geography.parquet"
OPEN_AGING_FILENAME = "open_aging.parquet"
DATA_QUALITY_FILENAME = "data_quality.parquet"


@dataclass(frozen=True)
class MartSpec:
    """One named mart file in the Phase 3 pack."""

    name: str
    filename: str


MART_SPECS = (
    MartSpec("monthly_volume", MONTHLY_VOLUME_FILENAME),
    MartSpec("resolution_summary", RESOLUTION_SUMMARY_FILENAME),
    MartSpec("monthly_summary", MONTHLY_SUMMARY_FILENAME),
    MartSpec("agency_summary", AGENCY_SUMMARY_FILENAME),
    MartSpec("agency_complaint_type", AGENCY_TYPE_FILENAME),
    MartSpec("borough_summary", BOROUGH_SUMMARY_FILENAME),
    MartSpec("complaint_mix", COMPLAINT_MIX_FILENAME),
    MartSpec("geography", GEOGRAPHY_FILENAME),
    MartSpec("open_aging", OPEN_AGING_FILENAME),
    MartSpec("data_quality", DATA_QUALITY_FILENAME),
)


@dataclass(frozen=True)
class MartPack:
    """The complete Phase 3 mart set built from one store snapshot."""

    monthly_volume: MartResult
    resolution_summary: MartResult
    monthly_summary: MartResult
    agency_summary: MartResult
    agency_complaint_type: MartResult
    borough_summary: MartResult
    complaint_mix: MartResult
    geography: MartResult
    open_aging: MartResult
    data_quality: MartResult
    detail_rows: int
    snapshot_rows: int
    open_requests: int
    built_at: datetime

    @property
    def by_name(self) -> dict[str, MartResult]:
        """Return the mart results keyed by the shared registry names."""

        return {spec.name: getattr(self, spec.name) for spec in MART_SPECS}

    @property
    def results(self) -> tuple[MartResult, ...]:
        return tuple(self.by_name.values())


def _write_mart(
    frame: pd.DataFrame,
    path: Path,
    *,
    built_at: datetime,
    population_rows: int,
) -> MartResult:
    frame = frame.copy()
    frame["_built_at"] = pd.Timestamp(built_at)
    atomic_write_parquet(frame, path)
    return MartResult(
        path=path,
        rows=len(frame),
        population_rows=population_rows,
        built_at=built_at,
    )


def _query_frame(
    connection: duckdb.DuckDBPyConnection,
    sql: str,
    params: list,
) -> pd.DataFrame:
    return connection.execute(sql, params).df()


def _resolution_columns() -> str:
    """Return the shared count/percentile projection for a grouped query."""

    return f"""
        count(*)::BIGINT AS requests,
        sum(CASE WHEN closed_date IS NULL THEN 1 ELSE 0 END)::BIGINT
            AS open_requests,
        sum(CASE WHEN closed_date IS NOT NULL THEN 1 ELSE 0 END)::BIGINT
            AS closed_requests,
        avg(CASE WHEN closed_date IS NULL THEN 1.0 ELSE 0.0 END)
            AS open_rate,
        count(*) FILTER (
            WHERE closed_date IS NOT NULL
              AND resolution_hours IS NOT NULL
              AND NOT negative_duration
        )::BIGINT AS timed_closed,
        quantile_cont(resolution_hours, 0.5) FILTER (
            WHERE closed_date IS NOT NULL
              AND resolution_hours IS NOT NULL
              AND NOT negative_duration
        ) AS p50_raw,
        quantile_cont(resolution_hours, 0.9) FILTER (
            WHERE closed_date IS NOT NULL
              AND resolution_hours IS NOT NULL
              AND NOT negative_duration
        ) AS p90_raw,
        sum(CASE WHEN negative_duration THEN 1 ELSE 0 END)::BIGINT
            AS negative_durations
    """


def _finish_resolution_frame(
    frame: pd.DataFrame,
    *,
    min_n: int,
    group_columns: tuple[str, ...],
) -> pd.DataFrame:
    """Apply the minimum-sample suppression and stable ordering."""

    frame["requests"] = frame["requests"].astype("int64")
    frame["open_requests"] = frame["open_requests"].astype("int64")
    frame["closed_requests"] = frame["closed_requests"].astype("int64")
    frame["timed_closed"] = frame["timed_closed"].astype("int64")
    frame["negative_durations"] = frame["negative_durations"].astype("int64")
    frame["open_rate"] = frame["open_rate"].astype("float64")
    suppressed = frame["timed_closed"] < min_n
    frame["p50"] = frame["p50"].where(~suppressed).astype("float64")
    frame["p90"] = frame["p90"].where(~suppressed).astype("float64")
    frame["insufficient_data"] = suppressed
    if group_columns == ("created_month",):
        frame = frame.sort_values(
            "created_month", ascending=True, kind="stable"
        ).reset_index(drop=True)
    elif group_columns:
        order = ["requests", *group_columns]
        frame = frame.sort_values(
            order,
            ascending=[False] * len(order),
            kind="stable",
        ).reset_index(drop=True)
    return frame


def _add_mix_adjustment(
    frame: pd.DataFrame,
    mix: pd.DataFrame,
    group_column: str,
) -> pd.DataFrame:
    """Add an indirectly standardized open rate using the group's type mix."""

    totals = mix.groupby("complaint_type", as_index=True)[
        ["requests", "open_requests"]
    ].sum()
    type_rates = totals["open_requests"] / totals["requests"]
    weighted = mix[["complaint_type", group_column, "requests"]].copy()
    weighted["_expected_open"] = weighted["requests"] * weighted[
        "complaint_type"
    ].map(type_rates)
    expected = weighted.groupby(group_column)["_expected_open"].sum()
    frame["expected_open_rate"] = (
        frame[group_column].map(expected) / frame["requests"]
    ).astype("float64")
    frame["open_rate_gap_vs_mix"] = (
        frame["open_rate"] - frame["expected_open_rate"]
    ).astype("float64")
    return frame


def _validate_resolution_frame(
    frame: pd.DataFrame,
    *,
    expected_requests: int,
    label: str,
    group_columns: tuple[str, ...],
) -> None:
    if int(frame["requests"].sum()) != expected_requests:
        raise ValidationError(
            f"{label} does not reconcile: {int(frame['requests'].sum())} "
            f"grouped requests vs {expected_requests} detail keys"
        )
    if (frame["requests"] <= 0).any():
        raise ValidationError(f"{label} contains a non-positive count")
    if (
        (frame["open_rate"] < 0) | (frame["open_rate"] > 1)
    ).any():
        raise ValidationError(f"{label} has an open rate outside [0, 1]")
    if (
        frame["open_requests"] + frame["closed_requests"]
        != frame["requests"]
    ).any():
        raise ValidationError(f"{label} has inconsistent open/closed counts")
    suppressed = frame["insufficient_data"]
    if frame.loc[suppressed, ["p50", "p90"]].notna().any().any():
        raise ValidationError(f"{label} published a suppressed percentile")
    if frame.loc[~suppressed, ["p50", "p90"]].isna().any().any():
        raise ValidationError(f"{label} is missing a percentile")
    for column in group_columns:
        if frame[column].isna().any():
            raise ValidationError(f"{label} contains a null {column}")


def build_mart_pack(
    paths: DataPaths,
    *,
    as_of: date,
    built_at: datetime | None = None,
    min_n: int = MIN_SAMPLE,
    quality_report: QualityReport | None = None,
) -> MartPack:
    """Build the full Phase 3 mart pack from the curated store.

    Detail marts use the 24-month detail partitions only.  Open aging uses the
    detail open requests plus the pre-window open snapshot, because that union
    is the current open population.  A build fails rather than writing a mart
    whose totals do not reconcile with the store.
    """

    if min_n < 1:
        raise ValueError("min_n must be positive")
    timestamp = built_at or datetime.now(timezone.utc)
    if timestamp.tzinfo is None:
        raise ValueError("built_at must be timezone-aware")
    if not isinstance(as_of, date) or isinstance(as_of, datetime):
        raise ValueError("as_of must be a date")

    files = sorted(paths.requests_dir.glob("*.parquet"))
    if not files:
        raise ValidationError("no detail partitions found for the mart pack")
    if not paths.open_snapshot.is_file():
        raise ValidationError("the open snapshot is required for the mart pack")

    detail_paths = [str(path) for path in files]
    connection = duckdb.connect()
    try:
        connection.execute(
            "CREATE TEMP VIEW detail AS SELECT * FROM read_parquet("
            f"{_sql_path_list(detail_paths)})"
        )
        connection.execute(
            "CREATE TEMP VIEW snapshot AS SELECT * FROM read_parquet("
            f"{_sql_path_list([str(paths.open_snapshot)])})"
        )
        connection.execute(
            """
            CREATE TEMP VIEW detail_latest AS
            SELECT *
            FROM detail
            QUALIFY row_number() OVER (
                PARTITION BY unique_key
                ORDER BY source_updated_at DESC NULLS LAST,
                         _ingested_at DESC NULLS LAST
            ) = 1
            """
        )
        connection.execute(
            """
            CREATE TEMP VIEW population AS
            SELECT *
            FROM (
                SELECT * FROM detail_latest
                UNION ALL
                SELECT * FROM snapshot
            )
            QUALIFY row_number() OVER (
                PARTITION BY unique_key
                ORDER BY source_updated_at DESC NULLS LAST,
                         _ingested_at DESC NULLS LAST
            ) = 1
            """
        )

        detail_rows = _scalar(connection, "SELECT count(*) FROM detail_latest")
        snapshot_rows = _scalar(connection, "SELECT count(*) FROM snapshot")
        open_requests = _scalar(
            connection,
            "SELECT count(*) FROM population WHERE closed_date IS NULL",
        )

        resolution = _query_frame(
            connection,
            f"""
            WITH agg AS (
                SELECT {_resolution_columns()}
                FROM detail_latest
            )
            SELECT
                requests,
                open_requests,
                closed_requests,
                open_rate,
                timed_closed,
                negative_durations,
                CASE WHEN timed_closed >= ? THEN p50_raw END AS p50,
                CASE WHEN timed_closed >= ? THEN p90_raw END AS p90,
                CASE WHEN timed_closed < ? THEN TRUE ELSE FALSE END
                    AS insufficient_data
            FROM agg
            """,
            [min_n, min_n, min_n],
        )

        monthly = _query_frame(
            connection,
            f"""
            WITH base AS (
                SELECT date_trunc('month', created_date)::DATE AS created_month,
                       closed_date,
                       resolution_hours,
                       negative_duration,
                       CASE WHEN closed_date IS NOT NULL
                                  AND resolution_hours IS NOT NULL
                                  AND NOT negative_duration
                                  AND resolution_hours <= 720
                            THEN 1 ELSE 0 END AS closed_within_30d
                FROM detail_latest
            ),
            agg AS (
                SELECT
                    created_month,
                    sum(closed_within_30d)::BIGINT AS closed_within_30d,
                    {_resolution_columns()}
                FROM base
                GROUP BY 1
            )
            SELECT
                created_month,
                requests,
                open_requests,
                closed_requests,
                open_rate,
                timed_closed,
                negative_durations,
                closed_within_30d,
                CASE WHEN (created_month + INTERVAL 1 MONTH)::DATE
                              <= (CAST(? AS DATE) - INTERVAL 30 DAY)::DATE
                     THEN TRUE ELSE FALSE END AS mature_30d,
                CASE WHEN (created_month + INTERVAL 1 MONTH)::DATE
                              <= (CAST(? AS DATE) - INTERVAL 30 DAY)::DATE
                     THEN closed_within_30d * 1.0 / requests END
                    AS closed_30d_rate,
                CASE WHEN timed_closed >= ? THEN p50_raw END AS p50,
                CASE WHEN timed_closed >= ? THEN p90_raw END AS p90,
                CASE WHEN timed_closed < ? THEN TRUE ELSE FALSE END
                    AS insufficient_data
            FROM agg
            ORDER BY created_month
            """,
            [as_of, as_of, min_n, min_n, min_n],
        )

        agency = _query_frame(
            connection,
            f"""
            WITH agg AS (
                SELECT
                    coalesce(nullif(trim(agency), ''), 'Unspecified') AS agency,
                    {_resolution_columns()}
                FROM detail_latest
                GROUP BY 1
            )
            SELECT
                agency,
                requests,
                open_requests,
                closed_requests,
                open_rate,
                timed_closed,
                negative_durations,
                CASE WHEN timed_closed >= ? THEN p50_raw END AS p50,
                CASE WHEN timed_closed >= ? THEN p90_raw END AS p90,
                CASE WHEN timed_closed < ? THEN TRUE ELSE FALSE END
                    AS insufficient_data
            FROM agg
            ORDER BY requests DESC, agency
            """,
            [min_n, min_n, min_n],
        )

        agency_type = _query_frame(
            connection,
            f"""
            WITH agg AS (
                SELECT
                    coalesce(nullif(trim(agency), ''), 'Unspecified') AS agency,
                    coalesce(nullif(trim(complaint_type), ''), 'Unspecified')
                        AS complaint_type,
                    {_resolution_columns()}
                FROM detail_latest
                GROUP BY 1, 2
            )
            SELECT
                agency,
                complaint_type,
                requests,
                open_requests,
                closed_requests,
                open_rate,
                timed_closed,
                negative_durations,
                CASE WHEN timed_closed >= ? THEN p50_raw END AS p50,
                CASE WHEN timed_closed >= ? THEN p90_raw END AS p90,
                CASE WHEN timed_closed < ? THEN TRUE ELSE FALSE END
                    AS insufficient_data
            FROM agg
            ORDER BY requests DESC, agency, complaint_type
            """,
            [min_n, min_n, min_n],
        )

        borough = _query_frame(
            connection,
            f"""
            WITH agg AS (
                SELECT
                    coalesce(nullif(trim(borough), ''), 'Unspecified')
                        AS borough,
                    {_resolution_columns()}
                FROM detail_latest
                GROUP BY 1
            )
            SELECT
                borough,
                requests,
                open_requests,
                closed_requests,
                open_rate,
                timed_closed,
                negative_durations,
                CASE WHEN timed_closed >= ? THEN p50_raw END AS p50,
                CASE WHEN timed_closed >= ? THEN p90_raw END AS p90,
                CASE WHEN timed_closed < ? THEN TRUE ELSE FALSE END
                    AS insufficient_data
            FROM agg
            ORDER BY requests DESC, borough
            """,
            [min_n, min_n, min_n],
        )

        complaint_mix = _query_frame(
            connection,
            f"""
            WITH agg AS (
                SELECT
                    coalesce(nullif(trim(complaint_type), ''), 'Unspecified')
                        AS complaint_type,
                    coalesce(nullif(trim(borough), ''), 'Unspecified')
                        AS borough,
                    {_resolution_columns()}
                FROM detail_latest
                GROUP BY 1, 2
            )
            SELECT
                complaint_type,
                borough,
                requests,
                open_requests,
                closed_requests,
                open_rate,
                timed_closed,
                negative_durations,
                requests * 1.0 / sum(requests) OVER () AS share,
                CASE WHEN timed_closed >= ? THEN p50_raw END AS p50,
                CASE WHEN timed_closed >= ? THEN p90_raw END AS p90,
                CASE WHEN timed_closed < ? THEN TRUE ELSE FALSE END
                    AS insufficient_data
            FROM agg
            ORDER BY requests DESC, complaint_type, borough
            """,
            [min_n, min_n, min_n],
        )

        geography = _query_frame(
            connection,
            f"""
            WITH agg AS (
                SELECT
                    coalesce(nullif(trim(borough), ''), 'Unspecified')
                        AS borough,
                    coalesce(nullif(trim(incident_zip), ''), 'Unspecified')
                        AS incident_zip,
                    coalesce(nullif(trim(community_board), ''), 'Unspecified')
                        AS community_board,
                    {_resolution_columns()}
                FROM detail_latest
                GROUP BY 1, 2, 3
            )
            SELECT
                borough,
                incident_zip,
                community_board,
                requests,
                open_requests,
                closed_requests,
                open_rate,
                timed_closed,
                negative_durations,
                CASE WHEN timed_closed >= ? THEN p50_raw END AS p50,
                CASE WHEN timed_closed >= ? THEN p90_raw END AS p90,
                CASE WHEN timed_closed < ? THEN TRUE ELSE FALSE END
                    AS insufficient_data
            FROM agg
            ORDER BY requests DESC, borough, incident_zip, community_board
            """,
            [min_n, min_n, min_n],
        )

        open_aging = _query_frame(
            connection,
            f"""
            WITH open_pop AS (
                SELECT
                    coalesce(nullif(trim(borough), ''), 'Unspecified')
                        AS borough,
                    greatest(
                        0,
                        date_diff(
                            'day',
                            CAST(created_date AS DATE),
                            CAST(? AS DATE)
                        )
                    ) AS age_days
                FROM population
                WHERE closed_date IS NULL
            ),
            aged AS (
                SELECT
                    borough,
                    age_days,
                    {aging_band_sql('age_days')} AS age_band,
                    {aging_band_order_sql('age_days')} AS band_order
                FROM open_pop
            )
            SELECT
                CAST(? AS DATE) AS as_of,
                borough,
                age_band,
                band_order,
                count(*)::BIGINT AS open_requests,
                count(*) * 1.0 / sum(count(*)) OVER () AS share_of_open
            FROM aged
            GROUP BY 1, 2, 3, 4
            ORDER BY band_order, borough
            """,
            [as_of, as_of],
        )
    finally:
        connection.close()

    resolution = _finish_resolution_frame(resolution, min_n=min_n, group_columns=())
    monthly = _finish_resolution_frame(
        monthly, min_n=min_n, group_columns=("created_month",)
    )
    agency = _finish_resolution_frame(
        agency, min_n=min_n, group_columns=("agency",)
    )
    agency = _add_mix_adjustment(agency, agency_type, "agency")
    agency_type = _finish_resolution_frame(
        agency_type,
        min_n=min_n,
        group_columns=("agency", "complaint_type"),
    )
    borough = _finish_resolution_frame(
        borough, min_n=min_n, group_columns=("borough",)
    )
    borough = _add_mix_adjustment(borough, complaint_mix, "borough")
    complaint_mix = _finish_resolution_frame(
        complaint_mix,
        min_n=min_n,
        group_columns=("complaint_type", "borough"),
    )
    geography = _finish_resolution_frame(
        geography,
        min_n=min_n,
        group_columns=("borough", "incident_zip", "community_board"),
    )

    _validate_resolution_frame(
        resolution,
        expected_requests=detail_rows,
        label="resolution summary",
        group_columns=(),
    )
    _validate_resolution_frame(
        monthly,
        expected_requests=detail_rows,
        label="monthly summary",
        group_columns=("created_month",),
    )
    _validate_resolution_frame(
        agency,
        expected_requests=detail_rows,
        label="agency summary",
        group_columns=("agency",),
    )
    _validate_resolution_frame(
        agency_type,
        expected_requests=detail_rows,
        label="agency complaint-type summary",
        group_columns=("agency", "complaint_type"),
    )
    _validate_resolution_frame(
        borough,
        expected_requests=detail_rows,
        label="borough summary",
        group_columns=("borough",),
    )
    _validate_resolution_frame(
        complaint_mix,
        expected_requests=detail_rows,
        label="complaint mix",
        group_columns=("complaint_type", "borough"),
    )
    _validate_resolution_frame(
        geography,
        expected_requests=detail_rows,
        label="geography",
        group_columns=("borough", "incident_zip", "community_board"),
    )
    if int(open_aging["open_requests"].sum()) != open_requests:
        raise ValidationError(
            "open aging does not reconcile: "
            f"{int(open_aging['open_requests'].sum())} grouped open requests "
            f"vs {open_requests} open population rows"
        )
    if not open_aging.empty and (
        (open_aging["share_of_open"] < 0).any()
        or (open_aging["share_of_open"] > 1).any()
    ):
        raise ValidationError("open aging has a share outside [0, 1]")
    if not complaint_mix.empty and abs(
        float(complaint_mix["share"].sum()) - 1.0
    ) > 1e-9:
        raise ValidationError("complaint mix shares do not sum to 1")

    monthly_volume = build_monthly_volume(paths, built_at=timestamp)
    if monthly_volume.population_rows != detail_rows:
        raise ValidationError(
            "monthly-volume mart does not match the mart-pack population"
        )

    if quality_report is not None:
        if quality_report.detail_rows != detail_rows:
            raise ValidationError(
                "quality report does not match the mart-pack detail population"
            )
        if quality_report.snapshot_rows != snapshot_rows:
            raise ValidationError(
                "quality report does not match the mart-pack snapshot"
            )
        data_quality_frame = quality_frame(quality_report)
    else:
        data_quality_frame = pd.DataFrame(columns=list(QUALITY_COLUMNS))
        data_quality_frame["count"] = pd.Series(dtype="int64")
        data_quality_frame["denominator"] = pd.Series(dtype="int64")
        data_quality_frame["share"] = pd.Series(dtype="float64")
        data_quality_frame["as_of"] = pd.Series(dtype="datetime64[ns]")
        data_quality_frame["_built_at"] = pd.Series(dtype="datetime64[ns, UTC]")

    resolution_result = _write_mart(
        resolution,
        paths.mart_dir / RESOLUTION_SUMMARY_FILENAME,
        built_at=timestamp,
        population_rows=detail_rows,
    )
    monthly_result = _write_mart(
        monthly,
        paths.mart_dir / MONTHLY_SUMMARY_FILENAME,
        built_at=timestamp,
        population_rows=detail_rows,
    )
    agency_result = _write_mart(
        agency,
        paths.mart_dir / AGENCY_SUMMARY_FILENAME,
        built_at=timestamp,
        population_rows=detail_rows,
    )
    agency_type_result = _write_mart(
        agency_type,
        paths.mart_dir / AGENCY_TYPE_FILENAME,
        built_at=timestamp,
        population_rows=detail_rows,
    )
    borough_result = _write_mart(
        borough,
        paths.mart_dir / BOROUGH_SUMMARY_FILENAME,
        built_at=timestamp,
        population_rows=detail_rows,
    )
    complaint_mix_result = _write_mart(
        complaint_mix,
        paths.mart_dir / COMPLAINT_MIX_FILENAME,
        built_at=timestamp,
        population_rows=detail_rows,
    )
    geography_result = _write_mart(
        geography,
        paths.mart_dir / GEOGRAPHY_FILENAME,
        built_at=timestamp,
        population_rows=detail_rows,
    )
    open_aging_result = _write_mart(
        open_aging,
        paths.mart_dir / OPEN_AGING_FILENAME,
        built_at=timestamp,
        population_rows=open_requests,
    )
    quality_result = _write_mart(
        data_quality_frame,
        paths.mart_dir / DATA_QUALITY_FILENAME,
        built_at=timestamp,
        population_rows=detail_rows,
    )

    return MartPack(
        monthly_volume=monthly_volume,
        resolution_summary=resolution_result,
        monthly_summary=monthly_result,
        agency_summary=agency_result,
        agency_complaint_type=agency_type_result,
        borough_summary=borough_result,
        complaint_mix=complaint_mix_result,
        geography=geography_result,
        open_aging=open_aging_result,
        data_quality=quality_result,
        detail_rows=detail_rows,
        snapshot_rows=snapshot_rows,
        open_requests=open_requests,
        built_at=timestamp,
    )
