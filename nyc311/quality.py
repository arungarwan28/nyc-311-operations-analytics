"""Phase 3 data-quality monitoring over the accepted curated store."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timezone
from typing import Sequence

import duckdb
import pandas as pd
from pyarrow import parquet as pq

from .duckdb_utils import scalar as _scalar
from .duckdb_utils import sql_path_list as _sql_path_list
from .paths import DataPaths
from .store import StoreValidation, validate_store

QUALITY_COLUMNS = (
    "check",
    "label",
    "severity",
    "status",
    "count",
    "denominator",
    "share",
    "detail",
    "as_of",
    "_built_at",
)

_CRITICAL = "critical"
_WARNING = "warning"


@dataclass(frozen=True)
class QualityCheck:
    """One reproducible data-quality result."""

    check: str
    label: str
    severity: str
    count: int
    denominator: int
    share: float
    detail: str

    @property
    def status(self) -> str:
        if self.count == 0:
            return "pass"
        return "fail" if self.severity == _CRITICAL else "warn"

    def to_dict(self) -> dict[str, object]:
        return {
            "check": self.check,
            "label": self.label,
            "severity": self.severity,
            "status": self.status,
            "count": self.count,
            "denominator": self.denominator,
            "share": self.share,
            "detail": self.detail,
        }


@dataclass(frozen=True)
class QualityReport:
    """Quality summary used by the quality mart, status JSON, and dashboard."""

    checks: tuple[QualityCheck, ...]
    detail_rows: int
    snapshot_rows: int
    open_requests: int
    quarantine_rows: int
    as_of: date
    generated_at: datetime

    @property
    def failures(self) -> tuple[QualityCheck, ...]:
        return tuple(check for check in self.checks if check.status == "fail")

    @property
    def warnings(self) -> tuple[QualityCheck, ...]:
        return tuple(check for check in self.checks if check.status == "warn")

    @property
    def status(self) -> str:
        if self.failures:
            return "fail"
        if self.warnings:
            return "warn"
        return "pass"

    def to_dict(self) -> dict[str, object]:
        return {
            "status": self.status,
            "as_of": self.as_of.isoformat(),
            "generated_at": self.generated_at.isoformat(),
            "detail_rows": self.detail_rows,
            "snapshot_rows": self.snapshot_rows,
            "open_requests": self.open_requests,
            "quarantine_rows": self.quarantine_rows,
            "critical_count": len(self.failures),
            "warning_count": len(self.warnings),
            "checks": [check.to_dict() for check in self.checks],
        }


def _check(
    *,
    name: str,
    label: str,
    severity: str,
    count: int,
    denominator: int,
    detail: str,
) -> QualityCheck:
    share = float(count) / denominator if denominator else 0.0
    return QualityCheck(
        check=name,
        label=label,
        severity=severity,
        count=int(count),
        denominator=int(denominator),
        share=share,
        detail=detail,
    )


def _parquet_rows(path) -> int:
    if not path.is_file():
        return 0
    try:
        return int(pq.ParquetFile(path).metadata.num_rows)
    except Exception:  # noqa: BLE001 - status reports, it does not fail
        return 0





def run_quality_checks(
    paths: DataPaths,
    *,
    detail_start: date,
    history_start: date | None,
    as_of: date,
    generated_at: datetime | None = None,
    store_validation: StoreValidation | None = None,
    expected_months: Sequence[str] | None = None,
) -> QualityReport:
    """Run read-only quality checks and return a report.

    The report never raises for dirty data.  It distinguishes a critical store
    violation from a warning so ``status`` and the dashboard can fail closed
    while still describing the problem.
    """

    timestamp = generated_at or datetime.now(timezone.utc)
    if timestamp.tzinfo is None:
        raise ValueError("generated_at must be timezone-aware")

    store = store_validation or validate_store(
        paths, detail_start, history_start
    )
    files = sorted(paths.requests_dir.glob("*.parquet"))
    detail_rows = int(store.detail_rows)
    snapshot_rows = int(store.snapshot_rows)
    open_requests = 0
    quarantine_rows = _parquet_rows(paths.quarantine)

    counts: dict[str, int] = {
        "negative_durations": 0,
        "closed_without_duration": 0,
        "missing_borough": 0,
        "missing_incident_zip": 0,
        "missing_community_board": 0,
        "future_created_dates": 0,
        "missing_source_updated_at": 0,
    }

    if files:
        connection = duckdb.connect()
        try:
            connection.execute(
                "CREATE TEMP VIEW detail AS SELECT * FROM read_parquet("
                f"{_sql_path_list([str(path) for path in files])})"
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
            counts["negative_durations"] = _scalar(
                connection,
                "SELECT count(*) FROM detail_latest "
                "WHERE negative_duration IS TRUE",
                [],
            )
            counts["closed_without_duration"] = _scalar(
                connection,
                "SELECT count(*) FROM detail_latest "
                "WHERE closed_date IS NOT NULL AND resolution_hours IS NULL",
                [],
            )
            counts["missing_borough"] = _scalar(
                connection,
                "SELECT count(*) FROM detail_latest "
                "WHERE borough IS NULL OR trim(borough) = '' "
                "OR lower(trim(borough)) = 'unspecified'",
                [],
            )
            counts["missing_incident_zip"] = _scalar(
                connection,
                "SELECT count(*) FROM detail_latest "
                "WHERE incident_zip IS NULL OR trim(incident_zip) = '' "
                "OR lower(trim(incident_zip)) = 'unspecified'",
                [],
            )
            counts["missing_community_board"] = _scalar(
                connection,
                "SELECT count(*) FROM detail_latest "
                "WHERE community_board IS NULL "
                "OR trim(community_board) = '' "
                "OR lower(trim(community_board)) = 'unspecified'",
                [],
            )
            counts["future_created_dates"] = _scalar(
                connection,
                "SELECT count(*) FROM detail_latest "
                "WHERE CAST(created_date AS DATE) > CAST(? AS DATE)",
                [as_of],
            )
            counts["missing_source_updated_at"] = _scalar(
                connection,
                "SELECT count(*) FROM detail_latest "
                "WHERE source_updated_at IS NULL",
                [],
            )
            open_requests = _scalar(
                connection,
                "SELECT count(*) FROM detail_latest "
                "WHERE closed_date IS NULL",
                [],
            )
        finally:
            connection.close()

    missing_partitions = 0
    if expected_months is not None:
        for month in expected_months:
            try:
                month_date = date.fromisoformat(f"{month}-01")
            except ValueError:
                missing_partitions += 1
                continue
            if not paths.request_partition(month_date).is_file():
                missing_partitions += 1

    checks = [
        _check(
            name="store_validation",
            label="Store validation",
            severity=_CRITICAL,
            count=len(store.problems),
            denominator=max(1, len(store.problems)),
            detail="; ".join(store.problems) or "store invariants pass",
        ),
        _check(
            name="missing_partitions",
            label="Planned months without a partition",
            severity=_CRITICAL,
            count=missing_partitions,
            denominator=len(expected_months) if expected_months else 0,
            detail=(
                "every planned detail month must have a partition"
                if expected_months is not None
                else "not evaluated without planned months"
            ),
        ),
        _check(
            name="duplicate_keys",
            label="Duplicate request keys",
            severity=_CRITICAL,
            count=store.duplicate_keys,
            denominator=detail_rows,
            detail="unique_key must appear once across all detail partitions",
        ),
        _check(
            name="detail_snapshot_overlap",
            label="Detail/snapshot overlap",
            severity=_CRITICAL,
            count=store.overlap_keys,
            denominator=detail_rows,
            detail="detail and the open snapshot must be disjoint",
        ),
        _check(
            name="quarantined_rows",
            label="Quarantined rows",
            severity=_WARNING,
            count=quarantine_rows,
            denominator=detail_rows,
            detail="rows without a usable created_date",
        ),
        _check(
            name="negative_durations",
            label="Negative durations",
            severity=_WARNING,
            count=counts["negative_durations"],
            denominator=detail_rows,
            detail="closed_date earlier than created_date; excluded from percentiles",
        ),
        _check(
            name="closed_without_duration",
            label="Closed requests without duration",
            severity=_WARNING,
            count=counts["closed_without_duration"],
            denominator=detail_rows,
            detail="closed_date is present but resolution_hours is missing",
        ),
        _check(
            name="missing_borough",
            label="Missing borough",
            severity=_WARNING,
            count=counts["missing_borough"],
            denominator=detail_rows,
            detail="null, blank, or Unspecified borough",
        ),
        _check(
            name="missing_incident_zip",
            label="Missing ZIP",
            severity=_WARNING,
            count=counts["missing_incident_zip"],
            denominator=detail_rows,
            detail="null or blank incident_zip",
        ),
        _check(
            name="missing_community_board",
            label="Missing community board",
            severity=_WARNING,
            count=counts["missing_community_board"],
            denominator=detail_rows,
            detail="null, blank, or Unspecified community_board",
        ),
        _check(
            name="future_created_dates",
            label="Future created dates",
            severity=_WARNING,
            count=counts["future_created_dates"],
            denominator=detail_rows,
            detail=f"created_date after the {as_of.isoformat()} as-of date",
        ),
        _check(
            name="missing_source_updated_at",
            label="Missing source timestamp",
            severity=_WARNING,
            count=counts["missing_source_updated_at"],
            denominator=detail_rows,
            detail="source_updated_at must be present for versioned dedupe",
        ),
    ]
    return QualityReport(
        checks=tuple(checks),
        detail_rows=detail_rows,
        snapshot_rows=snapshot_rows,
        open_requests=open_requests + snapshot_rows,
        quarantine_rows=quarantine_rows,
        as_of=as_of,
        generated_at=timestamp,
    )


def quality_frame(report: QualityReport) -> pd.DataFrame:
    """Return the quality report as the ``data_quality`` mart frame."""

    rows = [
        {
            **check.to_dict(),
            "as_of": pd.Timestamp(report.as_of),
            "_built_at": pd.Timestamp(report.generated_at),
        }
        for check in report.checks
    ]
    frame = pd.DataFrame(rows, columns=list(QUALITY_COLUMNS))
    frame["count"] = frame["count"].astype("int64")
    frame["denominator"] = frame["denominator"].astype("int64")
    frame["share"] = frame["share"].astype("float64")
    frame["as_of"] = pd.to_datetime(frame["as_of"])
    frame["_built_at"] = pd.to_datetime(frame["_built_at"], utc=True)
    return frame
