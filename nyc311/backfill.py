"""Pure Phase 2 backfill planning. This module never fetches or writes."""

from __future__ import annotations

import shlex
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from typing import Sequence

from .paths import DataPaths
from .periods import (
    NYC_TZ,
    add_months,
    month_bounds,
    month_key,
    month_start,
    trailing_months,
)

HISTORY_START = date(2020, 1, 1)
DEFAULT_BACKFILL_MONTHS = 24
MAX_BACKFILL_MONTHS = 120


@dataclass(frozen=True)
class MonthPlan:
    """One detail partition and its fixed source-count window."""

    month: date
    partition_path: Path
    count_start: datetime
    count_end: datetime

    def to_dict(self) -> dict[str, str]:
        return {
            "month": month_key(self.month),
            "partition_path": str(self.partition_path),
            "count_start": self.count_start.isoformat(),
            "count_end": self.count_end.isoformat(),
        }


@dataclass(frozen=True)
class BackfillPlan:
    """A deterministic dry-run plan with no side effects."""

    dataset_id: str
    as_of: date
    run_started_at: datetime
    detail_start: date
    detail_end_nyc: datetime
    history_start: date
    snapshot_cutoff_nyc: datetime
    snapshot_month_count: int
    snapshot_months: tuple[str, ...]
    snapshot_path: Path
    checkpoint_path: Path
    runs_path: Path
    months: tuple[MonthPlan, ...]
    expected_commands: tuple[str, ...]

    def to_dict(self) -> dict[str, object]:
        return {
            "mode": "dry_run",
            "writes": False,
            "dataset_id": self.dataset_id,
            "as_of": self.as_of.isoformat(),
            "run_started_at": self.run_started_at.isoformat(),
            "detail_start": self.detail_start.isoformat(),
            "detail_end_nyc": self.detail_end_nyc.isoformat(),
            "history_start": self.history_start.isoformat(),
            "snapshot_cutoff_nyc": self.snapshot_cutoff_nyc.isoformat(),
            "snapshot_month_count": self.snapshot_month_count,
            "snapshot_months": list(self.snapshot_months),
            "snapshot_path": str(self.snapshot_path),
            "checkpoint_path": str(self.checkpoint_path),
            "runs_path": str(self.runs_path),
            "month_count": len(self.months),
            "months": [month.to_dict() for month in self.months],
            "expected_commands": list(self.expected_commands),
        }


def validate_full_backfill_shape(
    months: Sequence[MonthPlan],
    detail_start: date,
    history_start: date,
) -> None:
    """Require the approved 24-month shape before a full catch-up run."""

    if detail_start != month_start(detail_start):
        raise ValueError("detail_start must be the first day of a month")
    if history_start != HISTORY_START:
        raise ValueError(
            f"history_start must be the approved {HISTORY_START.isoformat()}"
        )
    expected = tuple(
        add_months(detail_start, offset)
        for offset in range(DEFAULT_BACKFILL_MONTHS)
    )
    if tuple(month.month for month in months) != expected:
        raise ValueError(
            "full backfill requires exactly 24 contiguous months "
            "from detail_start"
        )


def plan_backfill(
    dataset_id: str,
    as_of: date,
    run_started_at: datetime,
    *,
    months: int = DEFAULT_BACKFILL_MONTHS,
    data_root: Path | str = Path("data"),
    history_start: date = HISTORY_START,
) -> BackfillPlan:
    """Build the 24-month detail and open-snapshot plan without side effects."""

    if not isinstance(dataset_id, str) or not dataset_id:
        raise ValueError("dataset_id must be a non-empty string")
    if isinstance(as_of, datetime) or not isinstance(as_of, date):
        raise ValueError("as_of must be a date")
    if not isinstance(run_started_at, datetime):
        raise ValueError("run_started_at must be a datetime")
    if run_started_at.tzinfo is None:
        raise ValueError("run_started_at must be timezone-aware")
    if not isinstance(months, int) or isinstance(months, bool):
        raise ValueError("months must be an integer")
    if not 1 <= months <= MAX_BACKFILL_MONTHS:
        raise ValueError(
            f"months must be between 1 and {MAX_BACKFILL_MONTHS}"
        )
    if isinstance(history_start, datetime) or not isinstance(history_start, date):
        raise ValueError("history_start must be a date")
    history_start = month_start(history_start)
    available_months = (
        (as_of.year - history_start.year) * 12
        + as_of.month
        - history_start.month
    )
    if available_months < 1:
        raise ValueError("history_start must be before as_of")
    if months > available_months:
        raise ValueError(
            f"months must be between 1 and {available_months} "
            f"for history_start {history_start.isoformat()}"
        )

    detail_start = trailing_months(as_of, months)[0]
    if detail_start <= history_start:
        raise ValueError("detail_start must be after history_start")

    detail_end = run_started_at.astimezone(NYC_TZ).replace(tzinfo=None)
    detail_start_dt = datetime(detail_start.year, detail_start.month, 1)
    as_of_month_start = datetime(as_of.year, as_of.month, 1)
    if detail_end <= detail_start_dt:
        raise ValueError("run_started_at must be after detail_start")
    if detail_end <= as_of_month_start:
        raise ValueError("run_started_at must be after the as-of month begins")

    paths = DataPaths(Path(data_root))
    month_plans: list[MonthPlan] = []
    for month in trailing_months(as_of, months):
        start, next_start = month_bounds(month)
        count_end = min(next_start, detail_end)
        if count_end <= start:
            raise ValueError(
                f"run_started_at precedes the planned {month_key(month)} window"
            )
        month_plans.append(
            MonthPlan(
                month=month,
                partition_path=paths.request_partition(month),
                count_start=start,
                count_end=count_end,
            )
        )

    snapshot_month_count = (
        (detail_start.year - history_start.year) * 12
        + detail_start.month
        - history_start.month
    )
    if snapshot_month_count < 1:
        raise ValueError("history_start must be before detail_start")
    snapshot_months = tuple(
        month_key(add_months(history_start, offset))
        for offset in range(snapshot_month_count)
    )

    as_of_token = as_of.isoformat()
    data_arg = shlex.quote(str(paths.root))
    expected_commands = (
        "python -m nyc311.cli backfill --dry-run "
        f"--as-of {as_of_token} --months {months} --data-dir {data_arg}",
    )

    return BackfillPlan(
        dataset_id=dataset_id,
        as_of=as_of,
        run_started_at=run_started_at,
        detail_start=detail_start,
        detail_end_nyc=detail_end,
        history_start=history_start,
        snapshot_cutoff_nyc=detail_start_dt,
        snapshot_month_count=snapshot_month_count,
        snapshot_months=snapshot_months,
        snapshot_path=paths.open_snapshot,
        checkpoint_path=paths.state_dir / "checkpoint.json",
        runs_path=paths.state_dir / "runs.json",
        months=tuple(month_plans),
        expected_commands=expected_commands,
    )
