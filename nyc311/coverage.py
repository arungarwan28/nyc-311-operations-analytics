"""Accepted Phase 3 store coverage: the fixed 24-month detail shape."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date

from .backfill import DEFAULT_BACKFILL_MONTHS
from .paths import DataPaths
from .periods import add_months, month_key, month_start
from .store import read_partition


@dataclass(frozen=True)
class CoverageReport:
    """Planned and observed partition coverage for one accepted store."""

    planned_months: tuple[str, ...]
    completed_months: tuple[str, ...]
    missing_planned: tuple[str, ...]
    unexpected_completed: tuple[str, ...]
    unexpected_partitions: tuple[str, ...]
    extra_later: tuple[str, ...]
    problems: tuple[str, ...]

    @property
    def ok(self) -> bool:
        return not self.problems

    def to_dict(self) -> dict[str, object]:
        return {
            "ok": self.ok,
            "planned_months": list(self.planned_months),
            "completed_months": list(self.completed_months),
            "missing_planned": list(self.missing_planned),
            "unexpected_completed": list(self.unexpected_completed),
            "unexpected_partitions": list(self.unexpected_partitions),
            "extra_later": list(self.extra_later),
            "problems": list(self.problems),
        }


def planned_detail_months(detail_start: date) -> tuple[str, ...]:
    """Return the fixed 24-month detail keys starting at ``detail_start``."""

    start = month_start(detail_start)
    return tuple(
        month_key(add_months(start, offset))
        for offset in range(DEFAULT_BACKFILL_MONTHS)
    )


def check_coverage(
    paths: DataPaths,
    detail_start: date,
    completed_months: list[str] | tuple[str, ...],
) -> CoverageReport:
    """Check the accepted 24-month shape and validate every partition.

    Later catch-up partitions are allowed after the planned range because the
    Phase 2 update/catch-up path can add the current month. Any other extra
    partition, a missing planned partition, or a completed month outside the
    fixed plan is a failure. Partition file contents are read and validated so
    a corrupt or wrongly dated Parquet file cannot pass the coverage gate.
    """

    planned = planned_detail_months(detail_start)
    planned_set = set(planned)
    completed = tuple(sorted(completed_months))
    completed_set = set(completed)
    last_planned = planned[-1]

    partition_files = sorted(paths.requests_dir.glob("*.parquet"))
    observed: dict[str, date] = {}
    problems: list[str] = []
    for path in partition_files:
        key = path.stem
        try:
            parsed = date.fromisoformat(f"{key}-01")
        except ValueError:
            problems.append(f"partition {key!r} is not named YYYY-MM")
            continue
        try:
            read_partition(path, parsed)
        except Exception as exc:  # noqa: BLE001 - report, do not abort
            problems.append(f"partition {key} is unreadable or invalid: {exc}")
        observed[key] = parsed

    missing_planned = tuple(key for key in planned if key not in observed)
    unexpected_completed = tuple(
        key for key in completed if key not in planned_set
    )
    unexpected_partitions: list[str] = []
    extra_later: list[str] = []
    for key, month in observed.items():
        if key in planned_set:
            continue
        if month <= date.fromisoformat(f"{last_planned}-01"):
            unexpected_partitions.append(key)
        else:
            extra_later.append(key)

    for key in missing_planned:
        problems.append(f"missing planned partition {key}")
    for key in unexpected_completed:
        problems.append(
            f"completed month {key} is outside the 24-month plan"
        )
    for key in sorted(unexpected_partitions):
        problems.append(f"unexpected partition {key} is inside the planned range")
    if len(completed) != len(set(completed)):
        problems.append("completed month list contains duplicates")
    if len(completed) != DEFAULT_BACKFILL_MONTHS:
        problems.append(
            f"expected {DEFAULT_BACKFILL_MONTHS} completed months, "
            f"found {len(completed)}"
        )

    return CoverageReport(
        planned_months=planned,
        completed_months=completed,
        missing_planned=missing_planned,
        unexpected_completed=unexpected_completed,
        unexpected_partitions=tuple(sorted(unexpected_partitions)),
        extra_later=tuple(sorted(extra_later)),
        problems=tuple(problems),
    )
