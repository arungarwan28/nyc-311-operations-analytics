"""NYC-local month arithmetic for the analytical store."""

from __future__ import annotations

from datetime import date, datetime, timezone
from zoneinfo import ZoneInfo

NYC_TZ = ZoneInfo("America/New_York")
DEFAULT_DETAIL_MONTHS = 24


def nyc_today(now: datetime | None = None) -> date:
    """Return the current date in New York City, not the runner's timezone."""

    if now is None:
        now = datetime.now(timezone.utc)
    if now.tzinfo is None:
        raise ValueError("now must be timezone-aware")
    return now.astimezone(NYC_TZ).date()


def month_start(value: date) -> date:
    """Normalize any date to the first day of its calendar month."""

    if isinstance(value, datetime):
        value = value.date()
    return value.replace(day=1)


def add_months(value: date, months: int) -> date:
    """Return the first day of the month shifted by a whole number of months."""

    base = month_start(value)
    total = base.year * 12 + (base.month - 1) + months
    year, month_index = divmod(total, 12)
    return date(year, month_index + 1, 1)


def month_key(value: date) -> str:
    """Return the ``YYYY-MM`` partition key for a date's month."""

    start = month_start(value)
    return f"{start.year:04d}-{start.month:02d}"


def trailing_months(
    as_of: date, count: int = DEFAULT_DETAIL_MONTHS
) -> list[date]:
    """Return ``count`` consecutive month starts ending at ``as_of``'s month."""

    if count < 1:
        raise ValueError("count must be at least 1")
    end = month_start(as_of)
    start = add_months(end, -(count - 1))
    return [add_months(start, offset) for offset in range(count)]


def month_bounds(month: date) -> tuple[datetime, datetime]:
    """Return naive NYC wall-clock bounds for a month.

    The source's created/closed timestamps are floating timestamps, so these
    bounds are intentionally naive rather than UTC.
    """

    start = month_start(month)
    end = add_months(start, 1)
    return (
        datetime(start.year, start.month, 1),
        datetime(end.year, end.month, 1),
    )
