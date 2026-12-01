from __future__ import annotations

from datetime import date, datetime, timezone

import pytest

from nyc311.periods import (
    add_months,
    month_bounds,
    month_key,
    month_start,
    nyc_today,
    trailing_months,
)


def test_trailing_months_returns_24_month_starts_ending_at_as_of() -> None:
    months = trailing_months(date(2026, 11, 30))

    assert len(months) == 24
    assert months[0] == date(2024, 12, 1)
    assert months[-1] == date(2026, 11, 1)
    assert months[1] == date(2025, 1, 1)


def test_month_start_and_key_normalize_mid_month_dates() -> None:
    assert month_start(date(2026, 11, 30)) == date(2026, 11, 1)
    assert month_key(date(2026, 11, 30)) == "2026-11"


def test_add_months_handles_year_boundaries_and_leap_years() -> None:
    assert add_months(date(2026, 12, 15), 1) == date(2027, 1, 1)
    assert add_months(date(2026, 1, 1), -1) == date(2025, 12, 1)
    assert add_months(date(2024, 1, 31), 1) == date(2024, 2, 1)


def test_month_bounds_are_naive_nyc_wall_clock_boundaries() -> None:
    start, end = month_bounds(date(2024, 12, 18))

    assert start == datetime(2024, 12, 1)
    assert end == datetime(2025, 1, 1)
    assert start.tzinfo is None
    assert end.tzinfo is None


def test_nyc_today_uses_new_york_month_boundary() -> None:
    # 02:00 UTC on December 1 is still November 30 in New York.
    now = datetime(2026, 12, 1, 2, 0, tzinfo=timezone.utc)

    assert nyc_today(now) == date(2026, 11, 30)


def test_nyc_today_rejects_naive_datetimes() -> None:
    with pytest.raises(ValueError, match="timezone-aware"):
        nyc_today(datetime(2026, 11, 30, 12, 0))


def test_trailing_months_requires_a_positive_count() -> None:
    with pytest.raises(ValueError, match="at least 1"):
        trailing_months(date(2026, 11, 30), count=0)
