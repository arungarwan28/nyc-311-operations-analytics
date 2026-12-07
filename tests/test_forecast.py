from __future__ import annotations

from datetime import date

import pandas as pd

from nyc311.forecast import build_forecast


def _monthly(values: list[int], start: str = "2025-01") -> pd.DataFrame:
    months = pd.date_range(f"{start}-01", periods=len(values), freq="MS")
    return pd.DataFrame({"created_month": months, "requests": values})


def test_forecast_projects_a_rising_series() -> None:
    result = build_forecast(
        _monthly([100, 110, 120, 130, 140, 150, 160, 170]),
        as_of=date(2026, 12, 3),
    )

    assert result["available"] is True
    assert result["complete_months_used"] == 8
    assert result["window_start"] == "2025-01"
    assert result["window_end"] == "2025-08"
    assert result["slope_requests_per_month"] == 10.0
    assert result["r_squared"] == 1.0
    assert [item["created_month"] for item in result["next_months"]] == [
        "2025-09",
        "2025-10",
        "2025-11",
    ]
    assert [item["projected_requests"] for item in result["next_months"]] == [
        180,
        190,
        200,
    ]


def test_forecast_excludes_the_partial_current_month() -> None:
    months = _monthly([100, 110, 120, 130, 140, 150], start="2025-07")
    partial = pd.DataFrame(
        {"created_month": [pd.Timestamp("2026-12-01")], "requests": [999]}
    )
    result = build_forecast(
        pd.concat([months, partial], ignore_index=True),
        as_of=date(2026, 12, 3),
    )

    assert result["available"] is True
    assert result["window_end"] == "2025-12"
    assert result["complete_months_used"] == 6


def test_forecast_is_unavailable_below_the_minimum() -> None:
    result = build_forecast(
        _monthly([100, 110, 120]), as_of=date(2026, 12, 3)
    )

    assert result["available"] is False
    assert "at least 6" in result["reason"]
    assert result["horizon_months"] == 3
    assert "caveat" in result


def test_forecast_uses_at_most_the_configured_window() -> None:
    values = [100 + index for index in range(20)]
    result = build_forecast(
        _monthly(values, start="2024-01"),
        as_of=date(2026, 12, 3),
        window=12,
    )

    assert result["complete_months_used"] == 12
    assert result["window_end"] == "2025-08"


def test_forecast_never_projects_negative_volume() -> None:
    result = build_forecast(
        _monthly([1000, 820, 640, 460, 280, 100]),
        as_of=date(2026, 12, 3),
    )

    assert result["available"] is True
    assert result["slope_requests_per_month"] < 0
    assert all(
        item["projected_requests"] >= 0 for item in result["next_months"]
    )
