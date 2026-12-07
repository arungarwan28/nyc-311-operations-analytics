"""Deterministic volume projection derived from the monthly mart.

The forecast is deliberately simple: a least-squares straight line through the
recent complete created months.  It is a communication aid, not a seasonal or
causal model, and it never replaces the observed series on the dashboard.
"""

from __future__ import annotations

from datetime import date
from typing import Any, Sequence

import pandas as pd

FORECAST_HORIZON = 3
FORECAST_WINDOW = 12
MIN_FORECAST_MONTHS = 6

_CAVEAT = (
    "A least-squares trend over complete created months only. It ignores "
    "seasonality, policy changes, and reporting-propensity shifts, so read it "
    "as a direction rather than a target."
)


def _ols(points: Sequence[tuple[float, float]]) -> tuple[float, float, float]:
    """Return (slope, intercept, r-squared) for a simple linear fit."""

    count = len(points)
    mean_x = sum(x for x, _value in points) / count
    mean_y = sum(value for _x, value in points) / count
    sxx = sum((x - mean_x) ** 2 for x, _value in points)
    if sxx == 0:
        return 0.0, mean_y, 0.0
    sxy = sum((x - mean_x) * (value - mean_y) for x, value in points)
    slope = sxy / sxx
    intercept = mean_y - slope * mean_x
    residuals = sum(
        (value - (intercept + slope * x)) ** 2 for x, value in points
    )
    total = sum((value - mean_y) ** 2 for _x, value in points)
    r_squared = 0.0 if total == 0 else max(0.0, 1.0 - residuals / total)
    return slope, intercept, r_squared


def _complete_months(monthly: pd.DataFrame, as_of: date) -> pd.DataFrame:
    """Return complete created months with positive volume, oldest first."""

    if monthly.empty:
        return monthly
    frame = monthly.loc[
        :, ["created_month", "requests"]
    ].copy()
    frame = frame.dropna(subset=["created_month", "requests"])
    frame["created_month"] = pd.to_datetime(frame["created_month"])
    month_starts = frame["created_month"].dt.to_period("M").dt.to_timestamp()
    frame["created_month"] = month_starts
    # A created month is complete once the following month has started.
    next_month = month_starts + pd.offsets.MonthBegin(1)
    frame = frame.loc[(next_month <= pd.Timestamp(as_of)) & (frame["requests"] > 0)]
    frame["requests"] = frame["requests"].astype("int64")
    return frame.sort_values("created_month").reset_index(drop=True)


def build_forecast(
    monthly: pd.DataFrame,
    *,
    as_of: date,
    horizon: int = FORECAST_HORIZON,
    window: int = FORECAST_WINDOW,
    min_months: int = MIN_FORECAST_MONTHS,
) -> dict[str, Any]:
    """Return a JSON-safe straight-line projection of monthly requests.

    The current (partial) created month is excluded.  Fewer than
    ``min_months`` complete months produce ``available: false`` with a reason
    instead of a fabricated projection.
    """

    if horizon < 1:
        raise ValueError("horizon must be positive")
    if window < 1:
        raise ValueError("window must be positive")
    if min_months < 1:
        raise ValueError("min_months must be positive")

    complete = _complete_months(monthly, as_of)
    if len(complete) < min_months:
        return {
            "available": False,
            "reason": (
                f"{len(complete)} complete created month(s) available; at "
                f"least {min_months} are required for a projection"
            ),
            "horizon_months": horizon,
            "caveat": _CAVEAT,
        }

    used = complete.tail(window)
    values = [float(value) for value in used["requests"]]
    points = [(float(index), value) for index, value in enumerate(values)]
    slope, intercept, r_squared = _ols(points)

    last_month = pd.Timestamp(used["created_month"].iloc[-1])
    next_months = []
    for step in range(1, horizon + 1):
        projected = intercept + slope * (len(values) - 1 + step)
        next_months.append(
            {
                "created_month": (
                    last_month + pd.offsets.MonthBegin(step)
                ).strftime("%Y-%m"),
                "projected_requests": max(0, int(round(projected))),
            }
        )

    return {
        "available": True,
        "method": (
            "Least-squares linear trend over the last "
            f"{len(used)} complete created months"
        ),
        "horizon_months": horizon,
        "complete_months_used": len(used),
        "window_start": pd.Timestamp(
            used["created_month"].iloc[0]
        ).strftime("%Y-%m"),
        "window_end": last_month.strftime("%Y-%m"),
        "average_requests": int(round(sum(values) / len(values))),
        "slope_requests_per_month": round(slope, 1),
        "r_squared": round(r_squared, 3),
        "next_months": next_months,
        "caveat": _CAVEAT,
    }
