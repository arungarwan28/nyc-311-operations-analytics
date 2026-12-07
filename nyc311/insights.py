"""Deterministic business insights derived from the Phase 3 marts."""

from __future__ import annotations

import pandas as pd

from .marts import MartPack
from .metrics import MIN_SAMPLE
from .quality import QualityReport


def _ratio(part: int | float, whole: int | float) -> float:
    return float(part) / float(whole) if whole else 0.0


def _hours(value: float) -> str:
    return f"{value:,.1f} hours"


def build_insights(
    pack: MartPack,
    quality: QualityReport,
    *,
    min_n: int = MIN_SAMPLE,
) -> list[dict[str, object]]:
    """Return ranked findings that are directly backed by the mart pack.

    The list is deterministic for a fixed store.  It intentionally reports
    associations and caveats rather than causal claims.
    """

    insights: list[dict[str, object]] = []
    detail_rows = pack.detail_rows

    mix = pd.read_parquet(pack.complaint_mix.path)
    if not mix.empty:
        by_type = (
            mix.groupby("complaint_type", as_index=False)["requests"]
            .sum()
            .sort_values(["requests", "complaint_type"], ascending=[False, True])
        )
        top = by_type.iloc[0]
        insights.append(
            {
                "id": "top_complaint_type",
                "title": "Largest complaint type",
                "detail": (
                    f"{top['complaint_type']} accounts for "
                    f"{int(top['requests']):,} detail requests "
                    f"({_ratio(top['requests'], detail_rows):.1%} of the "
                    "24-month population)."
                ),
                "metric": "complaint_mix",
                "value": int(top["requests"]),
                "unit": "requests",
                "caveat": (
                    "Volume reflects reporting propensity as well as service "
                    "need; it is not a performance measure by itself."
                ),
            }
        )

    agencies = pd.read_parquet(pack.agency_summary.path)
    agencies = agencies.loc[agencies["agency"] != "Unspecified"]
    eligible = agencies.loc[
        (agencies["requests"] >= min_n) & (~agencies["insufficient_data"])
    ]
    if not eligible.empty:
        slowest = eligible.sort_values(
            ["p50", "requests", "agency"],
            ascending=[False, False, True],
        ).iloc[0]
        insights.append(
            {
                "id": "slowest_agency_median",
                "title": "Slowest agency median",
                "detail": (
                    f"{slowest['agency']} has the highest median resolution "
                    f"among agencies with at least {min_n} timed closures: "
                    f"{_hours(float(slowest['p50']))} across "
                    f"{int(slowest['timed_closed']):,} closed requests."
                ),
                "metric": "resolution_p50",
                "value": round(float(slowest["p50"]), 3),
                "unit": "hours",
                "caveat": (
                    "Agency complaint mix differs; compare within complaint "
                    "type before treating this as a performance gap."
                ),
            }
        )

    open_eligible = agencies.loc[agencies["requests"] >= min_n]
    if not open_eligible.empty:
        highest = open_eligible.sort_values(
            ["open_rate", "requests", "agency"],
            ascending=[False, False, True],
        ).iloc[0]
        insights.append(
            {
                "id": "highest_agency_open_rate",
                "title": "Highest agency open rate",
                "detail": (
                    f"{highest['agency']} has the highest share of open "
                    f"detail requests ({float(highest['open_rate']):.1%}) "
                    f"among agencies with at least {min_n} requests."
                ),
                "metric": "open_rate",
                "value": round(float(highest["open_rate"]), 4),
                "unit": "share",
                "caveat": (
                    "Open rates depend on request age and agency closure "
                    "practice; pair with open aging."
                ),
            }
        )

    boroughs = pd.read_parquet(pack.borough_summary.path)
    boroughs = boroughs.loc[boroughs["borough"] != "Unspecified"]
    if len(boroughs) >= 2:
        ordered = boroughs.sort_values(
            ["open_rate", "borough"], ascending=[False, True]
        )
        high, low = ordered.iloc[0], ordered.iloc[-1]
        insights.append(
            {
                "id": "borough_open_rate_gap",
                "title": "Borough open-rate gap",
                "detail": (
                    f"{high['borough']} ({float(high['open_rate']):.1%}) and "
                    f"{low['borough']} ({float(low['open_rate']):.1%}) differ "
                    f"by {float(high['open_rate']) - float(low['open_rate']):.1%} "
                    "in open share."
                ),
                "metric": "open_rate",
                "value": round(
                    float(high["open_rate"]) - float(low["open_rate"]), 4
                ),
                "unit": "share",
                "caveat": (
                    "Boroughs receive different complaint mixes and have "
                    "different reporting propensity."
                ),
            }
        )

    aging = pd.read_parquet(pack.open_aging.path)
    if not aging.empty:
        total_open = int(aging["open_requests"].sum())
        long_open = int(
            aging.loc[aging["age_band"] == "91+", "open_requests"].sum()
        )
        insights.append(
            {
                "id": "long_open_backlog",
                "title": "Long-running open backlog",
                "detail": (
                    f"{long_open:,} of {total_open:,} open requests "
                    f"({_ratio(long_open, total_open):.1%}) are 91+ days old."
                ),
                "metric": "open_aging",
                "value": long_open,
                "unit": "requests",
                "caveat": (
                    "Open aging includes the pre-window snapshot; older "
                    "requests are structurally overrepresented."
                ),
            }
        )

    monthly = pd.read_parquet(pack.monthly_summary.path)
    if not monthly.empty:
        peak = monthly.sort_values(
            ["requests", "created_month"], ascending=[False, True]
        ).iloc[0]
        insights.append(
            {
                "id": "peak_month",
                "title": "Peak request month",
                "detail": (
                    f"{pd.Timestamp(peak['created_month']).strftime('%Y-%m')} "
                    f"has the highest detail volume ({int(peak['requests']):,} "
                    "requests) in the 24-month window."
                ),
                "metric": "requests",
                "value": int(peak["requests"]),
                "unit": "requests",
                "caveat": (
                    "The current month is partial by design and should not be "
                    "compared with complete months."
                ),
            }
        )

    geography = pd.read_parquet(pack.geography.path)
    if not geography.empty:
        by_zip = (
            geography.loc[geography["incident_zip"] != "Unspecified"]
            .groupby("incident_zip", as_index=False)["requests"]
            .sum()
            .sort_values(["requests", "incident_zip"], ascending=[False, True])
        )
        if not by_zip.empty:
            top_zip = by_zip.iloc[0]
            insights.append(
                {
                    "id": "top_zip",
                    "title": "Largest ZIP by request volume",
                    "detail": (
                        f"ZIP {top_zip['incident_zip']} has "
                        f"{int(top_zip['requests']):,} detail requests "
                        f"({_ratio(top_zip['requests'], detail_rows):.1%} of "
                        "the population)."
                    ),
                    "metric": "requests",
                    "value": int(top_zip["requests"]),
                    "unit": "requests",
                    "caveat": (
                        "ZIP volume reflects population and reporting "
                        "propensity; it is not a per-capita rate."
                    ),
                }
            )

    if quality.status != "pass":
        insights.append(
            {
                "id": "data_quality",
                "title": "Data-quality attention",
                "detail": (
                    f"Quality status is {quality.status}: "
                    f"{len(quality.failures)} critical and "
                    f"{len(quality.warnings)} warning check(s)."
                ),
                "metric": "data_quality",
                "value": len(quality.failures) + len(quality.warnings),
                "unit": "checks",
                "caveat": (
                    "Warnings are retained and shown rather than silently "
                    "corrected; critical failures block publication."
                ),
            }
        )

    return insights
