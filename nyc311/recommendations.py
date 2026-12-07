"""Deterministic, evidence-backed recommendations from the mart pack.

Each rule reads only published mart columns and carries the value that
triggered it, so a recommendation can always be traced back to a number.  The
rules describe operational follow-ups and associations; they do not estimate
causal impact.
"""

from __future__ import annotations

from typing import Any

import pandas as pd

from .marts import MartPack
from .metrics import MIN_SAMPLE
from .quality import QualityReport

# An agency or borough must exceed its mix-adjusted expectation by this many
# share points before the gap is worth a recommendation.
MIX_GAP_THRESHOLD = 0.05
MIX_GAP_HIGH = 0.10
# Share of the open population at 91+ days that triggers a backlog review.
LONG_OPEN_SHARE_THRESHOLD = 0.25
LONG_OPEN_SHARE_HIGH = 0.40
# A complaint type or ZIP must beat the overall open rate by this much.
OPEN_RATE_GAP_THRESHOLD = 0.05

_PRIORITY_ORDER = {"high": 0, "medium": 1, "low": 2}


def _read(path) -> pd.DataFrame:
    try:
        return pd.read_parquet(path)
    except (OSError, ValueError):
        return pd.DataFrame()


def _rows(frame: pd.DataFrame) -> list[dict[str, Any]]:
    return frame.to_dict(orient="records")


def build_recommendations(
    pack: MartPack,
    quality: QualityReport,
    *,
    min_n: int = MIN_SAMPLE,
) -> list[dict[str, Any]]:
    """Return ranked recommendations, each backed by mart values."""

    if min_n < 1:
        raise ValueError("min_n must be positive")

    recommendations: list[dict[str, Any]] = []

    resolution = _read(pack.resolution_summary.path)
    overall_open_rate = (
        float(resolution.iloc[0]["open_rate"]) if not resolution.empty else 0.0
    )

    agencies = _read(pack.agency_summary.path)
    if not agencies.empty:
        eligible = agencies.loc[
            (agencies["agency"] != "Unspecified")
            & (agencies["requests"] >= min_n)
            & (agencies["open_rate_gap_vs_mix"] >= MIX_GAP_THRESHOLD)
        ].sort_values(
            ["open_rate_gap_vs_mix", "requests", "agency"],
            ascending=[False, False, True],
        )
        if not eligible.empty:
            top = _rows(eligible.head(3))
            largest = float(eligible["open_rate_gap_vs_mix"].iloc[0])
            summary = "; ".join(
                f"{row['agency']} {float(row['open_rate']):.1%} vs "
                f"{float(row['expected_open_rate']):.1%} expected"
                for row in top
            )
            count = len(eligible)
            noun = "agency" if count == 1 else "agencies"
            verb = "exceeds" if count == 1 else "exceed"
            recommendations.append(
                {
                    "id": "mix_adjusted_agency_open_rate",
                    "priority": "high" if largest >= MIX_GAP_HIGH else "medium",
                    "title": "Agencies hold more open work than their complaint mix explains",
                    "action": (
                        "Review intake triage and closure practice for these "
                        "agencies, starting with the largest gap."
                    ),
                    "evidence": (
                        f"{count} {noun} {verb} the mix-adjusted open rate "
                        f"by at least {MIX_GAP_THRESHOLD * 100:.0f} percentage "
                        f"points: {summary}."
                    ),
                    "metric": "open_rate_gap_vs_mix",
                    "value": round(largest, 4),
                    "caveat": (
                        "Indirect standardization is a comparison aid, not a "
                        "causal estimate; confirm with case-level review."
                    ),
                }
            )

    aging = _read(pack.open_aging.path)
    if not aging.empty:
        total_open = int(aging["open_requests"].sum())
        long_rows = aging.loc[aging["age_band"] == "91+"]
        long_open = int(long_rows["open_requests"].sum())
        share = long_open / total_open if total_open else 0.0
        if total_open and share >= LONG_OPEN_SHARE_THRESHOLD:
            by_borough = (
                long_rows.groupby("borough", as_index=False)["open_requests"]
                .sum()
                .sort_values(
                    ["open_requests", "borough"], ascending=[False, True]
                )
            )
            top_borough = (
                _rows(by_borough.head(1))[0] if not by_borough.empty else None
            )
            evidence = (
                f"{long_open:,} of {total_open:,} open requests "
                f"({share:.1%}) are 91+ days old"
            )
            if top_borough is not None:
                evidence += (
                    f"; {top_borough['borough']} holds "
                    f"{int(top_borough['open_requests']):,} of them"
                )
            recommendations.append(
                {
                    "id": "long_open_backlog",
                    "priority": (
                        "high"
                        if share >= LONG_OPEN_SHARE_HIGH
                        else "medium"
                    ),
                    "title": "The 91+ day backlog needs an owner",
                    "action": (
                        "Assign closure triage for the oldest open requests, "
                        "beginning with the borough carrying the largest share."
                    ),
                    "evidence": evidence + ".",
                    "metric": "open_aging",
                    "value": round(share, 4),
                    "caveat": (
                        "Open aging includes the pre-window snapshot, so older "
                        "requests are structurally overrepresented."
                    ),
                }
            )

    mix = _read(pack.complaint_mix.path)
    if not mix.empty:
        by_type = mix.groupby("complaint_type", as_index=False)[
            ["requests", "open_requests"]
        ].sum()
        by_type["open_rate"] = (
            by_type["open_requests"] / by_type["requests"]
        )
        eligible = by_type.loc[
            (by_type["complaint_type"] != "Unspecified")
            & (by_type["requests"] >= min_n)
            & (by_type["open_rate"] >= overall_open_rate + OPEN_RATE_GAP_THRESHOLD)
        ].sort_values(
            ["open_rate", "requests", "complaint_type"],
            ascending=[False, False, True],
        )
        if not eligible.empty:
            top = _rows(eligible.head(1))[0]
            recommendations.append(
                {
                    "id": "high_open_rate_complaint_type",
                    "priority": "medium",
                    "title": "One complaint type closes well below the citywide rate",
                    "action": (
                        "Walk a sample of this type with the responsible "
                        "agency and document where closure stalls."
                    ),
                    "evidence": (
                        f"{top['complaint_type']} is open at "
                        f"{float(top['open_rate']):.1%} across "
                        f"{int(top['requests']):,} requests, versus "
                        f"{overall_open_rate:.1%} citywide."
                    ),
                    "metric": "open_rate",
                    "value": round(float(top["open_rate"]), 4),
                    "caveat": (
                        "A higher open share can reflect request age, "
                        "eligibility rules, or reporting mix, not only speed."
                    ),
                }
            )

    geography = _read(pack.geography.path)
    if not geography.empty:
        by_zip = geography.groupby("incident_zip", as_index=False)[
            ["requests", "open_requests"]
        ].sum()
        by_zip["open_rate"] = by_zip["open_requests"] / by_zip["requests"]
        eligible = by_zip.loc[
            (by_zip["incident_zip"] != "Unspecified")
            & (by_zip["requests"] >= min_n)
            & (by_zip["open_rate"] >= overall_open_rate + OPEN_RATE_GAP_THRESHOLD)
        ].sort_values(
            ["open_rate", "requests", "incident_zip"],
            ascending=[False, False, True],
        )
        if not eligible.empty:
            top = _rows(eligible.head(1))[0]
            recommendations.append(
                {
                    "id": "high_open_rate_zip",
                    "priority": "low",
                    "title": "A ZIP code carries an outsized open share",
                    "action": (
                        "Check local routing and field capacity for this ZIP "
                        "before treating the gap as demand alone."
                    ),
                    "evidence": (
                        f"ZIP {top['incident_zip']} is open at "
                        f"{float(top['open_rate']):.1%} across "
                        f"{int(top['requests']):,} requests, versus "
                        f"{overall_open_rate:.1%} citywide."
                    ),
                    "metric": "open_rate",
                    "value": round(float(top["open_rate"]), 4),
                    "caveat": (
                        "ZIP volume is not a per-capita rate and reflects "
                        "population and reporting propensity."
                    ),
                }
            )

    if quality.warnings:
        labels = ", ".join(check.label for check in quality.warnings[:3])
        warning_count = len(quality.warnings)
        warning_noun = "check" if warning_count == 1 else "checks"
        recommendations.append(
            {
                "id": "resolve_quality_warnings",
                "priority": "medium",
                "title": "Close the open data-quality warnings",
                "action": (
                    "Fix or explicitly accept the flagged records before the "
                    "next publication so the caveats stay visible."
                ),
                "evidence": (
                    f"{warning_count} warning {warning_noun} fired: {labels}"
                    + ("…" if warning_count > 3 else ".")
                ),
                "metric": "data_quality",
                "value": len(quality.warnings),
                "caveat": (
                    "Warnings are retained and shown rather than silently "
                    "corrected; critical failures block publication."
                ),
            }
        )

    recommendations.sort(
        key=lambda item: _PRIORITY_ORDER.get(item["priority"], 3)
    )
    return recommendations
