"""Phase 3 metric contract, aging bands, and small-sample policy.

The data dictionary names the analytical definitions but deliberately leaves
the minimum-volume threshold and the final aging band open.  Phase 3 fixes
both here so every mart, export, and SQL query uses the same contract.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

# A group needs at least this many timed closures before a percentile is
# published.  Below it the mart keeps the counts and sets the percentile to
# null with ``insufficient_data = true``.
MIN_SAMPLE = 30

DEFAULT_TOP_N = 10

# The data dictionary's illustrative bands ended at 180+; Phase 3 fixes the
# final open-ended band at 91+ so long-running work is always visible.
AGING_BANDS = (
    ("0-7", 0, 7),
    ("8-30", 8, 30),
    ("31-90", 31, 90),
    ("91+", 91, None),
)


@dataclass(frozen=True)
class Metric:
    """One named analytical definition shared by marts and documentation."""

    name: str
    label: str
    definition: str
    unit: str
    caveat: str

    def to_dict(self) -> dict[str, str]:
        return {
            "name": self.name,
            "label": self.label,
            "definition": self.definition,
            "unit": self.unit,
            "caveat": self.caveat,
        }


METRICS = (
    Metric(
        name="requests",
        label="Requests",
        definition=(
            "Latest row per unique_key in the 24-month detail partitions, "
            "grouped by request-created month."
        ),
        unit="requests",
        caveat="Open and closed requests are both included.",
    ),
    Metric(
        name="open_rate",
        label="Open rate",
        definition=(
            "Open detail requests divided by all detail requests in the "
            "same cohort."
        ),
        unit="share",
        caveat=(
            "Cohorts are request-created months; later cohorts have had less "
            "time to close."
        ),
    ),
    Metric(
        name="resolution_p50",
        label="Median resolution",
        definition=(
            "50th percentile of resolution_hours among closed requests with "
            "non-negative durations."
        ),
        unit="hours",
        caveat=(
            "Excludes open requests; compare beside open rate and open aging. "
            f"Groups with fewer than {MIN_SAMPLE} timed closures are suppressed."
        ),
    ),
    Metric(
        name="resolution_p90",
        label="P90 resolution",
        definition=(
            "90th percentile of resolution_hours among closed requests with "
            "non-negative durations."
        ),
        unit="hours",
        caveat="Same population and suppression rule as the median.",
    ),
    Metric(
        name="open_aging",
        label="Open-request aging",
        definition=(
            "Days from created_date to the as-of date for requests with no "
            "closed_date, bucketed 0-7, 8-30, 31-90, and 91+."
        ),
        unit="requests",
        caveat=(
            "Combines open detail requests with the pre-window open snapshot; "
            "snapshot rows are older than the detail anchor."
        ),
    ),
    Metric(
        name="closed_30d_rate",
        label="30-day resolution rate",
        definition=(
            "Share of requests in a fully mature cohort (month end at least "
            "30 days before the as-of date) closed within 720 hours with a "
            "non-negative duration."
        ),
        unit="share",
        caveat=(
            "Immature cohorts publish a null rate; the denominator includes "
            "all requests in the mature cohort, including still-open ones."
        ),
    ),
    Metric(
        name="expected_open_rate",
        label="Mix-adjusted expected open rate",
        definition=(
            "Indirect standardization: the group's complaint-type mix weighted "
            "by each complaint type's overall open rate."
        ),
        unit="share",
        caveat=(
            "A comparison aid, not a causal estimate; compare the observed "
            "open rate with this expectation rather than ranking raw rates."
        ),
    ),
    Metric(
        name="complaint_mix",
        label="Complaint mix",
        definition=(
            "Share of detail requests by complaint_type and borough."
        ),
        unit="share",
        caveat=(
            "Use alongside agency comparisons: raw cross-agency medians can "
            "reflect different complaint mixes."
        ),
    ),
    Metric(
        name="negative_duration",
        label="Negative-duration flag",
        definition=(
            "Closed requests whose closed_date is earlier than created_date."
        ),
        unit="requests",
        caveat=(
            "Retained and flagged, never silently corrected; excluded from "
            "resolution percentiles."
        ),
    ),
    Metric(
        name="volume_forecast",
        label="Projected monthly volume",
        definition=(
            "Least-squares linear projection of detail requests for the next "
            "created months, fitted on complete created months only."
        ),
        unit="requests",
        caveat=(
            "A naive trend, not a seasonal or causal model; read it as a "
            "direction beside the observed months, never as a target."
        ),
    ),
)


def metric_catalog(min_sample: int = MIN_SAMPLE) -> list[dict[str, str]]:
    """Return JSON-safe metric definitions for the dashboard contract.

    The CLI can raise the minimum sample above the default; the two
    percentile caveats must describe the rule actually used in the marts.
    """

    if min_sample < 1:
        raise ValueError("min_sample must be positive")
    catalog = [metric.to_dict() for metric in METRICS]
    for item in catalog:
        if item["name"] == "resolution_p50":
            item["caveat"] = (
                "Excludes open requests; compare beside open rate and open "
                "aging. Groups with fewer than "
                f"{min_sample} timed closures are suppressed."
            )
        elif item["name"] == "resolution_p90":
            item["caveat"] = (
                "Same population and suppression rule as the median "
                f"({min_sample} timed closures)."
            )
    return catalog


def aging_band_sql(column: str = "age_days") -> str:
    """Return the shared CASE expression for open-aging bands."""

    parts: list[str] = []
    for label, _lower, upper in AGING_BANDS[:-1]:
        parts.append(f"WHEN {column} <= {upper} THEN '{label}'")  # type: ignore[operator]
    final = AGING_BANDS[-1][0]
    return "CASE " + " ".join(parts) + f" ELSE '{final}' END"


def aging_band_order_sql(column: str = "age_days") -> str:
    """Return the shared CASE expression for deterministic band ordering."""

    parts = [
        f"WHEN {column} <= {upper} THEN {index}"
        for index, (_label, _lower, upper) in enumerate(AGING_BANDS[:-1], start=1)
    ]
    return "CASE " + " ".join(parts) + f" ELSE {len(AGING_BANDS)} END"


def min_sample_policy(min_sample: int = MIN_SAMPLE) -> dict[str, Any]:
    """Return the machine-readable suppression policy for exports."""

    if min_sample < 1:
        raise ValueError("min_sample must be positive")
    return {
        "min_sample": min_sample,
        "suppressed": (
            "Percentiles are null and insufficient_data is true when a group "
            f"has fewer than {min_sample} timed closures."
        ),
        "aging_bands": [label for label, _lower, _upper in AGING_BANDS],
    }
