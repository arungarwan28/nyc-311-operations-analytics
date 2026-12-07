# Phase 6 implementation report — forecast, recommendations, portfolio

**Date:** 2026-12-06

**Base:** Phase 3 tree on `phase3-6-live` (merged as `936bee5`)

**Status:** code-complete; outputs exercised on synthetic data only

## What changed

| Module | Responsibility |
|---|---|
| `nyc311/forecast.py` | Least-squares volume projection over complete created months |
| `nyc311/recommendations.py` | Deterministic, evidence-backed operational recommendations |
| `nyc311/exports.py` | Publishes `forecast` and `recommendations` in `dashboard.json` |
| `nyc311/metrics.py` | Adds the `volume_forecast` definition to the shared registry |
| `docs/portfolio.md` | Case study, method notes, and resume bullets |

## Forecast

`build_forecast` fits a straight line to the last up-to-12 **complete** created
months of detail volume:

- the partial current month is excluded;
- fewer than six complete months return `available: false` with a reason;
- projections are rounded and clamped at zero;
- the payload carries the fitted window, slope, R², average volume, and a
  caveat.

```json
{
  "available": true,
  "method": "Least-squares linear trend over the last 12 complete created months",
  "window_start": "2025-12",
  "window_end": "2026-11",
  "slope_requests_per_month": 0.0,
  "r_squared": 0.0,
  "next_months": [
    {"created_month": "2026-12", "projected_requests": 267}
  ],
  "caveat": "A least-squares trend over complete created months only. ..."
}
```

This is intentionally not a seasonal model. A portfolio reader gets a
direction with its fit quality and caveat, not a forecast dressed up as
certainty.

## Recommendations

Each rule reads published mart columns and records the value that triggered it.
Thresholds are module constants so they can be reviewed:

| Rule | Trigger | Priority |
|---|---|---|
| `mix_adjusted_agency_open_rate` | agency requests >= `--min-n`, observed open rate at least 5 pp above its mix-adjusted expectation | high at 10 pp, else medium |
| `long_open_backlog` | 91+ day share of the open population >= 25% | high at 40%, else medium |
| `high_open_rate_complaint_type` | type requests >= `--min-n` and open rate 5 pp above citywide | medium |
| `high_open_rate_zip` | ZIP requests >= `--min-n` and open rate 5 pp above citywide | low |
| `resolve_quality_warnings` | any quality warning | medium |

Recommendations are sorted by priority and carry `id`, `priority`, `title`,
`action`, `evidence`, `metric`, `value`, and `caveat`. Every item is traceable
to a mart value; none is generated from prose or an external model.

The synthetic demo store exercises the backlog and quality rules, and the test
suite exercises the mix-adjusted agency rule directly.

## Metric contract

`volume_forecast` joins the registry with its definition, unit, and caveat, so
the dashboard's "How to read these numbers" section documents the projection
the same way it documents the observed metrics.

## Verification performed

```text
python -m pytest tests/test_forecast.py tests/test_recommendations.py -q
7 passed
```

Also covered by the dashboard export test: every build publishes a
`forecast` object and a `recommendations` array. The synthetic demo run
produced three projected months at a flat 267 requests, R² 0.0, and four
recommendations (backlog, mix-adjusted agency gap, complaint type, quality
warnings). The flat series is a property of the synthetic generator, so it is
not evidence about the live fit.

Not verified: forecast accuracy on the real 24-month store. That needs the
Phase 2 acceptance run; a backtest on live data is the next validation step.

## Limitations

- The forecast ignores seasonality, holidays, agency policy changes, and
  reporting-propensity shifts.
- R² is a fit diagnostic, not a prediction interval; no uncertainty band is
  published.
- Recommendations describe associations and operational follow-ups, not causal
  impact or expected savings.
- Thresholds are fixed constants; they were chosen for interpretability, not
  tuned on outcomes.
- The 91+ backlog includes the pre-window snapshot, so it is structurally
  older than the detail window.
