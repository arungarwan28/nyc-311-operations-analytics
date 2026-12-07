# Portfolio case study — NYC 311 service operations

## The question

Which service-request types take longest to resolve, where are the operational
bottlenecks, and how can the city improve response performance without
confusing workload with poor performance?

## Why this dataset

NYC Open Data publishes every 311 service request since 2020 (`erm2-nwe9`).
It is public, row-level, updated daily, and large enough to require real
engineering: the source bulk-republishes hundreds of thousands of rows in a
single daily timestamp. It also carries the failure modes an analyst should
practice handling — negative durations, missing geography, open work without a
duration, and complaint mixes that differ by agency and borough.

## The build

```text
Socrata :updated_at windows
  → validated, deduplicated monthly Parquet
  → DuckDB UPSERT store with checkpoint and run history
  → ten reconciled analytical marts
  → deterministic JSON exports
  → static dashboard (Pages deployment workflow; not yet deployed)
```

| Layer | What it does | Where |
|---|---|---|
| Ingestion | Fixed windows, keyset pagination, source-count reconciliation, retries, 60-day raw retention | `nyc311/socrata.py`, `nyc311/incremental.py`, `nyc311/backfill_run.py` |
| Store | Latest row per `unique_key`, atomic partitions, snapshot and quarantine routing, global validation | `nyc311/store.py`, `nyc311/validate.py` |
| Analysis | Metric registry, quality monitor, ten marts with reconciliation, censoring-aware cohorts, mix-adjusted comparisons | `nyc311/metrics.py`, `nyc311/quality.py`, `nyc311/marts.py` |
| Communication | Dashboard, status, insights, recommendations, forecast, SQL pack | `nyc311/exports.py`, `nyc311/insights.py`, `nyc311/recommendations.py`, `nyc311/forecast.py`, `sql/` |
| Delivery | Scheduled Actions refresh, Pages deploy, static dashboard | `.github/workflows/`, `site/` |

## Analytical decisions that matter

1. **Cohorts, not closed rows.** A median over closed requests makes a city
   that closes less look faster. Monthly created cohorts publish a 30-day
   closure rate only once mature, beside open rate and open aging.
2. **Mix-adjusted comparisons.** Agencies and boroughs receive different
   complaint mixes. The dashboard shows observed open rate beside an
   indirectly standardized expectation and labels the gap as a comparison aid.
3. **Suppression with visible counts.** Percentiles are null below 30 timed
   closures; counts stay visible, and the JSON records the policy used.
4. **Fail closed, publish honestly.** Critical store or quality failures stop
   marts; `status.json` is written as `failed` instead of leaving a green
   status in place. Warnings publish with visibility.
5. **One metric contract.** Names, definitions, units, aging bands, and the
   minimum sample live in one registry used by marts, exports, SQL, and docs.

## How to read a result

A high median resolution is not automatically poor performance: read it beside
the open rate (which falls when work is closed) and open-request aging (which
shows the backlog). A high agency open rate can reflect complaint mix, so
compare the observed rate with `expected_open_rate`. Volume is not a per-capita
rate, and ZIP volume reflects population and reporting propensity.

## Evidence status

The pipeline, exports, dashboard, SQL pack, automation, and tests are complete
and runnable. The live 24-month acceptance run has **not** been executed in this
workspace, so no live findings are claimed here. The dashboard can be reviewed
against a deterministic synthetic build:

```bash
python scripts/build_demo_data.py
python -m http.server 3000 --directory site --bind 0.0.0.0
```

The demo build is labeled on the page. After the acceptance run, the same
dashboard shows real counts, and the case study can quote them.

## What is intentionally out of scope

No causal inference, no forecasting beyond a labeled linear trend, no
per-capita normalization, no user accounts, no write path from the public
page, and no paid infrastructure.

## Resume bullets

Use these as written once the pipeline is in place; add the real row counts and
runtime after the acceptance run instead of inventing them.

- Built an end-to-end analytics pipeline over NYC's official 311 dataset:
  incremental `:updated_at` ingestion, deduplicated monthly Parquet, a DuckDB
  UPSERT store, checkpointing, and run history.
- Designed and documented a metric contract (cohort censoring, mix-adjusted
  open rates, minimum-sample suppression) shared by the marts, SQL pack,
  exports, and dashboard.
- Implemented a fail-closed data-quality monitor and honest status publication,
  so failed runs surface instead of silently serving stale numbers.
- Built a dependency-free static dashboard with a scheduled GitHub Actions
  refresh, a cache-persisted store, a GitHub Pages deployment workflow, and an
  automated test suite.
- Added deterministic insights, evidence-backed recommendations, and a labeled
  linear volume projection, each carrying its own caveat.

## Talking points

- Why monthly compaction is required when the source bulk-republishes hundreds
  of thousands of rows under one timestamp.
- Why `:updated_at` is the watermark and `resolution_action_updated_date` is
  not.
- Why open work has no duration, and what that does to a closed-row median.
- Why a positive mix-adjusted gap is a prompt for case review, not proof of
  poor performance.
- Why the status file must be written even when analysis fails.
