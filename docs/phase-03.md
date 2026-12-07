# Phase 3 implementation report

**Date:** 2026-12-03

**Base:** `main` at `db793fd` (Phase 2 merged)

**Merged:** PR #4 as `936bee5`

**Status:** implemented and merged on `main`; live analysis not run

## What changed

Phase 3 is a separate analysis pipeline over the accepted Phase 2 store.

| Module | Responsibility |
|---|---|
| `nyc311/metrics.py` | Metric registry, `MIN_SAMPLE = 30`, fixed aging bands, SQL band helpers, JSON policy |
| `nyc311/coverage.py` | Fixed 24-month accepted-store shape and partition coverage |
| `nyc311/quality.py` | Critical store/coverage checks and warning-level dirty-data checks; quality mart frame |
| `nyc311/duckdb_utils.py` | Shared quoted path-list and scalar helpers |
| `nyc311/marts.py` | Full mart pack, reconciliation, percentile suppression, open-aging population, mature 30-day cohorts, mix-adjusted agency/borough rates |
| `nyc311/insights.py` | Deterministic business findings derived from the marts |
| `nyc311/exports.py` | Dashboard/status builders and atomic JSON writer |
| `nyc311/analysis.py` | Gate, validate, quality, mart, export orchestration; status-only export |
| `nyc311/cli.py` | `analyze` and `export-status` commands |

New tests:

- `tests/test_metrics.py`
- `tests/test_quality.py`
- `tests/test_marts_phase3.py`
- `tests/test_insights.py`
- `tests/test_exports.py`
- `tests/test_analysis.py`
- `tests/test_cli_phase3.py`
- `tests/test_coverage.py`
- `tests/test_sql_pack.py`
- `tests/phase3_support.py` (shared fixture helper)

## Mart pack

`build_mart_pack` writes ten marts (the existing monthly smoke mart plus nine
Phase 3 files). The pipeline first requires the accepted 24-month shape: the
checkpoint must list all 24 planned months, every planned partition must exist,
and only later catch-up partitions may be extra.

1. `resolution_summary.parquet`
2. `monthly_summary.parquet`
3. `agency_summary.parquet`
4. `agency_complaint_type.parquet`
5. `borough_summary.parquet`
6. `complaint_mix.parquet`
7. `geography.parquet`
8. `open_aging.parquet`
9. `data_quality.parquet`
10. `monthly_volume.parquet`

Every detail mart is reconciled to the deduplicated detail population. Open
aging is reconciled to detail open rows plus the pre-window snapshot. Complaint
mix shares must sum to 1. A reconciliation failure writes no replacement for
that mart and fails the analysis.

Two comparison fields close the former F-1/F-2 gaps. `monthly_summary` publishes
`mature_30d`, `closed_within_30d`, and `closed_30d_rate`; the month is mature
only when its end is at least 30 days before the as-of date, and immature
cohorts publish a null rate. `agency_summary` and `borough_summary` publish
`expected_open_rate` (the group's complaint-type mix weighted by overall type
open rates) and `open_rate_gap_vs_mix`; these are comparison aids, not causal
estimates.

Resolution percentiles are null below the minimum sample while counts remain
visible. Percentiles exclude open requests and negative durations.

## Quality monitor

The monitor runs `validate_store` plus read-only DuckDB checks. Critical checks
are store validation, missing partitions for planned months, duplicate keys,
and detail/snapshot overlap. Warnings cover quarantined rows, negative
durations, closed requests without a duration, missing geography, future created
dates, and missing source timestamps.

`run_analysis` stops before marts when a critical check fails. Warnings are
published, not hidden.

## Exports

`run_analysis` writes:

- `site-data/dashboard.json`
- `site-data/insights.json`
- `site-data/status.json`

They are temp-then-replace JSON files. The dashboard and status use the last
successful update run ID. `status.json` supports `ok`, `warn`, `running`,
`failed`, `incomplete`, and `missing`. `export-status` writes the same status
payload without building marts, so a failed or incomplete run can still publish
an honest state. A failed `analyze` also writes a `failed` status before
re-raising, so the previous green status is not left in place. A corrupt
checkpoint or run history is reported as `failed` rather than preventing
`export-status` from writing anything.

## CLI

```bash
python -m nyc311.cli analyze --as-of 2026-11-30
python -m nyc311.cli export-status
```

`analyze` requires a complete Phase 2 checkpoint, complete snapshot, valid
store, and every planned detail month present. It prints a JSON summary with the
run ID, row counts, quality status, mart counts, and output paths.

## SQL pack

`sql/01_executive_summary.sql` through
`sql/07_data_quality.sql` provide read-only analyses over the Parquet marts.
`sql/README.md` documents the commands, contract, and caveats. A pytest test
executes all seven files against a fresh synthetic mart pack so a schema rename
cannot silently break the pack.

## Verification performed

On this branch, using Python 3.12.3 and the pinned development environment:

```text
python -m pytest
330 passed  # Phase 3 slice; the full tree reports 356
```

Also run:

```text
python -m compileall -q nyc311
```

The full tree reports 356 tests after Phases 4–6; the Phase 3 slice alone was
330. No live Phase 2 or Phase 3 run was performed. The tests use synthetic stores
built through the real `clean_page`, checkpoint, snapshot, and partition
writers; they do not prove live Socrata behavior, current NYC data, or the
production 24-month scale.

## Known limitations

- **Phase 2 gate:** the accepted 24-month store does not exist yet. Phase 3
  cannot produce authoritative business findings until the closeout runbook and
  two live updates are done. The 24-month shape and every planned partition are
  checked before any mart is written.
- **Closed-row percentiles:** open work has no duration, so a city that closes
  less can look faster. Read percentiles beside open rate and aging.
- **Complaint mix:** resolution medians are not case-mix standardized. Open-rate
  comparisons do include the mix-adjusted expectation and gap; compare medians
  within complaint type before calling a difference performance.
- **Partial current month:** the current created month is incomplete by design.
- **Snapshot aging:** the `91+` band includes pre-window open rows and is
  intentionally older than the detail window.
- **Generated output:** `site-data/` is not committed; the Phase 4 dashboard
  reads it.
- **No automation at Phase 3 close:** Phase 3 added no GitHub Actions, Pages/Sites
  deploy, or scheduler. Phase 5 now supplies the workflows; `tests` has run,
  while `backfill`, `refresh`, and Pages deployment have not.
- **No causal claims:** insights are associations with caveats, not impact
  estimates.

## How to run after Phase 2 acceptance

```bash
# 1. Confirm the accepted Phase 2 store after the first update.
python -m nyc311.cli status

# 2. Build Phase 3 marts and exports. Leave --as-of unset so open
#    aging and the forecast's complete-month cut use the current date.
python -m nyc311.cli analyze

# 3. Inspect quality and status.
python -c "import json; print(json.load(open('site-data/status.json'))['state'])"

# 4. Run the SQL pack (DuckDB is a library here, not the standalone CLI).
for f in sql/*.sql; do
  python -c 'import sys, duckdb; duckdb.sql(open(sys.argv[1]).read()).show()' "$f"
done

# 5. Mark Phase 3 accepted only after recording the live counts and evidence.
```

The acceptance evidence should include the as-of date, run ID, detail and
snapshot row counts, quality status/warnings, mart row counts, and the analysis
runtime.
