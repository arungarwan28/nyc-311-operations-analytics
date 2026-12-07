# Phase 3 SQL analysis pack

These queries run against the Parquet marts written by:

```bash
python -m nyc311.cli analyze
```

They are read-only. Run them from the repository root with the DuckDB package
from `requirements.txt`:

```bash
for f in sql/*.sql; do
  python -c 'import sys, duckdb; duckdb.sql(open(sys.argv[1]).read()).show()' "$f"
done
```

The pinned Python environment includes DuckDB as a library, not the separate
`duckdb` command-line tool. If you do have the CLI, the equivalent command for
one file is `duckdb -c ".read sql/01_executive_summary.sql"`.

If the data directory is not `data/`, replace the `read_parquet('data/mart/...')`
paths or run the queries from the directory that contains that layout; the
Phase 2 closeout runbook's step 8.4 shows the throwaway-directory symlink form
for `data-fresh`.

## Query index

| File | Question |
|---|---|
| `01_executive_summary.sql` | Volume, open rate, resolution percentiles, long-open backlog, and mature 30-day cohorts |
| `02_resolution_by_agency.sql` | Agency workload, timed closures, and mix-adjusted open rates |
| `03_complaint_mix.sql` | Complaint mix and within-type/borough open rates |
| `04_borough_comparison.sql` | Borough volume, mix-adjusted open rate, resolution, and aging distribution |
| `05_open_aging.sql` | How old the open population is, overall and by borough |
| `06_geographic_hotspots.sql` | ZIP/community-board volume and open-rate hotspots |
| `07_data_quality.sql` | Critical failures and warnings from the quality mart |

## Contract

- **Population:** detail marts use the latest row per `unique_key` in the
  24-month detail partitions. `open_aging` adds the pre-window open snapshot.
- **Open:** `closed_date IS NULL`.
- **Resolution:** `resolution_hours` for closed requests with non-negative
  durations. Open requests are not assigned a duration.
- **30-day cohort:** a created month is mature only when its month end is at
  least 30 days before the as-of date; the rate's denominator includes every
  request in that cohort.
- **Mix adjustment:** agency and borough expected open rates weight each
  complaint type's overall open rate by that group's type mix.
- **Minimum sample:** the default is 30 timed closures (`analyze --min-n` can
  raise it). A group below the active threshold keeps its counts but has
  `p50`/`p90` set to null and `insufficient_data = true`; the dashboard
  definitions and suppression policy record the threshold used for that run.
- **Aging bands:** `0-7`, `8-30`, `31-90`, `91+` days.
- **Missing geography:** null, blank, or `Unspecified` values are normalized to
  `Unspecified`, not dropped.
- **Quality:** a critical failure stops `analyze` before marts are published;
  warnings are retained in `data_quality.parquet`, `status.json`, and
  `dashboard.json`.

## Caveats

- Closed-row percentiles exclude open work; read them beside open rate and aging.
- Raw cross-agency comparisons can reflect different complaint mixes; compare
  the observed open rate with the mix-adjusted expectation, or within type,
  before treating a difference as performance.
- Detail cohorts are request-created months; later cohorts have had less time to
  close.
- The current month is partial by design.
- Volume is not a per-capita rate.
