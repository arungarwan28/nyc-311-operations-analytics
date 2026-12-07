# Phase 3 plan — analytical marts, quality, and exports

**Status:** implemented and merged on `main` (PR #4, `936bee5`); not yet run
against a live accepted Phase 2 store. Phase 2 acceptance remains the entry gate.
This plan records the Phase 3 scope; Phases 4–6 later delivered the dashboard,
automation, and forecast/recommendations noted as out of scope below. The F-1
(cohort censoring) and F-2 (case-mix standardization) follow-ups are included:
monthly cohorts publish a mature 30-day closure rate, and agency/borough marts
publish an indirectly standardized expected open rate.

## 1. Objective

Turn the accepted 24-month curated store into a small, auditable analytical
product:

- one metric contract shared by SQL, marts, documentation, and the dashboard;
- marts that answer volume, resolution, mix, geography, and open-aging
  questions;
- a data-quality monitor that fails closed;
- deterministic JSON exports for the Phase 4 dashboard;
- a read-only SQL analysis pack;
- no live ingestion, scheduling, dashboard front end, or deployment.

The pipeline is a separate `analyze` command. `update` keeps its Phase 2
behavior. Live analysis is run only after the Phase 2 closeout runbook has
produced a complete backfill, open snapshot, catch-up, and at least one update.

## 2. Scope

### In scope

| Area | Deliverable |
|---|---|
| Metric registry | `nyc311/metrics.py`: names, definitions, units, caveats, `MIN_SAMPLE = 30`, fixed aging bands, 30-day cohort/mix-adjusted metrics, JSON catalog |
| Mart pack | `nyc311/marts.py`: resolution, mature 30-day monthly, agency/agency-type, borough, complaint mix, geography, open aging, data quality, mix-adjusted rates |
| Quality | `nyc311/quality.py`: critical store checks plus warning-level dirty-data checks |
| Insights | `nyc311/insights.py`: deterministic findings backed by mart values |
| Exports | `nyc311/exports.py`: `dashboard.json`, `status.json`, `insights.json` |
| Pipeline | `nyc311/analysis.py`: gate, validate, quality, marts, exports |
| CLI | `analyze`, `export-status` |
| SQL | `sql/*.sql` read-only analysis pack |
| Tests | metrics, quality, coverage, mart pack, insights, exports, analysis, CLI, SQL pack |

### Out of scope

- The static dashboard front end (Phase 4).
- GitHub Actions, Pages/Sites deployment, scheduling (Phase 5).
- Forecasting, recommendations, cohort survival models (Phase 6).
- Any live backfill, snapshot, catch-up, update, or `analyze` run in this
  branch.
- Causal claims. The insights report associations and caveats.

## 3. Entry gate

`analyze` requires all of the following, enforced in code:

1. A checkpoint exists.
2. `require_update_ready` passes: complete backfill, complete snapshot,
   recorded catch-up bounds, and an incremental watermark.
3. The checkpoint lists the fixed **24 contiguous months** from `detail_start`.
4. Every planned month has a partition; later catch-up partitions are allowed,
   but any other extra partition is rejected.
5. The open snapshot file exists.
6. Global store validation passes.

A failed gate exits non-zero, writes a `status.json` with `state: "failed"`,
and does not publish a new dashboard. `export-status` remains available for a
standalone status-only failure page.

## 4. Metric contract

The default is `MIN_SAMPLE = 30` timed closures; `analyze --min-n` can raise
it for a stricter run. A group below the active threshold keeps its counts and
sets `p50`/`p90` to null with `insufficient_data = true`. Counts and open rates
are never suppressed, and the dashboard definitions/policy use the active
threshold rather than a hard-coded 30.

| Metric | Definition | Unit |
|---|---|---|
| `requests` | Latest row per `unique_key` in the 24-month detail partitions, grouped by created month | requests |
| `open_rate` | Open detail requests / all detail requests in the cohort | share |
| `resolution_p50` | 50th percentile of `resolution_hours` among timed closed requests with non-negative durations | hours |
| `resolution_p90` | 90th percentile of the same population | hours |
| `open_aging` | Days from `created_date` to the as-of date for open requests, bucketed `0-7`, `8-30`, `31-90`, `91+` | requests |
| `closed_30d_rate` | Requests in a mature created-month cohort closed within 720 hours / all requests in that cohort; null while the cohort is immature | share |
| `expected_open_rate` | Group complaint-type mix weighted by each type's overall open rate | share |
| `open_rate_gap_vs_mix` | Observed open rate minus `expected_open_rate` | share |
| `complaint_mix` | Share of detail requests by complaint type and borough | share |
| `negative_duration` | Closed request with `closed_date < created_date`; retained and flagged, excluded from percentiles | requests |

`open_aging` uses the detail open requests plus the pre-window open snapshot,
because that union is the current open population. Detail marts use detail
partitions only. A created month is mature only when its end is at least 30 days
before the as-of date; `closed_30d_rate` is null for every immature cohort.
Agency and borough `expected_open_rate` values are indirect standardization by
complaint type, not causal estimates.

## 5. Mart pack

All files are written under `data/mart/` and replaced atomically. Each detail
mart reconciles its request total to the deduplicated detail population; open
aging reconciles to the open population; complaint-mix shares sum to 1.

| File | Grain | Population |
|---|---|---|
| `resolution_summary.parquet` | All detail | Detail |
| `monthly_summary.parquet` | Created month | Detail |
| `agency_summary.parquet` | Agency | Detail |
| `agency_complaint_type.parquet` | Agency + complaint type | Detail |
| `borough_summary.parquet` | Borough | Detail |
| `complaint_mix.parquet` | Complaint type + borough | Detail |
| `geography.parquet` | Borough + ZIP + community board | Detail |
| `open_aging.parquet` | As-of + borough + age band | Detail open + snapshot |
| `data_quality.parquet` | Check | Quality report |
| `monthly_volume.parquet` | Existing smoke mart | Detail |

Resolution marts carry `requests`, `open_requests`, `closed_requests`,
`open_rate`, `timed_closed`, `negative_durations`, `p50`, `p90`,
`insufficient_data`, and `_built_at`. `monthly_summary` also carries
`closed_within_30d`, `mature_30d`, and `closed_30d_rate`; `agency_summary` and
`borough_summary` also carry `expected_open_rate` and `open_rate_gap_vs_mix`.

## 6. Data quality

Critical (fail closed):

- store validation problems;
- a planned detail month without a partition;
- duplicate `unique_key` values across partitions;
- a key in both detail and the open snapshot.

Warning (publish with visibility):

- quarantined rows;
- negative durations;
- closed requests without a duration;
- missing/blank/Unspecified borough;
- missing/blank/Unspecified ZIP;
- missing/blank/Unspecified community board;
- future `created_date` relative to the as-of date;
- missing `source_updated_at`.

A critical failure stops `analyze` before the mart pack is published. Warnings
set `quality.status = "warn"` and `status.state = "warn"` while keeping the JSON
available.

## 7. Exports

### `site-data/dashboard.json`

Versioned dashboard payload: `meta`, `summary`, monthly trend, top agencies,
agency/type rows, boroughs, complaint mix, geography, open aging, quality,
deterministic insights, metric definitions, and suppression policy.

### `site-data/status.json`

Versioned operational status: state (`ok`, `warn`, `running`, `failed`,
`incomplete`, `missing`), run IDs, last attempt/success, source update time,
counts, validation, quality, checkpoint, and mart inventory. `status.json` is
also writable by `export-status` when the store is failed or incomplete.

### `site-data/insights.json`

The dashboard's insights array as a standalone file for the Phase 4 front end.

All three are written temp-then-replace. The dashboard and status share the
last successful update `run_id`; they do not invent a separate analysis run.

## 8. CLI

```bash
python -m nyc311.cli analyze \
  --data-dir data \
  --out-dir site-data \
  --as-of 2026-11-30 \
  --min-n 30 \
  --top-n 10

python -m nyc311.cli export-status \
  --data-dir data \
  --out-dir site-data
```

`analyze` prints a JSON summary of the run, quality status, mart row counts, and
output paths. `export-status` prints only the status path.

## 9. SQL analysis pack

Seven read-only files under `sql/` cover the executive summary, agency
resolution, complaint mix, borough comparison, open aging, geographic hotspots,
and data quality. They read `data/mart/*.parquet`; `sql/README.md` documents the
commands and metric caveats.

## 10. Verification

Automated:

```bash
python -m pytest
python -m compileall -q nyc311
```

The branch adds focused tests for the registry, quality monitor, every mart,
reconciliation, suppression, accepted-store coverage, insights, export shapes,
atomic writes, failure statuses, analysis gates, and the two CLI commands. Phase 3 added 42 tests to the 288-test Phase 2 baseline. The full tree now
reports **357 passed** after Phases 4–6; the Phase 3 slice alone was 330.

Live acceptance (after Phase 2 closeout):

1. Run `python -m nyc311.cli analyze --as-of <date>` on the accepted store.
2. Confirm `quality.status` is `pass` or only expected warnings.
3. Confirm every detail mart request total equals the deduplicated detail
   population and `open_aging` equals the open population.
4. Confirm `dashboard.json` and `status.json` share the last successful update
   run ID.
5. Run each SQL file against the produced marts.
6. Record the run ID, counts, as-of date, and quality status in the Phase 3
   report or portfolio notes.

## 11. Known limits

- Closed-row percentiles exclude open work; read them beside open rate and open
  aging.
- Raw cross-agency and cross-borough medians can reflect complaint mix. The
  exports include the caveat and a mix-adjusted open-rate expectation; compare
  medians within complaint type and open rates against their expectation.
- The current month is partial by design.
- Volume is not a per-capita rate.
- The pre-window snapshot makes the `91+` band structurally older than the
  detail window.
- The JSON exports are generated output. They are not committed; the Phase 4
dashboard consumes them.
- No live Phase 3 result exists until the Phase 2 acceptance run is complete.
