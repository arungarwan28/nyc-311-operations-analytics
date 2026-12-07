# NYC 311 Service Operations & Response-Time Analytics

A Data Analyst portfolio project built on the official NYC 311 service-request dataset. The target product is a public dashboard that shows request volume, resolution performance, borough and agency comparisons, open-request aging, geographic hotspots, trends, data-quality status, and business recommendations.

**Current phase: all six phases are code-complete; live data is pending. Phase 2 delivered month math, the shared live-contract helper, the DuckDB store, checkpoint/run history, the no-write planner, the created-window CSV transport, the multi-month backfill loop, the open snapshot, catch-up, the daily `update` with 60-day raw retention, the monthly-volume smoke mart, `status`, and global store validation (288-test baseline). Phase 3 adds the metric registry, full mart pack, data-quality monitor, deterministic insights, `dashboard.json`/`status.json`/`insights.json` exports, the `analyze` and `export-status` commands, and the SQL analysis pack. Phase 4 adds the dependency-free static dashboard in `site/`; Phase 5 adds the test, backfill, and refresh-and-publish workflows plus the Pages runbook; Phase 6 adds the labeled volume projection, evidence-backed recommendations, and the portfolio case study. The tree is covered by 356 tests. No Phase 2 backfill, snapshot, catch-up, or update has run live, so `analyze` has not produced live findings and the dashboard has only been rendered against a labeled synthetic build. The 24-month acceptance run on your machine, followed by two live updates (the second a no-op), remains the gate.**

> **GitHub status (2026-12-07):** the project is published in the public GitHub repository `arungarwan28/nyc-311-operations-analytics`. PR #1 was squash-merged as `6d03bd6`; PR #2 was squash-merged as `88821fe`; PR #4 merged `phase3-6-live` as `936bee5`. The Phase 2 code at `8fa21bd` adds the incremental update/60-day retention slice, the smoke mart, `status`, global validation, and the catch-up failure-record/pending-history fixes, with 288 passing tests at that commit. The Phase 3–6 tree adds the analysis pipeline, marts, quality monitor, exports, SQL pack, static dashboard, automation workflows, forecast and recommendations, and 356 tests; the code is merged at `936bee5`, and subsequent publication-hardening and documentation follow-ups are merged on `main`. The catch-up tail fix (`_catchup_end`) is already on `main` in `88821fe`. The `tests` workflow passed on PR #4, PR #6, PR #7, and the corresponding `main` merge commits (pytest, compileall, and node --check site/app.js); the `backfill`, `refresh`, and Pages workflows have not run, and no live analysis or deployment exists.

## Business question

Which service-request types take longest to resolve, where are operational bottlenecks, and how can NYC improve response performance without confusing workload with poor performance?

## What Phase 1 proves

Phase 1 de-risks the hardest external dependency before building the warehouse or dashboard:

- The live dataset is **`erm2-nwe9` — “311 Service Requests from 2020 to Present.”**
- The hidden Socrata system fields **`:id`** and **`:updated_at`** are readable, so incremental ingestion can use a real modification watermark.
- The pinned schema contract matches the live metadata: selected fields and API types pass validation.
- A bounded `:updated_at` window can be fetched with retry logic and keyset pagination. A live 3,829-row window was fetched in 8 pages with 3,829 unique IDs and an exact source-count match.
- Rows are normalized, deduplicated on `unique_key`, validated, and written to local Parquet.
- For a window below the sample cap, the writer rejects a missing source count, a count mismatch, or duplicate `:id` values before writing; the verifier and producer share one reconciliation helper.
- The local test suite covers schema changes, duplicate handling, negative durations, missing source timestamps, retry behavior, count reconciliation, verifier limits, CLI exit codes, empty-window failures, catch-up memory preflight, fixed-window repair, history-start routing, and completion invariants.

### Live verification snapshot (2026-11-30)

| Check | Observed |
|---|---|
| Dataset metadata | `erm2-nwe9`, 48 metadata columns |
| Source updated | `2026-11-30T02:37:55Z` |
| Schema hash | `d7f1dc200762` |
| `:id` / `:updated_at` | Available and populated |
| Sample window | 6 hours ending at the metadata-reported source update time |
| Rows reported by source in that window | 536,897 |
| Rows fetched for the local proof | 5,000 (intentional cap) |
| Pagination verification | 3,829 rows; 8 pages; 3,829 unique IDs; source count 3,829; OK |
| Rows written | 5,000 |
| Unique keys in sample | 5,000 |
| Open requests in sample | 60 |
| Local Parquet size | 321 KB |

A post-reconciliation regression sample also wrote 1,000 unique rows with `validation.ok: true`; it was marked `limited_by_sample_cap: true` because the source window contained 536,897 rows.

### Important source finding: daily deltas are bulk deltas

The source republishes many rows under a single `:updated_at` timestamp. On 2026-11-30, **536,897 rows shared `2026-11-30T02:33:09.053Z`**, and 464,291 of those were HPD records. The previous day had another bulk timestamp with 114,203 rows.

This means:

- `:updated_at` is still the correct watermark, but a daily window can contain **hundreds of thousands of rows**, not a small new-request delta.
- The pipeline must plan for roughly 100–110 API pages per daily run in a large window at 5,000 rows per JSON page, with backoff and an optional Socrata app token.
- Phase 2 must **compact** daily updates into deduplicated monthly Parquet partitions. Retaining and replaying every daily bulk batch forever would waste storage and time.
- The 5,000-row local sample is a contract sample ordered by `:id`; it is not a representative analytical sample. The CLI reports `limited_by_sample_cap: true` and adds a warning.

## Quick start

Phase 1 is intentionally run from the repository root; packaging and installation are deferred. It was tested with **Python 3.12.3** and requires Python 3.10+. Runtime and development dependencies are pinned to the tested versions.

### 1. Create a virtual environment

macOS/Linux:

```bash
python3 -m venv .venv
source .venv/bin/activate
```

Windows PowerShell:

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
```

### 2. Install dependencies

```bash
python -m pip install --upgrade pip
python -m pip install -r requirements-dev.txt
```

### 3. Run the tests

```bash
python -m pytest
```

Expected: **356 passed**.

### 4. Probe the live source contract (read-only)

```bash
python -m nyc311.cli probe
```

Expected JSON includes `"schema_ok": true`, `"system_fields_ok": true`, and a recent `source_updated_at_utc`.

### 5. Fetch a bounded local sample

```bash
python -m nyc311.cli fetch-sample --hours 6 --limit 5000
```

This writes two files under `data/raw/`:

- `socrata_window_<start>_<end>.parquet` — normalized, deduplicated sample
- `socrata_window_<start>_<end>.json` — query window, counts, validation results

Raw files are ignored by Git. The command exits non-zero if the schema changes, the system fields disappear, the window is empty, a window below the sample cap cannot be count-verified, pagination returns duplicate `:id` values, or critical validation fails. A window at or above the sample cap is treated as a partial sample and marked `limited_by_sample_cap: true`; it still rejects duplicate IDs but does not require a source-count match.

### 6. Verify pagination against a bounded live window (read-only)

```bash
python -m nyc311.cli verify-window \
  --start 2026-11-30T02:38:26.850+00:00 \
  --end 2026-11-30T02:38:26.851+00:00 \
  --page-size 500
```

Observed result: 8 pages, source count 3,829, fetched 3,829, unique IDs 3,829, duplicate rows 0, `ok: true`. Socrata’s visible `:id` strings are not lexicographically monotonic across pages, so completeness is checked against the source count rather than by sorting IDs. The verifier caps a window at 1,000,000 rows; use a narrower window for larger diagnostics.

### 7. Plan the Phase 2 backfill (no writes)

```bash
python -m nyc311.cli backfill --dry-run --as-of 2026-11-30 --months 24
```

This prints the 24 monthly windows, target partition paths, the 59 pre-window snapshot months and path, checkpoint/run-history paths, and the executable dry-run command. It does not fetch data or create `data/` directories. The optional `--data-dir` overrides the planned root for review.

### 8. Run a one-month smoke backfill (live; not run yet)

```bash
python -m nyc311.cli backfill \
  --as-of 2026-10-31 \
  --months 1 \
  --skip-open-snapshot \
  --data-dir /tmp/nyc311-smoke
```

This is the acceptance gate before the full run. It uses a throwaway data directory because the checkpoint stores the detail-start anchor: a reduced-month run into the eventual 24-month directory would make the full anchor incompatible. `--skip-open-snapshot` keeps the smoke to detail only and never attempts catch-up. Without that flag, a live `backfill` requires the full 24-month plan and runs the 24 detail months, the pre-window open snapshot, then catch-up; a `--months` value other than 24 is rejected before fetching. The full snapshot-bearing run is shown below but has not been run. A successful month writes its partition, marks the month complete in `state/checkpoint.json`, and appends a `succeeded` entry to `state/runs.json`; the snapshot is written atomically and marks `snapshot_status: complete`. Catch-up refreshes source metadata, fetches the fixed `:updated_at` window in 5,000-row JSON pages with a measured memory preflight, routes rows through the store, then writes the catch-up bounds, watermark, and `backfill_status: complete` to the checkpoint before recording the same run's history. A failure appends a `failed` entry and leaves completed months and any prior snapshot resumable.

```bash
python -m nyc311.cli backfill --as-of 2026-11-30 --months 24
```

Catch-up is automatic in this full run. `--skip-open-snapshot` reports `catchup_status: skipped` and leaves the checkpoint in progress. No Phase 2 backfill, snapshot, or catch-up has run live.

### 9. Apply one incremental update (live; not run yet)

```bash
python -m nyc311.cli update --dry-run
python -m nyc311.cli update
```

`update` requires a complete checkpoint and open snapshot from the 24-month run. It fetches the fixed `:updated_at` window from `watermark − 15 minutes` to the source update time, writes the cleaned batch under `raw/increments/<run_id>/`, routes it through the shared store, rebuilds `mart/monthly_volume.parquet`, validates the whole store, then advances the watermark. A failure during the run leaves the watermark unchanged and records a `failed` entry; a preflight failure (checkpoint, contract, schema, or metadata) exits before a record is written, and the refresh workflow still publishes it as a failed status. A second identical update is a successful no-op. `--dry-run` prints the resolved window without writing checkpoint, history, curated data, or the mart; it still reads live metadata.

### 10. Inspect state

```bash
python -m nyc311.cli status
```

`status` is read-only. It prints checkpoint status, the watermark, partition months and row counts, snapshot and quarantine counts, mart freshness, the last successful and failed runs, and global validation problems. It exits 0 only when the backfill is complete, validation passes, and the mart is readable, non-empty, and has the full nine-column schema and a request total that reconciles with the current detail row count; an empty or incomplete directory exits 1 with the same JSON shape and no traceback. `status` does not require a non-empty `runs.json`; the verifier checks the last run and catch-up counts before the first update.

### 11. Build Phase 3 analysis exports (live; not run yet)

Run this only after the Phase 2 acceptance run has produced a complete checkpoint, open snapshot, and at least one successful update.

```bash
python -m nyc311.cli analyze
python -m nyc311.cli export-status
```

Leave `--as-of` unset: it defaults to the NYC date of the run, which is what the open-aging bands and the forecast's complete-month cut need. Passing the backfill anchor would age live open requests against a past date.

`analyze` verifies the Phase 2 gate, requires the fixed 24-month detail shape and every planned partition, validates the whole store, runs the quality monitor, writes ten Parquet marts under `data/mart/`, and writes `site-data/dashboard.json`, `site-data/insights.json`, and `site-data/status.json`. A failed or blocked analysis writes a `status.json` with `state: "failed"` before exiting non-zero, so the previous green status is not left in place. A critical quality failure stops publication. Warnings are published in `status.json` and on the dashboard. `export-status` writes the same status shape without building marts, so a failed or incomplete run still gets an honest failure page. It preserves an existing failed state, so a plain rerun cannot clear a failure; `--failure <message>` forces `state: failed` for a workflow-level failure. The refresh workflow gates the published-site cache save, assemble, upload, and deploy on the status step's success: a failed `export-status` writes a diagnostic fallback but publishes nothing. The store cache is saved when `update` succeeds, and configure, upload, and deploy each require the preceding publish step to succeed. `site-data/` is generated output and is ignored by Git; the workflow rebuilds it on the runner. The SQL pack in `sql/` runs against the produced marts; see [the Phase 3 plan](docs/phase-03-plan.md) and [implementation report](docs/phase-03.md).

### 12. Preview the dashboard locally

The static site reads three JSON files. With a live store, copy `site-data/*.json` into `site/data/`. Without one, build a labeled synthetic dataset:

```bash
python scripts/build_demo_data.py
python -m http.server 3000 --directory site --bind 0.0.0.0
```

Open `http://localhost:3000`. The demo page carries a "Synthetic demo data" banner, and `scripts/build_demo_data.py` writes only ignored paths (`demo-data/` and `site/data/`). The site is plain HTML, CSS, and JavaScript with no build step and no runtime dependencies. The `refresh-and-publish` workflow performs the JSON copy and deploys `site/` to GitHub Pages; see [the Phase 5 runbook](docs/phase-05-runbook.md).

### Optional configuration

Copy `.env.example` to `.env` for documentation, but the code reads environment variables directly; it does not auto-load `.env`. Export values in your shell if needed. `SOCRATA_APP_TOKEN` is optional and should never be committed.

```bash
export SOCRATA_APP_TOKEN="..."
export NYC311_OVERLAP_MINUTES=15
export NYC311_CATCHUP_MEMORY_LIMIT_MB=1024
export NYC311_RAW_RETENTION_DAYS=60
```

## Project layout

```text
.
├── config/
│   └── schema_manifest.json   # pinned dataset id, required fields/types, selected fields
├── nyc311/
│   ├── backfill.py            # pure 24-month/open-snapshot planner
│   ├── backfill_run.py        # detail/snapshot/catch-up executor: resume, commit, history
│   ├── analysis.py            # Phase 3 gate, quality, marts, and JSON exports
│   ├── exports.py             # dashboard/status builders and atomic JSON writer
│   ├── incremental.py         # fixed-window catch-up/update: fetch, preflight, apply
│   ├── insights.py            # deterministic findings from the mart pack
│   ├── marts.py               # monthly-volume smoke mart and full Phase 3 pack
│   ├── publication.py         # status export, fallback status, gate mirror
│   ├── metrics.py             # metric registry, aging bands, minimum-sample policy
│   ├── forecast.py            # labeled linear volume projection
│   ├── recommendations.py     # evidence-backed operational recommendations
│   ├── quality.py             # critical store checks and warning-level data checks
│   ├── checkpoint.py          # atomic checkpoint and bounded run history
│   ├── cli.py                 # probe, sample, verify, backfill, update, analyze, export-status, status, config
│   ├── coverage.py            # fixed 24-month accepted-store coverage gate
│   ├── duckdb_utils.py        # shared SQL path-list and scalar helpers
│   ├── config.py              # environment-driven settings
│   ├── contract.py            # shared live metadata/system-field contract check
│   ├── errors.py              # expected pipeline exceptions
│   ├── ingest.py              # probe, shared reconciliation, bounded sample write
│   ├── paths.py               # data-directory layout shared by planning and store
│   ├── periods.py             # NYC-local month math and 24-month planning
│   ├── schema.py              # metadata/system-field contract checks
│   ├── socrata.py            # retrying JSON/CSV client and keyset pagination
│   ├── store.py               # DuckDB UPSERT and detail/snapshot/quarantine routing
│   └── validate.py            # typing, dedupe, derived fields, validation
├── tests/
│   ├── conftest.py
│   ├── fixtures/sample_page.json
│   ├── test_backfill.py
│   ├── test_backfill_run.py
│   ├── test_checkpoint.py
│   ├── test_cli.py
│   ├── test_config.py
│   ├── test_contract.py
│   ├── phase3_support.py
│   ├── test_analysis.py
│   ├── test_coverage.py
│   ├── test_cli_phase3.py
│   ├── test_exports.py
│   ├── test_incremental.py
│   ├── test_ingest.py
│   ├── test_insights.py
│   ├── test_marts.py
│   ├── test_forecast.py
│   ├── test_marts_phase3.py
│   ├── test_metrics.py
│   ├── test_recommendations.py
│   ├── test_refresh_publication.py
│   ├── test_site.py
│   ├── test_periods.py
│   ├── test_quality.py
│   ├── test_sql_pack.py
│   ├── test_schema.py
│   ├── test_socrata.py
│   ├── test_store.py
│   └── test_validate.py
├── data/raw/                  # local only; ignored by Git
│   └── .gitkeep
├── docs/
│   ├── architecture.md
│   ├── data_dictionary.md
│   ├── follow-up-tracker.md
│   ├── phase-01.md
│   ├── phase-02-catch-up-slice.md
│   ├── phase-02-closeout-runbook.md
│   ├── phase-02-incremental-slice.md
│   ├── phase-02-plan.md
│   ├── phase-02.md
│   ├── phase-03-plan.md
│   ├── phase-03.md
│   ├── phase-04.md
│   ├── phase-05-runbook.md
│   ├── phase-06.md
│   └── portfolio.md
├── site/                      # Phase 4 static dashboard (HTML/CSS/JS)
│   ├── index.html
│   ├── app.js
│   └── styles.css
├── scripts/
│   ├── build_demo_data.py     # synthetic demo store plus dashboard JSON
│   └── refresh_publication.py # workflow publication steps and three-case replay
├── .github/workflows/         # tests, backfill, refresh-and-publish
├── site-data/                 # generated JSON; not committed
│   ├── dashboard.json
│   ├── insights.json
│   └── status.json
├── sql/
│   ├── 01_executive_summary.sql
│   ├── 02_resolution_by_agency.sql
│   ├── 03_complaint_mix.sql
│   ├── 04_borough_comparison.sql
│   ├── 05_open_aging.sql
│   ├── 06_geographic_hotspots.sql
│   ├── 07_data_quality.sql
│   └── README.md
├── .env.example
├── .gitignore
├── .python-version
├── pytest.ini
├── requirements.txt
├── requirements-dev.txt
└── verify_phase2.py
```

## Target architecture

```text
NYC Open Data (Socrata, erm2-nwe9)
        │  incremental :updated_at windows
        ▼
GitHub Actions — daily schedule + manual dispatch (Phase 5)
  Python: fetch → validate → compact into monthly Parquet
  DuckDB: deduplicate → UPSERT current requests → analytical marts
        │
        ├── deduplicated monthly Parquet and bounded raw audit files
        ├── site-data/dashboard.json, insights.json, status.json
        │   generated by analyze; ignored by Git
        └── data-quality/run history
        ▼
Static dashboard (GitHub Pages workflow, Phase 5; not yet deployed)
  source update time, last successful run, failures, business insights
```

Key decisions:

- **GitHub Actions** is the $0 scheduler and runner.
- **DuckDB + Parquet** provides analytical SQL and UPSERT without a paid database.
- **Monthly compaction** is required because the source bulk-republishes hundreds of thousands of rows in a daily window.
- The dashboard is **static** and reads generated JSON. No Worker, PAT, D1, or mutable 1 GB database asset is required.
- Manual refresh remains a deliberate GitHub Actions workflow-dispatch step, or a small optional Worker later if one-click refresh is truly required.

## Data definitions used now

- `created_date`, `closed_date`, `resolution_action_updated_date` are NYC wall-clock timestamps (no timezone in the source).
- `:updated_at` is the source’s UTC modification timestamp and is used for ingestion, not analysis.
- `is_open` means `closed_date` is null. Status alone is not enough.
- `resolution_hours` is `(closed_date - created_date)` in hours.
- Negative durations are retained but flagged; they must be excluded from duration metrics.
- `unique_key` is the request identifier; the newest `:updated_at` wins when duplicates appear.

See [docs/data_dictionary.md](docs/data_dictionary.md) for the field-level reference.

## Phase 2 acceptance

**Status: not accepted.** No live 24-month backfill, snapshot, catch-up, or update has run.

Follow [the Phase 2 closeout runbook](docs/phase-02-closeout-runbook.md). After the run, record the evidence in the table below.

| Item | Result |
|---|---|
| As-of date | TBD |
| Dry run / smoke / 19-column partition check | TBD |
| Per-month detail counts (or log path) | TBD |
| Detail partitions / total rows / unique keys | TBD |
| Open snapshot rows | TBD |
| Catch-up window / expected / fetched / unique | TBD |
| First update: expected / fetched / unique | TBD |
| Second update: expected / fetched / unique | TBD |
| First update raw path / size / 60-day projection | TBD |
| Mart groups / requests | TBD |
| Curated keys / mart requests | TBD |
| Watermark after each update | TBD |
| Backfill runtime / disk size | TBD |
| `verify_phase2.py` / `status` result | TBD |
| Last `runs.json` record / rerun evidence | TBD |
| Retention/pruning test evidence | TBD |

Do not mark Phase 2 complete until every row is filled from a live run.

## Live analysis acceptance (Phases 3–6)

**Status: not accepted.** Fill this only after every Phase 2 row above is complete. The commands are steps 8.1–8.4 of [the closeout runbook](docs/phase-02-closeout-runbook.md), and the forecast decision rule is in step 8.3.

| Item | Result |
|---|---|
| `analyze` command / run date / `meta.run_id` | TBD |
| `status.json` state / quality status and warnings | TBD |
| `meta.detail_rows` vs `summary.detail_requests` | TBD |
| `summary.open_backlog` vs `open_aging` total | TBD |
| `status.dashboard_run_id` vs `dashboard.json` `meta.run_id` | TBD |
| Insights count / recommendation ids | TBD |
| Forecast: months used / window / slope / R² | TBD |
| Forecast decision (keep / demote / remove) | TBD |
| Live dashboard banner / screenshot path | TBD |
| SQL pack (seven files) against the marts | TBD |

Phases 3–6 are code-complete but blocked on this gate for live output: `analyze` requires a complete Phase 2 store, so live findings and a live dashboard wait for it. Until then the whole surface runs against the labeled synthetic demo store.

## Roadmap

| Phase | Deliverable | Status |
|---|---|---|
| 1 | Foundation, live schema/system-field proof, bounded Parquet sample, tests | Complete locally |
| 2 | Initial backfill, monthly deduplicated Parquet partitions, DuckDB UPSERT/marts, checkpoint/run history | Code-complete — backfill/snapshot/catch-up, `update` + 60-day retention, smoke mart, `status`, global validation, 288 tests; live 24-month acceptance and two live updates pending on your machine |
| 3 | Data-quality monitoring, EDA, business insights, SQL analysis pack | Code-complete and landed on `main` — metric registry, full mart pack, quality monitor, insights, dashboard/status/insights JSON, `analyze`/`export-status`, SQL pack; live analysis blocked on Phase 2 acceptance |
| 4 | Static interactive dashboard with source/last-run/failure status | Code-complete and landed on `main` — dependency-free `site/` reads the three JSON exports, checks run ids, and states failures; rendered against the labeled synthetic build only |
| 5 | GitHub Actions workflow, Pages/Sites configuration, runbook, secrets guidance | Code-complete and landed on `main` — `tests`, `backfill`, and `refresh-and-publish` workflows plus the runbook; the `tests` workflow passed on PR #4, PR #6, PR #7, and the corresponding `main` merge commits; `backfill`, `refresh`, and Pages deployment not executed |
| 6 | Forecasting, recommendations, portfolio documentation and resume bullets | Code-complete and landed on `main` — labeled linear volume projection, evidence-backed recommendations, case study and resume bullets; live accuracy not measured |

## Limitations and non-goals for Phase 1

- Phase 1 deliberately omitted the warehouse, dashboard, forecasting, and GitHub automation; later phases add them (see Roadmap).
- The local sample is capped and not representative of the full daily volume.
- The dataset’s bulk-republish behavior means Phase 2 needs monthly compaction and a bounded raw retention policy.
- Dataset metadata `rowsUpdatedAt` is second-precision and can lag the newest row-level `:updated_at` by tens of seconds. A window ending exactly at `rowsUpdatedAt` can omit sub-second rows from that final second and rows updated after the metadata snapshot; Phase 1’s sample is a contract sample; the pipeline uses a fixed upper bound plus overlap.
- The live `verify-window` diagnostic refuses windows above 1,000,000 rows; production completeness checks use the cheaper source count.
- The HTTP client retries per request, but Phase 1 has no total wall-clock retry budget. Five attempts at a 60-second timeout can occupy several minutes per request; the scheduled Phase 5 job will add a bounded overall budget.
- `closed_date` is administrative and does not always mean the underlying problem was fixed.
- `agency_name` is not used because NYC has flagged it as unreliable at times; `agency` is used instead.
- The source is updated daily but not at a guaranteed time; the pipeline will display source time and tolerate cron delay.
- No paid services are used. GitHub Actions, Releases, and Pages are free for public repositories; the user controls when to publish.

## Data source and attribution

NYC Open Data, “311 Service Requests from 2020 to Present,” dataset `erm2-nwe9`:
<https://data.cityofnewyork.us/Social-Services/311-Service-Requests-from-2020-to-Present/erm2-nwe9>

The dataset is public and contains no customer-identifying information. Historical 2010–2019 data lives separately in `76ig-c548` and is out of scope for the current 24-month analysis.

## Documentation

- [Architecture and design decisions](docs/architecture.md)
- [Data dictionary](docs/data_dictionary.md)
- [Phase 1 implementation and test log](docs/phase-01.md)
- [Phase 2 implementation plan](docs/phase-02-plan.md)
- [Phase 2 implementation report](docs/phase-02.md)
- [Phase 2 closeout runbook](docs/phase-02-closeout-runbook.md)
- [Phase 3 plan](docs/phase-03-plan.md)
- [Phase 3 implementation report](docs/phase-03.md)
- [Phase 4 dashboard report](docs/phase-04.md)
- [Phase 5 automation and Pages runbook](docs/phase-05-runbook.md)
- [Phase 6 forecast and recommendations report](docs/phase-06.md)
- [Portfolio case study and resume bullets](docs/portfolio.md)
- [SQL analysis pack](sql/README.md)
- [Phase 2/3 follow-up tracker](docs/follow-up-tracker.md)
