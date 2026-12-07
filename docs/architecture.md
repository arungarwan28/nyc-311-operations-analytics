# Architecture and Design Decisions

## Scope

This document describes the target architecture for the NYC 311 operations project. Phase 1 validates the live source contract, normalization, and bounded sample write. Phase 2 adds the curated store, checkpoint/run history, backfill/snapshot/catch-up, and fixed-window `update`. Phase 3 adds the metric registry, analytical mart pack, data-quality monitor, deterministic insights, and JSON exports. Phase 4 adds the static dashboard front end, Phase 5 the GitHub Actions workflows and Pages deployment, and Phase 6 the labeled volume projection, evidence-backed recommendations, and portfolio documentation.

The project is a Data Analyst portfolio piece, not a transactional application. There are no user accounts, private data, or writes from the public dashboard.

## Target data flow

```text
NYC Open Data (Socrata)
  dataset: erm2-nwe9
  API:     https://data.cityofnewyork.us/resource/erm2-nwe9.json
  metadata:https://data.cityofnewyork.us/api/views/erm2-nwe9.json
        │
        │  daily :updated_at window, 15-minute overlap, fixed upper bound
        ▼
GitHub Actions (scheduled + workflow_dispatch)
  Python fetcher
    → validate source schema and system fields
    → fetch pages with retries and keyset pagination
    → normalize, flag, deduplicate
    → write a bounded raw increment
  DuckDB
    → UPSERT latest state into monthly partitions
    → run `analyze`: quality checks + full mart pack
    → export dashboard.json, insights.json, and status.json
        │
        ├── monthly deduplicated Parquet partitions
        ├── bounded raw audit increments (retention policy)
        ├── run history and checkpoint
        └── generated dashboard data + status (deployed, not committed)
        ▼
Static dashboard (GitHub Pages or Freebuff Sites)
  KPIs, resolution, geography, trends, data-quality status
  source update time + last successful run + failure banner
```

## Why this architecture

### GitHub Actions as scheduler and runner

- Free for public repositories.
- Provides cron scheduling, manual dispatch, logs, retries, and a visible run history.
- No server, container, database, or always-on process is required.
- A daily run can take several minutes; GitHub Actions is a better fit than a request-scoped Worker.

### Incremental ingestion on `:updated_at`

Socrata exposes hidden system fields. Phase 1 confirmed that `:id` and `:updated_at` are readable for `erm2-nwe9`.

- `:updated_at` changes when a request is created, updated, or closed.
- The pipeline uses a fixed window: `(watermark − 15 minutes, run_start_utc]`.
- The upper bound is fixed for the whole run so records updated during the run fall into the next window.
- The overlap absorbs clock skew; duplicate rows are harmless because UPSERT is idempotent.
- `rowsUpdatedAt` is second-precision and can lag the newest row-level `:updated_at` by tens of seconds. A window ending exactly at `rowsUpdatedAt` can omit sub-second rows from that final second or rows updated just after the metadata snapshot; the fixed upper bound and overlap absorb this across runs.
- Pagination uses `:id` keyset ordering, not offsets. Many rows share one `:updated_at` timestamp during bulk republishes, so offset pagination would be fragile and slow.

`resolution_action_updated_date` is retained as an analytical field but is **not** used as the ingestion watermark. It is the agency’s last action date, not a reliable row-modification timestamp.

### The bulk-refresh constraint

The source does not publish a small daily delta. On 2026-11-30, 536,897 rows shared a single `:updated_at` value; 464,291 of them were HPD records. Yesterday’s bulk timestamp covered 114,203 rows. Rows in the bulk window span older created dates, not just the last 24 hours.

Consequences:

- The daily window can require roughly 10–12 pages of 50,000 rows and a few minutes to transfer.
- The raw increments must not be retained and replayed indefinitely. Phase 2 compacts updates into **monthly deduplicated request partitions** and keeps raw increments only for a bounded audit window.
- The initial backfill should use `created_date` for the 24-month window plus an open-request snapshot, rather than assuming `:updated_at` only covers the desired period.
- The pipeline needs an optional Socrata app token for higher rate limits and must back off on 429/5xx responses.

### Parquet + DuckDB instead of a paid database

- The project has no transactional workload and no concurrent writers.
- A free managed PostgreSQL tier cannot hold the full 24-month detail, and a single mutable 1–2 GB database file is expensive to download, upload and back up daily.
- Monthly Parquet partitions are compact, immutable, easy to archive, and queryable with DuckDB.
- DuckDB performs the UPSERT and analytical SQL in the runner, then the dashboard consumes small JSON exports.
- The pipeline can rebuild all marts deterministically from the partitions, which is safer than maintaining incremental aggregate tables.

The persistent store is the deduplicated Parquet dataset. DuckDB is the analytical engine and is materialized per run.

### Static dashboard, no Worker

- The dashboard is read-only and public.
- It needs only the latest generated JSON and a status file.
- A static site can be hosted on GitHub Pages (same origin, automatic deployment) or Freebuff Sites (one-time deploy, runtime data fetch).
- A Worker, PAT, D1, or R2 would add secrets and failure modes without adding a required capability.
- Manual refresh remains an explicit GitHub Actions `workflow_dispatch` step. A small Worker can be added later only if one-click ingestion is a firm requirement.

## Phase 4–6 implementation

The dashboard is a dependency-free static site in `site/`. `index.html`,
`styles.css`, and `app.js` read `data/dashboard.json`, `data/status.json`, and
`data/insights.json`; there is no build step, no framework, and no runtime
dependency. The page renders the headline metrics, monthly volume and
30-day-closure chart, recommendations, agency and borough comparisons,
complaint mix, open aging, geography, quality checks, findings, definitions,
and the volume projection. It refuses to present files from different
publications as current: when `dashboard.json`'s run id and `status.json`'s
`dashboard_run_id` disagree, the banner says the page is stale. A `meta.demo`
flag raises a page-wide synthetic-data banner.

Automation is three workflows. `tests.yml` runs the suite on pushes and pull
requests. `backfill.yml` is a manual 24-month run that persists
`data/curated`, `data/state`, and `data/quarantine` to the Actions cache.
`refresh.yml` restores that cache plus the last published `site-data`, applies
one `update`, runs `analyze`, and always writes an honest `status.json` (forcing
`state: failed` when an earlier step failed). It saves the updated store when
`update` succeeded and the published JSON when the status step succeeded. When
the status step succeeded, it assembles `site/` plus the JSON into `_site/`
and deploys it to GitHub Pages. Configure, upload, and deploy each require the
preceding publish step to succeed, so a failed assembly cannot upload or
deploy a partial `_site`. A
failed update skips analysis, leaves the previous dashboard in place from the
`site-data` cache, deploys the failed status, and fails the job. If the status
export itself fails, the workflow writes a minimal failed status for diagnosis
but skips the published-site save, assemble, upload, and deploy, so a stale
green page cannot be published. The cache is bounded (10 GB per
repository, entries evicted after 7 unused days), so a long pause requires
the backfill to be re-run.

`nyc311/forecast.py` fits a straight line to up to 12 complete created months
and publishes projections with the fitted window, slope, R², and a caveat; it
returns `available: false` below six complete months. `nyc311/recommendations.py`
turns published mart values into ranked operational recommendations (mix-adjusted
agency gap, 91+ backlog share, high-open complaint type, high-open ZIP, quality
warnings), each carrying the evidence that triggered it. Neither module adds a
new data source, a model service, or a paid dependency.

## Data model and partitions

Phase 2 materializes:

| Store | Purpose |
|---|---|
| `requests/YYYY-MM.parquet` | Latest known row per `unique_key`, partitioned by request-created month |
| `raw/increments/…` | Bounded audit copies of validated daily windows |
| `state/checkpoint.json` | Last successfully published window, source update time, schema hash |
| `state/runs.json` | Recent run history: trigger, timestamps, counts, errors, status |
| `mart/*.parquet` | Rebuilt analytical tables used to export dashboard JSON |
| `site-data/dashboard.json` | Small aggregate payload for the dashboard sections |
| `site-data/insights.json` | Standalone deterministic findings array |
| `site-data/status.json` | Source time, last attempt, last success, counts, validation and quality result |

Deduplication rule: for each `unique_key`, keep the row with the newest `source_updated_at`; use the ingestion time only as a tie-breaker.

## Failure and status semantics

A run is **successful** only when all of the following are true:

1. Metadata and system-field checks pass.
2. Pages are fetched without unresolved errors.
3. Required fields and critical row checks pass.
4. Deduplicated partitions and marts are written.
5. Dashboard data and status are published.
6. The published status references the run and data that were actually written.

If any step fails:

- The checkpoint does not advance to a window that was not fully published.
- The previous dashboard data remains visible from the `site-data` cache, labeled with its last-success time.
- The status shows the failed attempt and a safe error summary.
- The next run retries the same window; UPSERT makes the retry safe.
- A failed run must never render as a green “up to date” state.

The dashboard must compare the run identifier in `status.json` with the run identifier in `dashboard.json`. A mismatch means the files are not from the same publication and must be shown as stale or failed.

## Validation policy

Critical failures:

- Dataset id changed.
- A required field is missing or its API type changed.
- `:id` or `:updated_at` is unavailable.
- `unique_key` is null/blank.
- `source_updated_at` is missing.
- No usable rows are returned for a window that the source reports as updated.
- A full fetched window does not match the source row count, the source count is unavailable for a non-capped window, or pagination produces duplicate `:id` values.

Warnings:

- Null `created_date`.
- Negative resolution durations.
- Open requests.
- Duplicate keys collapsed within a batch.
- Volume outside an expected range.

New optional columns are ignored; a changed required field or API type is a critical failure. Warnings are displayed in run history and the data-quality panel; they do not silently disappear.

Completeness is reconciled with `count_updated_window` for full windows, using one shared helper in both the sample writer and the live verifier. Phase 1 confirmed a 3,829-row window in 8 keyset pages with 3,829 unique IDs and an exact source-count match. The visible `:id` strings are not lexicographically monotonic, so count reconciliation is the authority, not string sorting. The live verifier caps a diagnostic window at 1,000,000 rows; production uses the cheaper count query.

## Requirements coverage (target)

| # | Requirement | Where it is addressed |
|---|---|---|
| 1 | Official API | Socrata `erm2-nwe9`; Phase 1 client and metadata checks |
| 2 | Daily check | GitHub Actions cron + manual dispatch (Phase 5) |
| 3 | Detect modifications | `:updated_at` watermark with overlap; Phase 1 client |
| 4 | Incremental ingestion | Window + keyset pagination + source-count reconciliation; Phase 1 client |
| 5 | Deduplication | `unique_key`, newest source timestamp; Phase 1 validation |
| 6 | UPSERT | DuckDB `ON CONFLICT` into monthly current-state tables (Phase 2) |
| 7 | Checkpoints/history | Checkpoint and run-history files (Phase 2) |
| 8 | Validation/schema detection | Pinned manifest + critical/warning policy (Phase 1) |
| 9 | Retries/logging/recovery | HTTP backoff + idempotent reruns (Phase 1 client; Phase 2 run log) |
| 10 | Run metrics | Inserted/updated/failed counts and timestamps (Phase 2) |
| 11 | Refresh marts/dashboard | DuckDB marts + generated JSON (Phases 2–4) |
| 12 | Display source/last success | `status.json` + dashboard header (Phase 4) |
| 13 | Manual refresh | GitHub Actions workflow-dispatch link (Phase 5) |
| 14 | No false success | Publication gate and run-id matching (Phases 2–4) |
| 15 | Preserve history/safe rerun | Monthly partitions + bounded raw archive + idempotent UPSERT (Phase 2) |
| 16 | Forecast and recommendations | Labeled linear volume projection and evidence-backed recommendations (Phase 6) |

## Cost model

- GitHub Actions: free for public repositories; a daily run of a few minutes is well within the free allowance.
- GitHub Releases: used for bounded raw audit files or larger artifacts if needed; no paid database.
- GitHub Pages: free for public repositories.
- Socrata: public API; optional free app token.
- No paid serverless database, no paid BI gateway, no paid orchestration service.

## Open decisions for Phase 2

1. Confirm the 24-month detail window and whether to keep a one-time 2020–2024 monthly aggregate for long-run trends.
2. Confirm raw-increment retention (for example, 30–90 days) versus monthly compaction.
3. Confirm whether monthly partitions are keyed by request-created month (recommended for dashboard trends) or by update month.
4. Confirm the dashboard host: GitHub Pages for same-origin data, or Freebuff Sites with a runtime fetch of the generated JSON.
5. Confirm whether manual refresh is a workflow link or requires the optional one-click Worker + PAT.
