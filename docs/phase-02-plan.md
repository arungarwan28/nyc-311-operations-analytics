# Phase 2 — Backfill, Analytical Store, and Incremental UPSERT

**Status: approved; first three implementation slices complete, plus the Slice 4a single-month executor, the Slice 4b multi-month loop/resume/run history/backfill CLI, the pre-window open snapshot pipeline, and the approved post-backfill catch-up slice. Month math, the shared live-contract helper, the DuckDB store, the checkpoint/run-history module, the no-write backfill planner, the created-window CSV transport, the multi-month executor, the snapshot builder, and catch-up are implemented and tested. Incremental update, marts, retention, status, and full Phase 2 completion are not implemented. No Phase 2 backfill, snapshot, or catch-up has run live.**

Phase 1 is approved. Phase 2 builds the local analytical store on top of the proven ingestion contract. It does not deploy, schedule, or publish anything; those remain later phases controlled by you.

## Approved defaults

- 24 months of request detail, plus a current open-request snapshot.
- Monthly Parquet partitions keyed by the request-created month.
- 60-day retention for raw incremental batches.
- GitHub Pages for the eventual static dashboard.
- Manual `workflow_dispatch` refresh, with no Worker or PAT.

## Approved decisions

1. **24 months is the initial backfill anchor, not a rolling deletion rule.** For an as-of date of 2026-11-30, detail starts at `2024-12-01` and covers 24 calendar months through November 2026. Later updates keep older detail partitions; Phase 2 does not silently delete curated history. A strict rolling retention policy would be a separate, explicit prune step.
2. **Open snapshot means pre-window open requests only.** Detail contains every request created on or after `2024-12-01`, whether open or closed. The snapshot contains requests with `closed_date IS NULL` and `created_date < 2024-12-01`. Detail and snapshot are therefore disjoint; their union is the current analytical population.
3. **Phase 2 is local only.** GitHub Pages and workflow dispatch are Phase 4–5. Actions runners are ephemeral, so Phase 5 must still choose how the Parquet store travels between runs; Phase 2 keeps the store portable and local.
4. **Raw retention applies to incremental batches, not backfill staging.** Daily incremental batches are kept for 60 days after a successful checkpoint. One-time backfill staging is deleted after its month has been reconciled and committed, because the curated monthly partition is the durable copy.

Items 1 and 4 are the approved interpretations: the 24-month anchor is preserved rather than pruned, and 60-day retention applies to incremental batches rather than duplicating the entire backfill.

## Feasibility finding that shapes the plan

Live probing on 2026-11-30 and a complete **October 2026 preflight** showed:

- All 31 daily `created_date` counts completed: **347,650 rows in 107.7 seconds** (individual counts ranged from 0.1 to 28.6 seconds; transient 503/500 responses were retried).
- The month reconciled exactly: **7 CSV pages, 50,000 rows per full page plus a 47,650-row final page, 347,650 fetched rows, 347,650 unique `:id` values**. Fetch time was **181 seconds**; individual pages ranged from 4.7 to 62.4 seconds.
- A full-day JSON fetch took 23.1 seconds for 2 pages and 10,593 unique rows.
- A monthly JSON page with 10,000 rows took 39.9 seconds; a 25,000-row JSON page timed out at 180 seconds.
- A 50,000-row CSV page exceeded the project’s current 60-second default timeout in one stress run, so backfill needs its own bounded read timeout.

The backfill therefore decouples counting from fetching: **count detail by day**, but **fetch by month with 50,000-row CSV pages**. The sum of daily counts is reconciled against the monthly fetched unique row count. The pre-window snapshot uses monthly counts and the same CSV page path. If a count cannot be obtained after retries, the run fails before advancing the checkpoint.

The measured October month took about five minutes end-to-end for counts plus fetch. Extrapolating to 24 months gives roughly two hours, but observed API latency has ranged up to about 99 seconds per 50k page. Plan for **roughly 2–4 hours**, with the one-month preflight repeated as the acceptance gate before the full run. Backfill is a one-time local job, not a daily job.

## Success criteria

Phase 2 is complete when:

- `pytest` passes with new tests for backfill, DuckDB upsert, snapshot maintenance, checkpoints, retention, the smoke mart, and CLI behavior.
- A dry run prints the 24-month plan and target paths without writing data.
- A live backfill creates 24 monthly partitions and one open snapshot, with source-count reconciliation per day/snapshot month and no duplicate keys.
- Re-running the same backfill is idempotent and resumes completed months instead of refetching them.
- A simulated interruption leaves the previous checkpoint and partitions intact; rerunning completes the work.
- A live incremental update advances the watermark, applies changes to the correct partitions/snapshot, and rebuilds the smoke mart.
- A second identical update makes no analytical change to the curated data.
- All generated data remains under Git-ignored `data/`; no GitHub, Actions, Pages, or deployment action is taken.

## Storage layout

```text
data/
├── raw/
│   ├── increments/<run_id>/                 # validated daily update batches; 60-day retention
│   └── backfill/<run_id>/<YYYY-MM>/         # temporary monthly staging; removed after month commit
├── curated/
│   ├── requests/YYYY-MM.parquet             # latest row per unique_key, created-month partition
│   └── open_requests.parquet                # current open requests created before detail_start
├── quarantine/
│   └── missing_created_date.parquet         # rows that cannot be routed to a month
├── mart/
│   └── monthly_volume.parquet                # Phase 2 smoke mart; full mart pack in Phase 3
└── state/
    ├── checkpoint.json
    └── runs.json
```

All paths are derived from a configurable `NYC311_DATA_DIR` (default `data`). Existing `NYC311_RAW_DIR` remains supported for Phase 1 compatibility. Generated data stays out of Git.

## Data model

The curated schema is the Phase 1 cleaned schema: 19 columns, including `socrata_id`, `source_updated_at`, `unique_key`, the selected source fields, `is_open`, `resolution_hours`, `negative_duration`, and `_ingested_at`.

- `created_date`, `closed_date`, and `resolution_action_updated_date` remain NYC wall-clock timestamps.
- `source_updated_at` and `_ingested_at` remain UTC.
- A canonical pyarrow schema is checked before creating or merging a partition. A schema mismatch fails the run; it is never silently coerced.
- `created_date` is treated as immutable for partition routing. If an incoming row for an existing key changes created month, store validation reports it; the marts still deduplicate globally by `unique_key`, newest `source_updated_at` first.

## Workflow

### 1. Preflight

1. Load the manifest and verify the live dataset/schema/system fields through one public contract helper extracted from Phase 1; backfill and incremental runs must not import a private helper or duplicate the check.
2. Resolve the as-of date in `America/New_York`.
3. Compute the 24 month boundaries. For 2026-11-30:
   - detail start: `2024-12-01T00:00:00`
   - detail end: the run start, with the current month incomplete.
4. Load or initialize `checkpoint.json`.
5. Refuse to continue if dataset id, schema hash, or detail-start anchor differs from the checkpoint. Do not reset automatically.
6. `--dry-run` prints the month list, partition paths, open snapshot cutoff, and expected commands. It makes no writes.

### 2. Detail backfill, month by month

For each of the 24 months:

1. Fix `detail_end` at the run start. Every count and fetch includes `created_date < detail_end`; the current month is a partial month. Rows created after that boundary are intentionally left for the catch-up/incremental window.
2. For each calendar day in the month, count the source rows between the day start and `min(next_day, detail_end)` using the fast daily count query. Fail if any day count is unavailable after retries.
3. Sum the daily counts to get the month's expected row count.
4. Fetch the entire month through the CSV resource endpoint with the same upper bound, `:id` keyset pagination, and 50,000-row pages. Do not fetch day-by-day.
5. Reconcile the fetched unique `:id` count against the sum of daily counts; fail on a mismatch or duplicate ID. Retry a mismatched month once before failing.
6. Normalize, deduplicate by `unique_key`, and validate the month. Write temporary monthly staging and a summary under `raw/backfill/<run_id>/YYYY-MM/`.
7. After the month is complete:
   - validate every row's created month,
   - upsert into `curated/requests/YYYY-MM.parquet`,
   - write the partition atomically,
   - mark that month complete in the checkpoint,
   - delete the temporary month staging.
8. If any count, page, or validation step still fails, stop. The month is not marked complete. Rerunning the month is safe because the partition upsert is idempotent.

A completed month is skipped on resume. The checkpoint, not the presence of a partition, is authoritative.

### 3. Pre-window open snapshot

1. Pin the source history start at `2020-01-01` in configuration/manifest. Before fetching, count open rows before that cutoff; if any exist, fail and require an explicit history-start update rather than silently dropping backlog.
2. Iterate pre-window created months from the pinned history start through the month before detail start.
3. For each month, count rows matching `closed_date IS NULL` and the month's created range.
4. Fetch the month through the CSV resource endpoint with `:id` keyset pagination and 50,000-row pages; reconcile the unique count. If a request closes during the fetch and the count no longer matches, retry that month once; the catch-up window applies the change afterward.
5. Validate that every row is open and created before the detail cutoff.
6. Combine, deduplicate by `unique_key`, and atomically replace `curated/open_requests.parquet`.
7. Mark the snapshot complete in the checkpoint.

If a month's count is unavailable, the snapshot is not replaced and the run fails. This avoids silently publishing a partial backlog.

### 4. Backfill catch-up

The source can change while the backfill runs.

1. Record `backfill_started_at` before the first fetch.
2. After detail and snapshot complete, fetch `:updated_at > backfill_started_at − 15 minutes` through the source's current update time.
3. Apply the changes through the same routing/upsert path as an incremental run.
4. Only then set the incremental watermark to the catch-up end.

This catches rows that changed while earlier months were being fetched without requiring a second 24-month read.

### 5. Incremental update

`update` is the local daily path, and later the workflow-dispatch path:

1. Load the completed checkpoint. Fail if backfill is not complete.
2. Set `window_start = watermark − 15 minutes` and `window_end = source_updated_at` from metadata.
3. Count and fetch `:updated_at` rows in that fixed window; reconcile with the Phase 1 completeness rules.
4. Route each row:
   - `created_date >= detail_start` → monthly partition for its created month;
   - `created_date < detail_start` and `closed_date IS NULL` → upsert into the open snapshot;
   - `created_date < detail_start` and `closed_date` is not null → remove that key from the open snapshot;
   - null `created_date` → quarantine and report.
5. Call the shared `store.apply_changes` operation for routing and atomic partition/snapshot writes.
6. Rebuild the monthly-volume smoke mart.
7. Run store validation, update the watermark, append run history, and prune raw increments older than 60 days.
8. On failure, leave the watermark unchanged, keep raw data for debugging, and record the failed run.

A no-new-data run makes no analytical change, but the 15-minute overlap can still rewrite `_ingested_at` and partition files. The plan does not claim byte-identical files.

### 6. DuckDB UPSERT

DuckDB runs in-memory for each operation; no persistent `.duckdb` file is committed or required.

For a monthly partition:

```sql
-- conceptual merge
SELECT *
FROM (
  SELECT * FROM existing_partition
  UNION ALL
  SELECT * FROM incoming_rows
)
QUALIFY row_number() OVER (
  PARTITION BY unique_key
  ORDER BY source_updated_at DESC, _ingested_at DESC
) = 1;
```

The result is written to a temporary Parquet file with ZSTD compression, checked, and moved into place with `os.replace`. The same pattern maintains the open snapshot, with a closed-key anti-join before the open upserts. Every touched partition is atomic; the checkpoint advances only after all writes and marts succeed.

One operation, `store.apply_changes`, owns detail-vs-snapshot routing and the atomic merge. Backfill catch-up and incremental updates both call it; neither reimplements the routing. Store invariants (schema, cross-partition uniqueness, snapshot-only-open, temporary-file cleanup) belong to `store.py`, not the row-cleaning module.

### 7. Checkpoint and run history

`state/checkpoint.json` is atomically replaced. It contains:

- dataset id, schema hash, and detail-start anchor;
- backfill status and completed month list;
- open snapshot status;
- catch-up window;
- incremental watermark and last successful run id;
- creation/update timestamps.

`state/runs.json` is a bounded append-only history (last 100 runs) with run id, command, timestamps, status, source update time, window, counts, validation warnings/errors, and output paths.

The checkpoint never advances past a failed window. A stale or mismatched checkpoint fails closed rather than guessing.

### 8. Smoke mart

Phase 2 builds one small DuckDB mart to prove the analytical layer:

| Mart | Grain | Purpose |
|---|---|---|
| `monthly_volume.parquet` | created month, agency, complaint type, borough | Volume and open/closed mix; proves DuckDB reads the partitions |

It reads detail only and deduplicates globally by `unique_key`. Resolution percentiles, open aging, and the data-quality mart are Phase 3, where the full analytical definitions belong. This keeps Phase 2 focused on the requested backfill, UPSERT, checkpoints, validation, and tests.

### 9. Raw retention

- Incremental raw batches are retained for 60 days after a successful checkpoint.
- The current run's raw batch is never deleted.
- Failed-run raw batches are retained for debugging.
- One-time backfill monthly staging is deleted after the month commits; the curated partition is the durable copy.
- `data/raw/.gitkeep` is preserved.

### 10. Store validation

Before success:

- every touched partition is readable and schema-compatible;
- every partition has unique `unique_key` values;
- detail partitions do not overlap by key after a global check;
- the snapshot contains only open pre-window rows;
- row counts match the source windows that were fetched;
- the smoke mart is readable and non-empty where data exists;
- no temporary/partial partition remains.

These are storage invariants owned by `store.py`, separate from row cleaning in `validate.py`. Quarantined rows are counted in run history and never included in detail or snapshot.

A failed check leaves the checkpoint unchanged. The next run retries the same window.

## CLI surface

```bash
python -m nyc311.cli backfill --dry-run
python -m nyc311.cli backfill --months 24
python -m nyc311.cli update
python -m nyc311.cli status
```

Optional flags:

- `backfill --months N` for a smaller smoke run; default 24. Use a temporary data directory and `--skip-open-snapshot` for a reduced-month smoke run because the detail-start anchor is stored in the checkpoint and the full backlog is not small.
- A full `backfill` builds the 59 pre-window snapshot months by default; `backfill --skip-open-snapshot` marks the snapshot incomplete for a reduced smoke run. The planned `update` will refuse until a complete backfill has built it.
- `backfill --as-of YYYY-MM-DD` for deterministic month planning.
- `backfill --page-size N` with a hard maximum of 50,000; default 50,000 for the CSV backfill path. JSON increments stay on their existing smaller pages.
- `update --dry-run` to show the window and routing counts without writing.
- `status` prints checkpoint state, last success, watermark, partition months, row counts, and last failed run.

Exit codes follow Phase 1: 0 success, 1 pipeline/data failure, 2 invalid arguments/config.

## Proposed files

| File | Responsibility |
|---|---|
| `nyc311/periods.py` | NYC-local month bounds, 24-month plan, UTC window helpers |
| `nyc311/contract.py` | Public live-contract check shared by probe, backfill, and update |
| `nyc311/store.py` | Paths, schema, `apply_changes`, atomic writes, store validation, 60-day pruning |
| `nyc311/checkpoint.py` | Checkpoint load/save/validation, bounded run history |
| `nyc311/backfill.py` | Day/month backfill, open snapshot, catch-up, resume |
| `nyc311/incremental.py` | Fixed-window updates, shared `apply_changes`, watermark advancement |
| `nyc311/marts.py` | DuckDB monthly-volume mart |
| `nyc311/cli.py` | New `backfill`, `update`, `status` commands |
| `nyc311/socrata.py` | Generic filtered-window count support and 50k CSV page iterator |
| `nyc311/validate.py` | Row cleaning, month/snapshot row checks |
| `nyc311/config.py` | Data directory, retention, overlap, backfill settings |
| `tests/test_periods.py` | Month math and timezone boundaries |
| `tests/test_store.py` | Atomic writes, schema checks, merge/idempotency, retention |
| `tests/test_checkpoint.py` | Checkpoint atomicity, mismatch refusal, run history |
| `tests/test_backfill.py` | Daily counts, monthly CSV fetch, resume, count failures, snapshot, catch-up |
| `tests/test_incremental.py` | Routing, snapshot closures, watermark, no-op runs |
| `tests/test_marts.py` | Monthly-volume mart and exclusions |
| `tests/test_cli_phase2.py` | New command parsing, dry runs, exit codes |
| `docs/phase-02.md` | Implementation report after coding |
| `README.md` | Updated Phase 2 commands and data layout |

Implementation note: the executor lives in `backfill_run.py` rather than `backfill.py` so the planner keeps its no-pandas/no-DuckDB import guarantee; `backfill.py` remains the pure planner.

This plan was approved before implementation. The first three slices and the Slice 4a executor were implemented without a live fetch or backfill; see the README for current status.

## Dependencies and configuration

- Add `duckdb` to `requirements.txt`, pinned to the version verified during implementation; no persistent DuckDB database file is used.
- Add `tzdata` for portable `zoneinfo` support on Windows, pinned with the other runtime dependencies.
- Reuse `pandas`, `pyarrow`, and `requests`; no new external service is required in Phase 2.
- New environment settings: `NYC311_DATA_DIR` (default `data`), `NYC311_RAW_RETENTION_DAYS` (default `60`), `NYC311_OVERLAP_MINUTES` (default `15`), and `NYC311_BACKFILL_TIMEOUT` (default `240` seconds). The last one is separate from the existing 60-second JSON timeout because a valid 50k CSV page can exceed 60 seconds.
- Backfill page size defaults to 50,000 on the CSV path, with a hard maximum of 50,000; page-size tuning is an operational choice, not a data-model change. The measured October page averaged about 26 seconds, with individual pages up to 62.4 seconds in this run and about 99 seconds in a stress run.

## Test plan

### Deterministic unit/integration tests

- 24-month range from 2026-11-30 starts at 2024-12-01 and produces exactly 24 months.
- Month-end, leap-year, and NYC timezone boundaries are correct.
- Daily counts cover the full month without gaps or overlaps, including a partial final day when `detail_end` is before midnight.
- A failed daily count, sum mismatch, or duplicate `:id` aborts the month after one retry.
- CSV pages are parsed with the expected columns and keyset boundary; a short/empty page terminates the month.
- A 50k CSV page uses the 240-second backfill timeout, not the 60-second JSON timeout.
- Completed months are skipped on resume; a failed month is retried.
- A simulated interruption before partition replace keeps the old partition.
- A simulated interruption after replace but before checkpoint is idempotent on rerun.
- Existing row + newer incoming row keeps the newer row.
- Existing row + older incoming row keeps the existing row.
- Equal `source_updated_at` values break ties by `_ingested_at`.
- Snapshot adds new pre-window open rows, updates open rows, and removes rows that close.
- A pre-window closed row is not added to the snapshot.
- A detail-window open row stays in its monthly partition, not the snapshot.
- Null `created_date` is quarantined and reported.
- A partition with the wrong schema fails before writing.
- Monthly-volume mart counts match a hand-checked fixture.
- Retention removes only raw increment directories older than 60 days after success.
- `update` twice with the same fixture is semantically idempotent.
- CLI dry runs perform no writes; invalid months/page sizes exit 2.

### Live acceptance checks

The October 2026 preflight already completed the count/fetch reconciliation: 347,650 counted rows, 347,650 unique fetched IDs, 7 CSV pages. These are the remaining acceptance checks after implementation:

1. `python -m nyc311.cli backfill --dry-run` — print 24 months and paths, no writes.
2. Small smoke backfill into a temporary data directory with a reduced month range and `--skip-open-snapshot`.
3. Full `backfill --months 24` — record per-month counts, snapshot counts, catch-up counts, runtime, disk size, and total unique keys. Catch-up runs automatically and the completed backfill transition follows a successful reconciled window.
4. Inspect one partition with DuckDB or pandas; confirm 19 columns and unique keys.
5. Run `update`; confirm watermark and the smoke mart.
6. Run `update` again; confirm no analytical changes.
7. Query the monthly-volume mart and compare key totals with the curated store.

The measured October month suggests roughly 2–4 hours for the full backfill, plus API variance; runtime and disk usage will be reported after the smoke run. No faster claim will be made without measurement.

## Risks and mitigations

| Risk | Mitigation |
|---|---|
| Socrata monthly/backlog count timeouts | Day-level detail counts, month-level snapshot counts, retries, fail closed |
| Valid 50k CSV page exceeds 60s | Separate 240-second backfill timeout; retry; no silent failure |
| Current-month changes during backfill | Fixed `created_date < detail_end` boundary; catch-up `:updated_at` window |
| Socrata 429/5xx during a long backfill | Existing retry/backoff; optional app token; resume at month boundaries |
| Multi-million-row backfill runtime | Month-at-a-time processing, measured 50k CSV pages, optional app token; acceptance run is multi-hour |
| Source changes during backfill | Catch-up `:updated_at` window after the backfill |
| Partial writes | Temporary file + atomic replace; checkpoint only after validation |
| Duplicate keys across partitions | Global store check; the mart deduplicates by `unique_key` |
| Null `created_date` | Quarantine, report, do not guess a partition |
| Backfill data too large to keep twice | Delete backfill staging after month commit; keep 60-day incremental batches |
| Actions runs are ephemeral | Phase 5 storage decision; Phase 2 is local and portable |
| GitHub Pages cannot store the Parquet lake | Pages serves the dashboard only; it is not the data store |
| Timezone/month boundary errors | `America/New_York` month math with fixed tests |
| DuckDB version/type drift | Pin the verified version; schema checks; small integration tests |

## Explicitly out of scope

- GitHub Actions workflow or cron.
- GitHub Pages site or dashboard HTML.
- `dashboard.json`/`status.json` publication.
- Forecasting, recommendations, or the Phase 3 SQL insight pack.
- A Worker, PAT, D1, R2, or any paid service.
- Any Git commit, push, repository creation, or deployment.

## Phase 5 dependency to resolve later

GitHub Actions runners are ephemeral. Phase 2 produces a portable local data directory, but it does not decide how that directory is persisted between scheduled runs. Phase 5 must choose a durable $0 store before automation can be trusted. The realistic options are a versioned GitHub Release archive or a free object store; this plan does not add either. The dashboard can still be GitHub Pages because it consumes small committed JSON, not Parquet.

## Review status

The four decisions at the top were approved on 2026-11-30, including the fixed 24-month anchor and the pre-window-only open snapshot. The first three implementation slices are complete: NYC-local month math, the shared live-contract helper, the DuckDB store with partition, snapshot, and quarantine routing, the checkpoint/run-history module and no-write backfill planner that lists all 24 detail months and all 59 pre-window snapshot months, and the created-window CSV transport (floating NYC timestamp bounds, daily counts, and 50,000-row keyset pages with a separate 240-second timeout). Slice 4a adds the single-month executor: checkpoint initialization with `backfill_started_at`, day-level counts, CSV fetch, one reconciliation retry, staging, partition upsert, and the completed-month transition. Slice 4b adds the multi-month loop, checkpoint-based resume of completed months, bounded `state/runs.json` start/finish/failure records, and the live `backfill` CLI with `--page-size` and `--skip-open-snapshot`. The open snapshot slice adds the 2020-01-01 history-start guard, 59 open-only monthly counts/fetches with reconciliation, atomic replacement of `curated/open_requests.parquet`, snapshot checkpoint status, and snapshot counts in the same run record. The approved catch-up slice adds the fixed post-backfill `:updated_at` window, 5,000-row JSON fetch with a measured memory preflight and one reconciliation retry, history-start-safe routing, checkpoint completion invariants, pending-run recovery, and catch-up counts in the same run record. Incremental update, marts, retention, status, and global store validation remain for later slices. No Phase 2 backfill, snapshot, or catch-up has run live.

## Catch-up slice

The approved catch-up slice is in [phase-02-catch-up-slice.md](phase-02-catch-up-slice.md). It is implemented with deterministic fake-client tests and stops before any live fetch; the first live full backfill remains the user-run acceptance action.

## Daily incremental slice

The next slice is planned in [phase-02-incremental-slice.md](phase-02-incremental-slice.md). It is proposed, not implemented, and stops before any live update. It reuses the fixed-window fetch and store apply path and includes the checkpoint-watermark correction required before the first successful update can be recorded.
