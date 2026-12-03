# Phase 2 — implementation report

**Status: code-complete at `8fa21bd` with 288 passing tests. No live Phase 2 backfill, snapshot, catch-up, or update has run. The 24-month acceptance run and two live updates (the second a no-op) are user-run steps; this document does not claim them.**

Phase 2 builds the local analytical store: 24 monthly detail partitions keyed by created month, a pre-window open snapshot, a checkpoint and bounded run history, a daily fixed-window update, one smoke mart, and read-only status. It does not schedule, deploy, or publish anything.

## Commands

| Command | Writes | Purpose |
|---|---|---|
| `probe` | no | Live metadata and `:id`/`:updated_at` contract check. |
| `fetch-sample` | `raw/` | Bounded contract sample. |
| `verify-window` | no | Fetch a bounded window to exhaustion and reconcile it with the source count. |
| `backfill --dry-run` | no | Print the 24-month plan, snapshot months, and target paths. |
| `backfill` | `curated/`, `raw/backfill/`, `state/` | Detail months, open snapshot, catch-up, checkpoint, history. |
| `update --dry-run` | no | Print the resolved incremental window and retention setting. |
| `update` | `raw/increments/`, `curated/`, `mart/`, `state/` | One fixed update window, mart rebuild, store validation, checkpoint, history, retention. |
| `status` | no | Checkpoint, partitions, snapshot, quarantine, mart, history, global validation. |
| `show-config` | no | Resolved non-secret settings. |

## Incremental update

Entry conditions are checked before any fetch: a complete backfill, a complete snapshot, recorded catch-up bounds, a watermark, and the snapshot file. The window is `watermark − NYC311_OVERLAP_MINUTES` through the newer of the source's `rowsUpdatedAt` and its newest row's `:updated_at`. The end is captured once for the count and every page.

Sequence:

1. Recover a pending run record, mark stale `running` records failed, and append a `running` update record.
2. Count, fetch, clean, deduplicate, and reconcile the fixed window.
3. Reject a pre-history open request, then re-check the source's open backlog before writing.
4. Write the cleaned non-empty batch to `raw/increments/<run_id>/changes.parquet` before applying it.
5. Route through `store.apply_changes` (detail, snapshot, quarantine).
6. Rebuild `mart/monthly_volume.parquet`.
7. Validate the whole store; fail without advancing the checkpoint on any problem.
8. Advance the watermark monotonically and save the checkpoint atomically.
9. Save the successful record with a recoverable pending marker.
10. Mark the raw batch `_SUCCESS` and prune only marked batches older than the retention window.

An empty window is a successful no-op: no raw batch, no curated change, a mart rebuild, and an equal watermark. A source time before the watermark fails before any record or write. Failed and interrupted raw batches are never pruned.

## Smoke mart

`mart/monthly_volume.parquet` reads detail partitions only, deduplicates globally by `unique_key` with the newest `source_updated_at` winning, and groups by created month, agency, complaint type, and borough. Columns are `created_month`, `agency`, `complaint_type`, `borough`, `requests`, `open_requests`, `closed_requests`, `open_share`, and `_built_at`. Writes are atomic ZSTD Parquet; the build fails rather than write a mart whose grouped requests do not reconcile with distinct detail keys or whose counts are inconsistent.

The mart intentionally excludes the open snapshot and resolution percentiles; those are Phase 3.

## Store validation

`validate_store` is read-only and reports, rather than raises:

- every partition is readable, schema-compatible, and belongs to its filename month;
- no `unique_key` appears twice across detail partitions;
- the open snapshot is present, readable, open-only, and pre-window;
- no `unique_key` appears in both detail and the snapshot;
- quarantine is readable;
- no temporary Parquet files remain under `curated/`.

`update` fails closed on any problem before advancing the watermark. `status` prints the same problems and exits 1.

## Retention

Successful incremental batches live under `raw/increments/<run_id>/` with a `_SUCCESS` marker written only after the checkpoint is saved. Pruning deletes only marked directories older than `NYC311_RAW_RETENTION_DAYS` (default 60), never the current run, and never an unmarked failed or interrupted batch. A prune failure is recorded as a warning and does not invalidate the successful update. Backfill staging is removed per month after commit; `raw/.gitkeep` is preserved.

## Checkpoint and failure semantics

- A completed backfill still requires `watermark == catchup_end` at the completion transition.
- A loaded complete checkpoint accepts `watermark >= catchup_end`.
- `mark_incremental` rejects a backward watermark and accepts an equal one.
- A failed fetch, pre-history check, raw write, apply, mart, validation, or checkpoint save leaves the checkpoint unchanged and records a failed run.
- A history save failure after checkpoint success leaves `pending_run.json`, recovered by the next update or backfill.

## Verification

- `pytest` — **288 passed** (deterministic fake clients; no live calls).
- `python -m compileall nyc311 tests` — clean.
- Covered: entry refusals, dry-run no-writes, overlap window, tail-time use, empty-window no-op, second-update idempotency, source-time rollback, failed-fetch history, pre-history guard, raw-before-apply, retention eligibility, mart grain/counts/dedup/empty store, store overlap and duplicate detection, checkpoint advancement and monotonicity, CLI exit codes, and read-only status.

## What remains

1. The live 24-month acceptance run in `data-fresh` on your machine, following `docs/phase-02-closeout-runbook.md`.
2. One live `update` and a second no-op `update` against that accepted store, confirming the mart, watermark, raw batch, and history.
3. Recording the real detail, snapshot, catch-up, mart, and watermark numbers in the Phase 2 acceptance table in the README.

Until those are done, Phase 2 is code-complete, not acceptance-complete.
