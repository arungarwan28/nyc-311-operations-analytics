# Phase 2 — Daily incremental update slice

**Status: implemented 2026-12-03 with deterministic tests, together with the smoke mart, `status`, and global validation. No live update has run; the backfill acceptance run and the first live update remain user-run steps.**

This follows the approved Phase 2 plan (`docs/phase-02-plan.md`) and the completed catch-up slice (`docs/phase-02-catch-up-slice.md`). It adds the local daily `update` command on top of the proven fixed-window fetch and store apply path.

## Scope

In scope:

- a local `update` command for one fixed `:updated_at` window;
- reuse of `incremental.fetch_changes`, `incremental.check_history_start`, and `store.apply_changes`;
- persistence of the cleaned incremental batch under `raw/increments/` for debugging and 60-day retention;
- checkpoint watermark advancement and bounded run-history recording;
- deterministic fake-client tests and no live calls.

Deferred to later slices:

- the `monthly_volume` smoke mart;
- the `status` command;
- global cross-partition store validation;
- GitHub Actions, Pages, or any scheduling;
- any change to the backfill, snapshot, or catch-up behavior.

This slice stops before Phase 2 is acceptance-complete. A successful `update` will be an implemented ingestion path, not a published pipeline.

## Decisions for approval

1. **`update` is the only new live ingestion path.** It does not rebuild a mart in this slice. The approved Phase 2 workflow lists a mart rebuild, so the mart/status slice must follow before Phase 2 is declared complete. This keeps the slice focused on the requested fetch, apply, checkpoint, and history path.
2. **Reuse `fetch_changes` unchanged in behavior.** It already owns the count/fetch reconciliation, 5,000-row JSON pages, one retry, duplicate-ID check, and first-page memory preflight. Only neutral log wording may change from “catch-up” to “change window”; the implementation must not fork the transport.
3. **Reuse `apply_changes` unchanged.** Routing to detail partitions, the open snapshot, and quarantine is already implemented and validated. `update` must not reimplement routing.
4. **History start remains the approved constant `2020-01-01`.** The checkpoint does not store it. Adding a checkpoint field would require a version migration for no current benefit; the full backfill already pins and validates it, and `update` will import `HISTORY_START`.
5. **Incremental raw batches live under `DataPaths.raw_increments`.** They are controlled by `NYC311_DATA_DIR`, not the legacy Phase 1 `NYC311_RAW_DIR`. The path is `data/raw/increments/<run_id>/changes.parquet`.
6. **A raw batch is pruned only after a successful checkpoint and only when its run has a success marker.** Failed and interrupted batches remain for debugging. This avoids deleting evidence based on timestamps alone.
7. **The complete-backfill watermark invariant becomes monotonic.** A completed backfill still requires `incremental_watermark == catchup_end` at the completion transition. A loaded complete checkpoint requires `incremental_watermark >= catchup_end`; otherwise the first successful update would make the checkpoint fail its own validation.

## Required correction to the current checkpoint

`Checkpoint.validate` currently requires equality whenever `backfill_status == "complete"`. After an update, `mark_incremental` advances the watermark past `catchup_end`, and the next `validate`/`save` would fail. The slice must:

- keep `mark_backfill_complete` strict: watermark must equal `catchup_end`;
- relax loaded/validated complete state to `incremental_watermark >= catchup_end`;
- reject a watermark that moves backward in `mark_incremental`;
- test both the completion transition and a later advanced watermark.

This is a correctness prerequisite, not an optional cleanup.

## Entry conditions

`update` runs only when:

1. `checkpoint.json` exists;
2. `backfill_status == "complete"`;
3. `snapshot_status == "complete"`;
4. both catch-up bounds and a watermark are present;
5. the loaded checkpoint passes the relaxed complete-state validation.

The command fails before fetching if any condition is unmet. It must not initialize or repair checkpoint state.

After loading, verify the live contract and require the same dataset id, schema hash, and `detail_start` as the checkpoint. A mismatch fails closed.

## Window

```text
window_start = checkpoint.incremental_watermark - overlap
window_end   = source rowsUpdatedAt, refreshed for this run
```

Defaults:

- overlap: `NYC311_OVERLAP_MINUTES` (15);
- page size: 5,000 rows;
- memory limit: the existing `NYC311_CATCHUP_MEMORY_LIMIT_MB` (1,024 MB), reused for both catch-up and update;
- raw retention: `NYC311_RAW_RETENTION_DAYS` (60).

Rules:

- Use UTC bounds and the existing `:updated_at > start AND :updated_at <= end` query.
- Capture `window_end` once and use it for the count and every page.
- If `window_end < checkpoint.incremental_watermark`, fail without writes; the source clock must not move the watermark backward.
- If `window_end == checkpoint.incremental_watermark`, the overlap window still runs. It may produce no analytical changes. That is a successful no-op, not a failure.
- Rows updated after the fixed end are deferred to the next update.

## Execution sequence

1. Load and validate the complete checkpoint.
2. Verify the live contract and compatibility.
3. Refresh metadata and capture `window_end`.
4. Append a `running` run record to bounded history.
5. Call `fetch_changes` for the fixed window.
6. Write the cleaned non-empty batch to `raw/increments/<run_id>/changes.parquet`.
7. Reject a batch containing a pre-history open row.
8. Call `check_history_start(client, HISTORY_START)` before any curated write.
9. Call `apply_changes(paths, batch.frame, detail_start, history_start=HISTORY_START)`.
10. Advance the checkpoint watermark and `last_successful_run_id` in memory.
11. Atomically save `checkpoint.json`.
12. Append/save the successful run record using the shared pending-history path.
13. Mark the raw batch successful and prune marked batches older than the retention cutoff.

Checkpoint is the authority. Curated writes may complete before checkpoint save; the fixed window is retried safely because all merges are newest-version-wins.

## Raw batch and retention

### Write

- Reuse `store.atomic_write_parquet` for `changes.parquet`.
- Write before apply so failed applies retain their batch.
- Skip the raw file for a fully empty window; record `raw_path: null`.
- A raw write failure aborts before apply and leaves the checkpoint unchanged.

### Success marker

After the checkpoint is saved, write a small marker such as `_SUCCESS` inside the run directory. Only marked directories are eligible for pruning.

### Prune

Prune only when:

- the current run has a successful checkpoint;
- the directory has a success marker;
- the directory is older than `NYC311_RAW_RETENTION_DAYS`;
- the directory is not the current run.

Failed, interrupted, or unmarked batches are retained. A prune failure is logged as a warning and does not invalidate the successful data update.

## Checkpoint and run history

### Checkpoint

`mark_incremental(window_end, run_id)` records:

- `incremental_watermark = window_end`;
- `last_successful_run_id = run_id`;
- a fresh `updated_at`.

It must reject a watermark before the current one. The update does not change `catchup_start`, `catchup_end`, `completed_months`, or snapshot status.

### Run record

Create the running record before any fetch, with:

- `command = "update"`;
- `source_updated_at = window_end`;
- `window_start` / `window_end`;
- `catchup_start` / `catchup_end` left null.

On success, add stable counts:

```text
expected_rows
fetched_rows
unique_ids
duplicates_removed
attempts
memory_estimate_bytes
partitions
partition_rows_before
partition_rows_incoming
partition_rows_after
snapshot_before
snapshot_after
snapshot_incoming
snapshot_closed
quarantined
routing_complete
```

`outputs` contains the raw batch, touched partitions, and the snapshot when it changed.

Use the existing bounded `runs.json` and pending-run recovery so a history-save failure after checkpoint success is repaired on the next update or backfill. Extract the three pending-history helpers from `backfill_run.py` into a shared module or `checkpoint.py`; the backfill behavior must remain unchanged.

### Failure order

| Failure point | Checkpoint | Raw | History |
|---|---|---|---|
| Before fetch | unchanged | none | failed record if the run record was opened |
| Fetch/count/reconcile | unchanged | none | failed record with partial counts |
| Pre-history guard | unchanged | retained | failed record |
| Raw write | unchanged | partial/absent | failed record |
| Apply | unchanged | retained | failed record with candidate paths and `routing_complete: 0` |
| Checkpoint save | unchanged | retained | failed record; retry same window |
| History save after checkpoint | advanced | retained | pending marker; recover on next run |

Interrupts carry partial evidence and leave the watermark unchanged.

## CLI surface

```bash
python -m nyc311.cli update
python -m nyc311.cli update --dry-run
python -m nyc311.cli update --page-size 5000 --data-dir data
```

- `--dry-run` loads and validates the checkpoint and prints the resolved window without writing checkpoint, history, or curated files. Resolving `window_end` still reads live metadata; it is not a no-network command.
- `update` has no `--as-of`: the source update time defines the end.
- Exit codes follow Phase 1: 0 success, 1 checkpoint/fetch/apply failure, 2 invalid arguments or configuration.
- Success output includes status, run id, window, fetch counts, routing counts, raw path, watermark, checkpoint path, and runs path.

## Files

| File | Change |
|---|---|
| `nyc311/incremental.py` | Add `UpdateResult`, `run_update`, raw batch handoff, and neutral window logging; reuse `fetch_changes`, `check_history_start`, and `apply_changes`. |
| `nyc311/checkpoint.py` | Relax complete watermark to `>=`, enforce monotonic `mark_incremental`, and host shared pending-history helpers. |
| `nyc311/backfill_run.py` | Import the shared pending-history helpers; no backfill behavior change. |
| `nyc311/store.py` | Add marked-raw retention pruning; reuse atomic Parquet writes. Existing merge/routing stays unchanged. |
| `nyc311/config.py` | Add `raw_retention_days`; validate it; document reuse of the existing overlap and memory settings. |
| `nyc311/cli.py` | Add `update` parsing, dry-run output, and live result output. |
| `tests/test_incremental.py` | Update execution, window, no-op, failure, raw, and idempotency tests. |
| `tests/test_checkpoint.py` | Complete-state `>=`, completion strictness, backward-watermark rejection. |
| `tests/test_store.py` | Retention marker and age tests. |
| `tests/test_cli.py` | `update` parsing, dry run, incomplete-backfill refusal, exit codes. |
| `README.md`, `docs/phase-02-plan.md` | Update only after implementation and passing checks. |

No new dependency is required.

## Verification plan

### Deterministic, before any live run

1. **Entry state:** missing/in-progress/not-started backfill fails before any client count/fetch; incomplete snapshot fails; incompatible dataset/schema/detail start fails.
2. **Window:** start equals `watermark - overlap`; end is refreshed metadata; count and every page use the fixed end; `window_end < watermark` fails without writes; `window_end == watermark` succeeds as a no-op.
3. **Fetch reuse:** exact reconciliation, 5,000-row pages, one retry on mismatch/duplicate IDs, empty window, memory preflight abort, no writes on fetch failure.
4. **Guard:** pre-history open row rejected before apply; `check_history_start` failure leaves curated data and watermark unchanged; store still rejects a pre-history batch even without the caller guard.
5. **Routing:** detail insert/update, current-month partition, pre-window open insert/update, pre-window close removal, null-created quarantine.
6. **Raw:** non-empty batch written before apply; empty window writes no batch; raw write failure prevents apply; failed batch lacks a success marker and survives pruning; current batch survives; old marked batch is pruned; old unmarked batch is retained.
7. **Checkpoint:** complete state accepts an advanced watermark; completion transition still requires equality; `mark_incremental` rejects backward movement; watermark and last run id advance only after apply and checkpoint save.
8. **History:** running record before fetch; success counts and outputs; failed record on fetch/apply/checkpoint failure; history-save failure leaves a pending record that the next run recovers; bounded history remains valid.
9. **Idempotency:** a second identical update changes no row counts, keeps the watermark monotonic, and succeeds; a retry after apply failure converges.
10. **CLI:** `update --dry-run` writes nothing; invalid page size exits 2; incomplete checkpoint exits 1; success output contains the expected keys.
11. **Regression:** existing backfill, snapshot, catch-up, store, checkpoint, and CLI tests pass; `compileall` exits 0.

### Live acceptance — user-run, after review

Do not run this as part of the implementation slice.

1. Confirm the accepted full backfill has a complete checkpoint and a complete snapshot.
2. Run `update --dry-run`; inspect the window and confirm zero writes.
3. Run one `update`; inspect `runs.json`, checkpoint watermark, raw batch, touched partitions/snapshot, and reconciliation counts.
4. Run a second `update`; confirm no analytical row-count change and a monotonic watermark.
5. Verify failed-window behavior separately with a controlled fake or a deliberately invalid state, not by corrupting accepted data.

## Stop point

This slice stops after:

- deterministic fake-client tests pass;
- `compileall` passes;
- documentation records the implemented behavior;
- no live `update`, no live metadata/window fetch, no data write, no Git, Actions, or deployment action has been taken.

The first live update remains a separate user-run acceptance action after the backfill acceptance checks pass. The mart, `status`, and global validation are implemented in the same push; Phase 2 completion still depends on live acceptance evidence.

## Risks and limits

| Risk | Mitigation / limit |
|---|---|
| Complete-state watermark equality breaks after first update | Relax loaded validation to `>=`; keep completion strict; test both. |
| Source clock moves backward | Fail if `window_end < watermark`; never rewind. |
| Duplicate overlap work | Fifteen-minute overlap is intentional; merges are newest-version-wins. |
| Multi-file apply partial success | Per-file atomic writes; raw retained; failed history with candidate paths; retry fixed window. |
| Checkpoint/history dual write | Checkpoint first; shared pending marker and recovery. |
| Unbounded raw growth | Mark successful batches; prune marked batches after 60 days; retain failed batches. |
| Raw path inconsistency with legacy setting | Use `DataPaths.raw_increments` under `NYC311_DATA_DIR`; leave `NYC311_RAW_DIR` for Phase 1. |
| No mart in this slice | Explicitly deferred; `update` does not claim Phase 2 completion. |
| No global cross-partition check | Existing store merge and snapshot validation remain; global validation is a later slice. |
