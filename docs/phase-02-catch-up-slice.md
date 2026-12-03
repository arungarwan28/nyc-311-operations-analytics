# Phase 2 — Catch-up slice plan

**Status: implemented with deterministic fake-client tests. The catch-up slice merged on `main` as `6d03bd6`; the catch-up tail fix is on `main` in `88821fe`; the stale-source failure-record/pending-history fixes are on `phase2-complete` in `8fa21bd`. No GitHub Actions workflow or deployment has been run.**

This follows the approved Phase 2 plan (`docs/phase-02-plan.md`) and adds the one-time catch-up after the 24-month detail backfill and pre-window snapshot. It does not implement the daily `update` command.

## Approved decisions

These amend the approved plan and were accepted before implementation; implementation follows these criteria.

1. **Full run shape is pinned:** exactly 24 contiguous detail months, `months[0].month == checkpoint.detail_start`, and `snapshot.history_start == 2020-01-01`. A `--months 1` full run is rejected before fetching; reduced smoke runs must use `--skip-open-snapshot`.
2. **One optional current-month partition is allowed.** The 24 planned detail months remain in `completed_months`. If the multi-hour run crosses a month boundary, catch-up may create or update the new month's partition. Deferring those rows would lose them unless the watermark moved backward.
3. **Catch-up uses JSON pages of 5,000 rows, no CSV transport in this slice.** Phase 1 measured 10,000-row JSON pages at 39.9 s and 25,000-row pages timing out at 180 s.
4. **Catch-up has a measured memory preflight, not an arbitrary row cap.** It fetches the first page, estimates the full cleaned-frame memory, and aborts before further pages when the estimate exceeds `NYC311_CATCHUP_MEMORY_LIMIT_MB` (recommended default **1024 MB**). This is a policy limit; the measured estimate is recorded.
5. **No raw catch-up batch.** A failed catch-up is re-fetched from its fixed window. Raw-increment retention/debug copies belong to the incremental slice.
6. **Store owns the history-start invariant for both snapshot writers.** `replace_snapshot` and `apply_changes` accept an optional `history_start` and reject pre-history open rows before writing. The pre-apply count guard remains as an early check.

## Goal and completion invariant

A successful full `backfill` ends with:

- all 24 planned detail months complete;
- a complete open snapshot;
- catch-up changes routed through `store.apply_changes`;
- catch-up bounds and `incremental_watermark` recorded;
- `backfill_status: complete`;
- one successful `runs.json` record for detail, snapshot, and catch-up.

Catch-up is skipped for `--skip-open-snapshot`, for a non-24-month full plan, and when the checkpoint is already complete.

## Entry conditions and enforcement

Catch-up runs only when:

1. the supplied plan has exactly 24 contiguous months;
2. `months[0].month == checkpoint.detail_start`;
3. `snapshot.history_start == HISTORY_START` (`2020-01-01`);
4. every planned month is in `completed_months`;
5. `snapshot_status == "complete"`;
6. `backfill_started_at` is present;
7. `backfill_status != "complete"`.

Enforcement points:

- `cli.py` rejects a full run with `--months != 24` before constructing the client or fetching.
- `execute_backfill` rechecks the exact contiguous tuple, first month, and pinned history start before detail work.
- A loaded complete checkpoint is validated by `Checkpoint.validate`, not trusted because the executor skipped work.

## Window

Default overlap: **15 minutes**, configurable via `NYC311_OVERLAP_MINUTES`.

```text
catchup_start = checkpoint.backfill_started_at - overlap
catchup_end   = source rowsUpdatedAt, refreshed immediately before catch-up
```

- UTC bounds; query `:updated_at > start AND :updated_at <= end`.
- Capture `end` once for the count and every page.
- Refresh `client.metadata()`; do not reuse the pre-detail metadata.
- `end <= start` fails without writes or watermark movement.
- The overlap covers second-precision/lagged `rowsUpdatedAt`.

## Fetch and capacity

Add `nyc311/incremental.py` with `fetch_changes`:

1. Count the fixed window with `count_updated_window`.
2. Fetch the first 5,000-row page. Clean it and estimate full cleaned-frame memory as `count * frame.memory_usage(deep=True).sum() / len(frame)`. If the estimate exceeds the setting, abort before further pages and write nothing; record count/estimate.
3. Fetch remaining pages with `iter_updated_window`, selected fields, 5,000-row pages, no truncating cap.
4. Clean every page with `clean_page`; validation failure aborts without retry.
5. Combine, deduplicate by `unique_key` newest-version-first, with `_ingested_at` as tie-breaker; reconcile raw `:id` count against the source count.
6. Retry the count/fetch once on count mismatch or duplicate `:id`; fail after the second attempt.
7. Return a canonical empty frame for an empty window.

There is no arbitrary production row cap. The memory preflight is the operational ceiling and records its measured estimate. If a legitimate window exceeds it, stop and plan CSV/streaming as a separate change rather than silently truncating.

## Apply and history-start invariant

Add `nyc311/incremental.py::check_history_start` as the single guard owner. Snapshot and catch-up code import it; `backfill_run.py` must not keep a second implementation.

Before apply:

1. Run the count guard.
2. Reject any fetched open row with `created_date < history_start`.
3. Pass `history_start` into `store.apply_changes`.

The store must:

- prevalidate the whole incoming batch for pre-history open rows **before any quarantine, partition, or snapshot write**;
- validate the final snapshot with `history_start`, including the empty-catch-up path;
- keep old behavior when `history_start=None`.

Extend `replace_snapshot(paths, frame, detail_start, history_start=...)` too; the initial snapshot path must not be a back door. Existing callers without the argument remain compatible.

Routing remains `store.apply_changes`: detail → created-month partition; pre-window open → snapshot upsert; pre-window closed → snapshot removal; null created → quarantine. `apply_changes` is atomic per file, not across the batch. On failure after a write, the checkpoint is not advanced; the run record lists candidate paths and `routing_complete: false`, not invented actual counts. Retry the fixed window; merges are newest-version-wins.

## Checkpoint and history order

After fetch, guard, and apply succeed:

1. Mark catch-up, watermark, and completion in memory.
2. Atomically save `checkpoint.json`.
3. Append/save the successful `runs.json` record.

Checkpoint is the authority; history is evidence.

- Fetch/guard/apply failure: checkpoint unchanged, `backfill_status: in_progress`, failed record with partial fetch evidence.
- Checkpoint save failure: previous checkpoint remains, curated writes may remain, failed record; retry safe.
- History save failure after checkpoint: checkpoint stays complete. Retry the history save once; if it still fails, write a small `state/pending_run.json` recovery record and report the failure. The next full run appends the pending success record before skipping completed work. Do not roll back curated data.

Strengthen both `Checkpoint.mark_backfill_complete` and `Checkpoint.validate`: `backfill_status: complete` requires `snapshot_status: complete`, both catch-up bounds, and `incremental_watermark == catchup_end`. A loaded complete-but-incomplete checkpoint must be rejected. Update the existing checkpoint test that marks completion without these fields.

## Results, run history, and CLI

Add `catchup` to `BackfillResult`. `CatchupResult` records window start/end, expected/fetched/unique/duplicate/quarantined counts, attempts, warnings, touched partitions, snapshot before/after/incoming/closed, and `routing_complete`.

Use one finalizer for detail, snapshot, and catch-up so success and partial failures update counts/outputs consistently. Extend `RunRecord` with optional `catchup_start`/`catchup_end`; do not overwrite detail `window_start`/`window_end`. Stable keys: `catchup_expected_rows`, `catchup_fetched_rows`, `catchup_unique_ids`, `catchup_quarantined`, `catchup_snapshot_*`; touched paths go in `outputs`. Use `CatchupRunError`/`CatchupInterrupted` wrappers like the existing detail/snapshot paths.

Full `backfill` runs catch-up automatically. Output includes `backfill_status`, `snapshot_status`, `incremental_watermark`, `catchup_status` (`complete`, `skipped`, or `failed`), window, counts, and any capacity abort. A full success returns `backfill_status: complete`; `--skip-open-snapshot` reports `skipped` and leaves the backfill in progress. Dry run remains a no-write detail/snapshot plan; catch-up end needs live metadata.

## Files

| File | Change |
|---|---|
| `nyc311/incremental.py` | New: shared guard, `fetch_changes`, catch-up executor/result/errors. |
| `nyc311/backfill_run.py` | Sequence catch-up after snapshot; one result/history finalizer; import shared guard. |
| `nyc311/store.py` | Optional `history_start` in `apply_changes`/`replace_snapshot`; whole-batch and final-snapshot validation. |
| `nyc311/checkpoint.py` | Complete-state invariant; optional catch-up fields on run records. |
| `nyc311/config.py` | Overlap and memory-limit settings. |
| `nyc311/cli.py` | Full-run shape guard; pass settings; catch-up/complete output. |
| `tests/test_incremental.py` | New fetch/capacity/routing/catch-up tests. |
| `tests/test_backfill_run.py`, `test_cli.py`, `test_checkpoint.py`, `test_config.py`, `test_store.py` | Integration and invariant tests. |
| `README.md`, `docs/phase-02-plan.md` | Update after implementation and checks. |

## Verification plan

### Deterministic, before any live run

1. **Fetch/capacity:** exact count/fetch reconciliation; 5,000-row pages; one retry on count mismatch and duplicate IDs, then fail; empty window; validation failure without retry; first-page memory estimate aborts before further pages and writes nothing; count recorded.
2. **Window:** start equals `backfill_started_at - overlap`; end is refreshed metadata, not the pre-detail value; count and every page use the fixed end; `end <= start` fails without writes; rows after end excluded.
3. **Full-run shape:** 1-month full plan rejected before fetch; 24-month plan passes; wrong `history_start` rejected; `--skip-open-snapshot` never catches up.
4. **History-start invariant:** pre-2020 open row in the frame rejected before any write; store rejects it even without caller check; direct `replace_snapshot` rejects it; pre-existing invalid snapshot fails final validation; empty catch-up validates the existing snapshot; no completion after failure.
5. **Routing:** detail insert/update; pre-window open insert/update; pre-window close removal; null-created quarantine; current-month partition.
6. **Checkpoint/history:** complete only after catch-up; `mark_backfill_complete` and loaded complete-but-incomplete checkpoint fail; zero-row catch-up completes; failure leaves catchup/watermark/status unchanged; retry idempotent; checkpoint-save failure; history-save failure and pending-run recovery; one record contains detail/snapshot/catch-up counts; interrupt/partial evidence truthful.
7. **Integration/CLI:** full path detail → snapshot → catch-up → complete; skip path; already-complete path; output fields; existing tests plus new tests pass; compileall exit 0; dry run writes zero files and prints 24 detail/59 snapshot months.

### Live acceptance — user-run, after review

1. One-month detail-only smoke into a throwaway directory; confirm no catch-up attempt.
2. Full 24-month backfill into `data/`; expect roughly 2–4 hours before catch-up.
3. Inspect checkpoint: complete status, snapshot complete, catch-up bounds, watermark equal to catch-up end.
4. Inspect `runs.json`: succeeded record; separate catch-up window; detail/snapshot/catch-up counts.
5. Inspect 24 planned partitions, optional current-month partition, open-only snapshot, no pre-2020 open rows; require `catchup_expected_rows == catchup_fetched_rows == catchup_unique_ids` for a successful reconciled window.
6. Re-run full backfill; confirm no second update is made.
7. Record catch-up rows, pages, runtime, memory estimate, warnings, and any capacity abort. Do not claim byte-identical files.

## Stop point

This implementation stops here: deterministic fake-client tests pass, and no live fetch, data run, Git, Actions, or deployment action has been taken. The first live full backfill remains the user-run acceptance action.

## Risks and limits

| Risk | Mitigation / limit |
|---|---|
| Large bulk catch-up | Fixed end, 5k JSON pages, measured first-page memory preflight, no silent truncation. |
| `rowsUpdatedAt` lag | 15-minute overlap; later rows deferred. |
| Missing history-start ownership | One guard owner; caller precheck; store applies to both snapshot writers. |
| Guard race | Store prevalidation/final snapshot catches a pre-history open row after the count. |
| Multi-file apply | Per-file atomic; candidate paths and `routing_complete: false`; retry idempotent; no cross-file transaction. |
| Checkpoint/history dual write | Checkpoint before history; retry plus pending-run recovery marker. |
| Extra current-month partition | Explicitly allowed; 24 planned months remain in `completed_months`. |
| Cross-partition duplicate keys | Global validation later; routing unchanged. |
| No raw batch | Failure re-fetches; raw retention/debug belongs to incremental. |
| No `update` yet | Catch-up sets the watermark only. |
