# Follow-up tracker — Phase 2 and Phase 3

**Status: tracking only.** P2-2 and P2-3 are code-complete and tested at `8fa21bd`; P2-1 (live acceptance) is not started. Phase 3 items remain proposals, not authorized. P2 gates are in dependency order; Phase 3 items are ranked by value. Live runs, pushes, workflows, and deployments remain yours to approve and execute.

Derived 2026-12-03 from the Phase 2 closeout review and the Phase 3 planning notes; it records ranking and exit signals, not the plans.

**Gate.** Phase 3 starts only when the P2 gates are done. Phase 3 items remain proposals; if the Phase 3 planning notes are approved, their entry gate and decision 1 alternative (folding deferred slices into Checkpoint 3) still apply. No Phase 3 work is authorized.

## How to read this

- **P2-*** is required; Phase 2 is not complete until all three are done.
- **F-*** is ranked optional work. F-3 is Checkpoint 1's metric contract; the rest can land in any order.
- **R-*** are unranked runner-ups.
- `done` means the row's change exists and its evidence (a test, run, or recorded output) is stored.

## Phase 2 — required gates

| ID | Item | Why it matters | Done when | Status |
|---|---|---|---|---|
| P2-1 | Live acceptance and closeout | The only end-to-end evidence that the 24-month pipeline works against the live source; no other run exercises detail, snapshot, and catch-up together. | Following `docs/phase-02-closeout-runbook.md`, `verify_phase2.py data-fresh` prints OK on your Mac; the rerun JSON and `backfill_status: complete` are captured; the README Phase 2 acceptance table records detail, snapshot, catch-up counts, and the watermark. | open |
| P2-2 | `update` plus 60-day raw retention | Without `update` the store decays daily; without retention a bulk-republish source (hundreds of thousands of rows per window) fills the disk. | One window applies, the watermark advances monotonically, and a second run changes no counts. Per-run batch size is recorded in the README Phase 2 acceptance table with a 60-day projection; failed and unmarked batches survive pruning. | in progress |
| P2-3 | Smoke mart, `status`, and global validation | Phase 2's completion criteria require a live update to rebuild the smoke mart; `status` and global validation are the standing detectors for partition/snapshot divergence. | The mart reconciles to curated counts. `status` reports on empty, incomplete, and complete stores without writing. Global validation extends the duplicate-key check to overlap and partition-count agreement, with zero violations. | in progress |

## Phase 3 — ranked optional follow-ups

| Rank | ID | Item | Where | Why it matters | Status |
|---|---|---|---|---|---|
| 1 | F-1 | Cohort- and censoring-aware resolution metrics | Phase 3, Checkpoints 1–2 | Closed-row percentiles make a city that closes less look faster, because open work has no duration. Cohort by created month with an explicit censoring cutoff, beside open rate and aging, avoids that. | open |
| 2 | F-2 | Complaint-mix standardization for agency and borough comparisons | Phase 3, Checkpoints 2 and 5 | Agencies and boroughs receive different complaint mixes, so raw cross-unit medians and volumes read case mix as performance (caveat 5). Standardize by type, or compare within type. | open |
| 3 | F-3 | One metric registry reconciled with the data dictionary | Phase 3, Checkpoint 1 | The dictionary requires a minimum-volume threshold but sets no number, and its bands are illustrative (`0–7 … 180+`); the plan fixes a `91+` band and no threshold. A name → SQL → test registry settles one definition before a mart exists. | open |
| 4 | F-4 | Single-copy routing across store boundaries | Phase 2, with P2-2 | A corrected `created_date` across `detail_start` (or into another month) writes the new copy but leaves the old one, and a quarantined row that later gains a date stays in quarantine; only close-in-snapshot removal is tested today. The stale copy is visible to any per-store count. Exit: zero keys in two locations after a synthetic re-route. | open |
| 5 | F-5 | One window predicate and row bounds | Phase 2, with P2-2 | Reconciliation is exact, so a truncated count fails. It cannot see a boundary or timezone error carried by both queries: the `:updated_at` condition is built twice in `nyc311/socrata.py`, so one shared mistake makes count and pages agree on the wrong set. Exit: one predicate builder, and each returned row checked against `(start, end]`. | open |
| 6 | F-6 | Run-over-run count and watermark diff | Phase 2, with P2-2; surfaced by P2-3's `status` | Totals hide an update that moved the wrong number of rows; a diff of partition, snapshot, and quarantine counts plus the watermark against the previous successful run surfaces it in one line. | open |
| 7 | F-7 | Geographic mart and contract fields | Phase 3, Checkpoints 2 and 4 | The product promises borough comparisons and hotspots, and the manifest carries ZIP, community board, and coordinates, but the mart pack stops at borough. A ZIP/board rollup that keeps "Unspecified" explicit closes that gap. | open |
| 8 | F-8 | Small-denominator suppression and uncertainty labels | Phase 3, Checkpoints 4–5 | A percentile over five rows renders as confidently as one over fifty thousand. Reuse the registry's minimum-volume rule as a minimum-n, with an explicit insufficient-data state in the JSON. | open |

## Runner-ups (unranked)

| ID | Item | Why it might matter | Status |
|---|---|---|---|
| R-1 | Replay corpus for normalization and routing | Accepted Parquet is already clean; raw pages replayed through `clean_page` with its `ValidationResult` inspected, then `apply_changes`, would catch a normalization or routing regression. | open |
| R-2 | Report-only field invariants | Allowed borough and status sets, coordinate ranges, and negative-duration rates catch drift inside an unchanged schema. Report them only; policy retains and flags negative durations. | open |
| R-3 | Timed scale rehearsal and telemetry | Replaces the 2–4 hour estimate with measured time, memory, and disk on your hardware, which any scheduling decision needs. | open |
| R-4 | Machine-readable acceptance manifest | Records commit, dataset id, schema hash, as-of date, counts, and verify output so "accepted" is re-checkable months later. | open |

## Suggested order

P2-1, because everything else is measured against the accepted store; then P2-2 with F-4, F-5, F-6; then P2-3. Phase 3 Checkpoint 1 starts with F-3, which decides F-1 and F-2; F-7 and F-8 land with the marts and JSON.

## Explicitly not in this tracker

Scheduling, GitHub Actions, Pages or any deployment, the dashboard front end, forecasting, recommendations, any hand-edit of accepted data or checkpoint state, and any live ingestion other than the acceptance runs you perform yourself.
