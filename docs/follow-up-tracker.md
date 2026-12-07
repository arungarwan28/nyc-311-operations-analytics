# Follow-up tracker — Phase 2 and Phase 3

**Status: tracking only.** P2-2 and P2-3 are code-complete and tested at `8fa21bd`; P2-1 (live acceptance) is not started. Phase 3 is code-complete and landed on `main` (F-1, F-2, F-3, F-7, and F-8 done; F-4 through F-6 remain Phase 2 follow-ups), but no live analysis has run. Phases 4–6 are also code-complete and landed on `main`: the static dashboard, the Actions/Pages workflows, and the forecast, recommendations, and portfolio docs. The `tests` workflow has run and passed on PR #4, PR #6, PR #7, and the corresponding `main` merge commits; the `backfill`, `refresh`, and Pages workflows have not executed, and nothing has been deployed. P2 gates are in dependency order; Phase 3 items are ranked by value. Live runs, pushes, workflows, and deployments remain yours to approve and execute.

Derived 2026-12-03 from the Phase 2 closeout review and the Phase 3 planning notes; it records ranking and exit signals, not the plans.

**Gate.** Phase 3 code and tests may land before P2-1, but live Phase 3 analysis starts only when the P2 gates are done. The Phase 3 entry gate is enforced by `analyze`: complete backfill, complete snapshot, recorded catch-up bounds, an incremental watermark, a valid store, and every planned month partitioned. Until then, Phase 3 can only be exercised against synthetic test stores.

## How to read this

- **P2-*** is required; Phase 2 is not complete until all three are done.
- **F-*** is ranked follow-up work. F-1, F-2, F-3, F-7, and F-8 are implemented; the rest can land in any order.
- **R-*** are unranked runner-ups.
- `done` means the row's change exists and its evidence (a test, run, or recorded output) is stored.

## Phase 2 — required gates

| ID | Item | Why it matters | Done when | Status |
|---|---|---|---|---|
| P2-1 | Live acceptance and closeout | The only end-to-end evidence that the 24-month pipeline works against the live source; no other run exercises detail, snapshot, and catch-up together. | Following `docs/phase-02-closeout-runbook.md`, `verify_phase2.py data-fresh` prints OK on your Mac; the rerun JSON and `backfill_status: complete` are captured; the README Phase 2 acceptance table records detail, snapshot, catch-up counts, and the watermark. | open |
| P2-2 | `update` plus 60-day raw retention | Without `update` the store decays daily; without retention a bulk-republish source (hundreds of thousands of rows per window) fills the disk. | One window applies, the watermark advances monotonically, and a second run changes no counts. Per-run batch size is recorded in the README Phase 2 acceptance table with a 60-day projection; failed and unmarked batches survive pruning. | code-complete; live acceptance pending |
| P2-3 | Smoke mart, `status`, and global validation | Phase 2's completion criteria require a live update to rebuild the smoke mart; `status` and global validation are the standing detectors for partition/snapshot divergence. | The mart reconciles to curated counts. `status` reports on empty, incomplete, and complete stores without writing. Global validation extends the duplicate-key check to overlap and partition-count agreement, with zero violations. | code-complete; live acceptance pending |

## Phase 3 — ranked follow-ups

| Rank | ID | Item | Where | Why it matters | Status |
|---|---|---|---|---|---|
| 1 | F-1 | Cohort- and censoring-aware resolution metrics | Phase 3, Checkpoints 1–2 | Closed-row percentiles make a city that closes less look faster, because open work has no duration. Cohort by created month with an explicit censoring cutoff, beside open rate and aging, avoids that. | done — monthly cohorts publish `mature_30d`, `closed_within_30d`, and `closed_30d_rate`, with immature cohorts null |
| 2 | F-2 | Complaint-mix standardization for agency and borough comparisons | Phase 3, Checkpoints 2 and 5 | Agencies and boroughs receive different complaint mixes, so raw cross-unit medians and volumes read case mix as performance (caveat 5). Standardize by type, or compare within type. | done — agency and borough marts publish mix-adjusted `expected_open_rate` and `open_rate_gap_vs_mix` |
| 3 | F-3 | One metric registry reconciled with the data dictionary | Phase 3, Checkpoint 1 | The dictionary requires a minimum-volume threshold but sets no number, and its bands are illustrative (`0–7 … 180+`); the plan fixes a `91+` band and no threshold. A name → SQL → test registry settles one definition before a mart exists. | done — `nyc311/metrics.py` fixes `MIN_SAMPLE = 30`, the `91+` band, catalog, and SQL helpers; tests cover all of it |
| 4 | F-4 | Single-copy routing across store boundaries | Phase 2, with P2-2 | A corrected `created_date` across `detail_start` (or into another month) writes the new copy but leaves the old one, and a quarantined row that later gains a date stays in quarantine; only close-in-snapshot removal is tested today. The stale copy is visible to any per-store count. Exit: zero keys in two locations after a synthetic re-route. | open |
| 5 | F-5 | One window predicate and row bounds | Phase 2, with P2-2 | Reconciliation is exact, so a truncated count fails. It cannot see a boundary or timezone error carried by both queries: the `:updated_at` condition is built twice in `nyc311/socrata.py`, so one shared mistake makes count and pages agree on the wrong set. Exit: one predicate builder, and each returned row checked against `(start, end]`. | open |
| 6 | F-6 | Run-over-run count and watermark diff | Phase 2, with P2-2; surfaced by P2-3's `status` | Totals hide an update that moved the wrong number of rows; a diff of partition, snapshot, and quarantine counts plus the watermark against the previous successful run surfaces it in one line. | open |
| 7 | F-7 | Geographic mart and contract fields | Phase 3, Checkpoints 2 and 4 | The product promises borough comparisons and hotspots, and the manifest carries ZIP, community board, and coordinates, but the mart pack stops at borough. A ZIP/board rollup that keeps "Unspecified" explicit closes that gap. | done — `geography.parquet` rolls up borough/ZIP/community board and normalizes missing values to `Unspecified` |
| 8 | F-8 | Small-denominator suppression and uncertainty labels | Phase 3, Checkpoints 4–5 | A percentile over five rows renders as confidently as one over fifty thousand. Reuse the registry's minimum-volume rule as a minimum-n, with an explicit insufficient-data state in the JSON. | done — percentiles are null below 30 timed closures, `insufficient_data` is explicit, and counts remain visible |

## Phase 4–6 — shipped

| Phase | Deliverable | Evidence | Status |
|---|---|---|---|
| 4 | Static dashboard | `site/`, `tests/test_site.py`, labeled synthetic build via `scripts/build_demo_data.py` | code-complete; not deployed |
| 5 | Automation and Pages | `.github/workflows/tests.yml`, `backfill.yml`, `refresh.yml`; `docs/phase-05-runbook.md` | code-complete; `tests` passed on PR #4, PR #6, PR #7, and the corresponding `main` merge commits; `backfill`, `refresh`, and Pages deployment not executed |
| 6 | Forecast, recommendations, portfolio | `nyc311/forecast.py`, `nyc311/recommendations.py`, `tests/test_forecast.py`, `tests/test_recommendations.py`, `docs/portfolio.md` | code-complete; live accuracy not measured |

The live gate is unchanged: the dashboard and every downstream export need the
accepted Phase 2 store before they can show real findings.

## Runner-ups (unranked)

| ID | Item | Why it might matter | Status |
|---|---|---|---|
| R-1 | Replay corpus for normalization and routing | Accepted Parquet is already clean; raw pages replayed through `clean_page` with its `ValidationResult` inspected, then `apply_changes`, would catch a normalization or routing regression. | open |
| R-2 | Report-only field invariants | Allowed borough and status sets, coordinate ranges, and negative-duration rates catch drift inside an unchanged schema. Report them only; policy retains and flags negative durations. | open |
| R-3 | Timed scale rehearsal and telemetry | Replaces the 2–4 hour estimate with measured time, memory, and disk on your hardware, which any scheduling decision needs. | open |
| R-4 | Machine-readable acceptance manifest | Records commit, dataset id, schema hash, as-of date, counts, and verify output so "accepted" is re-checkable months later. | open |

## Suggested order

P2-1, because everything else is measured against the accepted store; then P2-2 with F-4, F-5, F-6; then P2-3. Phase 3 Checkpoint 1 starts with F-3; F-1, F-2, F-7, and F-8 land with the marts and JSON.

## Explicitly not in this tracker

Live Phase 2 acceptance, live Phase 3 analysis, and any workflow run, deployment, scheduling activation, or hand-edit of accepted data or checkpoint state. The dashboard, Actions workflows, forecast, and recommendations are documented in the Phase 4–6 table above; this tracker does not authorize running or deploying them.
