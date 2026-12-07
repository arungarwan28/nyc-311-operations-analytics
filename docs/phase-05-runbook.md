# Phase 5 runbook — automation and GitHub Pages

**Status:** workflows written; no refresh workflow or Pages deployment has run. The test workflow runs on pull requests and pushes to `main`. The publication steps are replayed locally; see [Local replay of the publication path](#local-replay-of-the-publication-path).

Three workflows live in `.github/workflows/`:

| Workflow | Trigger | Purpose |
|---|---|---|
| `tests.yml` | push to `main`, pull request, manual | `pytest`, `compileall`, and `node --check site/app.js` |
| `backfill.yml` | manual | One-time (or repair) 24-month backfill; saves the store cache |
| `refresh.yml` | daily 09:20 UTC, manual | One `update`, `analyze`, honest status, Pages deploy |

## How the store survives between runs

GitHub Actions runners are ephemeral. The curated store and checkpoint are
persisted with `actions/cache/restore` and `actions/cache/save`:

- Store paths: `data/curated`, `data/state`, `data/quarantine`.
- Published JSON path: `site-data`, on its own cache key. It is restored before
  the update and saved before assembly/deploy when the status step succeeded,
  so a failed update can still deploy the previous dashboard with an honest
  failed banner.
- Accepted save key: `nyc311-store-accepted-${{ github.run_id }}` (unique per run); `refresh.yml` restores only this prefix, so it can never start from an unverified store.
- Resumable save key: `nyc311-store-resume-${{ github.run_id }}`; `backfill.yml` writes it only when `verify_phase2.py` fails, so a rerun can resume without refresh ever seeing it.
- Backfill restore keys: `nyc311-store-` (most recent accepted or resumable match).
- The raw audit increments are intentionally not cached; the 60-day retention
  policy applies only on a machine that keeps them.
- The backfill workflow saves an accepted cache only when
  `verify_phase2.py` exits 0, and a resumable cache when it does not. A
  timeout or mid-run failure therefore keeps completed months without letting
  `refresh.yml` start from an unverified store.

Limits to plan around:

- A repository has 10 GB of cache. The accepted 24-month store must stay under
  that; if it grows, prune old partitions or move the store to an external
  artifact store.
- Cache entries unused for 7 days are evicted. The daily schedule touches the
  cache every day, so a running schedule keeps it alive.
- A manual pause longer than 7 days can lose the cache. Re-run the backfill
  workflow; `upsert_partition` makes the rebuild deterministic, but it is a
  multi-hour job.
- `data/mart` is rebuilt on every analysis and is deliberately not cached.

## First-time setup

1. Make the repository public (Pages and Actions are free for public repos).
2. Settings → Pages → Build and deployment → Source: **GitHub Actions**.
3. Settings → Secrets and variables → Actions → New repository secret:
   `SOCRATA_APP_TOKEN` with a free Socrata app token. The pipeline works
   without it, but the token raises rate limits for the bulk backfill.
4. Actions → **backfill** → Run workflow:
   - `as_of`: the last complete month, for example `2026-11-30`.
   - `months`: `24`.
   - Expect several hours. The job saves the store to the cache even when the
     run fails partway, so completed months stay resumable.
5. Inspect the **Verify the accepted store** step output. It runs
   `verify_phase2.py data` and must end with `OK:` and exit 0, after printing
   `backfill_status: complete`, `snapshot_status: complete`, the catch-up
   `start -> end` window, the matching watermark, `snapshot rows`, and equal
   detail row and distinct-key counts. Do not run `status` as the gate here:
   the smoke mart is built by the first update, so `status` exits 1 until
   `refresh-and-publish` has run once.
6. Actions → **refresh-and-publish** → Run workflow. The first run applies one
   update, builds marts and JSON, and deploys Pages.
7. Open the Pages URL. Confirm:
   - the banner is `Published` (or `Published with warnings`);
   - source update time is recent;
   - `dashboard.json`'s run id matches `status.json`'s `dashboard_run_id`;
   - every detail mart total reconciles with the detail population (enforced
     during `analyze`, whose output prints `detail_rows`, `snapshot_rows`,
     `open_requests`, quality status, and mart row counts).

Record the run ids, counts, and quality status in the README Phase 2/3
acceptance tables.

## Daily behavior

At 09:20 UTC `refresh.yml`:

1. restores the newest accepted store cache and the last published `site-data`;
2. runs `update` — one fixed `:updated_at` window with 15-minute overlap;
3. on success, runs `analyze` and writes `site-data/{dashboard,insights,status}.json`;
4. always runs `export-status`, setting `PUBLICATION_FAILURE` when the update
   or analysis did not succeed, so a healthy store cannot downgrade that
   failure to a green status;
5. saves the updated store when `update` succeeded, and the published JSON when
   the status step succeeded, under new cache keys;
6. when the status step succeeded, assembles `_site/` and deploys it to Pages;
7. when update, analysis, or status export did not succeed, runs a final failure step
   and fails the job, enabling the failure status to be deployed when the
   status step itself succeeded;
8. if `export-status` itself fails, writes a minimal `failed` status for
   diagnosis, but the failed status step keeps the published-site
   save/assemble/upload/deploy gate closed. The fallback is never deployed;
   no new page is published, and the previous page remains live until a later
   successful status export. The failed attempt is visible in the workflow
   run, not on the page.

If `update` fails, `analyze` is skipped: the restored `site-data` keeps the
previous dashboard in place and the status banner reports the failed attempt.
That is the intended "never render a failure as green" behavior.

The deployment gate is the **status step's** outcome, not the status state and
not the fallback step's outcome. A failed update or analysis still lets the
status step succeed by setting `PUBLICATION_FAILURE`, which enables
deploying the previous dashboard with an honest failed banner. If
`export-status` itself fails, the fallback step may write a failed status, but
the gate remains closed because the status step failed; the published-site
cache save, assemble, upload, and deploy are all skipped (the store cache may
still save when `update` succeeded).

The `if` conditions in `refresh.yml` are the source of truth for this gate;
`deployment_allowed` in `nyc311/publication.py` mirrors the status-step rule
for the replay and tests. Configure, upload, and deploy additionally require
the preceding publish step to succeed, so a failed assembly cannot upload or
deploy a partial `_site`.

## Local replay of the publication path

The workflow's status export and fallback commands, plus the gate rule that
the replay mirrors, live in `nyc311/publication.py` and are invoked through
`scripts/refresh_publication.py`. The workflow itself gates each publish step
on `steps.status.outcome == 'success'`. The same code is replayed against a
demo store without touching the source directories:

```bash
python scripts/build_demo_data.py \
  --data-dir /tmp/nyc311-replay/data \
  --out-dir /tmp/nyc311-replay/site
python scripts/refresh_publication.py replay \
  --data-dir /tmp/nyc311-replay/data \
  --out-dir /tmp/nyc311-replay/site \
  --site-dir site
```

The replay copies the store and `site-data` into a temporary work directory.
It prints three cases and exits 0 only when all expectations hold. In the open
gate cases it also assembles `_site` (static site plus JSON) to show the step
would run; in the failed export case no `_site` is created. The replay covers
status/fallback, the gate, and assembly; it does not run the Actions cache,
configure, upload, or deploy steps, whose conditions are checked behaviorally
in the tests. The store-cache condition is
`always() && steps.update.outcome == 'success'`: it saves after an analysis or
status failure but not after an update failure, matching step 5.

| Case | Expected status | Previous dashboard | Deployment gate | `_site` |
|---|---|---|---|---|
| Successful analysis; plain export | `ok` or `warn` | preserved | open (status step succeeded) | created |
| Update/analysis failure; failure-message branch | `failed` with the failure message | preserved | open (status step succeeded, honest failed page) | created |
| `export-status` failure; fallback branch | `failed` via the fallback | preserved | closed (status step failed; no published-site save/assemble/upload/deploy, though the store cache may save if `update` succeeded) | not created |
| Update succeeds; `analyze` cancelled/skipped; status export succeeds | `failed` with the analysis-failure message | preserved | open (status step succeeded, honest failed page) | created |

The first three rows are produced by the replay harness. The cancelled/skipped
row is a workflow-condition path covered by tests, not by the replay. The
stale-dashboard guard is the second layer: if `export-status` runs without a
failure message while `dashboard.json` has no usable `meta.run_id` or its run
id differs from the last succeeded run, it writes `state: failed`, preserves
the dashboard, and exits 0 so the failed banner can deploy.

The gate can also be checked directly:

```bash
python scripts/refresh_publication.py gate --status-outcome success   # true, exit 0
python scripts/refresh_publication.py gate --status-outcome failure   # false, exit 1
```

The automated form is part of the normal suite:

```bash
python -m pytest tests/test_refresh_publication.py
```

It covers the gate truth table, the success path, the failure branch with a
preserved dashboard, the fallback branch with a closed gate, the three-case
replay including the `_site` assembly result, the `PUBLICATION_FAILURE`
expression for cancelled and skipped analyses, the stale-dashboard guard, and
behavioral checks (with GitHub's implicit `success()` modeled) that each
publish step gates on status success, the later steps also gate on the previous
step's success, the store cache saves exactly when `update` succeeded, and the
fallback step never opens the gate.

Manual refresh: Actions → **refresh-and-publish** → Run workflow. A second
identical update is a successful no-op; the watermark does not move and counts
do not change.

## Failure handling

| Symptom | Action |
|---|---|
| `update` fails on the source contract | Check the dataset id/schema; do not hand-edit the checkpoint |
| `export-status` fails | The status step fails, the fallback writes and logs a failed status for diagnosis, and deployment is skipped |
| Status banner shows `Publication failed` | Read `status.error`; the previous dashboard remains visible |
| Cache restore misses | Re-run the backfill workflow; the schedule cannot create history |
| Pages deploy fails on permissions | Confirm Pages source is GitHub Actions and `pages: write` / `id-token: write` are allowed |
| A bad publication is live | Re-run the workflow; Pages keeps the previous deployment for rollback in the environment history |

Do not commit `data/`, `site-data/`, or `site/data/`. The workflows build and
deploy them.

## Verification performed

- Workflow YAML parsed successfully.
- The publication path was replayed locally with `scripts/refresh_publication.py
  replay --site-dir site`; all three cases matched the table above, including
  `_site` creation and the skipped assembly on failed status export.
- `python -m pytest tests/test_refresh_publication.py` covers the replay, the
  status-only deployment gate, the cancelled/skipped expression, the
  stale-dashboard guard, and the exact CLI wrappers used by the workflow.
  The full suite reports **357 passed**.
- `compileall` and `node --check site/app.js` pass locally.
- `tests.yml` runs `pytest`, `compileall`, and `node --check site/app.js` on
  pull requests and pushes to `main`.
- No refresh workflow or Pages deployment has executed; no Pages site exists,
  and no secret has been configured. Those steps are yours to run.
