# Phase 2 — closeout runbook

**Status: not run.** This is the acceptance procedure for the Phase 2 code in this tree. It records the evidence needed before Phase 2 is called complete. It runs locally only: no GitHub Actions, Pages, deploy, or publish.

## Preconditions

- Run from the repository root on the Mac that will hold the accepted data.
- A virtual environment exists with `requirements-dev.txt` installed. The README quick start creates `.venv`; use `.venv312` if that is your environment, and set `PY` to match.
- `pytest` passes: **356 passed**.
- Record the commit SHA before starting (`git rev-parse HEAD`). The runbook and the code must be the same commit.
- `verify_phase2.py` sits at the repository root and is run as shown in step 3.
- Use a **fresh** data directory for the full run. The checkpoint stores the detail-start anchor, so a reduced smoke run must not use the eventual 24-month directory.
- Run the full backfill in a persistent terminal. The measured October month suggests roughly 2–4 hours for 24 months, before API variance.

```bash
set -euo pipefail
cd /Users/arungarwan/Downloads/nyc311-phase1   # adjust to your clone
export PY=.venv/bin/python   # or .venv312/bin/python
export DATA=data-fresh
export AS_OF=2026-11-30   # record this; do not change it mid-run
```

`SOCRATA_APP_TOKEN` is optional. If you use one, export it in the shell; never commit it.

```bash
# optional
export SOCRATA_APP_TOKEN="..."
```

Record the commit SHA before starting:

```bash
git rev-parse HEAD
```

## Command sequence

Run these in order and stop at the first failure. Each step's section below gives the exact command, the expected output, and the evidence to keep.

| # | Step | Gate it produces |
|---|---|---|
| 1 | `backfill --dry-run --months 24` | 24 detail windows and 59 snapshot months planned, nothing written |
| 2 | `backfill --months 1 --skip-open-snapshot` into a throwaway directory | one partition; snapshot and catch-up correctly skipped |
| 3 | `backfill --as-of "$AS_OF" --months 24` | 24 partitions, open snapshot, catch-up bounds, watermark |
| 3b | `verify_phase2.py "$DATA"` | `OK:` line; **hard gate before any update** |
| 4 | partition inspection | 19 columns; rows equal unique keys |
| 5 | `update --dry-run`, then `update` | resolved window, expected/fetched/unique, mart totals |
| 6 | second `update` | same mart totals, watermark still monotonic |
| 7 | mart vs curated reconciliation | `curated_keys == mart_requests` |
| 8 | `analyze`, live dashboard, forecast validation, SQL pack | live JSON, rendered dashboard, forecast keep/demote/remove decision |

## Evidence to capture

For every live command, record:

- exact command and working directory;
- start and end time (UTC);
- exit code and log path;
- checkpoint status and watermark;
- checkpoint and store counts, including partition/snapshot counts;
- runtime and `du -sh "$DATA"`;
- `verify_phase2.py` and `status` output.

Do not fill the closeout record from the one-month smoke run.

## 1. Dry run — no writes

```bash
test ! -e "$DATA"   # use a new directory; this must fail if data-fresh already exists
"$PY" -m nyc311.cli backfill --dry-run --as-of "$AS_OF" --months 24 --data-dir "$DATA"
test ! -e "$DATA"
```

Expected: 24 detail months, the 59 pre-window snapshot months and paths, and the executable dry-run command. Neither command creates `$DATA`.

Save the output as `phase2-01-dry-run.log`.

## 2. One-month smoke backfill — throwaway directory

This is a live check of the detail path only. It must not use `$DATA`.

```bash
export SMOKE="/tmp/nyc311-smoke-$(date +%Y%m%dT%H%M%S)"
"$PY" -m nyc311.cli backfill \
  --as-of 2026-10-31 \
  --months 1 \
  --skip-open-snapshot \
  --data-dir "$SMOKE"
```

Expected: one detail partition; snapshot and catch-up skipped; the backfill remains in progress. Inspect the checkpoint:

```bash
"$PY" - <<'PY'
import json, os, pathlib
root = pathlib.Path(os.environ["SMOKE"])
checkpoint = json.loads((root / "state" / "checkpoint.json").read_text())
print("backfill_status:", checkpoint.get("backfill_status"))
print("snapshot_status:", checkpoint.get("snapshot_status"))
print("completed_months:", checkpoint.get("completed_months"))
print("partitions:", sorted(p.name for p in (root / "curated" / "requests").glob("*.parquet")))
PY
```

Do **not** run `status` as an acceptance check here. An incomplete detail-only store is expected to exit 1 because the snapshot and mart are absent.

## 3. Full 24-month backfill — detail, snapshot, catch-up

```bash
set -o pipefail
/usr/bin/time -p "$PY" -m nyc311.cli backfill \
  --as-of "$AS_OF" \
  --months 24 \
  --data-dir "$DATA" \
  2>&1 | tee "phase2-03-backfill-$(date +%Y%m%dT%H%M%S).log"
```

Expected:

- 24 planned detail months complete;
- per-month detail counts recorded from the run output/log (the README row can point to the log instead of repeating 24 lines);
- the pre-window open snapshot complete;
- catch-up complete;
- `backfill_status: complete`;
- `snapshot_status: complete`;
- `incremental_watermark == catchup_end` at this point. Read both from `state/checkpoint.json` or from the verifier's `catchup: <start> -> <end>` and `watermark:` lines; `status` does not print the catch-up bounds.

Run the read-only verifier **before any update**:

```bash
"$PY" verify_phase2.py "$DATA"
```

Expected: exit 0 and the final `OK:` line. If it fails, stop; do not proceed to `update`.

The verifier prints the fields you copy into the README: `backfill_status`, `snapshot_status`, `detail_start`, `completed_months`, `catchup: <start> -> <end>`, `watermark:`, `snapshot rows:`, `detail rows:` / `distinct keys:`, and the last run id and status. It exits non-zero when the backfill or snapshot is incomplete, the completed month count is not 24, the watermark differs from `catchup_end`, a `unique_key` appears in two partitions, the last run is not `succeeded`, any run record is stuck in `running`, or the most recent catch-up record's `catchup_expected_rows`, `catchup_fetched_rows`, and `catchup_unique_ids` disagree, or no run record carries catch-up counts at all.

`status` is not the post-backfill gate: the smoke mart is built by `update`, so `status` may report a missing mart until the first update. Use `verify_phase2.py` here.

Save the last run record as the rerun evidence:

```bash
"$PY" - <<'PY'
import json, os, pathlib
records = json.loads((pathlib.Path(os.environ["DATA"]) / "state" / "runs.json").read_text())
print(json.dumps(records[-1], indent=2))
PY
```

Record:

```bash
du -sh "$DATA"
```

## 4. Inspect one partition

```bash
"$PY" - <<'PY'
import duckdb, glob, os
paths = sorted(glob.glob(os.path.join(os.environ["DATA"], "curated", "requests", "*.parquet")))
if not paths:
    raise SystemExit("no detail partitions found")
print("partitions:", len(paths))
con = duckdb.connect()
for path in (paths[0], paths[-1]):
    columns = con.execute("DESCRIBE SELECT * FROM read_parquet(?)", [path]).fetchall()
    rows, keys = con.execute(
        "SELECT count(*), count(DISTINCT unique_key) FROM read_parquet(?)", [path]
    ).fetchone()
    print(path, "columns:", len(columns), "rows:", rows, "unique_keys:", keys)
PY
```

Expected: 24 planned partitions (catch-up may add a later current-month partition); 19 columns; rows equal unique keys inside each checked partition. `verify_phase2.py` already checked cross-partition uniqueness and the full partition set.

## 5. First live update

Confirm the resolved window without writing:

```bash
"$PY" -m nyc311.cli update --dry-run --data-dir "$DATA"
```

Then run one update:

```bash
set -o pipefail
"$PY" -m nyc311.cli update \
  --data-dir "$DATA" \
  2>&1 | tee "phase2-05-update-1-$(date +%Y%m%dT%H%M%S).log"
```

Expected: the fixed window is applied, `mart/monthly_volume.parquet` is built, the checkpoint watermark advances monotonically, and the store validation passes.

```bash
"$PY" -m nyc311.cli status --data-dir "$DATA"
```

Expected: exit 0. If it exits 1, stop and inspect the reported problem; do not edit the checkpoint.

Capture the mart totals:

```bash
"$PY" - <<'PY'
import duckdb, os
path = os.path.join(os.environ["DATA"], "mart", "monthly_volume.parquet")
print(duckdb.sql(
    "SELECT count(*) AS groups, sum(requests) AS requests, "
    "sum(open_requests) AS open_requests, sum(closed_requests) AS closed_requests "
    f"FROM read_parquet('{path}')"
).fetchall())
PY
```

Save as `phase2-05-mart.txt`.

Record the first update's raw path from the update output, then size that batch and project 60 days at the same rate:

```bash
RAW_BATCH="$(ls -td "$DATA"/raw/increments/*/ 2>/dev/null | head -1 || true)"
if [[ -n "$RAW_BATCH" ]]; then
  du -sh "$RAW_BATCH"
  echo "projected 60-day bytes if every day is this size: $(( $(du -sk "$RAW_BATCH" | awk '{print $1}') * 60 )) KiB"
else
  echo "no raw batch (empty window)"
fi
```

## 6. Second live update — no analytical change

```bash
set -o pipefail
"$PY" -m nyc311.cli update \
  --data-dir "$DATA" \
  2>&1 | tee "phase2-06-update-2-$(date +%Y%m%dT%H%M%S).log"
```

Repeat the mart query from step 5 and compare the two outputs. Expected: the same group/request/open/closed totals; the watermark remains monotonic. If the live source changed between runs, record the delta and investigate before calling the second run a no-op.

```bash
"$PY" -m nyc311.cli status --data-dir "$DATA"
```

Expected: exit 0.

Do **not** rerun `verify_phase2.py` after an update. Its accepted-backfill check requires `incremental_watermark == catchup_end`; a successful update advances the watermark by design. Use `status` after updates.

## 7. Mart vs curated reconciliation

```bash
"$PY" - <<'PY'
import duckdb, os
root = os.environ["DATA"]
requests = os.path.join(root, "curated", "requests", "*.parquet")
mart = os.path.join(root, "mart", "monthly_volume.parquet")
print(duckdb.sql(
    "SELECT "
    f"(SELECT count(DISTINCT unique_key) FROM read_parquet('{requests}')) AS curated_keys, "
    f"(SELECT sum(requests) FROM read_parquet('{mart}')) AS mart_requests"
).fetchall())
PY
```

Expected: `curated_keys == mart_requests`. `status` also performs this reconciliation; a mismatch is a failure.

## 8. Live analysis, dashboard, and forecast validation

Run this only after steps 1–7 pass: a complete checkpoint, a complete snapshot, two successful updates, and `status` exiting 0.

### 8.1 Build the exports

Do **not** pass `--as-of` here. `analyze` defaults to the NYC date of the run, which is what the open-aging bands and the forecast's "complete month" cut need. Passing the backfill anchor would age live open requests against a past date.

```bash
mkdir -p site-data
set -o pipefail
"$PY" -m nyc311.cli analyze \
  --data-dir "$DATA" \
  --out-dir site-data \
  2>&1 | tee "phase2-08-analyze-$(date +%Y%m%dT%H%M%S).log"
echo "exit: ${PIPESTATUS[0]}"
```

Expected: exit 0, ten Parquet marts under `$DATA/mart/`, and `dashboard.json`, `insights.json`, and `status.json` under `site-data/`.

Capture the evidence:

```bash
"$PY" - <<'PY'
import json, pathlib
status = json.loads(pathlib.Path("site-data/status.json").read_text())
dash = json.loads(pathlib.Path("site-data/dashboard.json").read_text())
print("status.state:", status.get("state"))
print("quality.status:", (dash["data_quality"] or {}).get("status"))
print("dashboard_run_id:", status.get("dashboard_run_id"))
print("meta.run_id:", dash["meta"]["run_id"])
print("meta.as_of:", dash["meta"]["as_of"])
print("meta.detail_rows:", dash["meta"]["detail_rows"])
print("meta.snapshot_rows:", dash["meta"]["snapshot_rows"])
print("meta.open_requests:", dash["meta"]["open_requests"])
print("summary.detail_requests:", dash["summary"]["detail_requests"])
print("summary.open_backlog:", dash["summary"]["open_backlog"])
print("summary.open_over_90_share:", dash["summary"]["open_over_90_share"])
print("insights:", len(dash["insights"]))
print("recommendations:", [r["id"] for r in dash["recommendations"]])
PY
```

Save as `phase2-08-exports.txt`. These must hold:

- `status.state` is `ok` or `warn`, never `failed` or `incomplete`;
- `status.dashboard_run_id` equals `meta.run_id`;
- `meta.detail_rows` equals `summary.detail_requests` (the deduplicated detail population);
- `meta.snapshot_rows` equals the snapshot row count recorded in step 3;
- `summary.open_backlog` equals the `open_aging` total and `meta.open_requests`;
- a `warn` state is acceptable only when the warnings are expected live conditions; list them in the README row rather than dismissing them.

### 8.2 Render the live dashboard

```bash
rm -rf site/data && mkdir -p site/data
cp site-data/*.json site/data/
python -m http.server 3000 --directory site
```

Open `http://localhost:3000`. Confirm the synthetic-data banner is **absent**, the top banner reads `Published` (or `Published with warnings`), and the generated run id on the page matches `meta.run_id`. Screenshot it as `phase2-08-dashboard.png`.

### 8.3 Forecast validation

There is no accuracy test to run yet: accuracy needs a month the model has not seen. What this step produces is the fit, and a recorded decision about whether the panel earns its place.

```bash
"$PY" - <<'PY'
import json, pathlib
forecast = json.loads(pathlib.Path("site-data/dashboard.json").read_text())["forecast"]
print(json.dumps(forecast, indent=2))
PY
```

Record `available`, `complete_months_used` (12 expected after a full 24-month run), `window_start`, `window_end`, `slope_requests_per_month`, `r_squared`, and the three `next_months` values. Then apply this rule once and write the outcome into the README row:

| `r_squared` | Action |
|---|---|
| 0.50 or higher | Keep the projected months on the page as labeled. |
| 0.20 – 0.50 | Keep the section, leave the caveat as its first line, and do not quote the projection in the portfolio. |
| below 0.20 | Remove the forecast panel and the `volume_forecast` metric; record the measurement and the removal in `docs/phase-06.md`. |

Do not decide from the demo. Its synthetic volume is essentially flat, so it exercises the bottom band by construction and says nothing about the live fit. Record the live number and the rule it lands in.

### 8.4 SQL pack

The seven files read `data/mart/...` by relative path, and the acceptance store is `$DATA` (`data-fresh`). Do not link or rename anything at the repository root: `data/` may already exist from earlier steps, and repointing it would send later commands at the wrong store. Run the pack from a throwaway directory that holds a `data` link to the acceptance store:

```bash
REPO="$PWD"
PY_ABS="$(cd "$(dirname "$PY")" && pwd)/$(basename "$PY")"
SQLROOT="$(mktemp -d)"
ln -s "$(cd "$DATA" && pwd)" "$SQLROOT/data"
for f in sql/*.sql; do
  echo "== $f"
  ( cd "$SQLROOT" && "$PY_ABS" -c 'import sys, duckdb; duckdb.sql(open(sys.argv[1]).read()).show()' "$REPO/$f" )
done
rm -rf "$SQLROOT"
```

Expected: each of the seven files prints a result table and exits 0. Save the output as `phase2-08-sql.txt`.

If a step here fails, do not copy `site-data/` into `site/data/`. Fix the cause and rerun `analyze`; a failed analysis writes a `status.json` with `state: "failed"` on purpose so a stale green page cannot survive.

## Closeout record

Copy the results into the **Phase 2 acceptance** table in `README.md`, and the step-8 results into the **live analysis acceptance** table directly below it:

- as-of date;
- dry-run, smoke, and 19-column partition-check results;
- per-month detail counts, or the backfill log path that contains them;
- detail partitions, total detail rows, and total unique keys;
- open snapshot rows;
- catch-up window and expected/fetched/unique counts;
- first update expected/fetched/unique counts and raw path;
- second update expected/fetched/unique counts;
- first update raw batch size and 60-day projection;
- mart groups and request total;
- curated keys and mart requests;
- watermark after each update;
- backfill runtime and disk size;
- `verify_phase2.py` and `status` results;
- the last `runs.json` record or rerun JSON path;
- retention/pruning evidence: the 356-test result (marked/unmarked batch tests) and any manual old-batch check;
- live analysis: the `analyze` command and run date, `meta.run_id`, `status.state`, and the quality status;
- detail rows versus the deduplicated detail population, and open backlog versus the `open_aging` total;
- insights count, recommendation ids, and the forecast window, slope, R², and keep/demote/remove decision;
- the local dashboard port, banner state, and screenshot path;
- the seven SQL pack results.

Then update the roadmap and current-phase line only after every check passes.

## Failure handling

- Stop at the first failure; do not hand-edit the checkpoint or accepted data.
- A failed update leaves the watermark unchanged. Fix the cause and retry the same fixed window; merges are newest-version-wins.
- A failed backfill is resumable from completed months; rerun the same command and as-of date.
- Keep failed raw batches and logs. Do not prune unmarked batches.
- If `verify_phase2.py` fails, do not run `update`.
- Do not use `--skip-open-snapshot` for the full acceptance run.
- Do not run a reduced-month backfill into `$DATA`.

## What this run does not do

No GitHub Actions, scheduling, Pages, deployment, publishing, or commits. Section 8 is local only: analysis, dashboard rendering, forecast validation, and the SQL pack; nothing is pushed or deployed.
