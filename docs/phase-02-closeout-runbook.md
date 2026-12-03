# Phase 2 — closeout runbook

**Status: not run.** This is the acceptance procedure for the Phase 2 code on `phase2-complete`. It records the evidence needed before Phase 2 is called complete. It does not deploy, schedule, publish, or change the pipeline.

## Preconditions

- Run from the repository root on the Mac that will hold the accepted data.
- `.venv312` exists with `requirements-dev.txt` installed.
- `pytest` passes: **288 passed**.
- Checkout the commit that contains the Phase 2 code and this runbook. The code is at `8fa21bd`; the docs follow-up may be on top.
- Use a **fresh** data directory for the full run. The checkpoint stores the detail-start anchor, so a reduced smoke run must not use the eventual 24-month directory.
- Run the full backfill in a persistent terminal. The measured October month suggests roughly 2–4 hours for 24 months, before API variance.

```bash
set -euo pipefail
cd /Users/arungarwan/Downloads/nyc311-phase1
export PY=.venv312/bin/python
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
- `incremental_watermark == catchup_end` at this point.

Run the read-only verifier **before any update**:

```bash
"$PY" verify_phase2.py "$DATA"
```

Expected: exit 0 and the final `OK:` line. If it fails, stop; do not proceed to `update`.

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

## Closeout record

Copy the results into the **Phase 2 acceptance** table in `README.md`:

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
- retention/pruning evidence: the 288-test result (marked/unmarked batch tests) and any manual old-batch check.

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

No GitHub Actions, scheduling, Pages, deployment, publishing, or dashboard work. Phase 3 remains unauthorized.
