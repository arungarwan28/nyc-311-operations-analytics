# Phase 1 — Foundation and Source-Contract Proof

## Objective

Prove the external Socrata contract and build the local ingestion foundation before committing to a warehouse, dashboard, or GitHub automation. This phase was intentionally limited to:

- a clean, reproducible Python project;
- a pinned dataset/schema manifest;
- a retrying Socrata client using `:id` and `:updated_at`;
- normalization, deduplication, and validation;
- a bounded local Parquet sample;
- tests and operating documentation.

At the time of Phase 1, no GitHub repository, commit, push, pull request, workflow dispatch, deployment, or external configuration change was made.

## Files created

| File | Purpose |
|---|---|
| `.gitignore` | Keeps the virtual environment, secrets, caches, and `data/raw/` out of Git |
| `.env.example` | Documents optional non-secret configuration |
| `.python-version` | Records the verified Python version, 3.12.3 |
| `requirements.txt` | Runtime dependencies pinned to requests, pandas, pyarrow |
| `requirements-dev.txt` | Adds pytest and responses |
| `pytest.ini` | Test discovery configuration |
| `config/schema_manifest.json` | Pins `erm2-nwe9`, required fields/types, system fields, and selected fields |
| `nyc311/config.py` | Environment-driven settings with validation |
| `nyc311/errors.py` | Expected pipeline exception types |
| `nyc311/schema.py` | Metadata and hidden-system-field checks |
| `nyc311/socrata.py` | Retrying API client, metadata access, count, recent sample, keyset pagination |
| `nyc311/validate.py` | Typed normalization, derived fields, dedupe, critical/warning validation |
| `nyc311/ingest.py` | Read-only probe, pagination verifier, and bounded sample writer |
| `nyc311/cli.py` | `probe`, `fetch-sample`, `verify-window`, and `show-config` commands |
| `tests/conftest.py` | Shared manifest, metadata, and fixture setup |
| `tests/fixtures/sample_page.json` | Realistic page with duplicates, an open request, a negative duration, and missing optional values |
| `tests/test_schema.py` | Schema identity, missing field, type change, and system-field tests |
| `tests/test_validate.py` | Typing, derived fields, dedupe, and validation tests |
| `tests/test_socrata.py` | Metadata, keyset pagination, count parsing, row caps, 429/connection retry, and client-error tests |
| `tests/test_ingest.py` | Probe, Parquet write, completeness gate, verifier, count-unavailable failure, duplicate-ID failure, schema failure, empty window, and argument tests |
| `tests/test_cli.py` | Verifier timestamp parsing and success/failure exit codes |
| `data/raw/.gitkeep` | Keeps the local raw directory while ignoring its contents |
| `README.md` | Project overview, live findings, setup, architecture, roadmap |
| `docs/architecture.md` | Target architecture, bulk-refresh implication, failure semantics, requirement mapping |
| `docs/data_dictionary.md` | Fields, derived metrics, timestamp semantics, caveats |
| `docs/phase-01.md` | This phase report |

## Local verification

### Test suite

```bash
python -m pytest
```

Result:

```text
39 passed
```

### Live contract probe

```bash
python -m nyc311.cli probe
```

Observed:

- `dataset_id`: `erm2-nwe9`
- `dataset_name`: `311 Service Requests from 2020 to Present`
- `source_updated_at_utc`: `2026-11-30T02:37:55+00:00`
- `schema_ok`: `true`
- `system_fields_ok`: `true`
- `schema_hash`: `d7f1dc200762`
- metadata columns: 48
- sample system fields: `:id`, `:updated_at`, `unique_key`

### Bounded sample fetch

```bash
python -m nyc311.cli fetch-sample --hours 6 --limit 5000
```

Observed:

- `rows_fetched`: 5,000
- `rows_written`: 5,000
- `source_window_rows`: 536,897
- `limited_by_sample_cap`: `true`
- `duplicates_removed`: 0
- `open_rows`: 60
- `negative_durations`: 0
- output: `data/raw/socrata_window_20261129T203755Z_20261130T023755Z.parquet` (321 KB)
- output summary: corresponding `.json` file

### Sample integrity check

```text
rows: 5,000
columns: 19
unique_keys: 5,000
duplicates: 0
source_updated_at range: 2026-11-30T02:33:09.053Z only
created_date range: 2020-04-02 to 2025-02-25
open rows: 60
negative durations: 0
```

The sample is deliberately capped and ordered by `:id`; it is a contract sample, not an analytical sample.

A post-reconciliation regression sample (1,000 rows, same bulk window) also wrote 1,000 unique rows with validation `ok` and was marked `limited_by_sample_cap: true`. The 5,000-row evidence above predates the final producer completeness gate; the 1,000-row run confirms the final code path.

### Pagination completeness verification

A 1-millisecond window at the 3,829-row bulk timestamp was fetched to exhaustion:

```bash
python -m nyc311.cli verify-window \
  --start 2026-11-30T02:38:26.850+00:00 \
  --end 2026-11-30T02:38:26.851+00:00 \
  --page-size 500
```

Observed:

- pages: 8
- source_count: 3,829
- fetched_rows: 3,829
- unique_ids: 3,829
- duplicate_rows: 0
- ok: true

Socrata returned an intermittent HTTP 503 during the verification; the client retried and the final count reconciliation passed. The visible `:id` strings are not lexicographically monotonic across pages, which is why the client does not rely on string sorting for completeness. The sample writer uses the same reconciliation helper as the verifier: for a window below the sample cap, a missing source count, a count mismatch, or duplicate `:id` values fails before any Parquet is written. A window at or above the cap is explicitly treated as a partial sample; it rejects duplicate IDs but is not expected to match the full source count. The verifier caps a diagnostic window at 1,000,000 rows.

## Important finding

The source bulk-republishes records. On 2026-11-30, **536,897 rows shared one `:updated_at` timestamp**, and 464,291 of them were HPD. A 6-hour window therefore reported 536,897 updated rows. This is still incremental compared with 23.1M total rows, but it is not a small daily delta.

Phase 2 must therefore:

- expect roughly 10–12 pages of 50,000 rows in a large daily window;
- compact validated updates into deduplicated monthly Parquet partitions;
- keep raw daily increments only for a bounded audit period;
- use `created_date` for the initial 24-month backfill plus an open-request snapshot, not `:updated_at` alone;
- support an optional Socrata app token and backoff for rate limits.

## Commands to run locally

macOS/Linux:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -r requirements-dev.txt
python -m pytest
python -m nyc311.cli probe
python -m nyc311.cli fetch-sample --hours 6 --limit 5000
python -m nyc311.cli verify-window --start 2026-11-30T02:38:26.850+00:00 --end 2026-11-30T02:38:26.851+00:00 --page-size 500
```

Windows PowerShell:

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
python -m pip install -r requirements-dev.txt
python -m pytest
python -m nyc311.cli probe
python -m nyc311.cli fetch-sample --hours 6 --limit 5000
python -m nyc311.cli verify-window --start 2026-11-30T02:38:26.850+00:00 --end 2026-11-30T02:38:26.851+00:00 --page-size 500
```

The probe and verify-window commands perform only read-only API requests. The sample command writes only to the local, Git-ignored `data/raw/` directory.

## Known limitations

- No warehouse, monthly compaction, DuckDB marts, dashboard, or forecasting yet.
- The local sample is capped at 5,000 and is not representative of the full bulk window.
- The timestamp handling uses NYC wall-clock values for source date fields; DST edge cases are documented but not specially corrected.
- Dataset metadata `rowsUpdatedAt` is second-precision and can lag the newest row-level `:updated_at` by tens of seconds. The Phase 1 sample can therefore omit rows updated in the sub-second remainder of its final second or just after the metadata snapshot; Phase 2 uses a fixed upper bound plus overlap to absorb this.
- The source’s bulk-republish behavior is understood at the daily-window level but may vary by agency and day; Phase 2 will log volume and validate before compaction.
- Pagination completeness is proven for one bounded 3,829-row window. The production pipeline must reconcile every full window against its source count; a mismatch will fail the run.
- Socrata can return intermittent 503 responses. The client retries, but the daily job should remain tolerant of transient latency and should not claim success until the count check passes.
- The HTTP retry policy has no total wall-clock budget in Phase 1; five attempts at a 60-second timeout can occupy several minutes per request. Phase 5 will add a bounded overall budget for the scheduled job.
- No live GitHub Actions run exists yet; that is Phase 5 and will be executed by you.

## Suggested Git commands for your review

Do **not** commit the virtual environment or raw data. They are ignored.

```bash
git status
git add .gitignore README.md requirements.txt requirements-dev.txt pytest.ini .env.example .python-version config nyc311 tests docs data/raw/.gitkeep
git diff --cached --stat
git diff --cached
git commit -m "Phase 1: prove NYC 311 ingestion contract and add local foundation"
```

No push command is included. Publishing is your decision.

## Next phase

Phase 2 should implement the initial 24-month backfill, monthly deduplicated Parquet partitions, DuckDB UPSERT and analytical marts, checkpoint/run history, and compaction. I will not start it until you confirm Phase 1 and the Phase 2 design.
