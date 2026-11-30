# NYC 311 Service Operations & Response-Time Analytics

A Data Analyst portfolio project built on the official NYC 311 service-request dataset. The target product is a public dashboard that shows request volume, resolution performance, borough and agency comparisons, open-request aging, geographic hotspots, trends, data-quality status, and business recommendations.

**Current phase: Phase 1 — foundation and source-contract proof, completed locally.**

> **GitHub ownership:** this work was prepared locally only. No GitHub repository was created, no commit or branch was pushed, no pull request was merged, no workflow was triggered, and nothing was deployed. All Git and publishing actions remain with you.

## Business question

Which service-request types take longest to resolve, where are operational bottlenecks, and how can NYC improve response performance without confusing workload with poor performance?

## What Phase 1 proves

Phase 1 de-risks the hardest external dependency before building the warehouse or dashboard:

- The live dataset is **`erm2-nwe9` — “311 Service Requests from 2020 to Present.”**
- The hidden Socrata system fields **`:id`** and **`:updated_at`** are readable, so incremental ingestion can use a real modification watermark.
- The pinned schema contract matches the live metadata: selected fields and API types pass validation.
- A bounded `:updated_at` window can be fetched with retry logic and keyset pagination. A live 3,829-row window was fetched in 8 pages with 3,829 unique IDs and an exact source-count match.
- Rows are normalized, deduplicated on `unique_key`, validated, and written to local Parquet.
- For a window below the sample cap, the writer rejects a missing source count, a count mismatch, or duplicate `:id` values before writing; the verifier and producer share one reconciliation helper.
- The local test suite covers schema changes, duplicate handling, negative durations, missing source timestamps, retry behavior, count reconciliation, verifier limits, CLI exit codes, and empty-window failures.

### Live verification snapshot (2026-11-30)

| Check | Observed |
|---|---|
| Dataset metadata | `erm2-nwe9`, 48 metadata columns |
| Source updated | `2026-11-30T02:37:55Z` |
| Schema hash | `d7f1dc200762` |
| `:id` / `:updated_at` | Available and populated |
| Sample window | 6 hours ending at the metadata-reported source update time |
| Rows reported by source in that window | 536,897 |
| Rows fetched for the local proof | 5,000 (intentional cap) |
| Pagination verification | 3,829 rows; 8 pages; 3,829 unique IDs; source count 3,829; OK |
| Rows written | 5,000 |
| Unique keys in sample | 5,000 |
| Open requests in sample | 60 |
| Local Parquet size | 321 KB |

A post-reconciliation regression sample also wrote 1,000 unique rows with `validation.ok: true`; it was marked `limited_by_sample_cap: true` because the source window contained 536,897 rows.

### Important source finding: daily deltas are bulk deltas

The source republishes many rows under a single `:updated_at` timestamp. On 2026-11-30, **536,897 rows shared `2026-11-30T02:33:09.053Z`**, and 464,291 of those were HPD records. The previous day had another bulk timestamp with 114,203 rows.

This means:

- `:updated_at` is still the correct watermark, but a daily window can contain **hundreds of thousands of rows**, not a small new-request delta.
- The pipeline must plan for roughly 10–12 API pages per daily run in a large window, with backoff and an optional Socrata app token.
- Phase 2 must **compact** daily updates into deduplicated monthly Parquet partitions. Retaining and replaying every daily bulk batch forever would waste storage and time.
- The 5,000-row local sample is a contract sample ordered by `:id`; it is not a representative analytical sample. The CLI reports `limited_by_sample_cap: true` and adds a warning.

## Quick start

Phase 1 is intentionally run from the repository root; packaging and installation are deferred. It was tested with **Python 3.12.3** and requires Python 3.10+. Runtime and development dependencies are pinned to the tested versions.

### 1. Create a virtual environment

macOS/Linux:

```bash
python3 -m venv .venv
source .venv/bin/activate
```

Windows PowerShell:

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
```

### 2. Install dependencies

```bash
python -m pip install --upgrade pip
python -m pip install -r requirements-dev.txt
```

### 3. Run the tests

```bash
python -m pytest
```

Expected: **39 passed**.

### 4. Probe the live source contract (read-only)

```bash
python -m nyc311.cli probe
```

Expected JSON includes `"schema_ok": true`, `"system_fields_ok": true`, and a recent `source_updated_at_utc`.

### 5. Fetch a bounded local sample

```bash
python -m nyc311.cli fetch-sample --hours 6 --limit 5000
```

This writes two files under `data/raw/`:

- `socrata_window_<start>_<end>.parquet` — normalized, deduplicated sample
- `socrata_window_<start>_<end>.json` — query window, counts, validation results

Raw files are ignored by Git. The command exits non-zero if the schema changes, the system fields disappear, the window is empty, a window below the sample cap cannot be count-verified, pagination returns duplicate `:id` values, or critical validation fails. A window at or above the sample cap is treated as a partial sample and marked `limited_by_sample_cap: true`; it still rejects duplicate IDs but does not require a source-count match.

### 6. Verify pagination against a bounded live window (read-only)

```bash
python -m nyc311.cli verify-window \
  --start 2026-11-30T02:38:26.850+00:00 \
  --end 2026-11-30T02:38:26.851+00:00 \
  --page-size 500
```

Observed result: 8 pages, source count 3,829, fetched 3,829, unique IDs 3,829, duplicate rows 0, `ok: true`. Socrata’s visible `:id` strings are not lexicographically monotonic across pages, so completeness is checked against the source count rather than by sorting IDs. The verifier caps a window at 1,000,000 rows; use a narrower window for larger diagnostics.

### Optional configuration

Copy `.env.example` to `.env` for documentation, but the code reads environment variables directly; it does not auto-load `.env`. Export values in your shell if needed. `SOCRATA_APP_TOKEN` is optional and should never be committed.

```bash
export SOCRATA_APP_TOKEN="..."
```

## Project layout

```text
.
├── config/
│   └── schema_manifest.json   # pinned dataset id, required fields/types, selected fields
├── nyc311/
│   ├── cli.py                 # probe, fetch-sample, verify-window, show-config
│   ├── config.py              # environment-driven settings
│   ├── errors.py              # expected pipeline exceptions
│   ├── ingest.py              # probe, shared reconciliation, bounded sample write
│   ├── schema.py              # metadata/system-field contract checks
│   ├── socrata.py             # retrying API client and keyset pagination
│   └── validate.py            # typing, dedupe, derived fields, validation
├── tests/
│   ├── conftest.py
│   ├── fixtures/sample_page.json
│   ├── test_cli.py
│   ├── test_ingest.py
│   ├── test_schema.py
│   ├── test_socrata.py
│   └── test_validate.py
├── data/raw/                  # local only; ignored by Git
│   └── .gitkeep
├── docs/
│   ├── architecture.md
│   ├── data_dictionary.md
│   └── phase-01.md
├── .env.example
├── .gitignore
├── .python-version
├── pytest.ini
├── requirements.txt
└── requirements-dev.txt
```

## Target architecture

```text
NYC Open Data (Socrata, erm2-nwe9)
        │  incremental :updated_at windows
        ▼
GitHub Actions — daily schedule + manual dispatch (later phase)
  Python: fetch → validate → compact into monthly Parquet
  DuckDB: deduplicate → UPSERT current requests → analytical marts
        │
        ├── deduplicated monthly Parquet and bounded raw audit files
        ├── dashboard.json + status.json committed to the repo
        └── data-quality/run history
        ▼
Static dashboard (GitHub Pages or Freebuff Sites, later phase)
  source update time, last successful run, failures, business insights
```

Key decisions:

- **GitHub Actions** is the $0 scheduler and runner.
- **DuckDB + Parquet** provides analytical SQL and UPSERT without a paid database.
- **Monthly compaction** is required because the source bulk-republishes hundreds of thousands of rows in a daily window.
- The dashboard is **static** and reads committed JSON. No Worker, PAT, D1, or mutable 1 GB database asset is required.
- Manual refresh remains a deliberate GitHub Actions workflow-dispatch step, or a small optional Worker later if one-click refresh is truly required.

## Data definitions used now

- `created_date`, `closed_date`, `resolution_action_updated_date` are NYC wall-clock timestamps (no timezone in the source).
- `:updated_at` is the source’s UTC modification timestamp and is used for ingestion, not analysis.
- `is_open` means `closed_date` is null. Status alone is not enough.
- `resolution_hours` is `(closed_date - created_date)` in hours.
- Negative durations are retained but flagged; they must be excluded from duration metrics.
- `unique_key` is the request identifier; the newest `:updated_at` wins when duplicates appear.

See [docs/data_dictionary.md](docs/data_dictionary.md) for the field-level reference.

## Roadmap

| Phase | Deliverable | Status |
|---|---|---|
| 1 | Foundation, live schema/system-field proof, bounded Parquet sample, tests | Complete locally |
| 2 | Initial backfill, monthly deduplicated Parquet partitions, DuckDB UPSERT/marts, checkpoint/run history | Not started |
| 3 | Data-quality monitoring, EDA, business insights, SQL analysis pack | Not started |
| 4 | Static interactive dashboard with source/last-run/failure status | Not started |
| 5 | GitHub Actions workflow, Pages/Sites configuration, runbook, secrets guidance | Not started; you execute Git and Actions |
| 6 | Forecasting, recommendations, portfolio documentation and resume bullets | Not started |

## Limitations and non-goals for Phase 1

- No warehouse, dashboard, forecasting, or GitHub automation yet; those are later phases.
- The local sample is capped and not representative of the full daily volume.
- The dataset’s bulk-republish behavior means Phase 2 needs monthly compaction and a bounded raw retention policy.
- Dataset metadata `rowsUpdatedAt` is second-precision and can lag the newest row-level `:updated_at` by tens of seconds. A window ending exactly at `rowsUpdatedAt` can omit sub-second rows from that final second and rows updated after the metadata snapshot; Phase 1’s sample is a contract sample, and Phase 2 will use its fixed upper bound plus overlap.
- The live `verify-window` diagnostic refuses windows above 1,000,000 rows; production completeness checks use the cheaper source count.
- The HTTP client retries per request, but Phase 1 has no total wall-clock retry budget. Five attempts at a 60-second timeout can occupy several minutes per request; the scheduled Phase 5 job will add a bounded overall budget.
- `closed_date` is administrative and does not always mean the underlying problem was fixed.
- `agency_name` is not used because NYC has flagged it as unreliable at times; `agency` is used instead.
- The source is updated daily but not at a guaranteed time; the pipeline will display source time and tolerate cron delay.
- No paid services are used. GitHub Actions, Releases, and Pages are free for public repositories; the user controls when to publish.

## Data source and attribution

NYC Open Data, “311 Service Requests from 2020 to Present,” dataset `erm2-nwe9`:
<https://data.cityofnewyork.us/Social-Services/311-Service-Requests-from-2020-to-Present/erm2-nwe9>

The dataset is public and contains no customer-identifying information. Historical 2010–2019 data lives separately in `76ig-c548` and is out of scope for the current 24-month analysis.

## Documentation

- [Architecture and design decisions](docs/architecture.md)
- [Data dictionary](docs/data_dictionary.md)
- [Phase 1 implementation and test log](docs/phase-01.md)
