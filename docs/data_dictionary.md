# Data Dictionary

Source: NYC Open Data, **311 Service Requests from 2020 to Present**, dataset `erm2-nwe9`.
API: `https://data.cityofnewyork.us/resource/erm2-nwe9.json`
Metadata: `https://data.cityofnewyork.us/api/views/erm2-nwe9.json`

The source is updated daily and contains service requests that can be routed to a specific agency. It does not identify the person who made the request.

## Selected source fields

| API field | Socrata type | Meaning | Analytical use |
|---|---|---|---|
| `unique_key` | text | Unique identifier for the service request | Primary key and deduplication |
| `created_date` | calendar_date | Date/time the request was created | Volume, seasonality, resolution duration |
| `closed_date` | calendar_date | Date/time the responding agency closed the request | Resolution duration and open status |
| `agency` | text | Acronym of the responding agency | Agency comparisons and workload analysis |
| `complaint_type` | text | First-level request category (displayed as “Problem”) | Complaint mix, duration comparisons, emerging categories |
| `descriptor` | text | More specific problem detail (displayed as “Problem Detail”) | Drill-down and category context |
| `borough` | text | NYC borough supplied for the request | Borough comparisons and geography |
| `status` | text | Current request status | Operational context; not a substitute for `closed_date` |
| `incident_zip` | text | Incident ZIP code | Geographic hotspots; stored as text to preserve leading zeros |
| `community_board` | text | Community board/district code | Neighborhood-level aggregation |
| `resolution_action_updated_date` | calendar_date | Date the responding agency last updated the request | Context only; **not** the ingestion watermark |
| `latitude` | number | Incident latitude | Mapping and geographic validation |
| `longitude` | number | Incident longitude | Mapping and geographic validation |

`agency_name` is intentionally not selected. NYC has noted that the full agency-name field can contain incorrect values; `agency` is more reliable.

## Hidden Socrata system fields

| Field | Meaning | Use |
|---|---|---|
| `:id` | Socrata’s internal stable row identifier | Keyset pagination |
| `:updated_at` | UTC timestamp when Socrata last updated the row | Incremental ingestion watermark |

System fields are not returned by default; they are explicitly selected. Phase 1 verified both are available for this dataset.

## Derived fields

| Field | Definition | Notes |
|---|---|---|
| `source_updated_at` | `:updated_at` parsed as UTC | Used for watermarking and newest-version dedupe |
| `is_open` | `closed_date` is null | Open status is based on the closure date, not the text status |
| `resolution_hours` | `(closed_date − created_date)` in hours | Null for open requests; negative values are flagged |
| `negative_duration` | `resolution_hours < 0` | Data-quality flag; excluded from duration metrics |
| `socrata_id` | Renamed `:id` | Audit/pagination lineage |
| `_ingested_at` | Local ingestion timestamp in UTC | Lineage and debugging |

## Timestamp semantics

- `created_date`, `closed_date`, and `resolution_action_updated_date` are **floating timestamps**: NYC wall-clock time without a timezone. They should be compared and subtracted as local wall-clock values.
- `:updated_at` is a **fixed UTC timestamp** with millisecond precision. It is used only for ingestion, not for resolution calculations.
- Dataset metadata `rowsUpdatedAt` is second-precision and can lag the newest row-level `:updated_at` by tens of seconds. A window ending exactly at that value can omit rows updated in the sub-second remainder of that second or just after the metadata snapshot; the pipeline uses an overlap and a fixed upper bound to absorb this.
- Durations across daylight-saving transitions can differ from elapsed UTC time by up to an hour. This is documented rather than hidden; the dashboard should use the same wall-clock convention consistently.
- A closed request may have a `closed_date` earlier than `created_date`; this is a source data-quality issue and is flagged.

## Analytical definitions used in Phase 3

The executable definitions are in `nyc311/metrics.py`; the marts, dashboard,
SQL, and tests use the same values.

- **Closed request:** `closed_date` is not null.
- **Open request:** `closed_date` is null.
- **Median resolution:** 50th percentile of `resolution_hours` among closed requests with non-negative durations. A group needs at least **30 timed closures**; below that the counts remain but the percentile is null and flagged `insufficient_data`.
- **P90 resolution:** 90th percentile under the same population and minimum-sample rule.
- **Open rate:** open requests ÷ all requests in the relevant cohort. Counts and open rates are not suppressed.
- **30-day resolution rate:** among a fully mature created-month cohort (month end at least 30 days before the as-of date), the share of requests closed within 720 hours with a non-negative duration; immature cohorts publish a null rate.
- **Mix-adjusted expected open rate:** an agency's or borough's complaint-type mix weighted by each type's overall open rate. Compare the observed open rate with this expectation; it is a comparison aid, not a causal estimate.
- **Open aging:** current age in days for open requests, using the fixed Phase 3 bands **0–7, 8–30, 31–90, 91+**. The population combines detail open requests with the pre-window open snapshot.
- **Complaint mix:** share of detail requests by complaint type and borough; shares sum to 1.
- **Negative duration:** a closed request with `closed_date < created_date`; retained and flagged, excluded from resolution percentiles.
- **Workload:** request volume. High volume does not by itself mean poor performance.
- **Backlog proxy:** the open-request count, published by age band. The dataset does not contain agency capacity or queue size.
- **Median open age (not implemented):** the backlog is published as a count and age bands, not as a median age.
- **Borough rate (not implemented):** requests per 100,000 residents would need a cited population table; raw volume is shown instead, and it is not a per-capita rate.

## Dashboard and derived outputs (Phases 4–6)

- **Dashboard state:** `status.json.state` is one of `ok`, `warn`, `failed`, `incomplete`, `running`, or `missing`. The public page does not treat `failed` or a run-id mismatch as current data.
- **Projected volume (`volume_forecast`):** a least-squares line fitted on up to 12 complete created months, excluding the partial current month. Below six complete months the projection is unavailable. It is a direction, not a seasonal model or a target.
- **Recommendation:** an operational follow-up derived from published mart values (mix-adjusted agency gap, 91+ backlog share, high-open complaint type or ZIP, quality warnings). Each carries the evidence, metric, value, and caveat that produced it.
- **Mix-adjusted expected open rate:** see the metric section above; a positive gap prompts case review rather than proving poor performance.

## Known caveats

1. **Bulk republishes:** the source can assign one `:updated_at` timestamp to hundreds of thousands of rows. Daily ingestion is incremental relative to the full dataset, but not a small delta. Phase 2 must compact.
2. **Administrative closure:** `closed_date` records when the agency closed the request administratively; it does not always mean the underlying condition was fixed.
3. **Open-request censoring:** long-running open requests have no final duration. Resolution metrics must show open rate and open aging alongside medians.
4. **Status is not uniform:** agencies use different status labels and workflows. `status` is context, not a normalized lifecycle.
5. **Complaint mix:** comparing agencies or boroughs without controlling for complaint type can misattribute workload differences.
6. **Unspecified location:** borough, ZIP, community board, and coordinates can be missing or “Unspecified.” These rows remain in totals with a documented caveat.
7. **Duplicate reports:** the source has one row per request, but multiple residents can report the same underlying condition.
8. **Reporting propensity:** 311 volume reflects population, awareness, language access, and willingness to report, not only service need.
9. **Schema changes:** the dataset added columns in December 2025 and renamed display labels without renaming API fields. The pinned manifest catches required-field changes before ingestion.
10. **Source update timing:** the daily update time is not guaranteed. The pipeline records the source’s `rowsUpdatedAt` and displays it separately from the pipeline’s last successful run.

## Attribution

NYC Open Data, “311 Service Requests from 2020 to Present,” dataset `erm2-nwe9`.
See the dataset page for the current data dictionary and terms of use:
<https://data.cityofnewyork.us/Social-Services/311-Service-Requests-from-2020-to-Present/erm2-nwe9>
