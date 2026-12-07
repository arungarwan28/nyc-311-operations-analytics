# Phase 4 implementation report — static dashboard

**Date:** 2026-12-06

**Base:** Phase 3 tree on `phase3-6-live` (merged as `936bee5`)

**Status:** code-complete; rendered against synthetic demo data, not a live store

## What changed

A dependency-free static site in `site/` reads the JSON published by
`python -m nyc311.cli analyze`:

| File | Responsibility |
|---|---|
| `site/index.html` | Semantic page shell, section headings, accessible table headers |
| `site/styles.css` | Responsive light theme, print styles, state banners |
| `site/app.js` | Fetch, validate, and render the published payloads; no build step |

Data is read from three relative paths:

- `data/dashboard.json`
- `data/status.json`
- `data/insights.json`

`dashboard.json` remains the single source for headline metrics, monthly
trend, agency and borough tables, complaint mix, geography, open aging,
quality, insights, recommendations, forecast, metric definitions, and the
suppression policy. The export carries both the raw top complaint-mix rows and
a full by-type aggregate (`complaint_types`), so the mix panel can show true
shares rather than only the first page of type/borough rows. `status.json` drives the operational banner. The
standalone `insights.json` is used only when the dashboard payload does not
carry findings.

## What the page shows

1. Source update time, generation time, as-of date, detail window, row counts,
   dataset id, and the last successful run id.
2. An operational banner for `ok`, `warn`, `failed`, `incomplete`, `running`,
   and `missing`. The banner text uses `status.error` when a publication
   failed.
3. A stale check: when `dashboard.json`'s `meta.run_id` and
   `status.json`'s `dashboard_run_id` disagree, the page says the files are from
   different publications instead of presenting the numbers as current.
4. Headline metrics: detail requests, open rate, median and P90 resolution,
   open backlog, and the 91+ day share.
5. A three-month volume projection with its method, fitted window, slope, and
   R², labeled as a direction rather than a target.
6. A monthly chart: request bars with the mature-cohort 30-day closure rate on
   a secondary axis. Immature months break the line rather than plotting a
   fake zero.
7. Ranked recommendations, each with the evidence and caveat that triggered it.
8. Agency and borough tables with observed open rate, mix-adjusted expected
   open rate, the gap in percentage points, and suppressed percentiles shown
   as `—` with an explanatory title.
9. Complaint mix and open-aging bars, a geography table, and the full quality
   check list (failures and warnings first, passing checks behind a details
   toggle).
10. The deterministic findings, the metric definitions, and the active
    minimum-sample policy.

A `meta.demo` flag raises a page-wide "Synthetic demo data" banner, so the
sample build can never be mistaken for live NYC findings.

## Running it locally

```bash
# Publish synthetic data and the dashboard JSON (no network, ignored by Git).
python scripts/build_demo_data.py

# Serve the static site.
python -m http.server 3000 --directory site --bind 0.0.0.0
```

Then open `http://localhost:3000`. With a live store, run `analyze` and copy
the three JSON files into `site/data/` (the refresh workflow does this copy
automatically).

## Deployment shape

`site/` holds only source assets. The `refresh-and-publish` workflow assembles
`_site/` from `site/` plus `site-data/*.json` copied to `_site/data/`, then
deploys that directory to GitHub Pages. Nothing is generated into the tracked
tree.

## Verification performed

- `python -m pytest tests/test_site.py` — the page anchors and the JSON contract
  the page reads.
- `python -m pytest tests/test_exports.py` — the dashboard payload still
  serializes, and the new sections exist.
- `python scripts/build_demo_data.py` — built a 6,370-row synthetic store,
  published ten marts plus the three JSON files, and rendered the page from
  them.
- The page was served locally and its rendered text and charts were
  inspected.

Not verified: live data, Safari/Firefox rendering, screen-reader output,
Lighthouse scores, and Pages deployment. No deployment was run.

## Limitations

- The page is read-only and has no controls; there are no filters, sortable
  tables, or drill-downs.
- The chart is hand-built SVG. It has hover titles but no keyboard tooltips.
- Volume is not per capita, and ZIP volume reflects reporting propensity.
- Percentiles cover closed requests only; the page repeats that caveat rather
  than hiding it.
- Until the Phase 2 acceptance run exists, the only published build is the
  synthetic demo.
