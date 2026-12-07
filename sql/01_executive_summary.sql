-- Phase 3 executive summary.
-- Run from the repository root after `python -m nyc311.cli analyze`:
--   python -c 'import sys, duckdb; duckdb.sql(open(sys.argv[1]).read()).show()' sql/01_executive_summary.sql

SELECT
    requests AS detail_requests,
    open_requests AS detail_open_requests,
    closed_requests AS detail_closed_requests,
    round(open_rate * 100, 2) AS open_rate_pct,
    round(p50, 1) AS median_resolution_hours,
    round(p90, 1) AS p90_resolution_hours,
    timed_closed AS timed_closed_requests,
    negative_durations,
    CASE
        WHEN insufficient_data THEN 'suppressed'
        ELSE 'published'
    END AS percentile_status
FROM read_parquet('data/mart/resolution_summary.parquet');

SELECT
    as_of,
    sum(open_requests) AS open_backlog,
    sum(CASE WHEN age_band = '91+' THEN open_requests ELSE 0 END)
        AS open_over_90_days,
    round(
        sum(CASE WHEN age_band = '91+' THEN open_requests ELSE 0 END)
        * 100.0
        / nullif(sum(open_requests), 0),
        2
    ) AS open_over_90_pct
FROM read_parquet('data/mart/open_aging.parquet')
GROUP BY as_of;

SELECT
    created_month,
    requests,
    closed_within_30d,
    mature_30d,
    round(closed_30d_rate * 100, 2) AS closed_30d_rate_pct
FROM read_parquet('data/mart/monthly_summary.parquet')
ORDER BY created_month;
