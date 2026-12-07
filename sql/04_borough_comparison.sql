-- Borough comparison with an explicit open-aging distribution.
-- "Unspecified" is retained so missing geography is never hidden.

SELECT
    borough,
    requests,
    round(open_rate * 100, 2) AS open_rate_pct,
    round(expected_open_rate * 100, 2) AS expected_open_rate_pct,
    round(open_rate_gap_vs_mix * 100, 2) AS open_rate_gap_pct,
    round(p50, 1) AS median_resolution_hours,
    round(p90, 1) AS p90_resolution_hours,
    CASE
        WHEN insufficient_data THEN 'suppressed'
        ELSE 'published'
    END AS percentile_status
FROM read_parquet('data/mart/borough_summary.parquet')
ORDER BY requests DESC, borough;

SELECT
    borough,
    sum(CASE WHEN age_band = '0-7' THEN open_requests ELSE 0 END) AS "0-7",
    sum(CASE WHEN age_band = '8-30' THEN open_requests ELSE 0 END) AS "8-30",
    sum(CASE WHEN age_band = '31-90' THEN open_requests ELSE 0 END) AS "31-90",
    sum(CASE WHEN age_band = '91+' THEN open_requests ELSE 0 END) AS "91+",
    sum(open_requests) AS total_open
FROM read_parquet('data/mart/open_aging.parquet')
GROUP BY borough
ORDER BY total_open DESC, borough;
