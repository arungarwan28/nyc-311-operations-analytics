-- Geographic hotspots by ZIP and community board.
-- Volume reflects population and reporting propensity; it is not a per-capita
-- rate. "Unspecified" is retained rather than silently dropped.

SELECT
    borough,
    incident_zip,
    community_board,
    requests,
    round(open_rate * 100, 2) AS open_rate_pct,
    round(p50, 1) AS median_resolution_hours,
    CASE
        WHEN insufficient_data THEN 'suppressed'
        ELSE 'published'
    END AS percentile_status
FROM read_parquet('data/mart/geography.parquet')
ORDER BY requests DESC, borough, incident_zip, community_board
LIMIT 25;

SELECT
    incident_zip,
    sum(requests) AS requests,
    round(
        sum(open_requests) * 100.0 / nullif(sum(requests), 0),
        2
    ) AS open_rate_pct
FROM read_parquet('data/mart/geography.parquet')
WHERE incident_zip <> 'Unspecified'
GROUP BY incident_zip
ORDER BY requests DESC, incident_zip
LIMIT 25;
