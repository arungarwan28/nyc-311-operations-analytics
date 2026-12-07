-- Agency workload and resolution, ranked by request volume.
-- Percentiles are null when the agency has fewer than the registry minimum
-- timed closures; counts remain visible.

SELECT
    agency,
    requests,
    open_requests,
    round(open_rate * 100, 2) AS open_rate_pct,
    round(expected_open_rate * 100, 2) AS expected_open_rate_pct,
    round(open_rate_gap_vs_mix * 100, 2) AS open_rate_gap_pct,
    timed_closed,
    round(p50, 1) AS median_resolution_hours,
    round(p90, 1) AS p90_resolution_hours,
    negative_durations,
    CASE
        WHEN insufficient_data THEN 'suppressed'
        ELSE 'published'
    END AS percentile_status
FROM read_parquet('data/mart/agency_summary.parquet')
WHERE agency <> 'Unspecified'
ORDER BY requests DESC, agency;
