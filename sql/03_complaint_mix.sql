-- Complaint mix and open rate by type and borough.
-- Use within-type rows rather than comparing raw agency medians: agencies
-- receive different complaint mixes.

SELECT
    complaint_type,
    sum(requests) AS requests,
    round(
        sum(open_requests) * 100.0 / nullif(sum(requests), 0),
        2
    ) AS open_rate_pct,
    round(sum(share) * 100, 2) AS share_of_detail_pct
FROM read_parquet('data/mart/complaint_mix.parquet')
GROUP BY complaint_type
ORDER BY requests DESC, complaint_type;

SELECT
    complaint_type,
    borough,
    requests,
    round(open_rate * 100, 2) AS open_rate_pct,
    round(p50, 1) AS median_resolution_hours,
    CASE
        WHEN insufficient_data THEN 'suppressed'
        ELSE 'published'
    END AS percentile_status
FROM read_parquet('data/mart/complaint_mix.parquet')
ORDER BY requests DESC, complaint_type, borough;
