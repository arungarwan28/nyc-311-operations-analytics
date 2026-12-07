-- Data-quality monitor. Critical failures block analysis publication; warnings
-- are retained and shown on the dashboard instead of being silently corrected.

SELECT
    "check",
    label,
    severity,
    status,
    count,
    denominator,
    round(share * 100, 3) AS share_pct,
    detail,
    as_of
FROM read_parquet('data/mart/data_quality.parquet')
ORDER BY
    CASE status
        WHEN 'fail' THEN 1
        WHEN 'warn' THEN 2
        ELSE 3
    END,
    "check";

SELECT
    status,
    count(*) AS checks
FROM read_parquet('data/mart/data_quality.parquet')
GROUP BY status
ORDER BY status;
