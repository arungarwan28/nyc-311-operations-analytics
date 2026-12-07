-- Open-request aging distribution. The 91+ band is the long-running backlog.
-- The population is detail open rows plus the pre-window snapshot.

SELECT
    as_of,
    age_band,
    band_order,
    sum(open_requests) AS open_requests,
    round(
        sum(open_requests) * 100.0
        / nullif(sum(sum(open_requests)) OVER (), 0),
        2
    ) AS share_of_open_pct
FROM read_parquet('data/mart/open_aging.parquet')
GROUP BY as_of, age_band, band_order
ORDER BY band_order;

SELECT
    borough,
    age_band,
    band_order,
    open_requests,
    round(share_of_open * 100, 2) AS share_of_open_pct
FROM read_parquet('data/mart/open_aging.parquet')
ORDER BY band_order, borough;
