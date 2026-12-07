from __future__ import annotations

from nyc311.metrics import (
    AGING_BANDS,
    METRICS,
    MIN_SAMPLE,
    aging_band_order_sql,
    aging_band_sql,
    metric_catalog,
    min_sample_policy,
)


def test_min_sample_is_fixed_at_thirty() -> None:
    assert MIN_SAMPLE == 30
    assert min_sample_policy()["min_sample"] == 30


def test_aging_bands_are_fixed_and_ordered() -> None:
    assert [label for label, _lower, _upper in AGING_BANDS] == [
        "0-7",
        "8-30",
        "31-90",
        "91+",
    ]
    assert AGING_BANDS[-1][2] is None


def test_metric_catalog_is_unique_and_complete() -> None:
    catalog = metric_catalog()
    names = [item["name"] for item in catalog]

    assert len(names) == len(set(names))
    assert set(names) == {metric.name for metric in METRICS}
    assert "resolution_p50" in names
    assert "open_aging" in names
    assert all(item["definition"] and item["caveat"] for item in catalog)


def test_aging_sql_uses_the_same_bands() -> None:
    band_sql = aging_band_sql("age_days")
    order_sql = aging_band_order_sql("age_days")

    assert "WHEN age_days <= 7 THEN '0-7'" in band_sql
    assert "WHEN age_days <= 30 THEN '8-30'" in band_sql
    assert "WHEN age_days <= 90 THEN '31-90'" in band_sql
    assert "ELSE '91+'" in band_sql
    assert "ELSE 4" in order_sql
