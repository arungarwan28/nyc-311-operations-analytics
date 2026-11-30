from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pytest

from nyc311.config import Settings
from nyc311.errors import IngestError, SchemaError, SocrataError, ValidationError
from nyc311.ingest import fetch_sample, probe_dataset, verify_window


class FakeClient:
    def __init__(
        self,
        metadata: dict,
        rows: list[dict],
        count_override: int | None = None,
        count_error: Exception | None = None,
    ) -> None:
        self._metadata = metadata
        self._rows = rows
        self._count_override = count_override
        self._count_error = count_error

    def metadata(self) -> dict:
        return self._metadata

    def recent_sample(self, fields: tuple[str, ...]) -> dict:
        return {
            ":id": "row-1",
            ":updated_at": "2026-11-22T12:00:00.000",
            "unique_key": "1001",
        }

    def source_updated_at(self, metadata: dict) -> datetime:
        return datetime(2026, 11, 22, 12, tzinfo=timezone.utc)

    def iter_updated_window(
        self,
        start: datetime,
        end: datetime,
        select_fields: tuple[str, ...],
        page_size: int = 5_000,
        max_rows: int | None = None,
    ):
        yield self._rows

    def count_updated_window(self, start: datetime, end: datetime) -> int:
        if self._count_error is not None:
            raise self._count_error
        if self._count_override is not None:
            return self._count_override
        return len(self._rows)


def make_settings(tmp_path: Path) -> Settings:
    return Settings(
        dataset_id="erm2-nwe9",
        raw_dir=tmp_path,
        timeout_seconds=5,
        max_retries=2,
        page_size=10,
    )


def test_probe_reports_contract_without_writing(
    tmp_path: Path, metadata: dict
) -> None:
    settings = make_settings(tmp_path)
    result = probe_dataset(settings, client=FakeClient(metadata, []))

    assert result["schema_ok"]
    assert result["system_fields_ok"]
    assert result["source_updated_at_utc"] == "2026-11-22T12:00:00+00:00"
    assert not list(tmp_path.iterdir())


def test_fetch_sample_writes_deduped_parquet_and_summary(
    tmp_path: Path,
    metadata: dict,
    manifest: dict,
    sample_rows: list[dict],
) -> None:
    settings = make_settings(tmp_path)
    summary = fetch_sample(
        settings,
        hours=6,
        limit=10,
        client=FakeClient(metadata, sample_rows),
    )

    output = Path(summary["output_path"])
    summary_path = Path(summary["summary_path"])

    assert output.exists()
    assert summary_path.exists()
    assert summary["rows_fetched"] == 5
    assert summary["rows_written"] == 4
    assert summary["validation"]["duplicates_removed"] == 1
    assert summary["validation"]["open_rows"] == 2

    written = pd.read_parquet(output)
    assert len(written) == 4
    assert written["unique_key"].is_unique
    assert "source_updated_at" in written.columns
    stored_summary = json.loads(summary_path.read_text(encoding="utf-8"))
    assert stored_summary["schema_hash"] == summary["schema_hash"]


def test_fetch_sample_fails_on_schema_change(
    tmp_path: Path,
    metadata: dict,
    sample_rows: list[dict],
) -> None:
    metadata["columns"] = [
        column
        for column in metadata["columns"]
        if column["fieldName"] != "closed_date"
    ]
    settings = make_settings(tmp_path)

    with pytest.raises(SchemaError):
        fetch_sample(
            settings,
            hours=6,
            limit=10,
            client=FakeClient(metadata, sample_rows),
        )

    assert not list(tmp_path.iterdir())


def test_fetch_sample_fails_on_empty_window(
    tmp_path: Path,
    metadata: dict,
) -> None:
    settings = make_settings(tmp_path)

    with pytest.raises(IngestError):
        fetch_sample(
            settings,
            hours=6,
            limit=10,
            client=FakeClient(metadata, []),
        )


def test_fetch_sample_validates_arguments(tmp_path: Path, metadata: dict) -> None:
    settings = make_settings(tmp_path)
    client = FakeClient(metadata, [])

    with pytest.raises(ValueError):
        fetch_sample(settings, hours=0, client=client)
    with pytest.raises(ValueError):
        fetch_sample(settings, limit=0, client=client)


def test_fetch_sample_rejects_incomplete_pagination(
    tmp_path: Path,
    metadata: dict,
    sample_rows: list[dict],
) -> None:
    settings = make_settings(tmp_path)
    client = FakeClient(metadata, sample_rows[:2], count_override=3)

    with pytest.raises(ValidationError, match="Pagination incomplete"):
        fetch_sample(settings, hours=6, limit=10, client=client)

    assert not list(tmp_path.iterdir())


def test_verify_window_matches_source_count(
    tmp_path: Path, metadata: dict, sample_rows: list[dict]
) -> None:
    settings = make_settings(tmp_path)
    client = FakeClient(metadata, sample_rows[:2])

    result = verify_window(
        settings,
        start=datetime(2026, 11, 21, tzinfo=timezone.utc),
        end=datetime(2026, 11, 22, tzinfo=timezone.utc),
        page_size=500,
        client=client,
    )

    assert result["ok"]
    assert result["source_count"] == 2
    assert result["unique_ids"] == 2


def test_verify_window_detects_duplicate_ids(
    tmp_path: Path, metadata: dict, sample_rows: list[dict]
) -> None:
    settings = make_settings(tmp_path)
    duplicate = dict(sample_rows[1])
    duplicate[":id"] = sample_rows[0][":id"]
    client = FakeClient(metadata, [sample_rows[0], duplicate])

    result = verify_window(
        settings,
        start=datetime(2026, 11, 21, tzinfo=timezone.utc),
        end=datetime(2026, 11, 22, tzinfo=timezone.utc),
        page_size=500,
        client=client,
    )

    assert not result["ok"]
    assert result["duplicate_rows"] == 1


def test_verify_window_detects_count_mismatch(
    tmp_path: Path, metadata: dict, sample_rows: list[dict]
) -> None:
    settings = make_settings(tmp_path)
    client = FakeClient(metadata, sample_rows[:2], count_override=3)

    result = verify_window(
        settings,
        start=datetime(2026, 11, 21, tzinfo=timezone.utc),
        end=datetime(2026, 11, 22, tzinfo=timezone.utc),
        page_size=500,
        client=client,
    )

    assert not result["ok"]
    assert result["source_count"] == 3
    assert result["fetched_rows"] == 2


def test_verify_window_rejects_window_above_cap(
    tmp_path: Path, metadata: dict, sample_rows: list[dict], monkeypatch: pytest.MonkeyPatch
) -> None:
    settings = make_settings(tmp_path)
    monkeypatch.setattr("nyc311.ingest.MAX_VERIFY_ROWS", 2)
    client = FakeClient(metadata, sample_rows[:3], count_override=3)

    with pytest.raises(ValueError, match="above the verifier cap"):
        verify_window(
            settings,
            start=datetime(2026, 11, 21, tzinfo=timezone.utc),
            end=datetime(2026, 11, 22, tzinfo=timezone.utc),
            page_size=500,
            client=client,
        )


def test_fetch_sample_fails_when_full_window_count_is_unavailable(
    tmp_path: Path,
    metadata: dict,
    sample_rows: list[dict],
) -> None:
    settings = make_settings(tmp_path)
    client = FakeClient(
        metadata,
        sample_rows[:2],
        count_error=SocrataError("count unavailable"),
    )

    with pytest.raises(ValidationError, match="Could not verify completeness"):
        fetch_sample(settings, hours=6, limit=10, client=client)

    assert not list(tmp_path.iterdir())


def test_fetch_sample_rejects_duplicate_socrata_ids(
    tmp_path: Path,
    metadata: dict,
    sample_rows: list[dict],
) -> None:
    settings = make_settings(tmp_path)
    duplicate = dict(sample_rows[1])
    duplicate[":id"] = sample_rows[0][":id"]
    client = FakeClient(metadata, [sample_rows[0], duplicate])

    with pytest.raises(ValidationError, match="duplicate :id"):
        fetch_sample(settings, hours=6, limit=10, client=client)

    assert not list(tmp_path.iterdir())


def test_fetch_sample_allows_capped_sample_when_count_is_unavailable(
    tmp_path: Path,
    metadata: dict,
    sample_rows: list[dict],
) -> None:
    settings = make_settings(tmp_path)
    client = FakeClient(
        metadata,
        sample_rows[:2],
        count_error=SocrataError("count unavailable"),
    )

    summary = fetch_sample(settings, hours=6, limit=2, client=client)

    assert summary["limited_by_sample_cap"] is True
    assert summary["source_window_rows"] is None
    assert summary["pagination_check"]["duplicate_rows"] == 0
    assert any("Could not count" in warning for warning in summary["validation"]["warnings"])
