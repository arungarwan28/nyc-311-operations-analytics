from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import pytest

from nyc311.backfill_run import initialize_checkpoint
from nyc311.checkpoint import Checkpoint
from nyc311.errors import IngestError, ValidationError
from nyc311.incremental import (
    CatchupRunError,
    ChangeFetchError,
    fetch_changes,
    run_catchup,
)
from nyc311.paths import DataPaths
from nyc311.store import read_partition, replace_snapshot
from nyc311.validate import clean_page, normalize_rows

NOW = datetime(2026, 11, 30, 12, tzinfo=timezone.utc)
BACKFILL_START = datetime(2026, 11, 1, 12, tzinfo=timezone.utc)
CATCHUP_END = datetime(2026, 12, 2, 12, tzinfo=timezone.utc)


def make_row(
    row_id: str,
    *,
    created: str = "2025-01-02T10:00:00",
    closed: str | None = None,
    updated: str = "2026-11-02T00:00:00.000",
) -> dict:
    return {
        ":id": row_id,
        ":updated_at": updated,
        "unique_key": row_id,
        "created_date": created,
        "closed_date": closed,
        "agency": "DSNY",
        "complaint_type": "Noise",
        "descriptor": "Loud",
        "borough": "MANHATTAN",
        "status": "Closed" if closed else "Open",
        "incident_zip": "10001",
        "community_board": "1",
        "resolution_action_updated_date": created,
        "latitude": "40.7",
        "longitude": "-74.0",
    }


class FetchClient:
    def __init__(
        self,
        *,
        counts: list[int],
        pages_by_attempt: list[list[list[dict]]],
        end: datetime = CATCHUP_END,
        latest_end: datetime | None = None,
        open_before: int = 0,
    ) -> None:
        self.counts = list(counts)
        self.pages_by_attempt = pages_by_attempt
        self.end = end
        self.latest_end = latest_end
        self.open_before = open_before
        self.count_calls: list[tuple[datetime, datetime]] = []
        self.fetch_bounds: list[tuple[datetime, datetime]] = []
        self.page_sizes: list[int] = []
        self.fetch_calls = 0
        self.open_before_calls: list[datetime] = []

    def count_updated_window(self, start: datetime, end: datetime) -> int:
        self.count_calls.append((start, end))
        return self.counts.pop(0)

    def iter_updated_window(
        self,
        start: datetime,
        end: datetime,
        select_fields,
        *,
        page_size: int = 5_000,
        max_rows: int | None = None,
    ):
        self.fetch_bounds.append((start, end))
        self.page_sizes.append(page_size)
        pages = self.pages_by_attempt[self.fetch_calls]
        self.fetch_calls += 1
        yield from pages

    def metadata(self) -> dict:
        return {"rowsUpdatedAt": int(self.end.timestamp())}

    def source_updated_at(self, metadata: dict) -> datetime:
        return self.end

    def latest_updated_at(self) -> datetime | None:
        return self.latest_end

    def count_open_before(self, cutoff: datetime) -> int:
        self.open_before_calls.append(cutoff)
        return self.open_before


def make_checkpoint(paths: DataPaths) -> Checkpoint:
    checkpoint = initialize_checkpoint(
        paths,
        dataset_id="erm2-nwe9",
        schema_hash="hash",
        detail_start=date(2024, 12, 1),
        run_started_at=BACKFILL_START,
    )
    checkpoint.mark_snapshot_complete(updated_at=NOW)
    return checkpoint


def write_snapshot(
    paths: DataPaths,
    rows: list[dict],
    *,
    fields: list[str],
    history_start: date = date(2024, 10, 1),
) -> None:
    if rows:
        frame, result = clean_page(rows, fields, ingested_at=NOW)
        assert result.ok
    else:
        frame = normalize_rows([], fields, ingested_at=NOW)
    replace_snapshot(
        paths,
        frame,
        date(2024, 12, 1),
        history_start,
    )


def test_fetch_changes_reconciles_pages_and_removes_duplicates(
    manifest: dict,
) -> None:
    client = FetchClient(
        counts=[3],
        pages_by_attempt=[
            [
                [make_row("a"), make_row("b")],
                [make_row("c")],
            ]
        ],
    )

    batch = fetch_changes(
        client,
        NOW,
        CATCHUP_END,
        select_fields=manifest["selected_fields"],
        ingested_at=NOW,
    )

    assert batch.expected_rows == 3
    assert batch.fetched_rows == 3
    assert batch.unique_ids == 3
    assert batch.duplicates_removed == 0
    assert len(batch.frame) == 3
    assert batch.attempts == 1
    assert client.count_calls == [(NOW, CATCHUP_END)]
    assert client.page_sizes == [5_000]
    assert client.fetch_calls == 1


def test_fetch_changes_retries_the_whole_window_once(
    manifest: dict,
) -> None:
    client = FetchClient(
        counts=[2, 2],
        pages_by_attempt=[
            [[make_row("a")]],
            [[make_row("a"), make_row("b")]],
        ],
    )

    batch = fetch_changes(
        client,
        NOW,
        CATCHUP_END,
        select_fields=manifest["selected_fields"],
        ingested_at=NOW,
    )

    assert batch.attempts == 2
    assert batch.expected_rows == 2
    assert batch.unique_ids == 2
    assert client.fetch_calls == 2
    assert client.count_calls == [(NOW, CATCHUP_END), (NOW, CATCHUP_END)]


def test_fetch_changes_retries_duplicate_ids_once(manifest: dict) -> None:
    client = FetchClient(
        counts=[2, 2],
        pages_by_attempt=[
            [[make_row("a"), make_row("a")]],
            [[make_row("a"), make_row("b")]],
        ],
    )

    batch = fetch_changes(
        client,
        NOW,
        CATCHUP_END,
        select_fields=manifest["selected_fields"],
        ingested_at=NOW,
    )

    assert batch.attempts == 2
    assert batch.unique_ids == 2
    assert client.fetch_calls == 2


def test_fetch_changes_does_not_retry_validation_failure(
    manifest: dict,
) -> None:
    row = make_row("bad")
    row["unique_key"] = None
    client = FetchClient(counts=[1], pages_by_attempt=[[[row]]])

    with pytest.raises(ChangeFetchError):
        fetch_changes(
            client,
            NOW,
            CATCHUP_END,
            select_fields=manifest["selected_fields"],
            ingested_at=NOW,
        )

    assert client.fetch_calls == 1
    assert client.count_calls == [(NOW, CATCHUP_END)]


def test_fetch_changes_fails_after_two_mismatches_with_last_evidence(
    manifest: dict,
) -> None:
    client = FetchClient(
        counts=[2, 2],
        pages_by_attempt=[[[make_row("a")]], [[make_row("a")]]],
    )

    with pytest.raises(ChangeFetchError) as raised:
        fetch_changes(
            client,
            NOW,
            CATCHUP_END,
            select_fields=manifest["selected_fields"],
            ingested_at=NOW,
        )

    error = raised.value
    assert error.attempts == 2
    assert error.expected_rows == 2
    assert error.fetched_rows == 1
    assert error.unique_ids == 1


def test_fetch_changes_memory_preflight_stops_before_the_rest(
    manifest: dict,
) -> None:
    client = FetchClient(
        counts=[1_000_000],
        pages_by_attempt=[[[make_row("a")]]],
    )

    with pytest.raises(ChangeFetchError, match="memory preflight"):
        fetch_changes(
            client,
            NOW,
            CATCHUP_END,
            select_fields=manifest["selected_fields"],
            memory_limit_mb=1,
            ingested_at=NOW,
        )

    assert client.fetch_calls == 1


def test_fetch_changes_empty_window(manifest: dict) -> None:
    client = FetchClient(counts=[0], pages_by_attempt=[[]])

    batch = fetch_changes(
        client,
        NOW,
        CATCHUP_END,
        select_fields=manifest["selected_fields"],
        ingested_at=NOW,
    )

    assert batch.expected_rows == 0
    assert batch.fetched_rows == 0
    assert batch.unique_ids == 0
    assert batch.frame.empty


def test_fetch_changes_retries_empty_page_when_count_is_positive(
    manifest: dict,
) -> None:
    client = FetchClient(
        counts=[1, 1],
        pages_by_attempt=[[], [[make_row("a")]]],
    )

    batch = fetch_changes(
        client,
        NOW,
        CATCHUP_END,
        select_fields=manifest["selected_fields"],
        ingested_at=NOW,
    )

    assert batch.attempts == 2
    assert batch.expected_rows == 1
    assert batch.unique_ids == 1
    assert client.fetch_calls == 2


def test_fetch_changes_rejects_positive_count_with_no_rows(
    manifest: dict,
) -> None:
    client = FetchClient(counts=[1, 1], pages_by_attempt=[[], []])

    with pytest.raises(ChangeFetchError, match="no rows") as raised:
        fetch_changes(
            client,
            NOW,
            CATCHUP_END,
            select_fields=manifest["selected_fields"],
            ingested_at=NOW,
        )

    assert raised.value.expected_rows == 1
    assert raised.value.fetched_rows == 0
    assert raised.value.attempts == 2


def test_run_catchup_routes_without_advancing_checkpoint(
    tmp_path: Path, manifest: dict
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint = make_checkpoint(paths)
    write_snapshot(
        paths,
        [make_row("snap-close", created="2024-11-01T10:00:00")],
        fields=manifest["selected_fields"],
    )
    client = FetchClient(
        counts=[4],
        pages_by_attempt=[
            [
                [
                    make_row("detail"),
                    make_row(
                        "snap-close",
                        created="2024-11-01T10:00:00",
                        closed="2024-11-05T10:00:00",
                        updated="2026-11-03T00:00:00.000",
                    ),
                    make_row("snap-new", created="2024-11-02T10:00:00"),
                    make_row("missing", created=None),
                ]
            ]
        ],
        end=CATCHUP_END,
    )

    result = run_catchup(
        client,
        checkpoint,
        paths,
        history_start=date(2024, 10, 1),
        select_fields=manifest["selected_fields"],
        overlap_minutes=15,
        now=NOW,
    )

    assert result.window_start == BACKFILL_START - timedelta(minutes=15)
    assert result.window_end == CATCHUP_END
    assert result.routing_complete
    assert len(result.partitions) == 1
    assert result.partitions[0].path == paths.request_partition(
        date(2025, 1, 1)
    )
    assert result.snapshot_before == 1
    assert result.snapshot_after == 1
    assert result.snapshot_incoming == 1
    assert result.snapshot_closed == 1
    assert result.quarantined == 1
    assert checkpoint.backfill_status != "complete"
    assert checkpoint.incremental_watermark is None
    assert read_partition(paths.request_partition(date(2025, 1, 1)), date(2025, 1, 1)) is not None


def test_run_catchup_uses_latest_row_time_after_metadata(
    tmp_path: Path, manifest: dict
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint = make_checkpoint(paths)
    write_snapshot(paths, [], fields=manifest["selected_fields"])
    latest = CATCHUP_END + timedelta(seconds=34)
    client = FetchClient(
        counts=[1],
        pages_by_attempt=[
            [
                [
                    make_row(
                        "tail",
                        created="2026-12-01T10:00:00",
                        updated=latest.isoformat(),
                    )
                ]
            ]
        ],
        end=CATCHUP_END,
        latest_end=latest,
    )

    result = run_catchup(
        client,
        checkpoint,
        paths,
        history_start=date(2024, 10, 1),
        select_fields=manifest["selected_fields"],
        now=NOW,
    )

    assert client.count_calls == [
        (BACKFILL_START - timedelta(minutes=15), latest)
    ]
    assert client.fetch_bounds == [
        (BACKFILL_START - timedelta(minutes=15), latest)
    ]
    assert result.window_end == latest
    assert result.routing_complete
    assert result.partitions[0].path == paths.request_partition(
        date(2026, 12, 1)
    )
    assert read_partition(
        paths.request_partition(date(2026, 12, 1)), date(2026, 12, 1)
    ) is not None


def test_run_catchup_rejects_pre_history_open_row_before_writing(
    tmp_path: Path, manifest: dict
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint = make_checkpoint(paths)
    write_snapshot(paths, [], fields=manifest["selected_fields"])
    client = FetchClient(
        counts=[1],
        pages_by_attempt=[
            [[make_row("old", created="2024-09-01T10:00:00")]]
        ],
    )

    with pytest.raises(CatchupRunError, match="pre-history") as raised:
        run_catchup(
            client,
            checkpoint,
            paths,
            history_start=date(2024, 10, 1),
            select_fields=manifest["selected_fields"],
            now=NOW,
        )

    assert raised.value.result.expected_rows == 1
    assert not paths.request_partition(date(2024, 9, 1)).exists()
    assert checkpoint.backfill_status != "complete"


def test_run_catchup_rejects_corrupt_snapshot_before_detail_writes(
    tmp_path: Path, manifest: dict
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint = make_checkpoint(paths)
    write_snapshot(
        paths,
        [make_row("old-open", created="2024-09-01T10:00:00")],
        fields=manifest["selected_fields"],
        history_start=date(2024, 1, 1),
    )
    client = FetchClient(
        counts=[1],
        pages_by_attempt=[[[make_row("detail")]]],
    )

    with pytest.raises(CatchupRunError) as raised:
        run_catchup(
            client,
            checkpoint,
            paths,
            history_start=date(2024, 10, 1),
            select_fields=manifest["selected_fields"],
            now=NOW,
        )

    assert isinstance(raised.value.cause, ValidationError)
    assert not raised.value.result.routing_complete
    assert paths.request_partition(date(2025, 1, 1)) in (
        raised.value.result.candidate_paths
    )
    assert not paths.request_partition(date(2025, 1, 1)).exists()


def test_run_catchup_requires_the_snapshot_file(
    tmp_path: Path, manifest: dict
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint = make_checkpoint(paths)
    client = FetchClient(counts=[], pages_by_attempt=[])

    with pytest.raises(CatchupRunError, match="snapshot file") as raised:
        run_catchup(
            client,
            checkpoint,
            paths,
            history_start=date(2024, 10, 1),
            select_fields=manifest["selected_fields"],
            now=NOW,
        )

    assert raised.value.result.window_start == BACKFILL_START - timedelta(
        minutes=15
    )
    assert client.count_calls == []
    assert not paths.open_snapshot.exists()


def test_run_catchup_rejects_non_advancing_source_time(
    tmp_path: Path, manifest: dict
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint = make_checkpoint(paths)
    write_snapshot(paths, [], fields=manifest["selected_fields"])
    client = FetchClient(
        counts=[],
        pages_by_attempt=[],
        end=BACKFILL_START - timedelta(minutes=15),
    )

    with pytest.raises(CatchupRunError, match="not after") as raised:
        run_catchup(
            client,
            checkpoint,
            paths,
            history_start=date(2024, 10, 1),
            select_fields=manifest["selected_fields"],
            now=NOW,
        )

    assert raised.value.result.expected_rows == 0
