from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest

from nyc311.backfill_run import initialize_checkpoint
from nyc311.checkpoint import (
    Checkpoint,
    CheckpointError,
    RunHistory,
    RunRecord,
    write_pending_run,
)
from nyc311.errors import IngestError, ValidationError
from nyc311.incremental import (
    CatchupRunError,
    ChangeFetchError,
    fetch_changes,
    require_update_ready,
    resolve_update_window,
    run_catchup,
    run_update,
)
from nyc311.paths import DataPaths
from nyc311.store import (
    read_partition,
    replace_snapshot,
    upsert_partition,
)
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


def test_run_catchup_rejects_backward_source_time(
    tmp_path: Path, manifest: dict
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint = make_checkpoint(paths)
    write_snapshot(paths, [], fields=manifest["selected_fields"])
    client = FetchClient(
        counts=[],
        pages_by_attempt=[],
        end=BACKFILL_START - timedelta(minutes=16),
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

    start = BACKFILL_START - timedelta(minutes=15)
    assert raised.value.result.window_start == start
    assert raised.value.result.window_end == start


UPDATE_END = CATCHUP_END + timedelta(hours=1)
UPDATE_NOW = CATCHUP_END + timedelta(hours=2)


def complete_checkpoint(paths: DataPaths) -> Checkpoint:
    checkpoint = initialize_checkpoint(
        paths,
        dataset_id="erm2-nwe9",
        schema_hash="hash",
        detail_start=date(2024, 12, 1),
        run_started_at=BACKFILL_START,
    )
    checkpoint.mark_month_complete(date(2024, 12, 1), updated_at=NOW)
    checkpoint.mark_snapshot_complete(updated_at=NOW)
    checkpoint.mark_catchup(BACKFILL_START, CATCHUP_END, updated_at=NOW)
    checkpoint.mark_incremental(CATCHUP_END, "backfill-run", updated_at=NOW)
    checkpoint.mark_backfill_complete(updated_at=NOW)
    checkpoint.save(paths.state_dir / "checkpoint.json")
    return checkpoint


def seed_detail(paths: DataPaths, manifest: dict) -> None:
    frame, result = clean_page(
        [make_row("seed", created="2025-01-02T10:00:00")],
        manifest["selected_fields"],
        ingested_at=NOW,
    )
    assert result.ok, result.errors
    upsert_partition(paths, date(2025, 1, 1), frame)


def update_client(rows: list[dict]) -> FetchClient:
    return FetchClient(
        counts=[len(rows)],
        pages_by_attempt=[[rows]],
        end=UPDATE_END,
    )


def test_run_update_applies_window_builds_mart_and_advances_watermark(
    tmp_path: Path,
    manifest: dict,
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint = complete_checkpoint(paths)
    write_snapshot(paths, [], fields=manifest["selected_fields"])
    seed_detail(paths, manifest)
    client = update_client(
        [
            make_row(
                "updated",
                created="2026-12-01T10:00:00",
                updated=UPDATE_END.isoformat(),
            )
        ]
    )

    result = run_update(
        client,
        checkpoint,
        paths,
        dataset_id="erm2-nwe9",
        schema_hash="hash",
        select_fields=manifest["selected_fields"],
        now=UPDATE_NOW,
    )

    assert result.watermark == UPDATE_END
    assert checkpoint.incremental_watermark == UPDATE_END
    assert result.routing_complete
    assert result.partitions[0].path == paths.request_partition(
        date(2026, 12, 1)
    )
    assert read_partition(
        paths.request_partition(date(2026, 12, 1)), date(2026, 12, 1)
    ) is not None
    assert result.raw_path is not None
    assert result.raw_path.is_file()
    assert (result.raw_path.parent / "_SUCCESS").is_file()
    assert result.mart.rows == 2
    assert result.mart.path.is_file()
    assert result.store.ok, result.store.problems

    stored = Checkpoint.load(paths.state_dir / "checkpoint.json")
    assert stored is not None
    assert stored.incremental_watermark == UPDATE_END
    history = RunHistory.load(paths.state_dir / "runs.json")
    assert history.records[-1].status == "succeeded"
    assert history.records[-1].command == "update"
    assert history.records[-1].counts["routing_complete"] == 1
    assert str(result.raw_path) in history.records[-1].outputs


def test_run_update_twice_is_semantically_idempotent(
    tmp_path: Path,
    manifest: dict,
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint = complete_checkpoint(paths)
    write_snapshot(paths, [], fields=manifest["selected_fields"])
    seed_detail(paths, manifest)
    first_client = update_client(
        [
            make_row(
                "updated",
                created="2026-12-01T10:00:00",
                updated=UPDATE_END.isoformat(),
            )
        ]
    )
    run_update(
        first_client,
        checkpoint,
        paths,
        dataset_id="erm2-nwe9",
        schema_hash="hash",
        select_fields=manifest["selected_fields"],
        now=UPDATE_NOW,
    )
    partition = paths.request_partition(date(2026, 12, 1))
    before = len(pd.read_parquet(partition))

    second_client = FetchClient(
        counts=[0],
        pages_by_attempt=[[]],
        end=UPDATE_END,
    )
    second = run_update(
        second_client,
        checkpoint,
        paths,
        dataset_id="erm2-nwe9",
        schema_hash="hash",
        select_fields=manifest["selected_fields"],
        now=UPDATE_NOW + timedelta(hours=1),
    )

    assert second.expected_rows == 0
    assert second.raw_path is None
    assert second.watermark == UPDATE_END
    assert len(pd.read_parquet(partition)) == before
    history = RunHistory.load(paths.state_dir / "runs.json")
    assert [record.status for record in history.records] == [
        "succeeded",
        "succeeded",
    ]


def test_run_update_rejects_a_source_time_before_the_watermark(
    tmp_path: Path,
    manifest: dict,
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint = complete_checkpoint(paths)
    write_snapshot(paths, [], fields=manifest["selected_fields"])
    seed_detail(paths, manifest)
    client = FetchClient(
        counts=[],
        pages_by_attempt=[],
        end=CATCHUP_END - timedelta(seconds=1),
    )

    with pytest.raises(IngestError, match="before the checkpoint watermark"):
        run_update(
            client,
            checkpoint,
            paths,
            dataset_id="erm2-nwe9",
            schema_hash="hash",
            select_fields=manifest["selected_fields"],
            now=UPDATE_NOW,
        )

    assert checkpoint.incremental_watermark == CATCHUP_END
    assert not (paths.state_dir / "runs.json").exists()
    assert client.fetch_calls == 0


def test_run_update_records_a_failed_fetch_without_advancing(
    tmp_path: Path,
    manifest: dict,
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint = complete_checkpoint(paths)
    write_snapshot(paths, [], fields=manifest["selected_fields"])
    seed_detail(paths, manifest)
    row = make_row(
        "partial",
        created="2026-12-01T10:00:00",
        updated=UPDATE_END.isoformat(),
    )
    client = FetchClient(
        counts=[2, 2],
        pages_by_attempt=[[[row]], [[row]]],
        end=UPDATE_END,
    )

    with pytest.raises(ChangeFetchError):
        run_update(
            client,
            checkpoint,
            paths,
            dataset_id="erm2-nwe9",
            schema_hash="hash",
            select_fields=manifest["selected_fields"],
            now=UPDATE_NOW,
        )

    assert checkpoint.incremental_watermark == CATCHUP_END
    stored = Checkpoint.load(paths.state_dir / "checkpoint.json")
    assert stored is not None
    assert stored.incremental_watermark == CATCHUP_END
    history = RunHistory.load(paths.state_dir / "runs.json")
    assert history.records[-1].status == "failed"
    assert history.records[-1].counts["routing_complete"] == 0
    assert not paths.raw_increments.exists()


def test_run_update_requires_a_completed_backfill(
    tmp_path: Path,
    manifest: dict,
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint = make_checkpoint(paths)
    write_snapshot(paths, [], fields=manifest["selected_fields"])

    with pytest.raises(IngestError, match="completed backfill"):
        require_update_ready(checkpoint, paths)


def test_resolve_update_window_uses_overlap_and_source_time(
    tmp_path: Path,
    manifest: dict,
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint = complete_checkpoint(paths)
    client = FetchClient(counts=[], pages_by_attempt=[], end=UPDATE_END)

    start, end = resolve_update_window(
        client,
        checkpoint,
        overlap_minutes=15,
    )

    assert start == CATCHUP_END - timedelta(minutes=15)
    assert end == UPDATE_END


def test_run_update_prunes_only_old_marked_batches(
    tmp_path: Path,
    manifest: dict,
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint = complete_checkpoint(paths)
    write_snapshot(paths, [], fields=manifest["selected_fields"])
    seed_detail(paths, manifest)
    old = paths.raw_increments / "20260101T000000Z-aaaaaaaa"
    old.mkdir(parents=True)
    (old / "changes.parquet").write_bytes(b"stale")
    (old / "_SUCCESS").write_text("ok\n", encoding="utf-8")
    import os

    old_time = datetime(2026, 1, 1, tzinfo=timezone.utc).timestamp()
    os.utime(old / "_SUCCESS", (old_time, old_time))
    client = update_client(
        [
            make_row(
                "updated",
                created="2026-12-01T10:00:00",
                updated=UPDATE_END.isoformat(),
            )
        ]
    )

    result = run_update(
        client,
        checkpoint,
        paths,
        dataset_id="erm2-nwe9",
        schema_hash="hash",
        select_fields=manifest["selected_fields"],
        now=UPDATE_NOW,
        raw_retention_days=0,
    )

    assert result.raw_path is not None
    assert not old.exists()
    assert result.raw_path.parent.exists()


def _failed_record(paths: DataPaths) -> RunRecord:
    history = RunHistory.load(paths.state_dir / "runs.json")
    assert history.records[-1].status == "failed"
    return history.records[-1]


def test_run_update_records_raw_write_failure(
    tmp_path: Path,
    manifest: dict,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint = complete_checkpoint(paths)
    write_snapshot(paths, [], fields=manifest["selected_fields"])
    seed_detail(paths, manifest)
    client = update_client(
        [
            make_row(
                "updated",
                created="2026-12-01T10:00:00",
                updated=UPDATE_END.isoformat(),
            )
        ]
    )

    def fail_write(*args, **kwargs):
        raise OSError("simulated raw write failure")

    monkeypatch.setattr(
        "nyc311.incremental.atomic_write_parquet",
        fail_write,
    )

    with pytest.raises(OSError, match="simulated"):
        run_update(
            client,
            checkpoint,
            paths,
            dataset_id="erm2-nwe9",
            schema_hash="hash",
            select_fields=manifest["selected_fields"],
            now=UPDATE_NOW,
        )

    assert checkpoint.incremental_watermark == CATCHUP_END
    record = _failed_record(paths)
    assert record.counts["routing_complete"] == 0
    assert not paths.request_partition(date(2026, 12, 1)).exists()


def test_run_update_records_apply_failure_and_keeps_raw_batch(
    tmp_path: Path,
    manifest: dict,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint = complete_checkpoint(paths)
    write_snapshot(paths, [], fields=manifest["selected_fields"])
    seed_detail(paths, manifest)
    client = update_client(
        [
            make_row(
                "updated",
                created="2026-12-01T10:00:00",
                updated=UPDATE_END.isoformat(),
            )
        ]
    )

    def fail_apply(*args, **kwargs):
        raise ValidationError("simulated apply failure")

    monkeypatch.setattr("nyc311.incremental.apply_changes", fail_apply)

    with pytest.raises(ValidationError, match="simulated apply"):
        run_update(
            client,
            checkpoint,
            paths,
            dataset_id="erm2-nwe9",
            schema_hash="hash",
            select_fields=manifest["selected_fields"],
            now=UPDATE_NOW,
        )

    assert checkpoint.incremental_watermark == CATCHUP_END
    record = _failed_record(paths)
    assert record.counts["routing_complete"] == 0
    raw_dirs = list(paths.raw_increments.iterdir())
    assert len(raw_dirs) == 1
    assert (raw_dirs[0] / "changes.parquet").is_file()
    assert not (raw_dirs[0] / "_SUCCESS").exists()
    assert not paths.request_partition(date(2026, 12, 1)).exists()


def test_run_update_records_mart_failure_after_apply(
    tmp_path: Path,
    manifest: dict,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint = complete_checkpoint(paths)
    write_snapshot(paths, [], fields=manifest["selected_fields"])
    seed_detail(paths, manifest)
    client = update_client(
        [
            make_row(
                "updated",
                created="2026-12-01T10:00:00",
                updated=UPDATE_END.isoformat(),
            )
        ]
    )

    def fail_mart(*args, **kwargs):
        raise RuntimeError("simulated mart failure")

    monkeypatch.setattr("nyc311.incremental.build_monthly_volume", fail_mart)

    with pytest.raises(RuntimeError, match="simulated mart"):
        run_update(
            client,
            checkpoint,
            paths,
            dataset_id="erm2-nwe9",
            schema_hash="hash",
            select_fields=manifest["selected_fields"],
            now=UPDATE_NOW,
        )

    assert checkpoint.incremental_watermark == CATCHUP_END
    record = _failed_record(paths)
    assert record.counts["routing_complete"] == 1
    assert record.counts["partition_rows_after"] == 1
    assert paths.request_partition(date(2026, 12, 1)).is_file()
    stored = Checkpoint.load(paths.state_dir / "checkpoint.json")
    assert stored is not None
    assert stored.incremental_watermark == CATCHUP_END


def test_run_update_records_store_validation_failure(
    tmp_path: Path,
    manifest: dict,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint = complete_checkpoint(paths)
    write_snapshot(paths, [], fields=manifest["selected_fields"])
    seed_detail(paths, manifest)
    client = update_client(
        [
            make_row(
                "updated",
                created="2026-12-01T10:00:00",
                updated=UPDATE_END.isoformat(),
            )
        ]
    )
    monkeypatch.setattr(
        "nyc311.incremental.validate_store",
        lambda *args, **kwargs: SimpleNamespace(
            ok=False,
            problems=("simulated overlap",),
            partition_rows=2,
        ),
    )

    with pytest.raises(ValidationError, match="simulated overlap"):
        run_update(
            client,
            checkpoint,
            paths,
            dataset_id="erm2-nwe9",
            schema_hash="hash",
            select_fields=manifest["selected_fields"],
            now=UPDATE_NOW,
        )

    assert checkpoint.incremental_watermark == CATCHUP_END
    record = _failed_record(paths)
    assert record.counts["routing_complete"] == 1
    stored = Checkpoint.load(paths.state_dir / "checkpoint.json")
    assert stored is not None
    assert stored.incremental_watermark == CATCHUP_END


def test_run_update_records_checkpoint_save_failure(
    tmp_path: Path,
    manifest: dict,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint = complete_checkpoint(paths)
    write_snapshot(paths, [], fields=manifest["selected_fields"])
    seed_detail(paths, manifest)
    client = update_client(
        [
            make_row(
                "updated",
                created="2026-12-01T10:00:00",
                updated=UPDATE_END.isoformat(),
            )
        ]
    )

    def fail_save(*args, **kwargs):
        raise OSError("simulated checkpoint save failure")

    monkeypatch.setattr(checkpoint, "save", fail_save)

    with pytest.raises(OSError, match="simulated checkpoint"):
        run_update(
            client,
            checkpoint,
            paths,
            dataset_id="erm2-nwe9",
            schema_hash="hash",
            select_fields=manifest["selected_fields"],
            now=UPDATE_NOW,
        )

    record = _failed_record(paths)
    assert record.counts["routing_complete"] == 1
    stored = Checkpoint.load(paths.state_dir / "checkpoint.json")
    assert stored is not None
    assert stored.incremental_watermark == CATCHUP_END


def test_run_update_recovers_a_pending_success_record(
    tmp_path: Path,
    manifest: dict,
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint = complete_checkpoint(paths)
    write_snapshot(paths, [], fields=manifest["selected_fields"])
    seed_detail(paths, manifest)
    pending = RunRecord(
        run_id="20260101T000000Z-aaaaaaaa",
        command="update",
        status="succeeded",
        started_at=NOW,
        finished_at=NOW,
        counts={"rows": 1},
    )
    pending_path = paths.state_dir / "pending_run.json"
    write_pending_run(pending_path, pending)
    client = update_client(
        [
            make_row(
                "updated",
                created="2026-12-01T10:00:00",
                updated=UPDATE_END.isoformat(),
            )
        ]
    )

    run_update(
        client,
        checkpoint,
        paths,
        dataset_id="erm2-nwe9",
        schema_hash="hash",
        select_fields=manifest["selected_fields"],
        now=UPDATE_NOW,
    )

    history = RunHistory.load(paths.state_dir / "runs.json")
    assert [record.run_id for record in history.records][:1] == [
        "20260101T000000Z-aaaaaaaa"
    ]
    assert not pending_path.exists()


def test_run_update_with_zero_overlap_at_an_unchanged_watermark_is_a_noop(
    tmp_path: Path,
    manifest: dict,
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint = complete_checkpoint(paths)
    write_snapshot(paths, [], fields=manifest["selected_fields"])
    seed_detail(paths, manifest)
    client = FetchClient(counts=[], pages_by_attempt=[], end=CATCHUP_END)

    result = run_update(
        client,
        checkpoint,
        paths,
        dataset_id="erm2-nwe9",
        schema_hash="hash",
        select_fields=manifest["selected_fields"],
        overlap_minutes=0,
        now=UPDATE_NOW,
    )

    assert result.expected_rows == 0
    assert result.raw_path is None
    assert result.watermark == CATCHUP_END
    assert client.fetch_calls == 0
    assert client.open_before_calls == []


def test_run_update_rejects_a_checkpoint_from_another_identity(
    tmp_path: Path,
    manifest: dict,
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint = complete_checkpoint(paths)
    write_snapshot(paths, [], fields=manifest["selected_fields"])
    seed_detail(paths, manifest)
    client = update_client(
        [
            make_row(
                "updated",
                created="2026-12-01T10:00:00",
                updated=UPDATE_END.isoformat(),
            )
        ]
    )
    foreign = replace(checkpoint, dataset_id="another-dataset")

    with pytest.raises(CheckpointError, match="another-dataset"):
        run_update(
            client,
            foreign,
            paths,
            dataset_id="erm2-nwe9",
            schema_hash="hash",
            select_fields=manifest["selected_fields"],
            now=UPDATE_NOW,
        )

    assert client.fetch_calls == 0
    assert foreign.incremental_watermark == CATCHUP_END
    assert not paths.request_partition(date(2026, 12, 1)).exists()
