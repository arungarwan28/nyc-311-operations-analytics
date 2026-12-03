from __future__ import annotations

import json
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pytest

from nyc311.backfill import MonthPlan
from nyc311.backfill_run import (
    SnapshotPlan,
    SnapshotRunError,
    backfill_month,
    execute_backfill,
    fetch_month,
    initialize_checkpoint,
    run_backfill,
    run_snapshot,
)
from nyc311.checkpoint import RUN_ID_PATTERN, Checkpoint, RunHistory, RunRecord
from nyc311.errors import CheckpointError, IngestError, ValidationError
from nyc311.ingest import reconcile_ids
from nyc311.paths import DataPaths
from nyc311.periods import add_months
from nyc311.store import (
    atomic_write_parquet,
    read_partition,
    read_snapshot,
    replace_snapshot,
)
from nyc311.validate import clean_page, normalize_rows

NOW = datetime(2026, 11, 30, 12, 0, tzinfo=timezone.utc)
LATER = datetime(2026, 11, 30, 13, 0, tzinfo=timezone.utc)
RUN_1 = "20261130T120000Z-aaaaaaaa"
RUN_2 = "20261130T120000Z-bbbbbbbb"


class FakeClient:
    """Minimal transport stub: one page list per fetch attempt."""

    def __init__(
        self,
        counts: list[int],
        pages_by_attempt: list[list[list[dict]]],
        *,
        open_before: int = 0,
        updated_counts: list[int] | None = None,
        updated_pages_by_attempt: list[list[list[dict]]] | None = None,
        catchup_end: datetime = LATER,
    ) -> None:
        self.counts = list(counts)
        self.pages_by_attempt = pages_by_attempt
        self.open_before = open_before
        self.updated_counts = list(updated_counts or [])
        self.updated_pages_by_attempt = list(updated_pages_by_attempt or [])
        self.catchup_end = catchup_end
        self.count_calls: list[tuple[datetime, datetime]] = []
        self.fetch_bounds: list[tuple[datetime, datetime]] = []
        self.open_only_counts: list[bool] = []
        self.open_only_fetches: list[bool] = []
        self.open_before_calls: list[datetime] = []
        self.updated_count_calls: list[tuple[datetime, datetime]] = []
        self.updated_fetch_calls = 0
        self.fetch_calls = 0

    def count_created_window(
        self, start: datetime, end: datetime, *, open_only: bool = False
    ) -> int:
        self.count_calls.append((start, end))
        self.open_only_counts.append(open_only)
        return self.counts.pop(0)

    def count_open_before(self, cutoff: datetime) -> int:
        self.open_before_calls.append(cutoff)
        return self.open_before

    def metadata(self) -> dict:
        return {"rowsUpdatedAt": int(self.catchup_end.timestamp())}

    def source_updated_at(self, metadata: dict) -> datetime:
        return self.catchup_end

    def latest_updated_at(self) -> datetime | None:
        return None

    def count_updated_window(self, start: datetime, end: datetime) -> int:
        self.updated_count_calls.append((start, end))
        if self.updated_counts:
            return self.updated_counts.pop(0)
        return 0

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
        if self.updated_fetch_calls < len(self.updated_pages_by_attempt):
            pages = self.updated_pages_by_attempt[self.updated_fetch_calls]
        else:
            pages = []
        self.updated_fetch_calls += 1
        for page in pages:
            yield page

    def iter_created_window(
        self,
        start: datetime,
        end: datetime,
        select_fields,
        *,
        page_size: int = 50_000,
        max_rows: int | None = None,
        open_only: bool = False,
    ):
        self.fetch_bounds.append((start, end))
        self.open_only_fetches.append(open_only)
        pages = self.pages_by_attempt[self.fetch_calls]
        self.fetch_calls += 1
        for page in pages:
            yield page


def make_row(
    row_id: str,
    *,
    created: str = "2024-12-01T10:00:00",
    closed: str | None = None,
    key: str | None = None,
) -> dict:
    return {
        ":id": row_id,
        ":updated_at": "2024-12-02T00:00:00.000",
        "unique_key": row_id if key is None else key,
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


def make_month(
    paths: DataPaths,
    count_end: datetime = datetime(2024, 12, 3),
) -> MonthPlan:
    month = date(2024, 12, 1)
    return MonthPlan(
        month=month,
        partition_path=paths.request_partition(month),
        count_start=datetime(2024, 12, 1),
        count_end=count_end,
    )


class DelayedBacklogClient(FakeClient):
    """Reports backlog only on the second guard check, after detail."""

    def count_open_before(self, cutoff: datetime) -> int:
        self.open_before_calls.append(cutoff)
        return 0 if len(self.open_before_calls) == 1 else 1


class SnapshotInterruptingClient(FakeClient):
    """Raises KeyboardInterrupt on the second snapshot month's count call."""

    def count_created_window(
        self, start: datetime, end: datetime, *, open_only: bool = False
    ) -> int:
        if len(self.count_calls) >= 2:
            raise KeyboardInterrupt
        return super().count_created_window(
            start, end, open_only=open_only
        )


class InterruptingClient(FakeClient):
    """Raises KeyboardInterrupt on the second month's count call."""

    def count_created_window(
        self, start: datetime, end: datetime, *, open_only: bool = False
    ) -> int:
        if self.count_calls:
            raise KeyboardInterrupt
        return super().count_created_window(start, end, open_only=open_only)


def make_single_day_month(paths: DataPaths, month: date) -> MonthPlan:
    start = datetime(month.year, month.month, 1)
    return MonthPlan(
        month=month,
        partition_path=paths.request_partition(month),
        count_start=start,
        count_end=start + timedelta(days=1),
    )


def make_snapshot_plan(
    *,
    months: tuple[date, ...] = (date(2024, 10, 1), date(2024, 11, 1)),
    history_start: date = date(2024, 10, 1),
    detail_start: date = date(2024, 12, 1),
) -> SnapshotPlan:
    return SnapshotPlan(
        months=months,
        history_start=history_start,
        detail_start=detail_start,
    )


def make_checkpoint(paths: DataPaths) -> Checkpoint:
    return initialize_checkpoint(
        paths,
        dataset_id="erm2-nwe9",
        schema_hash="d7f1dc200762",
        detail_start=date(2024, 12, 1),
        run_started_at=NOW,
    )


def test_initialize_checkpoint_records_start_and_preserves_it(
    tmp_path: Path,
) -> None:
    paths = DataPaths(tmp_path / "data")

    first = make_checkpoint(paths)

    assert first.backfill_started_at == NOW
    saved = Checkpoint.load(paths.state_dir / "checkpoint.json")
    assert saved is not None
    assert saved.backfill_started_at == NOW

    second = initialize_checkpoint(
        paths,
        dataset_id="erm2-nwe9",
        schema_hash="d7f1dc200762",
        detail_start=date(2024, 12, 1),
        run_started_at=LATER,
    )

    assert second.backfill_started_at == NOW


def test_initialize_checkpoint_does_not_rewind_updated_at(
    tmp_path: Path,
) -> None:
    paths = DataPaths(tmp_path / "data")
    first = initialize_checkpoint(
        paths,
        dataset_id="erm2-nwe9",
        schema_hash="d7f1dc200762",
        detail_start=date(2024, 12, 1),
        run_started_at=LATER,
    )
    assert first.updated_at == LATER

    earlier = initialize_checkpoint(
        paths,
        dataset_id="erm2-nwe9",
        schema_hash="d7f1dc200762",
        detail_start=date(2024, 12, 1),
        run_started_at=NOW,
    )

    on_disk = Checkpoint.load(paths.state_dir / "checkpoint.json")
    assert earlier.backfill_started_at == LATER
    assert earlier.updated_at == LATER
    assert on_disk is not None
    assert on_disk.updated_at == LATER


def test_initialize_checkpoint_rejects_naive_start(tmp_path: Path) -> None:
    paths = DataPaths(tmp_path / "data")

    with pytest.raises(ValueError, match="timezone-aware"):
        initialize_checkpoint(
            paths,
            dataset_id="erm2-nwe9",
            schema_hash="d7f1dc200762",
            detail_start=date(2024, 12, 1),
            run_started_at=datetime(2026, 11, 30, 12),
        )

    assert not (paths.state_dir / "checkpoint.json").exists()


def test_initialize_checkpoint_rejects_mismatched_anchor(
    tmp_path: Path,
) -> None:
    paths = DataPaths(tmp_path / "data")
    make_checkpoint(paths)

    with pytest.raises(CheckpointError, match="does not match"):
        initialize_checkpoint(
            paths,
            dataset_id="erm2-nwe9",
            schema_hash="d7f1dc200762",
            detail_start=date(2024, 11, 1),
            run_started_at=LATER,
        )


def test_initialize_checkpoint_fills_missing_start_on_legacy(
    tmp_path: Path,
) -> None:
    paths = DataPaths(tmp_path / "data")
    legacy = Checkpoint.new(
        dataset_id="erm2-nwe9",
        schema_hash="d7f1dc200762",
        detail_start=date(2024, 12, 1),
        created_at=NOW,
    )
    legacy.save(paths.state_dir / "checkpoint.json", updated_at=NOW)
    assert legacy.backfill_started_at is None

    result = initialize_checkpoint(
        paths,
        dataset_id="erm2-nwe9",
        schema_hash="d7f1dc200762",
        detail_start=date(2024, 12, 1),
        run_started_at=LATER,
    )

    loaded = Checkpoint.load(paths.state_dir / "checkpoint.json")
    assert result.backfill_started_at == LATER
    assert loaded is not None
    assert loaded.backfill_started_at == LATER


def test_fetch_month_requires_id_before_counting(tmp_path: Path) -> None:
    paths = DataPaths(tmp_path / "data")
    month = make_month(paths)
    client = FakeClient(counts=[], pages_by_attempt=[])

    with pytest.raises(ValueError, match=":id"):
        fetch_month(
            client,
            month,
            select_fields=["unique_key"],
            ingested_at=NOW,
        )

    assert client.count_calls == []
    assert client.fetch_calls == 0


def test_fetch_month_counts_each_day_and_cleans(
    tmp_path: Path, manifest: dict
) -> None:
    paths = DataPaths(tmp_path / "data")
    month = make_month(paths)
    client = FakeClient(
        counts=[1, 1],
        pages_by_attempt=[[[make_row("a"), make_row("b")]]],
    )

    batch = fetch_month(
        client,
        month,
        select_fields=manifest["selected_fields"],
        ingested_at=NOW,
    )

    assert batch.expected_rows == 2
    assert batch.fetched_rows == 2
    assert batch.unique_ids == 2
    assert batch.attempts == 1
    assert len(batch.frame) == 2
    assert client.count_calls == [
        (datetime(2024, 12, 1), datetime(2024, 12, 2)),
        (datetime(2024, 12, 2), datetime(2024, 12, 3)),
    ]
    assert client.fetch_bounds == [(datetime(2024, 12, 1), datetime(2024, 12, 3))]


def test_fetch_month_uses_the_partial_month_upper_bound(
    tmp_path: Path, manifest: dict
) -> None:
    paths = DataPaths(tmp_path / "data")
    month = make_month(paths, count_end=datetime(2024, 12, 1, 12, 0))
    client = FakeClient(
        counts=[1],
        pages_by_attempt=[[[make_row("a")]]],
    )

    batch = fetch_month(
        client,
        month,
        select_fields=manifest["selected_fields"],
        ingested_at=NOW,
    )

    assert batch.expected_rows == 1
    assert client.count_calls == [
        (datetime(2024, 12, 1), datetime(2024, 12, 1, 12, 0))
    ]
    assert client.fetch_bounds == [
        (datetime(2024, 12, 1), datetime(2024, 12, 1, 12, 0))
    ]


def test_fetch_month_retries_a_count_mismatch_once(
    tmp_path: Path, manifest: dict
) -> None:
    paths = DataPaths(tmp_path / "data")
    month = make_month(paths)
    client = FakeClient(
        counts=[1, 1, 1, 1],
        pages_by_attempt=[[[make_row("a")]], [[make_row("b")]]],
    )

    with pytest.raises(IngestError, match="reconciliation failed"):
        fetch_month(
            client,
            month,
            select_fields=manifest["selected_fields"],
            ingested_at=NOW,
        )

    assert client.fetch_calls == 2
    assert len(client.count_calls) == 4


def test_fetch_month_rejects_duplicate_ids(
    tmp_path: Path, manifest: dict
) -> None:
    paths = DataPaths(tmp_path / "data")
    month = make_month(paths)
    row = make_row("a")
    client = FakeClient(
        counts=[2, 2, 2, 2],
        pages_by_attempt=[[[row, row]], [[row, row]]],
    )

    with pytest.raises(IngestError, match="duplicate"):
        fetch_month(
            client,
            month,
            select_fields=manifest["selected_fields"],
            ingested_at=NOW,
        )

    assert client.fetch_calls == 2


def test_fetch_month_fails_on_invalid_rows_without_retrying(
    tmp_path: Path, manifest: dict
) -> None:
    paths = DataPaths(tmp_path / "data")
    month = make_month(paths)
    client = FakeClient(
        counts=[1, 1],
        pages_by_attempt=[[[make_row("a", key="")]]],
    )

    with pytest.raises(ValidationError, match="unique_key"):
        fetch_month(
            client,
            month,
            select_fields=manifest["selected_fields"],
            ingested_at=NOW,
        )

    assert client.fetch_calls == 1


def test_backfill_month_commits_partition_and_checkpoint(
    tmp_path: Path, manifest: dict
) -> None:
    paths = DataPaths(tmp_path / "data")
    month = make_month(paths)
    checkpoint = make_checkpoint(paths)
    client = FakeClient(
        counts=[1, 1],
        pages_by_attempt=[[[make_row("a"), make_row("b")]]],
    )

    result = backfill_month(
        client,
        checkpoint,
        paths,
        month,
        run_id=RUN_1,
        select_fields=manifest["selected_fields"],
        now=LATER,
    )

    partition = read_partition(month.partition_path)
    assert partition is not None
    assert len(partition) == 2
    assert set(partition["unique_key"]) == {"a", "b"}
    assert result.rows_written == 2
    assert checkpoint.completed_months == ["2024-12"]
    loaded = Checkpoint.load(paths.state_dir / "checkpoint.json")
    assert loaded is not None
    assert loaded.completed_months == ["2024-12"]
    assert not (paths.raw_backfill / RUN_1 / "2024-12").exists()


def test_backfill_month_keeps_staging_when_checkpoint_fails(
    tmp_path: Path, manifest: dict, monkeypatch: pytest.MonkeyPatch
) -> None:
    paths = DataPaths(tmp_path / "data")
    month = make_month(paths)
    checkpoint = make_checkpoint(paths)
    client = FakeClient(
        counts=[1, 1],
        pages_by_attempt=[[[make_row("a"), make_row("b")]]],
    )
    original_save = Checkpoint.save

    def fail_save(self, path, *, updated_at=None):
        raise RuntimeError("simulated checkpoint failure")

    monkeypatch.setattr(Checkpoint, "save", fail_save)
    with pytest.raises(RuntimeError, match="simulated"):
        backfill_month(
            client,
            checkpoint,
            paths,
            month,
            run_id=RUN_1,
            select_fields=manifest["selected_fields"],
            now=LATER,
        )

    assert month.partition_path.exists()
    staging = paths.raw_backfill / RUN_1 / "2024-12"
    assert (staging / "summary.json").exists()
    summary = json.loads((staging / "summary.json").read_text(encoding="utf-8"))
    assert summary["rows_written"] == 2
    on_disk = Checkpoint.load(paths.state_dir / "checkpoint.json")
    assert on_disk is not None
    assert on_disk.completed_months == []
    assert checkpoint.completed_months == []
    assert checkpoint.backfill_status == "not_started"
    assert checkpoint.updated_at == NOW

    monkeypatch.setattr(Checkpoint, "save", original_save)
    recovered = Checkpoint.load(paths.state_dir / "checkpoint.json")
    assert recovered is not None
    retry_client = FakeClient(
        counts=[1, 1],
        pages_by_attempt=[[[make_row("a"), make_row("b")]]],
    )
    backfill_month(
        retry_client,
        recovered,
        paths,
        month,
        run_id=RUN_2,
        select_fields=manifest["selected_fields"],
        now=LATER,
    )

    assert len(read_partition(month.partition_path)) == 2
    assert recovered.completed_months == ["2024-12"]
    assert not (paths.raw_backfill / RUN_2 / "2024-12").exists()
    assert not staging.exists()
    assert not (paths.raw_backfill / RUN_1).exists()


def test_backfill_month_completes_an_empty_month(
    tmp_path: Path, manifest: dict
) -> None:
    paths = DataPaths(tmp_path / "data")
    month = make_month(paths)
    checkpoint = make_checkpoint(paths)
    client = FakeClient(counts=[0, 0], pages_by_attempt=[[]])

    result = backfill_month(
        client,
        checkpoint,
        paths,
        month,
        run_id=RUN_1,
        select_fields=manifest["selected_fields"],
        now=LATER,
    )

    assert result.rows_written == 0
    assert not month.partition_path.exists()
    assert checkpoint.completed_months == ["2024-12"]
    assert not (paths.raw_backfill / RUN_1 / "2024-12").exists()


def test_reconcile_ids_is_public_and_reports_mismatch() -> None:
    report = reconcile_ids(["a", "b"], 3)

    assert report["ok"] is False
    assert report["unique_ids"] == 2
    assert report["errors"] == ["fetched 2 rows but source count is 3"]


def test_backfill_month_rejects_unsafe_run_ids(
    tmp_path: Path, manifest: dict
) -> None:
    paths = DataPaths(tmp_path / "data")
    month = make_month(paths)
    checkpoint = make_checkpoint(paths)
    sentinel = paths.raw_backfill.parent / "evil"
    sentinel.mkdir(parents=True)
    (sentinel / "keep.txt").write_text("keep", encoding="utf-8")

    for run_id in [
        "../evil",
        "a/b",
        "/absolute",
        "..",
        "",
        "x" * 65,
        "CON",
        "20261130T120000Z-AAAAAAAA",
        "20261130T120000Z-aaaa",
    ]:
        client = FakeClient(counts=[], pages_by_attempt=[])
        with pytest.raises(ValueError, match="run_id"):
            backfill_month(
                client,
                checkpoint,
                paths,
                month,
                run_id=run_id,
                select_fields=manifest["selected_fields"],
                now=LATER,
            )
        assert client.fetch_calls == 0

    assert (sentinel / "keep.txt").exists()


def test_backfill_month_rejects_a_completed_month(
    tmp_path: Path, manifest: dict
) -> None:
    paths = DataPaths(tmp_path / "data")
    month = make_month(paths)
    checkpoint = make_checkpoint(paths)
    checkpoint.mark_month_complete(month.month, updated_at=LATER)

    with pytest.raises(ValueError, match="already"):
        backfill_month(
            FakeClient(counts=[], pages_by_attempt=[]),
            checkpoint,
            paths,
            month,
            run_id=RUN_1,
            select_fields=manifest["selected_fields"],
            now=LATER,
        )


def test_run_backfill_skips_completed_and_continues(
    tmp_path: Path, manifest: dict
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint = make_checkpoint(paths)
    checkpoint.mark_month_complete(date(2024, 12, 1), updated_at=LATER)
    checkpoint.save(paths.state_dir / "checkpoint.json", updated_at=LATER)
    december = make_single_day_month(paths, date(2024, 12, 1))
    january = make_single_day_month(paths, date(2025, 1, 1))
    client = FakeClient(
        counts=[1],
        pages_by_attempt=[
            [[make_row("jan-1", created="2025-01-01T10:00:00")]]
        ],
    )

    result = run_backfill(
        client,
        checkpoint,
        paths,
        [december, january],
        run_id=RUN_1,
        select_fields=manifest["selected_fields"],
        now=NOW,
    )

    assert result.skipped == ("2024-12",)
    assert [item.month for item in result.completed] == ["2025-01"]
    assert client.count_calls == [
        (datetime(2025, 1, 1), datetime(2025, 1, 2))
    ]
    assert checkpoint.completed_months == ["2024-12", "2025-01"]


def test_run_backfill_cleans_staging_for_a_skipped_month(
    tmp_path: Path, manifest: dict
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint = make_checkpoint(paths)
    checkpoint.mark_month_complete(date(2024, 12, 1), updated_at=LATER)
    checkpoint.save(paths.state_dir / "checkpoint.json", updated_at=LATER)
    stale = paths.raw_backfill / RUN_2 / "2024-12"
    stale.mkdir(parents=True)
    (stale / "rows.parquet").write_text("stale", encoding="utf-8")
    december = make_single_day_month(paths, date(2024, 12, 1))
    january = make_single_day_month(paths, date(2025, 1, 1))
    client = FakeClient(
        counts=[1],
        pages_by_attempt=[
            [[make_row("jan-1", created="2025-01-01T10:00:00")]]
        ],
    )

    result = run_backfill(
        client,
        checkpoint,
        paths,
        [december, january],
        run_id=RUN_1,
        select_fields=manifest["selected_fields"],
        now=NOW,
    )

    assert result.skipped == ("2024-12",)
    assert not stale.exists()


def test_backfill_month_does_not_rewind_checkpoint_clock(
    tmp_path: Path, manifest: dict
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint = make_checkpoint(paths)
    checkpoint.save(paths.state_dir / "checkpoint.json", updated_at=LATER)
    month = make_single_day_month(paths, date(2024, 12, 1))
    client = FakeClient(counts=[0], pages_by_attempt=[[]])

    backfill_month(
        client,
        checkpoint,
        paths,
        month,
        run_id=RUN_1,
        select_fields=manifest["selected_fields"],
        now=NOW,
    )

    assert checkpoint.updated_at == LATER
    saved = Checkpoint.load(paths.state_dir / "checkpoint.json")
    assert saved is not None
    assert saved.updated_at == LATER


def test_backfill_month_rejects_out_of_anchor_before_fetch(
    tmp_path: Path, manifest: dict
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint = make_checkpoint(paths)
    before = make_single_day_month(paths, date(2024, 11, 1))
    after = make_single_day_month(paths, date(2027, 1, 1))

    for month, message in ((before, "before"), (after, "after")):
        client = FakeClient(counts=[], pages_by_attempt=[])
        with pytest.raises(ValueError, match=message):
            backfill_month(
                client,
                checkpoint,
                paths,
                month,
                run_id=RUN_1,
                select_fields=manifest["selected_fields"],
                now=NOW,
            )
        assert client.count_calls == []


def test_execute_backfill_records_success(
    tmp_path: Path, manifest: dict
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint = make_checkpoint(paths)
    december = make_single_day_month(paths, date(2024, 12, 1))
    january = make_single_day_month(paths, date(2025, 1, 1))
    client = FakeClient(
        counts=[1, 1],
        pages_by_attempt=[
            [[make_row("dec-1", closed="2024-12-02T10:00:00")]],
            [
                [
                    make_row(
                        "jan-1",
                        created="2025-01-01T10:00:00",
                        closed="2025-01-02T10:00:00",
                    )
                ]
            ],
        ],
    )

    result = execute_backfill(
        client,
        checkpoint,
        paths,
        [december, january],
        run_id=RUN_1,
        select_fields=manifest["selected_fields"],
        started_at=NOW,
        source_updated_at=LATER,
    )

    assert result.run_id == RUN_1
    assert [item.month for item in result.completed] == [
        "2024-12",
        "2025-01",
    ]
    history = RunHistory.load(paths.state_dir / "runs.json")
    record = history.records[-1]
    assert record.status == "succeeded"
    assert record.finished_at is not None
    assert record.finished_at >= NOW
    assert record.counts == {
        "months_planned": 2,
        "months_run": 2,
        "months_skipped": 0,
        "months_total_completed": 2,
        "fetched_rows": 2,
        "rows_written": 2,
        "unique_ids": 2,
    }
    assert record.outputs == [
        str(december.partition_path),
        str(january.partition_path),
    ]
    assert record.warnings == []
    assert record.errors == []
    assert record.source_updated_at == LATER
    assert record.window_start == datetime(
        2024, 12, 1, 5, tzinfo=timezone.utc
    )
    assert record.window_end == datetime(
        2025, 1, 2, 5, tzinfo=timezone.utc
    )
    assert checkpoint.completed_months == ["2024-12", "2025-01"]


def test_execute_backfill_records_failure_and_keeps_checkpoint(
    tmp_path: Path, manifest: dict
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint = make_checkpoint(paths)
    december = make_single_day_month(paths, date(2024, 12, 1))
    january = make_single_day_month(paths, date(2025, 1, 1))
    client = FakeClient(
        counts=[1, 2, 2],
        pages_by_attempt=[
            [[make_row("dec-1")]],
            [[make_row("jan-1", created="2025-01-01T10:00:00")]],
            [[make_row("jan-1", created="2025-01-01T10:00:00")]],
        ],
    )

    with pytest.raises(IngestError, match="reconciliation failed"):
        execute_backfill(
            client,
            checkpoint,
            paths,
            [december, january],
            run_id=RUN_1,
            select_fields=manifest["selected_fields"],
            started_at=NOW,
        )

    saved = Checkpoint.load(paths.state_dir / "checkpoint.json")
    assert saved is not None
    assert saved.completed_months == ["2024-12"]
    assert december.partition_path.exists()
    assert not january.partition_path.exists()
    record = RunHistory.load(paths.state_dir / "runs.json").records[-1]
    assert record.status == "failed"
    assert record.finished_at is not None
    assert record.counts["months_planned"] == 2
    assert record.counts["months_run"] == 1
    assert record.counts["months_skipped"] == 0
    assert record.counts["months_total_completed"] == 1
    assert record.counts["fetched_rows"] == 1
    assert record.counts["rows_written"] == 1
    assert record.outputs == [str(december.partition_path)]
    assert any("currently open" in warning for warning in record.warnings)
    assert record.errors and "IngestError" in record.errors[0]


def test_execute_backfill_marks_stale_running_record_failed(
    tmp_path: Path, manifest: dict
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint = make_checkpoint(paths)
    history = RunHistory.load(paths.state_dir / "runs.json")
    history.append(
        RunRecord(
            run_id=RUN_2,
            command="backfill",
            status="running",
            started_at=NOW,
        )
    )
    history.save(paths.state_dir / "runs.json")
    client = FakeClient(counts=[0], pages_by_attempt=[[]])

    execute_backfill(
        client,
        checkpoint,
        paths,
        [make_single_day_month(paths, date(2024, 12, 1))],
        run_id=RUN_1,
        select_fields=manifest["selected_fields"],
        started_at=LATER,
    )

    records = RunHistory.load(paths.state_dir / "runs.json").records
    assert [item.status for item in records] == ["failed", "succeeded"]
    assert records[0].errors == ["interrupted before finish"]
    assert records[0].finished_at == LATER


def test_execute_backfill_records_interrupt(
    tmp_path: Path,
    manifest: dict,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint = make_checkpoint(paths)

    def interrupt(*args, **kwargs):
        raise KeyboardInterrupt

    monkeypatch.setattr("nyc311.backfill_run.run_backfill", interrupt)

    with pytest.raises(KeyboardInterrupt):
        execute_backfill(
            FakeClient(counts=[], pages_by_attempt=[]),
            checkpoint,
            paths,
            [make_single_day_month(paths, date(2024, 12, 1))],
            run_id=RUN_1,
            select_fields=manifest["selected_fields"],
            started_at=NOW,
        )

    record = RunHistory.load(paths.state_dir / "runs.json").records[-1]
    assert record.status == "failed"
    assert record.errors == ["KeyboardInterrupt"]


def test_execute_backfill_validates_run_id_before_stale_recovery(
    tmp_path: Path, manifest: dict
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint = make_checkpoint(paths)
    history = RunHistory.load(paths.state_dir / "runs.json")
    history.append(
        RunRecord(
            run_id=RUN_2,
            command="backfill",
            status="running",
            started_at=NOW,
        )
    )
    history.save(paths.state_dir / "runs.json")

    with pytest.raises(ValueError, match="run_id"):
        execute_backfill(
            FakeClient(counts=[], pages_by_attempt=[]),
            checkpoint,
            paths,
            [make_single_day_month(paths, date(2024, 12, 1))],
            run_id="bad",
            select_fields=manifest["selected_fields"],
            started_at=NOW,
        )

    records = RunHistory.load(paths.state_dir / "runs.json").records
    assert records[0].status == "running"
    assert records[0].errors == []


def test_execute_backfill_duplicate_run_id_does_not_touch_stale_history(
    tmp_path: Path, manifest: dict
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint = make_checkpoint(paths)
    history = RunHistory.load(paths.state_dir / "runs.json")
    history.append(
        RunRecord(
            run_id=RUN_1,
            command="backfill",
            status="running",
            started_at=NOW,
        )
    )
    history.save(paths.state_dir / "runs.json")

    with pytest.raises(CheckpointError, match="Duplicate"):
        execute_backfill(
            FakeClient(counts=[], pages_by_attempt=[]),
            checkpoint,
            paths,
            [make_single_day_month(paths, date(2024, 12, 1))],
            run_id=RUN_1,
            select_fields=manifest["selected_fields"],
            started_at=NOW,
        )

    records = RunHistory.load(paths.state_dir / "runs.json").records
    assert records[0].status == "running"
    assert records[0].errors == []


def test_execute_backfill_rejects_bad_run_id_before_history(
    tmp_path: Path, manifest: dict
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint = make_checkpoint(paths)
    client = FakeClient(counts=[], pages_by_attempt=[])

    with pytest.raises(ValueError, match="run_id"):
        execute_backfill(
            client,
            checkpoint,
            paths,
            [make_single_day_month(paths, date(2024, 12, 1))],
            run_id="bad",
            select_fields=manifest["selected_fields"],
            started_at=NOW,
        )

    assert not (paths.state_dir / "runs.json").exists()
    assert client.count_calls == []


def test_execute_backfill_interrupt_keeps_partial_result(
    tmp_path: Path, manifest: dict
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint = make_checkpoint(paths)
    december = make_single_day_month(paths, date(2024, 12, 1))
    january = make_single_day_month(paths, date(2025, 1, 1))
    client = InterruptingClient(
        counts=[1],
        pages_by_attempt=[
            [[make_row("dec-1", closed="2024-12-02T10:00:00")]]
        ],
    )

    with pytest.raises(KeyboardInterrupt):
        execute_backfill(
            client,
            checkpoint,
            paths,
            [december, january],
            run_id=RUN_1,
            select_fields=manifest["selected_fields"],
            started_at=NOW,
        )

    record = RunHistory.load(paths.state_dir / "runs.json").records[-1]
    assert record.status == "failed"
    assert record.errors == ["KeyboardInterrupt"]
    assert record.counts["months_run"] == 1
    assert record.counts["months_total_completed"] == 1
    assert record.counts["rows_written"] == 1
    assert record.outputs == [str(december.partition_path)]
    assert record.warnings == []


def test_execute_backfill_generates_run_id_and_warns_on_empty_month(
    tmp_path: Path, manifest: dict
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint = make_checkpoint(paths)
    december = make_single_day_month(paths, date(2024, 12, 1))
    client = FakeClient(counts=[0], pages_by_attempt=[[]])

    result = execute_backfill(
        client,
        checkpoint,
        paths,
        [december],
        select_fields=manifest["selected_fields"],
        started_at=NOW,
    )

    assert RUN_ID_PATTERN.fullmatch(result.run_id)
    assert result.warnings == ("2024-12: month returned no rows",)
    assert not december.partition_path.exists()
    record = RunHistory.load(paths.state_dir / "runs.json").records[-1]
    assert record.status == "succeeded"
    assert record.warnings == ["2024-12: month returned no rows"]
    assert record.outputs == []


def test_execute_backfill_records_only_skips_when_all_months_complete(
    tmp_path: Path, manifest: dict
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint = make_checkpoint(paths)
    checkpoint.mark_month_complete(date(2024, 12, 1), updated_at=LATER)
    checkpoint.mark_month_complete(date(2025, 1, 1), updated_at=LATER)
    checkpoint.save(paths.state_dir / "checkpoint.json", updated_at=LATER)
    client = FakeClient(counts=[], pages_by_attempt=[])

    result = execute_backfill(
        client,
        checkpoint,
        paths,
        [
            make_single_day_month(paths, date(2024, 12, 1)),
            make_single_day_month(paths, date(2025, 1, 1)),
        ],
        run_id=RUN_1,
        select_fields=manifest["selected_fields"],
        started_at=NOW,
    )

    assert result.completed == ()
    assert result.skipped == ("2024-12", "2025-01")
    assert client.count_calls == []
    record = RunHistory.load(paths.state_dir / "runs.json").records[-1]
    assert record.status == "succeeded"
    assert record.counts["months_run"] == 0
    assert record.counts["months_skipped"] == 2
    assert record.counts["months_total_completed"] == 2


def test_run_snapshot_populates_all_59_pre_window_months(
    tmp_path: Path, manifest: dict
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint = make_checkpoint(paths)
    months = tuple(
        date(2020 + index // 12, index % 12 + 1, 1)
        for index in range(59)
    )
    assert months[0] == date(2020, 1, 1)
    assert months[-1] == date(2024, 11, 1)
    client = FakeClient(
        counts=[1] * 59,
        pages_by_attempt=[
            [
                [
                    make_row(
                        f"snap-{month.isoformat()}",
                        created=f"{month.isoformat()}T10:00:00",
                    )
                ]
            ]
            for month in months
        ],
    )

    result = run_snapshot(
        client,
        checkpoint,
        paths,
        make_snapshot_plan(
            months=months,
            history_start=date(2020, 1, 1),
            detail_start=date(2024, 12, 1),
        ),
        select_fields=manifest["selected_fields"],
        now=NOW,
    )

    assert result.months_run == 59
    assert result.expected_rows == 59
    assert result.fetched_rows == 59
    assert result.unique_ids == 59
    assert result.rows_written == 59
    assert client.open_only_counts == [True] * 59
    assert client.open_only_fetches == [True] * 59
    assert checkpoint.snapshot_status == "complete"
    assert len(read_snapshot(paths)) == 59


def test_run_snapshot_fetches_open_months_and_marks_complete(
    tmp_path: Path, manifest: dict
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint = make_checkpoint(paths)
    plan = make_snapshot_plan()
    client = FakeClient(
        counts=[1, 1],
        pages_by_attempt=[
            [[make_row("snap-oct", created="2024-10-01T10:00:00")]],
            [[make_row("snap-nov", created="2024-11-01T10:00:00")]],
        ],
    )

    result = run_snapshot(
        client,
        checkpoint,
        paths,
        plan,
        select_fields=manifest["selected_fields"],
        now=NOW,
    )

    assert result.rows_written == 2
    assert result.expected_rows == 2
    assert result.months_run == 2
    assert client.open_only_counts == [True, True]
    assert client.open_only_fetches == [True, True]
    assert client.open_before_calls == [datetime(2024, 10, 1)]
    assert checkpoint.snapshot_status == "complete"
    saved = Checkpoint.load(paths.state_dir / "checkpoint.json")
    assert saved is not None
    assert saved.snapshot_status == "complete"
    snapshot = read_snapshot(paths, date(2024, 12, 1))
    assert snapshot is not None
    assert set(snapshot["unique_key"]) == {"snap-oct", "snap-nov"}


def test_run_snapshot_rejects_open_backlog_before_history_start(
    tmp_path: Path, manifest: dict
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint = make_checkpoint(paths)
    client = FakeClient([], [], open_before=2)

    with pytest.raises(IngestError, match="predate history start"):
        run_snapshot(
            client,
            checkpoint,
            paths,
            make_snapshot_plan(),
            select_fields=manifest["selected_fields"],
            now=NOW,
        )

    assert client.count_calls == []
    assert checkpoint.snapshot_status == "not_started"
    assert not paths.open_snapshot.exists()


def test_execute_backfill_validates_snapshot_before_detail(
    tmp_path: Path, manifest: dict
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint = make_checkpoint(paths)
    december = make_single_day_month(paths, date(2024, 12, 1))
    client = FakeClient([], [])

    with pytest.raises(ValueError, match="exactly cover"):
        execute_backfill(
            client,
            checkpoint,
            paths,
            [december],
            run_id=RUN_1,
            select_fields=manifest["selected_fields"],
            started_at=NOW,
            catch_up=False,
            snapshot=make_snapshot_plan(months=(date(2024, 10, 1),)),
        )

    assert client.count_calls == []
    assert checkpoint.completed_months == []
    record = RunHistory.load(paths.state_dir / "runs.json").records[-1]
    assert record.status == "failed"
    assert "months_run" not in record.counts


def test_run_snapshot_rejects_incomplete_month_coverage(
    tmp_path: Path, manifest: dict
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint = make_checkpoint(paths)
    client = FakeClient([], [])

    with pytest.raises(ValueError, match="exactly cover"):
        run_snapshot(
            client,
            checkpoint,
            paths,
            make_snapshot_plan(months=(date(2024, 10, 1),)),
            select_fields=manifest["selected_fields"],
            now=NOW,
        )

    assert client.open_before_calls == []
    assert checkpoint.snapshot_status == "not_started"
    assert not paths.open_snapshot.exists()


def test_run_snapshot_keeps_old_file_on_failure(
    tmp_path: Path, manifest: dict
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint = make_checkpoint(paths)
    old_frame, validation = clean_page(
        [make_row("old", created="2024-10-02T10:00:00")],
        manifest["selected_fields"],
        ingested_at=NOW,
    )
    assert validation.ok, validation.errors
    replace_snapshot(paths, old_frame, date(2024, 12, 1))
    client = FakeClient(
        counts=[2, 2],
        pages_by_attempt=[
            [[make_row("new", created="2024-10-03T10:00:00")]],
            [[make_row("new", created="2024-10-03T10:00:00")]],
        ],
    )

    with pytest.raises(IngestError, match="reconciliation failed"):
        run_snapshot(
            client,
            checkpoint,
            paths,
            make_snapshot_plan(),
            select_fields=manifest["selected_fields"],
            now=NOW,
        )

    assert checkpoint.snapshot_status == "in_progress"
    snapshot = read_snapshot(paths, date(2024, 12, 1))
    assert snapshot is not None
    assert set(snapshot["unique_key"]) == {"old"}


def test_run_snapshot_writes_empty_canonical_file(
    tmp_path: Path, manifest: dict
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint = make_checkpoint(paths)
    client = FakeClient(counts=[0, 0], pages_by_attempt=[[], []])

    result = run_snapshot(
        client,
        checkpoint,
        paths,
        make_snapshot_plan(),
        select_fields=manifest["selected_fields"],
        now=NOW,
    )

    assert result.rows_written == 0
    assert checkpoint.snapshot_status == "complete"
    assert paths.open_snapshot.exists()
    snapshot = read_snapshot(paths, date(2024, 12, 1))
    assert snapshot is not None
    assert snapshot.empty


def test_execute_backfill_commits_snapshot_in_one_history_record(
    tmp_path: Path, manifest: dict
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint = make_checkpoint(paths)
    december = make_single_day_month(paths, date(2024, 12, 1))
    client = FakeClient(
        counts=[1, 1, 1],
        pages_by_attempt=[
            [[make_row("detail", closed="2024-12-02T10:00:00")]],
            [[make_row("snap-oct", created="2024-10-01T10:00:00")]],
            [[make_row("snap-nov", created="2024-11-01T10:00:00")]],
        ],
    )

    result = execute_backfill(
        client,
        checkpoint,
        paths,
        [december],
        run_id=RUN_1,
        select_fields=manifest["selected_fields"],
        started_at=NOW,
        catch_up=False,
        snapshot=make_snapshot_plan(),
    )

    assert result.snapshot is not None
    assert result.snapshot.rows_written == 2
    assert checkpoint.snapshot_status == "complete"
    record = RunHistory.load(paths.state_dir / "runs.json").records[-1]
    assert record.status == "succeeded"
    assert record.counts["months_run"] == 1
    assert record.counts["snapshot_months_planned"] == 2
    assert record.counts["snapshot_months_run"] == 2
    assert record.counts["snapshot_expected_rows"] == 2
    assert record.counts["snapshot_fetched_rows"] == 2
    assert record.counts["snapshot_unique_ids"] == 2
    assert record.counts["snapshot_rows_written"] == 2
    assert str(paths.open_snapshot) in record.outputs


def test_execute_backfill_rechecks_backlog_before_snapshot(
    tmp_path: Path, manifest: dict
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint = make_checkpoint(paths)
    december = make_single_day_month(paths, date(2024, 12, 1))
    client = DelayedBacklogClient(
        counts=[1],
        pages_by_attempt=[
            [[make_row("detail", closed="2024-12-02T10:00:00")]]
        ],
    )

    with pytest.raises(IngestError, match="predate history start"):
        execute_backfill(
            client,
            checkpoint,
            paths,
            [december],
            run_id=RUN_1,
            select_fields=manifest["selected_fields"],
            started_at=NOW,
            catch_up=False,
            snapshot=make_snapshot_plan(),
        )

    assert len(client.open_before_calls) == 2
    assert checkpoint.completed_months == ["2024-12"]
    assert checkpoint.snapshot_status == "not_started"
    assert not paths.open_snapshot.exists()
    record = RunHistory.load(paths.state_dir / "runs.json").records[-1]
    assert record.status == "failed"
    assert record.counts["months_run"] == 1
    assert record.outputs == [str(december.partition_path)]


def test_execute_backfill_checks_history_before_detail(
    tmp_path: Path, manifest: dict
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint = make_checkpoint(paths)
    december = make_single_day_month(paths, date(2024, 12, 1))
    client = FakeClient([], [], open_before=1)

    with pytest.raises(IngestError, match="predate history start"):
        execute_backfill(
            client,
            checkpoint,
            paths,
            [december],
            run_id=RUN_1,
            select_fields=manifest["selected_fields"],
            started_at=NOW,
            catch_up=False,
            snapshot=make_snapshot_plan(),
        )

    assert client.count_calls == []
    assert checkpoint.completed_months == []
    assert checkpoint.snapshot_status == "not_started"
    record = RunHistory.load(paths.state_dir / "runs.json").records[-1]
    assert record.status == "failed"
    assert "months_run" not in record.counts
    assert record.outputs == []
    assert record.errors and "IngestError" in record.errors[0]


def test_execute_backfill_records_snapshot_interrupt(
    tmp_path: Path, manifest: dict
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint = make_checkpoint(paths)
    december = make_single_day_month(paths, date(2024, 12, 1))
    client = SnapshotInterruptingClient(
        counts=[1, 1],
        pages_by_attempt=[
            [[make_row("detail", closed="2024-12-02T10:00:00")]],
            [[make_row("snap-oct", created="2024-10-01T10:00:00")]],
        ],
    )

    with pytest.raises(KeyboardInterrupt):
        execute_backfill(
            client,
            checkpoint,
            paths,
            [december],
            run_id=RUN_1,
            select_fields=manifest["selected_fields"],
            started_at=NOW,
            catch_up=False,
            snapshot=make_snapshot_plan(),
        )

    assert checkpoint.snapshot_status == "in_progress"
    record = RunHistory.load(paths.state_dir / "runs.json").records[-1]
    assert record.status == "failed"
    assert record.errors == ["KeyboardInterrupt"]
    assert record.counts["months_run"] == 1
    assert record.counts["snapshot_months_run"] == 1
    assert record.counts["snapshot_fetched_rows"] == 1
    assert record.counts["snapshot_rows_written"] == 0
    assert record.outputs == [str(december.partition_path)]


def test_run_snapshot_marks_committed_file_if_checkpoint_save_fails(
    tmp_path: Path,
    manifest: dict,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint = make_checkpoint(paths)
    client = FakeClient(
        counts=[1, 1],
        pages_by_attempt=[
            [[make_row("snap-oct", created="2024-10-01T10:00:00")]],
            [[make_row("snap-nov", created="2024-11-01T10:00:00")]],
        ],
    )
    original_save = Checkpoint.save
    calls = 0

    def fail_second(self, path, *, updated_at=None):
        nonlocal calls
        calls += 1
        if calls == 2:
            raise RuntimeError("simulated checkpoint failure")
        return original_save(self, path, updated_at=updated_at)

    monkeypatch.setattr(Checkpoint, "save", fail_second)

    with pytest.raises(SnapshotRunError) as exc_info:
        run_snapshot(
            client,
            checkpoint,
            paths,
            make_snapshot_plan(),
            select_fields=manifest["selected_fields"],
            now=NOW,
        )

    assert exc_info.value.result.committed is True
    assert exc_info.value.result.rows_written == 2
    assert paths.open_snapshot.exists()
    on_disk = Checkpoint.load(paths.state_dir / "checkpoint.json")
    assert on_disk is not None
    assert on_disk.snapshot_status == "in_progress"


def test_execute_backfill_records_partial_snapshot_failure(
    tmp_path: Path, manifest: dict
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint = make_checkpoint(paths)
    december = make_single_day_month(paths, date(2024, 12, 1))
    client = FakeClient(
        counts=[1, 1, 2, 2],
        pages_by_attempt=[
            [[make_row("detail", closed="2024-12-02T10:00:00")]],
            [[make_row("snap-oct", created="2024-10-01T10:00:00")]],
            [[make_row("snap-nov", created="2024-11-01T10:00:00")]],
            [[make_row("snap-nov", created="2024-11-01T10:00:00")]],
        ],
    )

    with pytest.raises(IngestError, match="reconciliation failed"):
        execute_backfill(
            client,
            checkpoint,
            paths,
            [december],
            run_id=RUN_1,
            select_fields=manifest["selected_fields"],
            started_at=NOW,
            catch_up=False,
            snapshot=make_snapshot_plan(),
        )

    assert checkpoint.snapshot_status == "in_progress"
    record = RunHistory.load(paths.state_dir / "runs.json").records[-1]
    assert record.status == "failed"
    assert record.counts["months_run"] == 1
    assert record.counts["snapshot_months_run"] == 1
    assert record.counts["snapshot_fetched_rows"] == 1
    assert record.counts["snapshot_unique_ids"] == 1
    assert record.counts["snapshot_rows_written"] == 0
    assert record.outputs == [str(december.partition_path)]
    assert record.errors and "IngestError" in record.errors[0]


def make_full_catchup_fixture(
    paths: DataPaths,
    manifest: dict,
) -> tuple[Checkpoint, list[MonthPlan], SnapshotPlan]:
    months = [
        make_single_day_month(paths, add_months(date(2024, 12, 1), offset))
        for offset in range(24)
    ]
    checkpoint = make_checkpoint(paths)
    checkpoint.mark_snapshot_complete(updated_at=NOW)
    empty = normalize_rows(
        [],
        manifest["selected_fields"],
        ingested_at=NOW,
    )
    for month in months:
        checkpoint.mark_month_complete(month.month, updated_at=NOW)
        atomic_write_parquet(empty, month.partition_path)
    snapshot = make_snapshot_plan(
        months=(),
        history_start=date(2020, 1, 1),
        detail_start=date(2024, 12, 1),
    )
    replace_snapshot(
        paths,
        empty,
        date(2024, 12, 1),
        date(2020, 1, 1),
    )
    return checkpoint, months, snapshot


def test_execute_backfill_catchup_completes_checkpoint_and_history(
    tmp_path: Path, manifest: dict
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint, months, snapshot = make_full_catchup_fixture(paths, manifest)
    client = FakeClient(
        [],
        [],
        updated_counts=[0],
        updated_pages_by_attempt=[[]],
    )

    result = execute_backfill(
        client,
        checkpoint,
        paths,
        months,
        run_id=RUN_1,
        select_fields=manifest["selected_fields"],
        started_at=NOW,
        source_updated_at=NOW,
        snapshot=snapshot,
    )

    assert result.catchup is not None
    assert result.catchup.window_start == NOW - timedelta(minutes=15)
    assert result.catchup.window_end == LATER
    assert result.catchup.expected_rows == 0
    assert checkpoint.backfill_status == "complete"
    assert checkpoint.catchup_start == NOW - timedelta(minutes=15)
    assert checkpoint.catchup_end == LATER
    assert checkpoint.incremental_watermark == LATER
    record = RunHistory.load(paths.state_dir / "runs.json").records[-1]
    assert record.status == "succeeded"
    assert record.catchup_start == NOW - timedelta(minutes=15)
    assert record.catchup_end == LATER
    assert record.counts["catchup_expected_rows"] == 0
    assert not (paths.state_dir / "pending_run.json").exists()


def test_execute_backfill_catchup_requires_snapshot_file(
    tmp_path: Path, manifest: dict
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint, months, snapshot = make_full_catchup_fixture(paths, manifest)
    paths.open_snapshot.unlink()
    client = FakeClient([], [])

    with pytest.raises(IngestError, match="snapshot file"):
        execute_backfill(
            client,
            checkpoint,
            paths,
            months,
            run_id=RUN_1,
            select_fields=manifest["selected_fields"],
            started_at=NOW,
            source_updated_at=NOW,
            snapshot=snapshot,
        )

    assert checkpoint.backfill_status != "complete"
    record = RunHistory.load(paths.state_dir / "runs.json").records[-1]
    assert record.status == "failed"
    assert record.catchup_start is not None
    assert record.catchup_end is not None
    assert not (paths.state_dir / "pending_run.json").exists()


def test_execute_backfill_records_failed_catchup_for_stale_source(
    tmp_path: Path, manifest: dict
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint, months, snapshot = make_full_catchup_fixture(paths, manifest)
    checkpoint.save(paths.state_dir / "checkpoint.json", updated_at=NOW)
    client = FakeClient([], [], catchup_end=NOW - timedelta(minutes=16))

    with pytest.raises(IngestError, match="not after catch-up start"):
        execute_backfill(
            client,
            checkpoint,
            paths,
            months,
            run_id=RUN_1,
            select_fields=manifest["selected_fields"],
            started_at=NOW,
            source_updated_at=NOW,
            snapshot=snapshot,
        )

    record = RunHistory.load(paths.state_dir / "runs.json").records[-1]
    assert record.status == "failed"
    assert record.errors == [
        "IngestError: source update time is not after catch-up start"
    ]
    assert record.catchup_start == NOW - timedelta(minutes=15)
    assert record.catchup_end == NOW - timedelta(minutes=15)
    on_disk = Checkpoint.load(paths.state_dir / "checkpoint.json")
    assert on_disk is not None
    assert on_disk.backfill_status == "in_progress"
    assert on_disk.snapshot_status == "complete"
    assert not (paths.state_dir / "pending_run.json").exists()


def mark_full_backfill_complete(checkpoint: Checkpoint) -> None:
    checkpoint.mark_catchup(
        NOW - timedelta(minutes=15),
        LATER,
        updated_at=LATER,
    )
    checkpoint.mark_incremental(LATER, RUN_1, updated_at=LATER)
    checkpoint.mark_backfill_complete(updated_at=LATER)


def test_complete_backfill_rerun_requires_snapshot(
    tmp_path: Path, manifest: dict
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint, months, snapshot = make_full_catchup_fixture(paths, manifest)
    mark_full_backfill_complete(checkpoint)
    paths.open_snapshot.unlink()
    client = FakeClient([], [])

    with pytest.raises(ValidationError, match="open snapshot"):
        execute_backfill(
            client,
            checkpoint,
            paths,
            months,
            run_id=RUN_1,
            select_fields=manifest["selected_fields"],
            started_at=LATER,
            snapshot=snapshot,
        )

    assert client.count_calls == []
    assert checkpoint.backfill_status == "complete"
    record = RunHistory.load(paths.state_dir / "runs.json").records[-1]
    assert record.status == "failed"
    assert record.errors and "ValidationError" in record.errors[0]


def test_complete_backfill_rerun_rejects_corrupt_snapshot(
    tmp_path: Path, manifest: dict
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint, months, snapshot = make_full_catchup_fixture(paths, manifest)
    mark_full_backfill_complete(checkpoint)
    paths.open_snapshot.write_bytes(b"not a parquet file")
    client = FakeClient([], [])

    with pytest.raises(ValidationError, match="open snapshot"):
        execute_backfill(
            client,
            checkpoint,
            paths,
            months,
            run_id=RUN_1,
            select_fields=manifest["selected_fields"],
            started_at=LATER,
            snapshot=snapshot,
        )

    assert client.count_calls == []
    assert checkpoint.backfill_status == "complete"
    record = RunHistory.load(paths.state_dir / "runs.json").records[-1]
    assert record.status == "failed"
    assert record.errors and "ValidationError" in record.errors[0]


def test_complete_backfill_rerun_requires_partitions(
    tmp_path: Path, manifest: dict
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint, months, snapshot = make_full_catchup_fixture(paths, manifest)
    mark_full_backfill_complete(checkpoint)
    months[0].partition_path.unlink()
    client = FakeClient([], [])

    with pytest.raises(ValidationError, match="partition"):
        execute_backfill(
            client,
            checkpoint,
            paths,
            months,
            run_id=RUN_1,
            select_fields=manifest["selected_fields"],
            started_at=LATER,
            snapshot=snapshot,
        )

    assert client.count_calls == []
    assert checkpoint.backfill_status == "complete"
    record = RunHistory.load(paths.state_dir / "runs.json").records[-1]
    assert record.status == "failed"
    assert record.errors and "ValidationError" in record.errors[0]


def test_execute_backfill_catchup_failure_keeps_checkpoint_incomplete(
    tmp_path: Path, manifest: dict
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint, months, snapshot = make_full_catchup_fixture(paths, manifest)
    client = FakeClient(
        [],
        [],
        updated_counts=[2, 2],
        updated_pages_by_attempt=[
            [[make_row("catchup", created="2026-11-15T10:00:00")]],
            [[make_row("catchup", created="2026-11-15T10:00:00")]],
        ],
    )

    with pytest.raises(IngestError, match="reconciliation failed"):
        execute_backfill(
            client,
            checkpoint,
            paths,
            months,
            run_id=RUN_1,
            select_fields=manifest["selected_fields"],
            started_at=NOW,
            source_updated_at=NOW,
            snapshot=snapshot,
        )

    assert checkpoint.backfill_status != "complete"
    assert checkpoint.incremental_watermark is None
    record = RunHistory.load(paths.state_dir / "runs.json").records[-1]
    assert record.status == "failed"
    assert record.counts["catchup_expected_rows"] == 2
    assert record.counts["catchup_fetched_rows"] == 1
    assert not (paths.state_dir / "pending_run.json").exists()


def test_execute_backfill_rejects_partial_full_shape_before_fetch(
    tmp_path: Path, manifest: dict
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint = make_checkpoint(paths)
    december = make_single_day_month(paths, date(2024, 12, 1))
    client = FakeClient([], [])

    with pytest.raises(ValueError, match="exactly 24"):
        execute_backfill(
            client,
            checkpoint,
            paths,
            [december],
            run_id=RUN_1,
            select_fields=manifest["selected_fields"],
            started_at=NOW,
            snapshot=make_snapshot_plan(
                history_start=date(2020, 1, 1),
                months=(),
            ),
        )

    assert client.count_calls == []
    assert checkpoint.completed_months == []
    assert not (paths.state_dir / "runs.json").exists()


def test_execute_backfill_reports_catchup_checkpoint_save_failure(
    tmp_path: Path,
    manifest: dict,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint, months, snapshot = make_full_catchup_fixture(paths, manifest)
    client = FakeClient(
        [],
        [],
        updated_counts=[0],
        updated_pages_by_attempt=[[]],
    )

    def failing_save(self, path, *, updated_at=None):
        raise OSError("checkpoint unavailable")

    monkeypatch.setattr(Checkpoint, "save", failing_save)
    with pytest.raises(OSError, match="checkpoint unavailable"):
        execute_backfill(
            client,
            checkpoint,
            paths,
            months,
            run_id=RUN_1,
            select_fields=manifest["selected_fields"],
            started_at=NOW,
            source_updated_at=NOW,
            snapshot=snapshot,
        )

    record = RunHistory.load(paths.state_dir / "runs.json").records[-1]
    assert record.status == "failed"
    assert record.catchup_end == LATER
    assert not (paths.state_dir / "pending_run.json").exists()


def test_execute_backfill_recovers_pending_success_record(
    tmp_path: Path,
    manifest: dict,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths = DataPaths(tmp_path / "data")
    checkpoint, months, snapshot = make_full_catchup_fixture(paths, manifest)
    client = FakeClient(
        [],
        [],
        updated_counts=[0],
        updated_pages_by_attempt=[[]],
    )
    original_save = RunHistory.save
    failures = {"remaining": 2}

    def failing_save(self, path):
        if (
            failures["remaining"]
            and self.records
            and self.records[-1].status == "succeeded"
        ):
            failures["remaining"] -= 1
            raise OSError("history unavailable")
        return original_save(self, path)

    monkeypatch.setattr(RunHistory, "save", failing_save)
    with pytest.raises(OSError, match="history unavailable"):
        execute_backfill(
            client,
            checkpoint,
            paths,
            months,
            run_id=RUN_1,
            select_fields=manifest["selected_fields"],
            started_at=NOW,
            source_updated_at=NOW,
            snapshot=snapshot,
        )
    pending_path = paths.state_dir / "pending_run.json"
    assert pending_path.exists()
    assert checkpoint.backfill_status == "complete"

    monkeypatch.setattr(RunHistory, "save", original_save)
    client.counts = []
    client.updated_counts = []
    client.updated_pages_by_attempt = []
    execute_backfill(
        client,
        checkpoint,
        paths,
        months,
        run_id=RUN_2,
        select_fields=manifest["selected_fields"],
        started_at=LATER,
        source_updated_at=LATER,
        snapshot=snapshot,
    )

    assert not pending_path.exists()
    records = RunHistory.load(paths.state_dir / "runs.json").records
    assert [record.run_id for record in records] == [RUN_1, RUN_2]
    assert records[0].status == "succeeded"
    assert records[0].catchup_end == LATER
