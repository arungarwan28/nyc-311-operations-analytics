from __future__ import annotations

import json
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pytest

from nyc311 import checkpoint as checkpoint_module
from nyc311.checkpoint import (
    Checkpoint,
    RunHistory,
    RunRecord,
    new_run_id,
)
from nyc311.errors import CheckpointError

NOW = datetime(2026, 11, 30, 12, 0, tzinfo=timezone.utc)
LATER = datetime(2026, 11, 30, 13, 0, tzinfo=timezone.utc)


def new_checkpoint() -> Checkpoint:
    return Checkpoint.new(
        dataset_id="erm2-nwe9",
        schema_hash="d7f1dc200762",
        detail_start=date(2024, 12, 1),
        created_at=NOW,
    )


def new_record(run_id: str = "run-1") -> RunRecord:
    return RunRecord(
        run_id=run_id,
        command="backfill",
        status="succeeded",
        started_at=NOW,
        finished_at=LATER,
        counts={"rows_in": 10, "rows_out": 9},
    )


def test_checkpoint_roundtrips_atomically(tmp_path: Path) -> None:
    path = tmp_path / "state" / "checkpoint.json"
    checkpoint = new_checkpoint()
    checkpoint.mark_month_complete(date(2024, 12, 1), updated_at=LATER)
    checkpoint.mark_snapshot_complete(updated_at=LATER)
    checkpoint.save(path, updated_at=LATER)

    loaded = Checkpoint.load(path)

    assert loaded == checkpoint
    assert loaded is not None
    assert loaded.completed_months == ["2024-12"]
    assert loaded.snapshot_status == "complete"
    assert loaded.updated_at == LATER
    assert not list(path.parent.glob("*.tmp"))


def test_missing_checkpoint_returns_none(tmp_path: Path) -> None:
    assert Checkpoint.load(tmp_path / "missing.json") is None


def test_checkpoint_requires_matching_identity(tmp_path: Path) -> None:
    checkpoint = new_checkpoint()

    checkpoint.require_compatible(
        dataset_id="erm2-nwe9",
        schema_hash="d7f1dc200762",
        detail_start=date(2024, 12, 1),
    )
    with pytest.raises(CheckpointError, match="does not match"):
        checkpoint.require_compatible(
            dataset_id="other-dataset",
            schema_hash="d7f1dc200762",
            detail_start=date(2024, 12, 1),
        )


def test_checkpoint_rejects_invalid_month_start() -> None:
    with pytest.raises(CheckpointError, match="first day"):
        Checkpoint.new(
            dataset_id="erm2-nwe9",
            schema_hash="hash",
            detail_start=date(2024, 12, 2),
        )


def test_checkpoint_marks_months_without_duplicates() -> None:
    checkpoint = new_checkpoint()

    checkpoint.mark_month_complete(date(2024, 12, 1), updated_at=LATER)
    checkpoint.mark_month_complete(date(2024, 12, 1), updated_at=LATER)

    assert checkpoint.completed_months == ["2024-12"]
    assert checkpoint.backfill_status == "in_progress"
    assert checkpoint.updated_at == LATER


def test_checkpoint_records_catchup_and_incremental_state() -> None:
    checkpoint = new_checkpoint()
    catchup_start = datetime(2026, 11, 30, 10, tzinfo=timezone.utc)
    catchup_end = datetime(2026, 11, 30, 11, tzinfo=timezone.utc)

    checkpoint.mark_catchup(catchup_start, catchup_end, updated_at=LATER)
    checkpoint.mark_incremental(catchup_end, "run-9", updated_at=LATER)

    assert checkpoint.catchup_start == catchup_start
    assert checkpoint.catchup_end == catchup_end
    assert checkpoint.incremental_watermark == catchup_end
    assert checkpoint.last_successful_run_id == "run-9"


def test_checkpoint_rejects_corrupt_json(tmp_path: Path) -> None:
    path = tmp_path / "checkpoint.json"
    path.write_text("{not-json", encoding="utf-8")

    with pytest.raises(CheckpointError, match="Could not read"):
        Checkpoint.load(path)


def test_checkpoint_rejects_duplicate_completed_months() -> None:
    checkpoint = new_checkpoint()
    checkpoint.completed_months = ["2024-12", "2024-12"]

    with pytest.raises(CheckpointError, match="duplicates"):
        checkpoint.validate()


def test_checkpoint_rejects_updated_before_created() -> None:
    checkpoint = new_checkpoint()
    checkpoint.updated_at = NOW - timedelta(seconds=1)

    with pytest.raises(CheckpointError, match="updated_at"):
        checkpoint.validate()


def test_checkpoint_rejects_mid_month_completion() -> None:
    checkpoint = new_checkpoint()

    with pytest.raises(CheckpointError, match="first day"):
        checkpoint.mark_month_complete(date(2024, 12, 15), updated_at=LATER)


def test_checkpoint_rejects_month_before_detail_start() -> None:
    checkpoint = new_checkpoint()

    with pytest.raises(CheckpointError, match="before detail_start"):
        checkpoint.mark_month_complete(date(2024, 11, 1), updated_at=LATER)


def test_checkpoint_rejects_future_month_completion() -> None:
    checkpoint = new_checkpoint()

    with pytest.raises(CheckpointError, match="after the checkpoint update"):
        checkpoint.mark_month_complete(date(2030, 1, 1), updated_at=LATER)


@pytest.mark.parametrize("month", ["2024-11", "2030-01"])
def test_checkpoint_rejects_out_of_range_loaded_month(month: str) -> None:
    checkpoint = new_checkpoint()
    checkpoint.completed_months = [month]

    with pytest.raises(CheckpointError):
        checkpoint.validate()


def test_checkpoint_marks_backfill_complete() -> None:
    checkpoint = new_checkpoint()

    with pytest.raises(CheckpointError, match="without completed months"):
        checkpoint.mark_backfill_complete(updated_at=LATER)

    checkpoint.mark_month_complete(date(2024, 12, 1), updated_at=LATER)
    checkpoint.mark_snapshot_complete(updated_at=LATER)
    checkpoint.mark_catchup(NOW, LATER, updated_at=LATER)
    checkpoint.mark_incremental(LATER, "run-9", updated_at=LATER)
    checkpoint.mark_backfill_complete(updated_at=LATER)

    assert checkpoint.backfill_status == "complete"
    assert checkpoint.completed_months == ["2024-12"]
    assert checkpoint.catchup_start == NOW
    assert checkpoint.catchup_end == LATER
    assert checkpoint.incremental_watermark == LATER


def test_checkpoint_rejects_non_utf8_file(tmp_path: Path) -> None:
    path = tmp_path / "checkpoint.json"
    path.write_bytes(b"\xff\xfe\x00")

    with pytest.raises(CheckpointError, match="Could not read"):
        Checkpoint.load(path)


def test_checkpoint_save_failure_keeps_previous_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "checkpoint.json"
    checkpoint = new_checkpoint()
    checkpoint.save(path, updated_at=NOW)
    old_bytes = path.read_bytes()

    def fail_dump(*args, **kwargs):
        raise RuntimeError("simulated checkpoint write failure")

    monkeypatch.setattr(checkpoint_module.json, "dump", fail_dump)
    checkpoint.mark_snapshot_complete(updated_at=LATER)

    with pytest.raises(RuntimeError, match="simulated"):
        checkpoint.save(path, updated_at=LATER)

    assert path.read_bytes() == old_bytes
    assert not list(path.parent.glob("*.tmp"))


def test_run_history_roundtrips_and_bounds_to_100(tmp_path: Path) -> None:
    path = tmp_path / "state" / "runs.json"
    history = RunHistory()
    for index in range(101):
        history.append(new_record(f"run-{index}"))
    history.save(path)

    loaded = RunHistory.load(path)

    assert len(loaded.records) == 100
    assert loaded.records[0].run_id == "run-1"
    assert loaded.records[-1].run_id == "run-100"
    assert loaded.records[0].counts == {"rows_in": 10, "rows_out": 9}


def test_run_history_missing_file_is_empty(tmp_path: Path) -> None:
    assert RunHistory.load(tmp_path / "missing.json").records == []


def test_run_history_rejects_oversized_direct_construction() -> None:
    history = RunHistory(
        records=[new_record(f"run-{index}") for index in range(101)]
    )

    with pytest.raises(CheckpointError, match="limited to 100"):
        history.validate()


def test_run_history_rejects_duplicate_run_id() -> None:
    history = RunHistory()
    history.append(new_record("run-1"))

    with pytest.raises(CheckpointError, match="Duplicate run_id"):
        history.append(new_record("run-1"))


def test_run_record_rejects_running_record_with_finish() -> None:
    with pytest.raises(CheckpointError, match="running"):
        RunRecord(
            run_id="run-1",
            command="backfill",
            status="running",
            started_at=NOW,
            finished_at=LATER,
        )


def test_run_history_rejects_malformed_json(tmp_path: Path) -> None:
    path = tmp_path / "runs.json"
    path.write_text('{"not": "a list"}', encoding="utf-8")

    with pytest.raises(CheckpointError, match="JSON array"):
        RunHistory.load(path)


def test_run_history_rejects_duplicate_ids_on_load(tmp_path: Path) -> None:
    path = tmp_path / "runs.json"
    record = new_record("run-1").to_dict()
    path.write_text(json.dumps([record, record]), encoding="utf-8")

    with pytest.raises(CheckpointError, match="Duplicate run_id"):
        RunHistory.load(path)


@pytest.mark.parametrize("field", ["counts", "warnings", "errors", "outputs"])
def test_run_record_rejects_malformed_optional_fields(
    tmp_path: Path, field: str
) -> None:
    path = tmp_path / "runs.json"
    record = new_record("run-1").to_dict()
    record[field] = "" if field != "counts" else []
    path.write_text(json.dumps([record]), encoding="utf-8")

    with pytest.raises(CheckpointError):
        RunHistory.load(path)


def test_new_run_id_is_utc_and_unique() -> None:
    ids = {new_run_id(now=NOW) for _ in range(20)}

    assert len(ids) == 20
    assert all(
        checkpoint_module.RUN_ID_PATTERN.fullmatch(value) for value in ids
    )


def test_new_run_id_avoids_existing_ids(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tokens = iter(["aaaaaaaa", "bbbbbbbb"])
    monkeypatch.setattr(
        checkpoint_module.secrets, "token_hex", lambda size: next(tokens)
    )

    run_id = new_run_id(
        now=NOW,
        existing={"20261130T120000Z-aaaaaaaa"},
    )

    assert run_id == "20261130T120000Z-bbbbbbbb"


def test_new_run_id_gives_up_after_collisions(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        checkpoint_module.secrets, "token_hex", lambda size: "aaaaaaaa"
    )

    with pytest.raises(CheckpointError, match="unique run id"):
        new_run_id(
            now=NOW,
            existing={"20261130T120000Z-aaaaaaaa"},
        )


def test_new_run_id_rejects_naive_now() -> None:
    with pytest.raises(CheckpointError, match="timezone-aware"):
        new_run_id(now=datetime(2026, 11, 30, 12))


def test_checkpoint_rejects_backfill_started_after_update() -> None:
    with pytest.raises(CheckpointError, match="after updated_at"):
        Checkpoint.new(
            dataset_id="erm2-nwe9",
            schema_hash="d7f1dc200762",
            detail_start=date(2024, 12, 1),
            created_at=NOW,
            backfill_started_at=LATER,
        )


def test_checkpoint_backfill_started_at_defaults_to_none() -> None:
    assert new_checkpoint().backfill_started_at is None


def test_checkpoint_roundtrips_backfill_started_at(tmp_path: Path) -> None:
    path = tmp_path / "checkpoint.json"
    checkpoint = Checkpoint.new(
        dataset_id="erm2-nwe9",
        schema_hash="d7f1dc200762",
        detail_start=date(2024, 12, 1),
        created_at=NOW,
        backfill_started_at=NOW,
    )
    checkpoint.save(path, updated_at=NOW)

    loaded = Checkpoint.load(path)

    assert loaded is not None
    assert loaded.backfill_started_at == NOW


def test_checkpoint_loads_payload_without_backfill_started_at(
    tmp_path: Path,
) -> None:
    path = tmp_path / "checkpoint.json"
    payload = new_checkpoint().to_dict()
    payload.pop("backfill_started_at")
    path.write_text(json.dumps(payload), encoding="utf-8")

    loaded = Checkpoint.load(path)

    assert loaded is not None
    assert loaded.backfill_started_at is None


def test_checkpoint_rejects_naive_backfill_started_at() -> None:
    with pytest.raises(CheckpointError, match="backfill_started_at"):
        Checkpoint.new(
            dataset_id="erm2-nwe9",
            schema_hash="d7f1dc200762",
            detail_start=date(2024, 12, 1),
            backfill_started_at=datetime(2026, 11, 30, 12),
        )


def test_checkpoint_load_rejects_complete_without_snapshot() -> None:
    checkpoint = new_checkpoint()
    checkpoint.mark_month_complete(date(2024, 12, 1), updated_at=LATER)
    checkpoint.mark_snapshot_complete(updated_at=LATER)
    checkpoint.mark_catchup(NOW, LATER, updated_at=LATER)
    checkpoint.mark_incremental(LATER, "run-9", updated_at=LATER)
    checkpoint.mark_backfill_complete(updated_at=LATER)
    payload = checkpoint.to_dict()
    payload["snapshot_status"] = "in_progress"

    with pytest.raises(CheckpointError, match="complete snapshot"):
        Checkpoint.from_dict(payload)


def test_checkpoint_load_rejects_complete_without_watermark() -> None:
    checkpoint = new_checkpoint()
    checkpoint.mark_month_complete(date(2024, 12, 1), updated_at=LATER)
    checkpoint.mark_snapshot_complete(updated_at=LATER)
    checkpoint.mark_catchup(NOW, LATER, updated_at=LATER)
    checkpoint.mark_incremental(LATER, "run-9", updated_at=LATER)
    checkpoint.mark_backfill_complete(updated_at=LATER)
    payload = checkpoint.to_dict()
    payload["incremental_watermark"] = None

    with pytest.raises(CheckpointError, match="incremental watermark"):
        Checkpoint.from_dict(payload)


def test_complete_checkpoint_accepts_an_advanced_watermark() -> None:
    checkpoint = new_checkpoint()
    checkpoint.mark_month_complete(date(2024, 12, 1), updated_at=LATER)
    checkpoint.mark_snapshot_complete(updated_at=LATER)
    checkpoint.mark_catchup(NOW, LATER, updated_at=LATER)
    checkpoint.mark_incremental(LATER, "run-9", updated_at=LATER)
    checkpoint.mark_backfill_complete(updated_at=LATER)

    advanced = LATER + timedelta(hours=1)
    checkpoint.mark_incremental(advanced, "run-10", updated_at=advanced)
    checkpoint.validate()

    assert checkpoint.incremental_watermark == advanced
    assert checkpoint.last_successful_run_id == "run-10"


def test_complete_checkpoint_rejects_a_watermark_before_catchup_end() -> None:
    checkpoint = new_checkpoint()
    checkpoint.mark_month_complete(date(2024, 12, 1), updated_at=LATER)
    checkpoint.mark_snapshot_complete(updated_at=LATER)
    checkpoint.mark_catchup(NOW, LATER, updated_at=LATER)
    checkpoint.mark_incremental(LATER, "run-9", updated_at=LATER)
    checkpoint.mark_backfill_complete(updated_at=LATER)
    checkpoint.incremental_watermark = NOW

    with pytest.raises(CheckpointError, match="before catchup_end"):
        checkpoint.validate()


def test_mark_incremental_rejects_a_backward_watermark() -> None:
    checkpoint = new_checkpoint()
    checkpoint.mark_catchup(NOW, LATER, updated_at=LATER)
    checkpoint.mark_incremental(LATER, "run-9", updated_at=LATER)

    with pytest.raises(CheckpointError, match="backward"):
        checkpoint.mark_incremental(
            LATER - timedelta(minutes=1),
            "run-10",
            updated_at=LATER,
        )


def test_mark_incremental_allows_an_equal_watermark() -> None:
    checkpoint = new_checkpoint()
    checkpoint.mark_catchup(NOW, LATER, updated_at=LATER)
    checkpoint.mark_incremental(LATER, "run-9", updated_at=LATER)

    checkpoint.mark_incremental(LATER, "run-10", updated_at=LATER)

    assert checkpoint.last_successful_run_id == "run-10"
