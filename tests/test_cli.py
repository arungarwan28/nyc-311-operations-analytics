from __future__ import annotations

import json
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest

from nyc311 import cli
from nyc311.backfill_run import BackfillResult, initialize_checkpoint
from nyc311.checkpoint import Checkpoint
from nyc311.errors import IngestError
from nyc311.marts import build_monthly_volume
from nyc311.paths import DataPaths
from nyc311.store import replace_snapshot, upsert_partition
from nyc311.validate import clean_page, normalize_rows


class EmptyClient:
    def __init__(self, settings) -> None:
        self.settings = settings

    def count_created_window(self, start, end, *, open_only=False) -> int:
        return 0

    def metadata(self) -> dict:
        return {
            "rowsUpdatedAt": int(
                (datetime.now(timezone.utc) + timedelta(hours=1)).timestamp()
            )
        }

    def source_updated_at(self, metadata) -> datetime:
        rows_updated_at = metadata.get("rowsUpdatedAt")
        if rows_updated_at is not None:
            return datetime.fromtimestamp(rows_updated_at, tz=timezone.utc)
        return datetime(2026, 11, 30, 12, tzinfo=timezone.utc)

    def latest_updated_at(self) -> datetime | None:
        return None

    def count_open_before(self, cutoff: datetime) -> int:
        return 0

    def count_updated_window(self, start: datetime, end: datetime) -> int:
        return 0

    def iter_updated_window(self, *args, **kwargs):
        return iter(())

    def iter_created_window(
        self,
        start,
        end,
        select_fields,
        *,
        page_size=50_000,
        **kwargs,
    ):
        return iter(())


def contract_ok() -> SimpleNamespace:
    return SimpleNamespace(
        metadata={},
        schema=SimpleNamespace(ok=True, schema_hash="hash", errors=[]),
        system=SimpleNamespace(ok=True, errors=[]),
    )


def test_verify_window_parser_rejects_naive_timestamp() -> None:
    parser = cli.build_parser()

    with pytest.raises(SystemExit):
        parser.parse_args(
            [
                "verify-window",
                "--start",
                "2026-11-30T00:00:00",
                "--end",
                "2026-11-30T00:00:01+00:00",
            ]
        )


def test_verify_window_parser_accepts_utc_z_timestamp() -> None:
    parser = cli.build_parser()
    args = parser.parse_args(
        [
            "verify-window",
            "--start",
            "2026-11-30T00:00:00Z",
            "--end",
            "2026-11-30T00:00:01Z",
        ]
    )

    assert args.start.tzinfo is not None
    assert args.end.tzinfo is not None


def test_verify_window_ok_exits_zero(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cli, "verify_window", lambda *args, **kwargs: {"ok": True})

    exit_code = cli.main(
        [
            "verify-window",
            "--start",
            "2026-11-30T00:00:00Z",
            "--end",
            "2026-11-30T00:00:01Z",
        ]
    )

    assert exit_code == 0


def test_verify_window_failure_exits_one(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cli, "verify_window", lambda *args, **kwargs: {"ok": False})

    exit_code = cli.main(
        [
            "verify-window",
            "--start",
            "2026-11-30T00:00:00Z",
            "--end",
            "2026-11-30T00:00:01Z",
        ]
    )

    assert exit_code == 1


def test_backfill_dry_run_prints_plan_without_writes(
    tmp_path, capsys: pytest.CaptureFixture[str]
) -> None:
    data_dir = tmp_path / "data"

    exit_code = cli.main(
        [
            "backfill",
            "--dry-run",
            "--as-of",
            "2026-11-30",
            "--months",
            "2",
            "--data-dir",
            str(data_dir),
        ]
    )

    payload = json.loads(capsys.readouterr().out)
    assert exit_code == 0
    assert payload["mode"] == "dry_run"
    assert payload["writes"] is False
    assert payload["month_count"] == 2
    assert not data_dir.exists()


def test_backfill_live_builds_snapshot_by_default(
    tmp_path,
    manifest: dict,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    data_dir = tmp_path / "data"
    monkeypatch.setattr(cli, "SocrataClient", EmptyClient)
    monkeypatch.setattr(cli, "load_manifest", lambda: manifest)
    monkeypatch.setattr(cli, "verify_contract", lambda *args: contract_ok())

    exit_code = cli.main(
        [
            "backfill",
            "--as-of",
            "2026-11-30",
            "--months",
            "24",
            "--data-dir",
            str(data_dir),
        ]
    )

    payload = json.loads(capsys.readouterr().out)
    assert exit_code == 0
    assert payload["snapshot_status"] == "complete"
    assert payload["backfill_status"] == "complete"
    assert payload["catchup_status"] == "complete"
    assert payload["incremental_watermark"] is not None
    assert payload["snapshot_months_run"] == 59
    assert payload["snapshot_rows_written"] == 0
    assert Path(payload["snapshot_path"]).exists()
    checkpoint = json.loads(
        Path(payload["checkpoint_path"]).read_text(encoding="utf-8")
    )
    assert checkpoint["snapshot_status"] == "complete"
    runs = json.loads(Path(payload["runs_path"]).read_text(encoding="utf-8"))
    assert runs[-1]["status"] == "succeeded"
    assert runs[-1]["counts"]["snapshot_months_planned"] == 59
    assert runs[-1]["counts"]["snapshot_months_run"] == 59
    assert runs[-1]["counts"]["catchup_expected_rows"] == 0
    assert str(Path(payload["snapshot_path"])) in runs[-1]["outputs"]


def test_backfill_live_rejects_partial_full_window(
    tmp_path,
    manifest: dict,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    data_dir = tmp_path / "data"
    monkeypatch.setattr(cli, "SocrataClient", EmptyClient)
    monkeypatch.setattr(cli, "load_manifest", lambda: manifest)
    monkeypatch.setattr(cli, "verify_contract", lambda *args: contract_ok())

    exit_code = cli.main(
        [
            "backfill",
            "--as-of",
            "2026-11-30",
            "--months",
            "1",
            "--data-dir",
            str(data_dir),
        ]
    )

    assert exit_code == 2
    assert not data_dir.exists()


def test_backfill_invalid_months_exits_two(
    tmp_path, capsys: pytest.CaptureFixture[str]
) -> None:
    exit_code = cli.main(
        [
            "backfill",
            "--dry-run",
            "--as-of",
            "2026-11-30",
            "--months",
            "0",
            "--data-dir",
            str(tmp_path / "data"),
        ]
    )

    assert exit_code == 2
    assert not (tmp_path / "data").exists()


def test_backfill_parser_rejects_invalid_as_of() -> None:
    parser = cli.build_parser()

    with pytest.raises(SystemExit):
        parser.parse_args(
            ["backfill", "--dry-run", "--as-of", "not-a-date"]
        )


def test_backfill_parser_rejects_invalid_page_size() -> None:
    parser = cli.build_parser()

    for value in ("0", "50001", "abc"):
        with pytest.raises(SystemExit):
            parser.parse_args(
                ["backfill", "--dry-run", "--page-size", value]
            )


def test_backfill_live_runs_and_records_history(
    tmp_path,
    manifest: dict,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    data_dir = tmp_path / "data"
    monkeypatch.setattr(cli, "SocrataClient", EmptyClient)
    monkeypatch.setattr(cli, "load_manifest", lambda: manifest)
    monkeypatch.setattr(cli, "verify_contract", lambda *args: contract_ok())

    exit_code = cli.main(
        [
            "backfill",
            "--as-of",
            "2026-11-30",
            "--months",
            "1",
            "--skip-open-snapshot",
            "--page-size",
            "1000",
            "--data-dir",
            str(data_dir),
        ]
    )

    payload = json.loads(capsys.readouterr().out)
    assert exit_code == 0
    assert payload["mode"] == "live"
    assert payload["months_run"] == ["2026-11"]
    assert payload["months_skipped"] == []
    assert payload["rows_written"] == 0
    assert payload["snapshot_status"] == "not_started"
    assert payload["checkpoint_path"] == str(
        data_dir / "state" / "checkpoint.json"
    )
    checkpoint = json.loads(
        Path(payload["checkpoint_path"]).read_text(encoding="utf-8")
    )
    assert checkpoint["completed_months"] == ["2026-11"]
    runs = json.loads(Path(payload["runs_path"]).read_text(encoding="utf-8"))
    assert runs[-1]["status"] == "succeeded"
    assert runs[-1]["counts"]["months_run"] == 1
    assert runs[-1]["source_updated_at"] == "2026-11-30T12:00:00+00:00"
    assert runs[-1]["window_start"] is not None
    assert runs[-1]["window_end"] is not None


def test_backfill_live_forwards_page_size(
    tmp_path,
    manifest: dict,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    data_dir = tmp_path / "data"
    seen: dict = {}

    def capture(*args, **kwargs) -> BackfillResult:
        seen.update(kwargs)
        return BackfillResult(
            run_id="20261130T120000Z-aaaaaaaa",
            completed=(),
            skipped=(),
            warnings=(),
        )

    monkeypatch.setattr(cli, "SocrataClient", EmptyClient)
    monkeypatch.setattr(cli, "load_manifest", lambda: manifest)
    monkeypatch.setattr(cli, "verify_contract", lambda *args: contract_ok())
    monkeypatch.setattr(cli, "execute_backfill", capture)

    exit_code = cli.main(
        [
            "backfill",
            "--as-of",
            "2026-11-30",
            "--months",
            "1",
            "--skip-open-snapshot",
            "--page-size",
            "1234",
            "--data-dir",
            str(data_dir),
        ]
    )

    capsys.readouterr()
    assert exit_code == 0
    assert seen["page_size"] == 1234


def test_backfill_live_contract_failure_exits_one(
    tmp_path, monkeypatch: pytest.MonkeyPatch
) -> None:
    data_dir = tmp_path / "data"
    monkeypatch.setattr(cli, "SocrataClient", EmptyClient)
    monkeypatch.setattr(cli, "load_manifest", lambda: {})
    monkeypatch.setattr(
        cli,
        "verify_contract",
        lambda *args: SimpleNamespace(
            schema=SimpleNamespace(
                ok=False, schema_hash="", errors=["schema drift"]
            ),
            system=SimpleNamespace(ok=True, errors=[]),
        ),
    )

    exit_code = cli.main(
        [
            "backfill",
            "--as-of",
            "2026-11-30",
            "--months",
            "1",
            "--skip-open-snapshot",
            "--data-dir",
            str(data_dir),
        ]
    )

    assert exit_code == 1
    assert not data_dir.exists()


def test_backfill_live_failure_exits_one(
    tmp_path, manifest: dict, monkeypatch: pytest.MonkeyPatch
) -> None:
    data_dir = tmp_path / "data"
    monkeypatch.setattr(cli, "SocrataClient", EmptyClient)
    monkeypatch.setattr(cli, "load_manifest", lambda: manifest)
    monkeypatch.setattr(cli, "verify_contract", lambda *args: contract_ok())

    def fail(*args, **kwargs):
        raise IngestError("source unavailable")

    monkeypatch.setattr(cli, "execute_backfill", fail)

    exit_code = cli.main(
        [
            "backfill",
            "--as-of",
            "2026-11-30",
            "--months",
            "1",
            "--skip-open-snapshot",
            "--data-dir",
            str(data_dir),
        ]
    )

    assert exit_code == 1


def test_show_config_reports_planned_data_dir(
    tmp_path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("NYC311_DATA_DIR", str(tmp_path / "custom-data"))

    exit_code = cli.main(["show-config"])

    payload = json.loads(capsys.readouterr().out)
    assert exit_code == 0
    assert payload["data_dir"] == str(tmp_path / "custom-data")


CLI_NOW = datetime(2026, 12, 3, 12, tzinfo=timezone.utc)


def complete_store(tmp_path, manifest: dict, sample_rows: list[dict]) -> DataPaths:
    paths = DataPaths(tmp_path / "data")
    checkpoint = initialize_checkpoint(
        paths,
        dataset_id="erm2-nwe9",
        schema_hash="hash",
        detail_start=date(2024, 12, 1),
        run_started_at=CLI_NOW,
    )
    checkpoint.mark_month_complete(date(2024, 12, 1), updated_at=CLI_NOW)
    checkpoint.mark_snapshot_complete(updated_at=CLI_NOW)
    checkpoint.mark_catchup(
        CLI_NOW - timedelta(hours=2),
        CLI_NOW - timedelta(hours=1),
        updated_at=CLI_NOW,
    )
    checkpoint.mark_incremental(
        CLI_NOW - timedelta(hours=1),
        "backfill-run",
        updated_at=CLI_NOW,
    )
    checkpoint.mark_backfill_complete(updated_at=CLI_NOW)
    checkpoint.save(paths.state_dir / "checkpoint.json")

    snapshot = normalize_rows(
        [],
        manifest["selected_fields"],
        ingested_at=CLI_NOW,
    )
    replace_snapshot(paths, snapshot, date(2024, 12, 1), date(2020, 1, 1))

    row = dict(sample_rows[0])
    row.update(
        {
            "unique_key": "cli-1",
            ":id": "cli-1",
            ":updated_at": "2026-11-02T00:00:00.000",
            "created_date": "2026-11-02T10:00:00",
            "closed_date": "2026-11-03T10:00:00",
            "resolution_action_updated_date": "2026-11-03T10:00:00",
        }
    )
    detail, detail_result = clean_page(
        [row],
        manifest["selected_fields"],
        ingested_at=CLI_NOW,
    )
    assert detail_result.ok, detail_result.errors
    upsert_partition(paths, date(2026, 11, 1), detail)
    build_monthly_volume(paths, built_at=CLI_NOW)
    return paths


def test_status_on_empty_store_exits_one_without_writing(
    tmp_path, capsys: pytest.CaptureFixture[str]
) -> None:
    data_dir = tmp_path / "data"

    exit_code = cli.main(["status", "--data-dir", str(data_dir)])

    payload = json.loads(capsys.readouterr().out)
    assert exit_code == 1
    assert payload["checkpoint_found"] is False
    assert payload["partition_count"] == 0
    assert payload["mart"]["found"] is False
    assert payload["validation"]["ok"] is False
    assert not data_dir.exists()


def test_status_on_complete_store_exits_zero(
    tmp_path,
    manifest: dict,
    sample_rows: list[dict],
    capsys: pytest.CaptureFixture[str],
) -> None:
    paths = complete_store(tmp_path, manifest, sample_rows)

    exit_code = cli.main(["status", "--data-dir", str(paths.root)])

    payload = json.loads(capsys.readouterr().out)
    assert exit_code == 0
    assert payload["checkpoint_found"] is True
    assert payload["backfill_status"] == "complete"
    assert payload["partition_count"] == 1
    assert payload["partition_rows"] == 1
    assert payload["mart"]["found"] is True
    assert payload["mart"]["rows"] == 1
    assert payload["validation"]["ok"] is True
    assert not (paths.state_dir / "runs.json").exists()


def test_update_without_checkpoint_exits_one(tmp_path) -> None:
    exit_code = cli.main(["update", "--data-dir", str(tmp_path / "data")])

    assert exit_code == 1


def test_update_dry_run_prints_window_without_writing(
    tmp_path,
    manifest: dict,
    sample_rows: list[dict],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    paths = complete_store(tmp_path, manifest, sample_rows)
    monkeypatch.setattr(cli, "SocrataClient", EmptyClient)
    monkeypatch.setattr(cli, "load_manifest", lambda: manifest)
    monkeypatch.setattr(cli, "verify_contract", lambda *args: contract_ok())

    exit_code = cli.main(
        ["update", "--dry-run", "--data-dir", str(paths.root)]
    )

    payload = json.loads(capsys.readouterr().out)
    assert exit_code == 0
    assert payload["mode"] == "dry_run"
    assert payload["writes"] is False
    assert payload["window_start"] is not None
    assert payload["window_end"] is not None
    assert payload["raw_retention_days"] == 60
    assert not paths.raw_increments.exists()
    assert not (paths.state_dir / "runs.json").exists()


def test_update_live_forwards_page_size_and_retention(
    tmp_path,
    manifest: dict,
    sample_rows: list[dict],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    paths = complete_store(tmp_path, manifest, sample_rows)
    seen: dict = {}

    def capture(*args, **kwargs):
        seen.update(kwargs)
        return SimpleNamespace(
            run_id="20261203T120000Z-aaaaaaaa",
            window_start=CLI_NOW - timedelta(hours=1),
            window_end=CLI_NOW,
            watermark=CLI_NOW,
            expected_rows=0,
            fetched_rows=0,
            unique_ids=0,
            duplicates_removed=0,
            partitions=(),
            snapshot_after=0,
            quarantined=0,
            raw_path=None,
            mart=SimpleNamespace(path=paths.mart_dir / "monthly_volume.parquet", rows=1),
            store=SimpleNamespace(ok=True),
            warnings=(),
        )

    monkeypatch.setattr(cli, "SocrataClient", EmptyClient)
    monkeypatch.setattr(cli, "load_manifest", lambda: manifest)
    monkeypatch.setattr(cli, "verify_contract", lambda *args: contract_ok())
    monkeypatch.setattr(cli, "run_update", capture)

    exit_code = cli.main(
        [
            "update",
            "--page-size",
            "1234",
            "--raw-retention-days",
            "7",
            "--data-dir",
            str(paths.root),
        ]
    )

    payload = json.loads(capsys.readouterr().out)
    assert exit_code == 0
    assert seen["page_size"] == 1234
    assert seen["raw_retention_days"] == 7
    assert seen["overlap_minutes"] == 15
    assert payload["mode"] == "live"
    assert payload["mart_rows"] == 1


def test_update_parser_rejects_negative_retention() -> None:
    parser = cli.build_parser()

    with pytest.raises(SystemExit):
        parser.parse_args(["update", "--raw-retention-days", "-1"])


def test_status_rejects_an_unreadable_mart(
    tmp_path,
    manifest: dict,
    sample_rows: list[dict],
    capsys: pytest.CaptureFixture[str],
) -> None:
    paths = complete_store(tmp_path, manifest, sample_rows)
    (paths.mart_dir / "monthly_volume.parquet").write_bytes(b"not parquet")

    exit_code = cli.main(["status", "--data-dir", str(paths.root)])

    payload = json.loads(capsys.readouterr().out)
    assert exit_code == 1
    assert payload["mart"]["readable"] is False
    assert payload["mart"]["valid"] is False
    assert payload["mart"]["problem"] == "monthly-volume mart is not readable"


def test_status_rejects_an_empty_mart(
    tmp_path,
    manifest: dict,
    sample_rows: list[dict],
    capsys: pytest.CaptureFixture[str],
) -> None:
    paths = complete_store(tmp_path, manifest, sample_rows)
    pd.DataFrame(
        {
            "created_month": pd.Series([], dtype="datetime64[ns]"),
            "requests": pd.Series([], dtype="int64"),
        }
    ).to_parquet(paths.mart_dir / "monthly_volume.parquet", index=False)

    exit_code = cli.main(["status", "--data-dir", str(paths.root)])

    payload = json.loads(capsys.readouterr().out)
    assert exit_code == 1
    assert payload["mart"]["readable"] is True
    assert payload["mart"]["rows"] == 0
    assert payload["mart"]["valid"] is False
    assert payload["mart"]["problem"] == "monthly-volume mart is empty"


def test_status_rejects_a_mart_missing_schema_columns(
    tmp_path,
    manifest: dict,
    sample_rows: list[dict],
    capsys: pytest.CaptureFixture[str],
) -> None:
    paths = complete_store(tmp_path, manifest, sample_rows)
    mart = paths.mart_dir / "monthly_volume.parquet"
    pd.read_parquet(mart)[["created_month", "requests"]].to_parquet(
        mart, index=False
    )

    exit_code = cli.main(["status", "--data-dir", str(paths.root)])

    payload = json.loads(capsys.readouterr().out)
    assert exit_code == 1
    assert payload["mart"]["valid"] is False
    assert payload["mart"]["problem"] == (
        "monthly-volume mart is missing required columns"
    )


def test_status_rejects_a_mart_that_does_not_match_detail(
    tmp_path,
    manifest: dict,
    sample_rows: list[dict],
    capsys: pytest.CaptureFixture[str],
) -> None:
    paths = complete_store(tmp_path, manifest, sample_rows)
    mart = paths.mart_dir / "monthly_volume.parquet"
    frame = pd.read_parquet(mart)
    frame["requests"] = frame["requests"] + 5
    frame.to_parquet(mart, index=False)

    exit_code = cli.main(["status", "--data-dir", str(paths.root)])

    payload = json.loads(capsys.readouterr().out)
    assert exit_code == 1
    assert payload["mart"]["valid"] is False
    assert payload["mart"]["problem"] == (
        "monthly-volume mart does not match current detail"
    )


def test_status_rejects_wrong_mart_column_types(
    tmp_path,
    manifest: dict,
    sample_rows: list[dict],
    capsys: pytest.CaptureFixture[str],
) -> None:
    paths = complete_store(tmp_path, manifest, sample_rows)
    mart = paths.mart_dir / "monthly_volume.parquet"
    frame = pd.read_parquet(mart)
    frame["requests"] = frame["requests"].astype(str)
    frame.to_parquet(mart, index=False)

    exit_code = cli.main(["status", "--data-dir", str(paths.root)])

    payload = json.loads(capsys.readouterr().out)
    assert exit_code == 1
    assert payload["mart"]["valid"] is False
    assert payload["mart"]["problem"] == (
        "monthly-volume mart has invalid column types"
    )
