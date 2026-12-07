from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import pytest

from nyc311 import cli
from phase3_support import make_row, make_store


def test_analyze_parser_defaults_and_flags() -> None:
    parser = cli.build_parser()
    args = parser.parse_args(
        [
            "analyze",
            "--data-dir",
            "data",
            "--out-dir",
            "site-data",
            "--as-of",
            "2026-12-03",
            "--min-n",
            "50",
            "--top-n",
            "3",
        ]
    )

    assert args.command == "analyze"
    assert args.as_of.isoformat() == "2026-12-03"
    assert args.min_n == 50
    assert args.top_n == 3


def test_analyze_parser_rejects_invalid_limits() -> None:
    parser = cli.build_parser()

    with pytest.raises(SystemExit):
        parser.parse_args(["analyze", "--min-n", "0"])
    with pytest.raises(SystemExit):
        parser.parse_args(["analyze", "--top-n", "0"])


def test_analyze_cli_writes_exports(
    tmp_path: Path,
    manifest: dict,
    capsys: pytest.CaptureFixture[str],
) -> None:
    paths = make_store(
        tmp_path,
        manifest,
        [
            make_row(
                "one",
                created="2026-11-02T10:00:00",
                closed="2026-11-02T12:00:00",
            )
        ],
    )
    out = tmp_path / "site-data"

    exit_code = cli.main(
        [
            "analyze",
            "--data-dir",
            str(paths.root),
            "--out-dir",
            str(out),
            "--as-of",
            "2026-12-03",
            "--min-n",
            "1",
        ]
    )

    payload = json.loads(capsys.readouterr().out)
    assert exit_code == 0
    assert payload["mode"] == "analyze"
    assert payload["quality_status"] == "pass"
    assert payload["marts"]["resolution_summary"] == 1
    assert (out / "dashboard.json").is_file()
    assert (out / "status.json").is_file()
    assert (out / "insights.json").is_file()


def test_analyze_without_checkpoint_exits_one(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    exit_code = cli.main(
        [
            "analyze",
            "--data-dir",
            str(tmp_path / "none"),
            "--out-dir",
            str(tmp_path / "site-data"),
        ]
    )

    capsys.readouterr()
    assert exit_code == 1
    status = json.loads(
        (tmp_path / "site-data" / "status.json").read_text(
            encoding="utf-8"
        )
    )
    assert status["state"] == "failed"
    assert "checkpoint" in status["error"].lower()


def test_export_status_cli_writes_a_missing_status(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    out = tmp_path / "site-data"

    exit_code = cli.main(
        [
            "export-status",
            "--data-dir",
            str(tmp_path / "none"),
            "--out-dir",
            str(out),
        ]
    )

    payload = json.loads(capsys.readouterr().out)
    assert exit_code == 0
    assert payload["mode"] == "export_status"
    status = json.loads((out / "status.json").read_text(encoding="utf-8"))
    assert status["state"] == "missing"
    assert status["ok"] is False


def test_export_status_cli_writes_failed_status_for_missing_partition(
    tmp_path: Path,
    manifest: dict,
    capsys: pytest.CaptureFixture[str],
) -> None:
    paths = make_store(
        tmp_path,
        manifest,
        [make_row("one", created="2026-11-02T10:00:00")],
    )
    paths.request_partition(date(2025, 1, 1)).unlink()
    out = tmp_path / "site-data"

    exit_code = cli.main(
        [
            "export-status",
            "--data-dir",
            str(paths.root),
            "--out-dir",
            str(out),
        ]
    )

    payload = json.loads(capsys.readouterr().out)
    assert exit_code == 0
    assert payload["mode"] == "export_status"
    status = json.loads((out / "status.json").read_text(encoding="utf-8"))
    assert status["state"] == "failed"
    assert status["ok"] is False
    assert "planned partition" in status["error"]


def test_export_status_cli_failure_flag_forces_failed_state(
    tmp_path: Path,
    manifest: dict,
    capsys: pytest.CaptureFixture[str],
) -> None:
    paths = make_store(
        tmp_path,
        manifest,
        [make_row("one", created="2026-11-02T10:00:00")],
    )
    out = tmp_path / "site-data"

    exit_code = cli.main(
        [
            "export-status",
            "--data-dir",
            str(paths.root),
            "--out-dir",
            str(out),
            "--failure",
            "update failed; see the workflow log",
        ]
    )

    payload = json.loads(capsys.readouterr().out)
    assert exit_code == 0
    assert payload["mode"] == "export_status"
    status = json.loads((out / "status.json").read_text(encoding="utf-8"))
    assert status["state"] == "failed"
    assert status["ok"] is False
    assert status["error"] == "update failed; see the workflow log"

    # The documented manual pair must not clear the failure either.
    exit_code = cli.main(
        [
            "export-status",
            "--data-dir",
            str(paths.root),
            "--out-dir",
            str(out),
        ]
    )

    payload = json.loads(capsys.readouterr().out)
    assert exit_code == 0
    assert payload["mode"] == "export_status"
    status = json.loads((out / "status.json").read_text(encoding="utf-8"))
    assert status["state"] == "failed"
    assert status["error"] == "update failed; see the workflow log"
