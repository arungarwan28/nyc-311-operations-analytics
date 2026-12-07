from __future__ import annotations

import json
from datetime import date, datetime, timedelta
from pathlib import Path

import pytest

from nyc311.analysis import export_status, run_analysis
from nyc311.errors import IngestError, ValidationError
from nyc311.paths import DataPaths
from phase3_support import (
    NOW,
    RUN_ID,
    make_row,
    make_store,
    success_record,
)


def test_run_analysis_writes_all_exports(tmp_path: Path, manifest: dict) -> None:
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
        history=[success_record()],
    )
    out = tmp_path / "site-data"

    result = run_analysis(
        paths,
        out_dir=out,
        as_of=date(2026, 12, 3),
        generated_at=NOW,
        min_n=1,
    )

    assert result.run_id == RUN_ID
    assert result.quality.status == "pass"
    assert result.dashboard_path.is_file()
    assert result.status_path.is_file()
    assert result.insights_path.is_file()
    assert result.marts.detail_rows == 1

    dashboard = json.loads(result.dashboard_path.read_text(encoding="utf-8"))
    status = json.loads(result.status_path.read_text(encoding="utf-8"))
    insights = json.loads(result.insights_path.read_text(encoding="utf-8"))
    assert dashboard["meta"]["run_id"] == RUN_ID
    assert dashboard["meta"]["source_updated_at"] == (
        NOW - timedelta(hours=1)
    ).isoformat()
    assert status["state"] == "ok"
    assert status["dashboard_run_id"] == RUN_ID
    assert isinstance(insights, list)
    assert insights


def test_run_analysis_requires_a_checkpoint(tmp_path: Path) -> None:
    with pytest.raises(IngestError, match="checkpoint"):
        run_analysis(
            DataPaths(tmp_path / "none"),
            out_dir=tmp_path / "site-data",
            generated_at=NOW,
        )


def test_run_analysis_requires_a_valid_store(tmp_path: Path, manifest: dict) -> None:
    paths = make_store(
        tmp_path,
        manifest,
        [make_row("one", created="2026-11-02T10:00:00")],
    )
    paths.request_partition(date(2025, 1, 1)).unlink()

    out = tmp_path / "site-data"
    with pytest.raises(ValidationError, match="24-month store"):
        run_analysis(
            paths,
            out_dir=out,
            as_of=date(2026, 12, 3),
            generated_at=NOW,
        )

    status = json.loads((out / "status.json").read_text(encoding="utf-8"))
    assert status["state"] == "failed"
    assert "24-month store" in status["error"]


def test_run_analysis_rejects_naive_generated_at(
    tmp_path: Path, manifest: dict
) -> None:
    paths = make_store(
        tmp_path,
        manifest,
        [make_row("one", created="2026-11-02T10:00:00")],
    )

    with pytest.raises(ValueError, match="timezone-aware"):
        run_analysis(
            paths,
            out_dir=tmp_path / "site-data",
            generated_at=datetime(2026, 12, 3, 12),
        )


def test_export_status_survives_a_corrupt_checkpoint(tmp_path: Path) -> None:
    paths = DataPaths(tmp_path / "data")
    paths.state_dir.mkdir(parents=True)
    (paths.state_dir / "checkpoint.json").write_text(
        "{not valid json", encoding="utf-8"
    )

    path = export_status(
        paths,
        out_dir=tmp_path / "site-data",
        as_of=date(2026, 12, 3),
        generated_at=NOW,
    )

    payload = json.loads(path.read_text(encoding="utf-8"))
    assert payload["state"] == "failed"
    assert payload["ok"] is False
    assert "CheckpointError" in payload["error"]


def test_export_status_survives_corrupt_run_history(
    tmp_path: Path, manifest: dict
) -> None:
    paths = make_store(
        tmp_path,
        manifest,
        [make_row("one", created="2026-11-02T10:00:00")],
    )
    (paths.state_dir / "runs.json").write_text("not json", encoding="utf-8")

    path = export_status(
        paths,
        out_dir=tmp_path / "site-data",
        as_of=date(2026, 12, 3),
        generated_at=NOW,
    )

    payload = json.loads(path.read_text(encoding="utf-8"))
    assert payload["state"] == "failed"
    assert "CheckpointError" in payload["error"]


def test_export_status_is_safe_when_no_checkpoint_exists(tmp_path: Path) -> None:
    out = tmp_path / "site-data"

    path = export_status(
        DataPaths(tmp_path / "none"),
        out_dir=out,
        as_of=date(2026, 12, 3),
        generated_at=NOW,
    )

    payload = json.loads(path.read_text(encoding="utf-8"))
    assert payload["state"] == "missing"
    assert payload["ok"] is False


def test_export_status_failure_flag_forces_failed_state(
    tmp_path: Path, manifest: dict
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
        history=[success_record()],
    )

    path = export_status(
        paths,
        out_dir=tmp_path / "site-data",
        as_of=date(2026, 12, 3),
        generated_at=NOW,
        failure="analysis failed; see the workflow log",
    )

    payload = json.loads(path.read_text(encoding="utf-8"))
    assert payload["state"] == "failed"
    assert payload["ok"] is False
    assert payload["error"] == "analysis failed; see the workflow log"

    # A plain export-status must not clear that failure.
    path = export_status(
        paths,
        out_dir=tmp_path / "site-data",
        as_of=date(2026, 12, 3),
        generated_at=NOW,
    )
    payload = json.loads(path.read_text(encoding="utf-8"))
    assert payload["state"] == "failed"
    assert payload["error"] == "analysis failed; see the workflow log"


def test_export_status_preserves_the_dashboard_run_id(
    tmp_path: Path, manifest: dict
) -> None:
    paths = make_store(
        tmp_path,
        manifest,
        [
            make_row(
                "one",
                created="2026-11-02T10:00:00",
                closed="2026-11-02T12:00:00",
            ),
            make_row("open", created="2026-11-02T11:00:00"),
        ],
        history=[success_record()],
    )
    out = tmp_path / "site-data"
    run_analysis(
        paths,
        out_dir=out,
        as_of=date(2026, 12, 3),
        generated_at=NOW,
    )

    path = export_status(
        paths,
        out_dir=out,
        as_of=date(2026, 12, 3),
        generated_at=NOW,
    )
    payload = json.loads(path.read_text(encoding="utf-8"))

    assert payload["dashboard_run_id"] == RUN_ID
    assert payload["state"] == "ok"
    assert payload["counts"]["open_requests"] == 1
    assert payload["generated_at"] == NOW.isoformat()
