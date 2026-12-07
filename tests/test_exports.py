from __future__ import annotations

import json
from dataclasses import replace
from datetime import date, timedelta
from pathlib import Path

from nyc311.checkpoint import Checkpoint, RunHistory, RunRecord
from nyc311.exports import atomic_write_json, build_dashboard, build_status
from nyc311.marts import build_mart_pack
from nyc311.paths import DataPaths
from nyc311.quality import QualityCheck, run_quality_checks
from nyc311.store import validate_store
from phase3_support import (
    NOW,
    RUN_ID,
    failed_record,
    make_row,
    make_store,
    success_record,
)


def _pack(paths, manifest):
    quality = run_quality_checks(
        paths,
        detail_start=date(2024, 12, 1),
        history_start=date(2020, 1, 1),
        as_of=date(2026, 12, 3),
        generated_at=NOW,
        expected_months=["2026-11"],
    )
    pack = build_mart_pack(
        paths,
        as_of=date(2026, 12, 3),
        built_at=NOW,
        min_n=1,
        quality_report=quality,
    )
    return quality, pack


def _status_payload(
    paths,
    *,
    checkpoint: Checkpoint,
    history: RunHistory,
    store,
    quality,
    pack,
) -> dict:
    return build_status(
        paths=paths,
        checkpoint=checkpoint,
        history=history,
        store=store,
        quality=quality,
        pack=pack,
        generated_at=NOW,
        dashboard_run_id=RUN_ID,
    )


def _status_inputs(tmp_path: Path, manifest: dict) -> dict:
    """Complete, healthy status inputs for one store."""

    paths = make_store(
        tmp_path,
        manifest,
        [make_row("one", created="2026-11-02T10:00:00")],
        history=[success_record()],
    )
    quality, pack = _pack(paths, manifest)
    checkpoint = Checkpoint.load(paths.state_dir / "checkpoint.json")
    assert checkpoint is not None
    store = validate_store(paths, checkpoint.detail_start, date(2020, 1, 1))
    assert store.ok is True
    assert quality.status == "pass"
    return {
        "paths": paths,
        "checkpoint": checkpoint,
        "store": store,
        "quality": quality,
        "pack": pack,
        "history": RunHistory.load(paths.state_dir / "runs.json"),
    }


def test_dashboard_is_json_safe_and_has_contracts(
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
    )
    quality, pack = _pack(paths, manifest)
    checkpoint = Checkpoint.load(paths.state_dir / "checkpoint.json")
    assert checkpoint is not None

    dashboard = build_dashboard(
        pack=pack,
        checkpoint=checkpoint,
        quality=quality,
        generated_at=NOW,
        as_of=date(2026, 12, 3),
        run_id=RUN_ID,
        source_updated_at=NOW,
        top_n=5,
        min_n=1,
    )

    json.dumps(dashboard)
    assert dashboard["version"] == 1
    assert dashboard["meta"]["run_id"] == RUN_ID
    assert dashboard["summary"]["detail_requests"] == 1
    assert dashboard["summary"]["open_backlog"] == 0
    assert dashboard["suppression"]["min_sample"] == 1
    assert "fewer than 1 timed closure" in dashboard["definitions"][2]["caveat"]
    assert dashboard["definitions"]
    assert len(dashboard["monthly"]) == 1
    assert dashboard["data_quality"]["status"] == "pass"
    assert dashboard["forecast"]["available"] is False
    assert dashboard["recommendations"] == []
    assert [item["name"] for item in dashboard["definitions"]][-1] == (
        "volume_forecast"
    )


def test_status_reports_ok_failed_and_incomplete(
    tmp_path: Path, manifest: dict
) -> None:
    paths = make_store(
        tmp_path,
        manifest,
        [make_row("one", created="2026-11-02T10:00:00")],
        history=[success_record()],
    )
    quality, pack = _pack(paths, manifest)
    checkpoint = Checkpoint.load(paths.state_dir / "checkpoint.json")
    assert checkpoint is not None
    store = validate_store(paths, checkpoint.detail_start, date(2020, 1, 1))

    ok = build_status(
        paths=paths,
        checkpoint=checkpoint,
        history=RunHistory.load(paths.state_dir / "runs.json"),
        store=store,
        quality=quality,
        pack=pack,
        generated_at=NOW,
        dashboard_run_id=RUN_ID,
    )

    assert ok["state"] == "ok"
    assert ok["ok"] is True
    assert ok["dashboard_run_id"] == RUN_ID
    assert len(ok["marts"]) == 10
    assert ok["counts"]["detail_rows"] == 1

    failed = build_status(
        paths=paths,
        checkpoint=checkpoint,
        history=RunHistory(
            records=[success_record(), failed_record()]
        ),
        store=store,
        quality=quality,
        pack=pack,
        generated_at=NOW,
        dashboard_run_id=RUN_ID,
    )
    assert failed["state"] == "failed"
    assert failed["ok"] is False

    incomplete = build_status(
        paths=paths,
        checkpoint=replace(checkpoint, backfill_status="in_progress"),
        history=RunHistory(),
        store=store,
        quality=quality,
        pack=pack,
        generated_at=NOW,
        dashboard_run_id=None,
    )
    assert incomplete["state"] == "incomplete"
    assert incomplete["ok"] is False

    running = build_status(
        paths=paths,
        checkpoint=checkpoint,
        history=RunHistory(
            records=[
                success_record(),
                RunRecord(
                    run_id="20261203T140000Z-cccccccc",
                    command="update",
                    status="running",
                    started_at=NOW + timedelta(hours=2),
                ),
            ]
        ),
        store=store,
        quality=quality,
        pack=pack,
        generated_at=NOW,
        dashboard_run_id=RUN_ID,
    )
    assert running["state"] == "running"
    assert running["ok"] is False


def test_status_fails_on_coverage_problems(tmp_path: Path, manifest: dict) -> None:
    inputs = _status_inputs(tmp_path, manifest)
    inputs["paths"].request_partition(date(2025, 1, 1)).unlink()

    payload = _status_payload(**inputs)

    assert payload["coverage"]["ok"] is False
    assert payload["validation"]["ok"] is True
    assert payload["quality"]["status"] == "pass"
    assert payload["state"] == "failed"
    assert payload["ok"] is False
    assert payload["error"] == "CoverageError: missing planned partition 2025-01"


def test_status_fails_on_invalid_store(tmp_path: Path, manifest: dict) -> None:
    inputs = _status_inputs(tmp_path, manifest)
    inputs["store"] = replace(
        inputs["store"], problems=("no detail partitions found",)
    )

    payload = _status_payload(**inputs)

    assert payload["coverage"]["ok"] is True
    assert payload["validation"]["ok"] is False
    assert payload["quality"]["status"] == "pass"
    assert payload["state"] == "failed"
    assert payload["ok"] is False
    assert payload["error"] == "ValidationError: no detail partitions found"


def test_status_fails_on_quality_failure(tmp_path: Path, manifest: dict) -> None:
    inputs = _status_inputs(tmp_path, manifest)
    critical = QualityCheck(
        check="synthetic_critical",
        label="Synthetic critical check",
        severity="critical",
        count=1,
        denominator=1,
        share=1.0,
        detail="forced quality failure",
    )
    inputs["quality"] = replace(
        inputs["quality"], checks=inputs["quality"].checks + (critical,)
    )

    payload = _status_payload(**inputs)

    assert payload["coverage"]["ok"] is True
    assert payload["validation"]["ok"] is True
    assert payload["quality"]["status"] == "fail"
    assert payload["state"] == "failed"
    assert payload["ok"] is False
    assert payload["error"] == "QualityError: synthetic_critical"


def test_status_on_empty_store_is_missing(tmp_path: Path) -> None:
    paths = DataPaths(tmp_path / "none")
    history = RunHistory()

    payload = build_status(
        paths=paths,
        checkpoint=None,
        history=history,
        store=None,
        quality=None,
        pack=None,
        generated_at=NOW,
        dashboard_run_id=None,
    )

    assert payload["state"] == "missing"
    assert payload["ok"] is False
    assert payload["checkpoint"] is None
    assert all(mart["rows"] is None for mart in payload["marts"])


def test_atomic_json_replaces_without_temporary_leftovers(tmp_path: Path) -> None:
    path = tmp_path / "nested" / "dashboard.json"

    atomic_write_json(path, {"value": 1})
    atomic_write_json(path, {"value": 2})

    assert json.loads(path.read_text(encoding="utf-8")) == {"value": 2}
    assert list(path.parent.glob("*.tmp")) == []
    assert list(path.parent.glob(".*.tmp")) == []
