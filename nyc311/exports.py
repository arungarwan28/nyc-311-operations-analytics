"""Phase 3 dashboard and status JSON exports."""

from __future__ import annotations

import json
import math
import os
import tempfile
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd
from pyarrow import parquet as pq

from .checkpoint import Checkpoint, RunHistory, RunRecord
from .coverage import check_coverage
from .forecast import build_forecast
from .insights import build_insights
from .marts import MART_SPECS, MartPack
from .metrics import DEFAULT_TOP_N, MIN_SAMPLE, metric_catalog, min_sample_policy
from .recommendations import build_recommendations
from .paths import DataPaths
from .quality import QualityReport
from .store import StoreValidation

DASHBOARD_VERSION = 1
STATUS_VERSION = 1



def _json_value(value: Any) -> Any:
    """Convert pandas/numpy scalars and timestamps to JSON-safe values."""

    if value is None:
        return None
    if isinstance(value, float) and math.isnan(value):
        return None
    if isinstance(value, (pd.Timestamp, datetime, date)):
        return value.isoformat()
    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float, str)):
        return value
    item = getattr(value, "item", None)
    if callable(item):
        return _json_value(item())
    return str(value)


def _records(frame: pd.DataFrame) -> list[dict[str, Any]]:
    if frame.empty:
        return []
    clean = frame.drop(columns=["_built_at"], errors="ignore")
    return [
        {key: _json_value(value) for key, value in row.items()}
        for row in clean.to_dict(orient="records")
    ]


def _first(frame: pd.DataFrame) -> dict[str, Any]:
    if frame.empty:
        return {}
    return {
        key: _json_value(value)
        for key, value in frame.iloc[0].to_dict().items()
    }


def _run_detail(record: RunRecord | None) -> dict[str, Any] | None:
    if record is None:
        return None
    return {
        "run_id": record.run_id,
        "command": record.command,
        "status": record.status,
        "started_at": record.started_at.isoformat(),
        "finished_at": (
            record.finished_at.isoformat()
            if record.finished_at is not None
            else None
        ),
        "source_updated_at": (
            record.source_updated_at.isoformat()
            if record.source_updated_at is not None
            else None
        ),
        "counts": dict(sorted(record.counts.items())),
        "warnings": list(record.warnings),
        "errors": list(record.errors),
    }


def atomic_write_json(path: Path, payload: Any) -> Path:
    """Write JSON atomically with an fsync-free temp-and-replace."""

    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temp_name = tempfile.mkstemp(
        prefix=f".{path.name}.",
        suffix=".tmp",
        dir=path.parent,
    )
    temp_path = Path(temp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, indent=2, sort_keys=False)
            handle.write("\n")
        os.replace(temp_path, path)
    finally:
        temp_path.unlink(missing_ok=True)
    return path


def _mart_payload(
    paths: DataPaths,
    pack: MartPack | None,
) -> list[dict[str, Any]]:
    if pack is not None:
        return [
            {
                "name": spec.name,
                "rows": int(getattr(pack, spec.name).rows),
                "built_at": getattr(pack, spec.name).built_at.isoformat(),
                "file": getattr(pack, spec.name).path.name,
            }
            for spec in MART_SPECS
        ]

    result = []
    for spec in MART_SPECS:
        name, filename = spec.name, spec.filename
        path = paths.mart_dir / filename
        rows = None
        built_at = None
        if path.is_file():
            try:
                rows = int(pq.ParquetFile(path).metadata.num_rows)
                built_at = datetime.fromtimestamp(
                    path.stat().st_mtime,
                    tz=timezone.utc,
                ).isoformat()
            except Exception:  # noqa: BLE001 - status reports, it does not fail
                rows = None
        result.append(
            {
                "name": name,
                "rows": rows,
                "built_at": built_at,
                "file": filename,
            }
        )
    return result


def build_dashboard(
    *,
    pack: MartPack,
    checkpoint: Checkpoint,
    quality: QualityReport,
    generated_at: datetime,
    as_of: date,
    run_id: str | None,
    source_updated_at: datetime | None,
    top_n: int = DEFAULT_TOP_N,
    min_n: int = MIN_SAMPLE,
) -> dict[str, Any]:
    """Build the versioned dashboard payload from the mart pack."""

    if top_n < 1:
        raise ValueError("top_n must be positive")
    resolution = pd.read_parquet(pack.resolution_summary.path)
    monthly = pd.read_parquet(pack.monthly_summary.path)
    agencies = pd.read_parquet(pack.agency_summary.path)
    agency_types = pd.read_parquet(pack.agency_complaint_type.path)
    boroughs = pd.read_parquet(pack.borough_summary.path)
    complaint_mix = pd.read_parquet(pack.complaint_mix.path)
    complaint_types = (
        complaint_mix.groupby("complaint_type", as_index=False)[
            ["requests", "open_requests"]
        ]
        .sum()
        .sort_values(
            ["requests", "complaint_type"], ascending=[False, True]
        )
    )
    complaint_types["open_rate"] = (
        complaint_types["open_requests"] / complaint_types["requests"]
    )
    geography = pd.read_parquet(pack.geography.path)
    open_aging = pd.read_parquet(pack.open_aging.path)

    overall = _first(resolution)
    open_total = int(open_aging["open_requests"].sum()) if not open_aging.empty else 0
    long_open = (
        int(
            open_aging.loc[
                open_aging["age_band"] == "91+", "open_requests"
            ].sum()
        )
        if not open_aging.empty
        else 0
    )
    detail_requests = int(monthly["requests"].sum()) if not monthly.empty else 0
    detail_open = (
        int(monthly["open_requests"].sum()) if not monthly.empty else 0
    )
    detail_closed = (
        int(monthly["closed_requests"].sum()) if not monthly.empty else 0
    )

    summary = {
        "detail_requests": detail_requests,
        "detail_open_requests": detail_open,
        "detail_closed_requests": detail_closed,
        "detail_open_rate": (
            float(overall.get("open_rate"))
            if overall.get("open_rate") is not None
            else 0.0
        ),
        "median_resolution_hours": overall.get("p50"),
        "p90_resolution_hours": overall.get("p90"),
        "timed_closed_requests": overall.get("timed_closed", 0),
        "negative_durations": overall.get("negative_durations", 0),
        "open_backlog": open_total,
        "open_over_90_days": long_open,
        "open_over_90_share": (
            float(long_open) / open_total if open_total else 0.0
        ),
        "snapshot_rows": pack.snapshot_rows,
    }

    return {
        "version": DASHBOARD_VERSION,
        "meta": {
            "dataset_id": checkpoint.dataset_id,
            "generated_at": generated_at.isoformat(),
            "as_of": as_of.isoformat(),
            "detail_start": checkpoint.detail_start.isoformat(),
            "run_id": run_id,
            "source_updated_at": (
                source_updated_at.isoformat()
                if source_updated_at is not None
                else None
            ),
            "detail_rows": pack.detail_rows,
            "snapshot_rows": pack.snapshot_rows,
            "open_requests": pack.open_requests,
        },
        "summary": summary,
        "monthly": _records(monthly),
        "agencies": _records(agencies.head(top_n)),
        "agency_complaint_types": _records(agency_types.head(top_n * 2)),
        "boroughs": _records(boroughs),
        "complaint_mix": _records(complaint_mix.head(top_n)),
        "complaint_types": _records(complaint_types),
        "geography": _records(geography.head(top_n)),
        "open_aging": _records(open_aging),
        "data_quality": quality.to_dict(),
        "insights": build_insights(pack, quality, min_n=min_n),
        "recommendations": build_recommendations(pack, quality, min_n=min_n),
        "forecast": build_forecast(monthly, as_of=as_of),
        "definitions": metric_catalog(min_n),
        "suppression": min_sample_policy(min_n),
    }


def build_status(
    *,
    paths: DataPaths,
    checkpoint: Checkpoint | None,
    history: RunHistory,
    store: StoreValidation | None,
    quality: QualityReport | None,
    pack: MartPack | None,
    generated_at: datetime,
    dashboard_run_id: str | None,
    dashboard_exists: bool | None = None,
    failure: str | None = None,
) -> dict[str, Any]:
    """Build the status payload even when the store is incomplete or failed."""

    records = history.records
    last_attempt = records[-1] if records else None
    last_success = next(
        (
            record
            for record in reversed(records)
            if record.status == "succeeded"
        ),
        None,
    )
    latest_attempt_failed = (
        last_attempt is not None
        and last_attempt.status == "failed"
        and (
            last_success is None
            or (
                last_attempt.finished_at is not None
                and last_success.finished_at is not None
                and last_attempt.finished_at >= last_success.finished_at
            )
        )
    )
    coverage = (
        check_coverage(
            paths,
            checkpoint.detail_start,
            checkpoint.completed_months,
        )
        if checkpoint is not None
        else None
    )
    # A dashboard from a different run is stale even when the store is healthy.
    # Report it as failed but still write the payload (exit 0); raising would
    # close the publication gate and leave the previous page live. When the
    # run history is empty or has no successful record, the checkpoint still
    # records the last successful update; use it rather than silently
    # accepting a mismatched dashboard.
    expected_success_run_id = (
        last_success.run_id
        if last_success is not None
        else (
            checkpoint.last_successful_run_id
            if checkpoint is not None
            else None
        )
    )
    stale_dashboard = (
        failure is None
        and dashboard_run_id is not None
        and expected_success_run_id is not None
        and dashboard_run_id != expected_success_run_id
    )
    state = "missing"
    if failure is not None:
        state = "failed"
    elif stale_dashboard:
        state = "failed"
    elif checkpoint is not None:
        if (
            checkpoint.backfill_status != "complete"
            or checkpoint.snapshot_status != "complete"
        ):
            state = "incomplete"
        elif coverage is None or not coverage.ok:
            state = "failed"
        elif store is None or not store.ok:
            state = "failed"
        elif quality is None:
            state = "failed"
        elif quality.status == "fail":
            state = "failed"
        elif last_attempt is not None and last_attempt.status == "running":
            state = "running"
        elif latest_attempt_failed:
            state = "failed"
        elif dashboard_exists is False:
            state = "missing"
        elif quality is not None and quality.status == "warn":
            state = "warn"
        else:
            state = "ok"

    source_updated_at = (
        last_success.source_updated_at
        if last_success is not None
        else None
    )
    error = failure
    if error is None:
        if stale_dashboard:
            error = (
                "StaleDashboardError: dashboard.json run id "
                f"{dashboard_run_id} does not match the last successful run "
                f"{expected_success_run_id}; rerun analyze"
            )
        elif coverage is not None and not coverage.ok:
            error = "CoverageError: " + "; ".join(coverage.problems)
        elif store is not None and not store.ok:
            error = "ValidationError: " + "; ".join(store.problems)
        elif quality is not None and quality.status == "fail":
            error = "QualityError: " + "; ".join(
                check.check for check in quality.failures
            )
        elif latest_attempt_failed:
            error = (
                "LastRunFailedError: the latest update or analysis failed; "
                "see runs.json"
            )
        elif dashboard_exists is False:
            error = (
                "MissingDashboardError: dashboard.json has not been published; "
                "run analyze"
            )
    return {
        "version": STATUS_VERSION,
        "generated_at": generated_at.isoformat(),
        "state": state,
        "ok": state in {"ok", "warn"},
        "error": error,
        "dataset_id": checkpoint.dataset_id if checkpoint is not None else None,
        "dashboard_run_id": dashboard_run_id,
        "source_updated_at": (
            source_updated_at.isoformat()
            if source_updated_at is not None
            else None
        ),
        "as_of": quality.as_of.isoformat() if quality is not None else None,
        "checkpoint": (
            {
                "backfill_status": checkpoint.backfill_status,
                "snapshot_status": checkpoint.snapshot_status,
                "detail_start": checkpoint.detail_start.isoformat(),
                "completed_months": len(checkpoint.completed_months),
                "watermark": (
                    checkpoint.incremental_watermark.isoformat()
                    if checkpoint.incremental_watermark is not None
                    else None
                ),
            }
            if checkpoint is not None
            else None
        ),
        "counts": {
            "detail_rows": 0 if store is None else store.detail_rows,
            "snapshot_rows": 0 if store is None else store.snapshot_rows,
            "quarantine_rows": (
                0 if store is None else store.quarantine_rows
            ),
            "open_requests": (
                pack.open_requests
                if pack is not None
                else (quality.open_requests if quality is not None else 0)
            ),
        },
        "coverage": coverage.to_dict() if coverage is not None else None,
        "validation": (
            {
                "ok": store.ok,
                "problems": list(store.problems),
                "duplicate_keys": store.duplicate_keys,
                "overlap_keys": store.overlap_keys,
            }
            if store is not None
            else None
        ),
        "quality": quality.to_dict() if quality is not None else None,
        "marts": _mart_payload(paths, pack),
        "last_attempt": _run_detail(last_attempt),
        "last_success": _run_detail(last_success),
    }
